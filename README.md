# go-tiered-cache

`go-tiered-cache` (package `tiered`) provides passive, shared caching for readers of one immutable object. `PassiveCache` coalesces overlapping byte-range requests. `SequentialCache` supports sources without range or seek capability by sharing one stream among readers that all start at zero. Both use random-access storage and can hand a complete object off to sequential storage.

## Scope

Create one `PassiveCache` or `SequentialCache` for each immutable object or object version. A changed source object requires a different cache instance. The package does not provide multi-object key lookup or mutation handling.

`PassiveCache` opens upstream ranges in response to downstream readers. Readers consume their sections in order, while the cache shares fetched bytes and avoids duplicate upstream ranges where possible. `SequentialCache` instead maintains a complete cached prefix, reads the source sequentially, and serves every reader from offset zero through EOF.

## Install

```sh
go get github.com/geektr-cloud/go-tiered-cache
```

## Usage

The application supplies the adapters; this package does not include concrete source, cache, or store implementations.

```go
package example

import (
	"context"
	"errors"
	"io"

	tiered "github.com/geektr-cloud/go-tiered-cache"
)

func copyRange(
	ctx context.Context,
	dst io.Writer,
	source tiered.UpstreamProvider,
	cache tiered.Cache,
	store tiered.Store, // nil disables Store handoff
) (err error) {
	c, err := tiered.New(tiered.Config{
		Source: source,
		Cache:  cache,
		Store:  store,
	})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, c.Close()) }()

	r, err := c.ReadSection(ctx, 0, 4096)
	if err != nil {
		return err
	}
	defer r.Close()

	_, err = io.Copy(dst, r)
	return err
}
```

For whole-object reads, both cache types expose `Read(ctx) (io.ReadCloser, error)`. Each call returns an independent reader from offset zero through EOF; there is deliberately no offset or size parameter. For a source that can only open at the beginning of the object, use `NewSequential` with a `SequentialProvider`. A range-capable `UpstreamProvider` can also be used with `NewSequential` by wrapping it with `SequentialFromRanges`; this is a one-way adaptation and does not add range capability to sequential-only sources.

## Configuration and adapters

`New` requires `Config.Source` and `Config.Cache`; negative sizes, windows, or limits are rejected. `NewSequential` similarly requires `SequentialConfig.Source` and `SequentialConfig.Cache`.

- `BufferSize` controls internal copy buffers. Zero selects the 64 KiB default.
- `PredictableWindow` allows a downstream position near an active upstream's current position to wait for that upstream instead of opening another. Zero disables waiting for future positions; this is scheduling proximity, not speculative read-ahead.
- `MaxUpstreams` and `MaxDownstreams` bound active streams and readers in `PassiveCache`. Zero means unlimited. A downstream that cannot be scheduled within the upstream limit receives `ErrTooManyUpstreams`; exceeding the downstream limit makes `ReadSection` return `ErrTooManyDownstreams`.
- `SequentialConfig.MaxDownstreams` bounds sequential readers and defaults to unlimited. A `SequentialCache` has at most one active upstream, so there is no upstream limit or predictable-window setting.
- `Store` is optional. Nil disables the complete-cache handoff, and the package never calls `Cache.Reclaim` without a configured `Store`.

### `UpstreamProvider`

```go
ReadSection(ctx context.Context, offset, size int64, extents chan<- Extent) (io.ReadCloser, error)
```

A provider opens a reader for exactly `size` bytes beginning at `offset`. The returned reader must be closable to unblock a pending `Read`. Providers may report the authoritative object `Extent` through `extents`; sends must select on `ctx.Done()` because the cache stops receiving while closing. The cache owns and closes readers returned by the provider.

`SequentialFromRanges(source)` adapts this interface to `SequentialProvider`. The adapter opens at offset zero with the largest valid range size; the sequential cache establishes the actual object extent from metadata or an early EOF. A nil source adapts to nil.

### `SequentialProvider`

```go
Open(ctx context.Context, extents chan<- Extent) (io.ReadCloser, error)
```

A sequential provider opens at object offset zero and produces bytes through EOF. It may report an authoritative `Extent` using the same channel contract as `UpstreamProvider`. The returned reader must be closable to unblock a pending `Read`. Open may be called again after an upstream failure or after all readers cancel before EOF; the new stream still starts at zero, and the cache consumes the existing prefix again without rewriting it.

### `Cache`

`Cache` combines `io.ReaderAt`, `io.WriterAt`, and `Reclaim() error`. It stores authoritative bytes and serves cache hits until a complete `Store` takes over. `Reclaim` releases its storage after that handoff; it is not called when no `Store` is configured or when Store finalization fails.

### `Store`

`Store` combines `io.Writer`, `io.ReaderAt`, and `Finalize() error`. Writes form one sequential copy beginning at object offset zero. After every byte is written, `Finalize` must make the complete object readable through `ReadAt`.

A Store may optionally implement `CacheHandoff`. Its `FinalizeFromCache(ctx, cache, end)` is called once the Cache covers the complete extent, allowing filesystem adapters to publish a hard link instead of copying bytes. Success must make Store immediately readable and bypasses both `Write` and `Finalize`; the Cache remains owned by the framework and is reclaimed only after Store takes over. Return `ErrHandoffUnsupported`, possibly wrapped, to use the standard copy path. Any other error retains the Cache, so a failed implementation must leave it readable.

## Reading, extents, and cancellation

`PassiveCache.ReadSection` returns an `io.ReadCloser` for exactly the requested section. Negative or overflowing ranges return `ErrInvalidRange`; sections outside a known extent return `ErrOutOfRange`. After the requested bytes are consumed, the reader returns `io.EOF`. Validation failures are returned directly, while source and storage failures that occur later are returned by the reader.

Cancelling the context passed to `ReadSection` or either cache's `Read`, or closing the returned reader, cancels only that downstream. It does not close the cache or other readers. Callers should close every reader.

`PassiveCache.Read` uses an already-known extent or discovers it from source metadata or the first upstream EOF. Its whole-object reads treat actual EOF as normal completion, without changing the strict behavior of `ReadSection`.

`SequentialCache.Read` follows the same independent-cancellation and normal-EOF rules. Late readers consume the cached prefix before waiting at the active stream frontier. When the last reader leaves before EOF, the cache cancels the upstream; a later reader opens a new stream at zero.

An `Extent` describes the authoritative half-open object boundary `[0, End)`. It can be supplied as source metadata or discovered when upstream EOF occurs before the requested size has been produced. In the latter case, an overlong `ReadSection` downstream receives the available bytes and then `io.ErrUnexpectedEOF`; a whole-object `Read` instead completes normally. Once known, an extent must remain consistent; conflicting extents are terminal and wrap `ErrExtentConflict`.

**Exact-range EOF caveat:** EOF exactly when a `ReadSection` request's size has been produced does not discover the object extent. Therefore, reading exactly the object's length through `ReadSection` without extent metadata does not by itself trigger Store handoff, even if the provider's reader also returns EOF. Whole-object `Read` requests deliberately extend beyond the object when its extent is unknown, so their first EOF does establish the extent.

## Complete-cache Store handoff

Store population starts only after the extent is known and the `Cache` covers all of `[0, End)`. By default, the cache copies those bytes sequentially into `Store` and calls `Finalize`. A successful optional `CacheHandoff` replaces that copy with an adapter-specific operation such as a hard link. Both paths then atomically switch subsequent reads to the Store before calling `Cache.Reclaim`. After the switch, Store is the sole read source. For a hard-link handoff, Reclaim removes the original Cache directory entry without copying or duplicating the object data.

Store write or finalization failures before the switch retain the Cache as the read source and do not reclaim it. After the switch there is no fallback to Cache: Store read failures are terminal, and a `Reclaim` failure does not restore Cache reads. `Finalize` does not transfer ownership of external Store resources.

## Errors, activity, and lifecycle

`PassiveCache.Close` and `SequentialCache.Close` stop cache activity, close active upstream readers, unblock downstreams with `ErrClosed`, and wait for goroutines owned by the cache. They are idempotent and return joined terminal, Store, Reclaim, and upstream-cleanup errors. They do **not** close the configured `Cache` or `Store`; the caller retains ownership of those adapters and their external resources.

`StalledTime` on either cache type returns zero while any downstream, upstream, or Store finalization is active. Otherwise it returns the current continuous period without that activity. It is not an individual reader's blocked time.

## Test

```sh
go test ./...
go test -race ./...
```

Run the benchmark with:

```sh
go test -bench=. -benchmem ./...
```
