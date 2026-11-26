# go-tiered-cache

`go-tiered-cache` (package `tiered`) provides passive, shared caching for byte-range readers of one immutable object. It coalesces overlapping upstream work, serves cached ranges through random-access storage, and can hand a complete object off to sequential storage.

## Scope

Create one `PassiveCache` for each immutable object or object version. A changed source object requires a different cache instance. The package does not provide multi-object key lookup or mutation handling.

The cache opens upstream ranges in response to downstream readers. Readers consume their sections in order, while the cache shares fetched bytes and avoids duplicate upstream ranges where possible.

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

## Configuration and adapters

`New` requires `Config.Source` and `Config.Cache`; negative sizes, windows, or limits are rejected.

- `BufferSize` controls internal copy buffers. Zero selects the 64 KiB default.
- `PredictableWindow` allows a downstream position near an active upstream's current position to wait for that upstream instead of opening another. Zero disables waiting for future positions; this is scheduling proximity, not speculative read-ahead.
- `MaxUpstreams` and `MaxDownstreams` bound active streams and readers. Zero means unlimited. A downstream that cannot be scheduled within the upstream limit receives `ErrTooManyUpstreams`; exceeding the downstream limit makes `ReadSection` return `ErrTooManyDownstreams`.
- `Store` is optional. Nil disables the complete-cache handoff, and the package never calls `Cache.Reclaim` without a configured `Store`.

### `UpstreamProvider`

```go
ReadSection(ctx context.Context, offset, size int64, extents chan<- Extent) (io.ReadCloser, error)
```

A provider opens a reader for exactly `size` bytes beginning at `offset`. The returned reader must be closable to unblock a pending `Read`. Providers may report the authoritative object `Extent` through `extents`; sends must select on `ctx.Done()` because the cache stops receiving while closing. The cache owns and closes readers returned by the provider.

### `Cache`

`Cache` combines `io.ReaderAt`, `io.WriterAt`, and `Reclaim() error`. It stores authoritative bytes and serves cache hits until a complete `Store` takes over. `Reclaim` releases its storage after that handoff; it is not called when no `Store` is configured or when Store finalization fails.

### `Store`

`Store` combines `io.Writer`, `io.ReaderAt`, and `Finalize() error`. Writes form one sequential copy beginning at object offset zero. After every byte is written, `Finalize` must make the complete object readable through `ReadAt`.

A Store may optionally implement `CacheHandoff`. Its `FinalizeFromCache(ctx, cache, end)` is called once the Cache covers the complete extent, allowing filesystem adapters to publish a hard link instead of copying bytes. Success must make Store immediately readable and bypasses both `Write` and `Finalize`; the Cache remains owned by the framework and is reclaimed only after Store takes over. Return `ErrHandoffUnsupported`, possibly wrapped, to use the standard copy path. Any other error retains the Cache, so a failed implementation must leave it readable.

## Reading, extents, and cancellation

`PassiveCache.ReadSection` returns an `io.ReadCloser` for exactly the requested section. Negative or overflowing ranges return `ErrInvalidRange`; sections outside a known extent return `ErrOutOfRange`. After the requested bytes are consumed, the reader returns `io.EOF`. Validation failures are returned directly, while source and storage failures that occur later are returned by the reader.

Cancelling the context passed to `ReadSection`, or closing the returned reader, cancels only that downstream. It does not close the `PassiveCache` or other readers. Callers should close every section reader.

An `Extent` describes the authoritative half-open object boundary `[0, End)`. It can be supplied as source metadata or discovered when upstream EOF occurs before the requested size has been produced. In the latter case, an overlong downstream receives the available bytes and then `io.ErrUnexpectedEOF`. Once known, an extent must remain consistent; conflicting extents are terminal and wrap `ErrExtentConflict`.

**Exact-range EOF caveat:** EOF exactly when the requested size has been produced does not discover the object extent. Therefore, reading exactly the object's length without extent metadata does not by itself trigger Store handoff, even if the provider's reader also returns EOF.

## Complete-cache Store handoff

Store population starts only after the extent is known and the `Cache` covers all of `[0, End)`. By default, the cache copies those bytes sequentially into `Store` and calls `Finalize`. A successful optional `CacheHandoff` replaces that copy with an adapter-specific operation such as a hard link. Both paths then atomically switch subsequent reads to the Store before calling `Cache.Reclaim`. After the switch, Store is the sole read source. For a hard-link handoff, Reclaim removes the original Cache directory entry without copying or duplicating the object data.

Store write or finalization failures before the switch retain the Cache as the read source and do not reclaim it. After the switch there is no fallback to Cache: Store read failures are terminal, and a `Reclaim` failure does not restore Cache reads. `Finalize` does not transfer ownership of external Store resources.

## Errors, activity, and lifecycle

`PassiveCache.Close` stops cache activity, closes active upstream readers, unblocks downstreams with `ErrClosed`, and waits for goroutines owned by the cache. It is idempotent and returns joined terminal, Store, Reclaim, and upstream-cleanup errors. It does **not** close the configured `Cache` or `Store`; the caller retains ownership of those adapters and their external resources.

`StalledTime` returns zero while any downstream, upstream, or Store finalization is active. Otherwise it returns the current continuous period without that activity. It is not an individual reader's blocked time.

## Test

```sh
go test ./...
go test -race ./...
```

Run the benchmark with:

```sh
go test -bench=. -benchmem ./...
```
