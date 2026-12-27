# go-tiered-cache

`go-tiered-cache` (package `tiered`) provides passive, shared caching for readers of one immutable object. `PassiveCache` coalesces overlapping byte-range requests. `SequentialCache` supports sources without range or seek capability by sharing one stream among readers that all start at zero. Both use random-access storage and can hand a complete object off to sequential storage.

## Scope

Create one `PassiveCache` or `SequentialCache` for each immutable object or object version. A changed source object requires a different cache instance. The package does not provide multi-object key lookup or mutation handling.

`PassiveCache` opens upstream ranges in response to downstream readers. Readers consume their sections in order, while the cache shares fetched bytes and avoids duplicate upstream ranges where possible. `SequentialCache` instead maintains a complete cached prefix, reads the source sequentially, and serves every reader from offset zero through EOF.

## Install

```sh
go get github.com/geektr-cloud/go-tiered-cache
```

The module targets Go 1.25. Core and production adapters use only the standard library; `x/net/http2` is used only by the external integration test.

## Usage

The core package defines the adapter interfaces. The `adapters/http` and `adapters/fs` subpackages provide HTTP sources and filesystem storage; `adapters/digest` provides lazy SHA-1 and SHA-256 prefix consumers. Applications can also supply their own implementations.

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

## Prefix digests

Both cache configs accept a fixed `PrefixSinks []io.Writer` for synchronous prefix computations. For example, one download can produce SHA-1 and SHA-256 without rereading the published object:

```go
sha1Sink := digest.NewSHA1()
sha256Sink := digest.NewSHA256()

c, err := tiered.New(tiered.Config{
    Source: source,
    Cache:  cache,
    PrefixSinks: []io.Writer{sha1Sink, sha256Sink},
})
if err != nil {
    return err
}
reader, err := c.Read(ctx)
if err == nil {
    _, err = io.Copy(io.Discard, reader)
}
if err != nil {
    return err // partial input does not establish a complete digest
}
sha1Sum := sha1Sink.Sum(nil)
sha256Sum := sha256Sink.Sum(nil)
```

Sinks receive each accepted prefix byte in order and at most once. Contiguous source fragments are distributed directly; PassiveCache reads only out-of-order backlog from the Cache through a bounded buffer. All sink calls are synchronous, so a slow sink applies backpressure and a sink error terminates the cache. A successful whole-object EOF means every sink has finished. Empty objects perform no writes and produce the algorithm's standard empty digest. The caller retains sink ownership.

SHA-1 is available for compatibility checksums, not collision-resistant security decisions.

## Example: Debian CD proxy

[`example/webcache`](example/webcache) is a minimal HTTP proxy for versioned Debian CD images. It combines the HTTP source, filesystem Cache/Store, and SequentialCache:

```sh
go run ./example/webcache -listen :8080 -root /tmp/webcache-data
curl -o debian.iso \
  http://localhost:8080/debian-cd/current/amd64/iso-cd/debian-13.2.0-amd64-netinst.iso
```

The example is GET-only and intentionally omits eviction, restart recovery, cache validation, and multi-node coordination.

## HTTP sources

`adapters/http` constructs an `Upstream` that implements both `UpstreamProvider` and `SequentialProvider`:

```go
source, err := httpadapter.NewUpstreamFromURL(
	objectURL,
	httpadapter.WithClient(client),
)
```

`WithTransport` injects a `http.RoundTripper`; when combined with `WithClient`, it copies the client before replacing its transport. `WithHeader` supplies cloned default request headers. Conditional and hop-by-hop headers are stripped from subsequent object requests. Requests use caller contexts for cancellation and always send `Accept-Encoding: identity`, so transparent compression cannot invalidate byte offsets.

`RangeSupport` reports unknown, supported, or unsupported. A URL upstream starts unknown and learns from `Accept-Ranges: bytes` or a valid 206 response. `Open` always uses a plain GET for sequential operation. `ReadSection` uses Range requests and rejects ignored, malformed, or mismatched responses. Servers may return only part of a requested range: the adapter transparently requests subsequent fragments until the section is complete or EOF is established. A fragment that ends before its declared Content-Range fails with `io.ErrUnexpectedEOF` instead of being mistaken for object EOF.

`NewUpstreamFromResponse` reuses an already-received 200 response, or a compatible 206 response, before making new requests. It takes ownership of the response body. A compatible body can be consumed without a request URL; later requests require `resp.Request.URL`. Call `Upstream.Close` to release a pending body that was never handed to a cache reader. A reader that actually consumes that pending body implements `PendingResponseReader`; readers from new requests and empty readers do not.

`WithExpectedRepresentation(size, strongETag)` pins all subsequent bytes to the representation supplied to `NewUpstreamFromResponse`:

```go
source, err := httpadapter.NewUpstreamFromResponse(
	resp,
	httpadapter.WithExpectedRepresentation(size, etag),
)
```

The size must be non-negative. An empty ETag disables ETag proof; a non-empty value must be a quoted strong ETag and every response must repeat it exactly. The initial 200 must declare exactly `size` bytes, while an initial or subsequent 206 must declare that size as its Content-Range total. Full GET and Range responses must use identity encoding, must not be `multipart/byteranges`, and must preserve the initial response's Vary field-name set regardless of case or order. A Range answered with 200 remains an error rather than a full-body fallback.

The option is valid only with `NewUpstreamFromResponse`; `NewUpstreamFromURL` rejects it because no initial Vary baseline exists. Validation failures close the response body before returning a reader and wrap `ErrRepresentationChanged`, so callers can use `errors.Is`. Existing fragment-offset and Content-Length checks, plus short-body and overlong-body reader behavior, remain unchanged. The adapter does not retry or select another edge after a mismatch. Without this option, metadata validation behavior is unchanged.

## Filesystem storage

`adapters/fs` provides per-object storage:

```go
cache, err := fsadapter.NewCache(cachePath)
if err != nil {
	return err
}
store, err := fsadapter.NewStore(storePath)
if err != nil {
	return errors.Join(err, cache.Close())
}
```

The parent directories must already exist, and Cache and Store must use different paths. `Cache` implements concurrent `ReadAt`, `WriteAt`, and retryable `Reclaim`. `Store` writes a temporary file in the destination directory and atomically renames it during `Finalize`. Both constructors probe hard-link support. When both paths support it and are on the same filesystem, `Store.FinalizeFromCache` publishes the Cache as a hard link without copying; otherwise the core falls back to its normal copy path. If the cache path has been removed but its open file remains readable, direct handoff also falls back to copying through that descriptor.

`WithSync(true)` syncs file contents at the adapter boundaries, but does not sync the containing directory. The tiered cache never closes these adapters: after closing the tiered cache, call `Cache.Close` and `Store.Close`. Closing a Store does not remove a published object.

## Configuration and core interfaces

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

## Testing

Run the ordinary and race-enabled suites:

```sh
go test ./...
go test -race ./...
```

Run benchmarks with:

```sh
go test -bench=. -benchmem ./...
```

### External h2c and filesystem integration

This opt-in test uses a real Caddy file server and filesystem. Create a random object, start Caddy with h2c enabled, then set both environment variables:

```sh
dd if=/dev/urandom of=/mnt/go-tiered-cache/object.bin bs=8M count=128
caddy run --config /tmp/Caddyfile-tiered --adapter caddyfile

TIERED_TEST_FS_ROOT=/mnt/go-tiered-cache \
TIERED_TEST_H2C_URL=http://127.0.0.1:18080/object.bin \
go test -run '^TestH2CFilesystemIntegration$' -v ./adapters/http
```

The Caddyfile must explicitly enable h2c; the exact listener address is configurable:

```caddyfile
{
	admin off
	auto_https off
	servers 127.0.0.1:18080 {
		protocols h1 h2c
	}
}

http://127.0.0.1:18080 {
	root * /mnt/go-tiered-cache
	file_server
}
```

The test forces HTTP/2 prior knowledge through `golang.org/x/net/http2`, checks every response protocol, runs 16 concurrent whole-object readers with SHA-256 verification, waits for Store handoff, and verifies a direct hard link by inode identity and readability after Cache reclamation. The object must be directly under the Caddy root. The test never removes that input object.
