package tiered

import (
	"context"
	"errors"
	"io"
)

const defaultBufferSize = 64 * 1024

var (
	// ErrClosed is returned when an operation requires an open cache or
	// downstream reader.
	ErrClosed = errors.New("tiered: cache closed")
	// ErrInvalidRange indicates a negative or overflowing byte range.
	ErrInvalidRange = errors.New("tiered: invalid range")
	// ErrOutOfRange indicates a section outside the known object extent.
	ErrOutOfRange = errors.New("tiered: section outside object extent")
	// ErrExtentConflict indicates incompatible authoritative object extents.
	ErrExtentConflict = errors.New("tiered: conflicting object extent")
	// ErrTooManyUpstreams indicates that a reader cannot be scheduled within the
	// configured upstream limit.
	ErrTooManyUpstreams = errors.New("tiered: upstream limit reached")
	// ErrTooManyDownstreams indicates that the configured downstream limit has
	// been reached.
	ErrTooManyDownstreams = errors.New("tiered: downstream limit reached")
	// ErrHandoffUnsupported requests the standard copy-based Store handoff.
	ErrHandoffUnsupported = errors.New("tiered: cache handoff unsupported")
)

// Extent is the authoritative half-open boundary [0, End) of an object. An
// Extent may be reported from source metadata or discovered at actual EOF.
type Extent struct {
	End int64
}

// UpstreamProvider opens a reader for exactly size bytes starting at offset.
// Implementations may report authoritative object extents on extents. Sends on
// extents must select on ctx.Done because the cache stops receiving while it is
// closing. A reader must be closable to unblock a pending Read.
type UpstreamProvider interface {
	ReadSection(ctx context.Context, offset, size int64, extents chan<- Extent) (io.ReadCloser, error)
}

// SequentialProvider opens an Object stream starting at offset zero. Open may
// be called again after an upstream failure or after all readers cancel before
// EOF. Implementations may report authoritative object extents on extents.
// Sends on extents must select on ctx.Done because the cache stops receiving
// while it is closing. A reader must be closable to unblock a pending Read.
type SequentialProvider interface {
	Open(ctx context.Context, extents chan<- Extent) (io.ReadCloser, error)
}

// Cache is random-access storage for cached object bytes. Reclaim releases its
// storage after a successful Store handoff. Reclaim is never called when no
// Store is configured or when Store finalization fails.
type Cache interface {
	io.ReaderAt
	io.WriterAt
	Reclaim() error
}

// Store is an optional complete, sequential copy of an object. Write starts at
// object offset zero. After all bytes are written, Finalize must make the full
// object readable through ReadAt. Finalize does not transfer resource ownership
// to the cache; the caller remains responsible for closing external resources.
type Store interface {
	io.Writer
	io.ReaderAt
	Finalize() error
}

// CacheHandoff is an optional Store capability that finalizes directly from a
// fully populated Cache. Filesystem adapters can use it for zero-copy handoffs,
// such as publishing a hard link to the Cache file.
//
// FinalizeFromCache is called only after the Cache covers the complete extent
// [0, end). Success is equivalent to writing the complete Store and calling
// Finalize: ReadAt must immediately serve the object. The implementation must
// not reclaim the Cache; the cache switches reads to Store before calling
// Cache.Reclaim. Returning ErrHandoffUnsupported, possibly wrapped, falls back
// to the standard copy and Finalize path. Any other error fails the Store
// handoff, so the implementation must leave the Cache readable.
//
// The context is canceled when the owning cache closes.
type CacheHandoff interface {
	FinalizeFromCache(ctx context.Context, cache Cache, end int64) error
}

// Config configures a PassiveCache. Source and Cache are required. BufferSize
// defaults to 64 KiB. A zero PredictableWindow disables waiting for future
// upstream positions. Zero MaxUpstreams and MaxDownstreams mean unlimited.
// PrefixSinks is a fixed set of synchronous consumers. Each receives every
// accepted prefix byte exactly once and in order; contiguous Source fragments
// are used directly, while Cache reads fill only preceding gaps. A Sink error
// or short write terminates the cache. Sinks remain caller-owned, and complete
// object EOF guarantees that every Sink has finished the complete prefix.
type Config struct {
	BufferSize        int
	PredictableWindow int64
	Source            UpstreamProvider
	Cache             Cache
	Store             Store
	PrefixSinks       []io.Writer
	MaxUpstreams      int
	MaxDownstreams    int
}

// SequentialConfig configures a SequentialCache. Source and Cache are required.
// BufferSize defaults to 64 KiB. A zero MaxDownstreams means unlimited.
// PrefixSinks has the same fixed, synchronous prefix-consumer contract as
// Config.PrefixSinks. Complete object EOF is the result-readiness point.
type SequentialConfig struct {
	BufferSize     int
	Source         SequentialProvider
	Cache          Cache
	Store          Store
	PrefixSinks    []io.Writer
	MaxDownstreams int
}
