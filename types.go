package tiered

import (
	"context"
	"errors"
	"io"
)

const defaultBufferSize = 64 * 1024

var (
	// ErrClosed is returned when an operation requires an open PassiveCache or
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

// Config configures a PassiveCache. Source and Cache are required. BufferSize
// defaults to 64 KiB. A zero PredictableWindow disables waiting for future
// upstream positions. Zero MaxUpstreams and MaxDownstreams mean unlimited.
type Config struct {
	BufferSize        int
	PredictableWindow int64
	Source            UpstreamProvider
	Cache             Cache
	Store             Store
	MaxUpstreams      int
	MaxDownstreams    int
}
