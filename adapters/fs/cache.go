package fs

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/geektr-cloud/go-tiered-cache"
)

// Cache is a per-object random-access file backed by a single operating-system
// file. It implements tiered.Cache. Cache is safe for concurrent use.
type Cache struct {
	path     string
	sync     bool
	hardLink bool

	mu        sync.RWMutex
	file      *os.File
	closed    bool
	reclaimed bool
}

var _ tiered.Cache = (*Cache)(nil)

// NewCache opens path as a cache file. The parent directory must already exist.
// The file is created with mode 0600 or truncated if it already exists. Symbolic
// links are rejected so hard-link handoff cannot publish a link instead of the
// cache data. NewCache also probes hard-link support in the parent directory; a
// failed probe makes HardLinkSupported report false without failing construction.
func NewCache(path string, opts ...Option) (*Cache, error) {
	if path == "" {
		return nil, errors.New("fs: empty cache path")
	}
	options := resolveOptions(opts)
	info, err := os.Lstat(path)
	if err == nil && info.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("fs: cache path %q is a symbolic link", path)
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("fs: inspect cache %q: %w", path, err)
	}
	hardLink := probeHardLink(filepath.Dir(path))
	file, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("fs: open cache %q: %w", path, err)
	}
	if err := file.Chmod(0o600); err != nil {
		chmodErr := fmt.Errorf("fs: set cache permissions %q: %w", path, err)
		if closeErr := file.Close(); closeErr != nil {
			return nil, errors.Join(chmodErr, fmt.Errorf("fs: close cache %q: %w", path, closeErr))
		}
		return nil, chmodErr
	}
	return &Cache{
		path:     path,
		sync:     options.sync,
		hardLink: hardLink,
		file:     file,
	}, nil
}

// Path returns the cache file path.
func (c *Cache) Path() string {
	return c.path
}

// HardLinkSupported reports whether a hard-link probe succeeded in the cache
// directory. A false result means a direct handoff must fall back to copying.
func (c *Cache) HardLinkSupported() bool {
	return c.hardLink
}

// ReadAt implements io.ReaderAt. It returns an error with tiered.ErrInvalidRange
// for a negative offset and an error wrapping tiered.ErrClosed after Close or
// Reclaim.
func (c *Cache) ReadAt(p []byte, offset int64) (int, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.closed || c.file == nil {
		return 0, fmt.Errorf("fs: cache read at %d: %w", offset, tiered.ErrClosed)
	}
	if offset < 0 {
		return 0, fmt.Errorf("fs: cache read at %d: %w", offset, tiered.ErrInvalidRange)
	}
	return c.file.ReadAt(p, offset)
}

// WriteAt implements io.WriterAt. It returns an error with
// tiered.ErrInvalidRange for a negative offset and an error wrapping
// tiered.ErrClosed after Close or Reclaim.
func (c *Cache) WriteAt(p []byte, offset int64) (int, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.closed || c.file == nil {
		return 0, fmt.Errorf("fs: cache write at %d: %w", offset, tiered.ErrClosed)
	}
	if offset < 0 {
		return 0, fmt.Errorf("fs: cache write at %d: %w", offset, tiered.ErrInvalidRange)
	}
	n, err := c.file.WriteAt(p, offset)
	if err != nil {
		return n, err
	}
	if c.sync {
		if err := c.file.Sync(); err != nil {
			return n, fmt.Errorf("fs: sync cache %q: %w", c.path, err)
		}
	}
	return n, nil
}

// Close closes the underlying file without deleting it. Close is idempotent.
func (c *Cache) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closeLocked()
}

func (c *Cache) closeLocked() error {
	if c.closed {
		return nil
	}
	c.closed = true
	if c.file == nil {
		return nil
	}
	err := c.file.Close()
	c.file = nil
	if err != nil {
		return fmt.Errorf("fs: close cache %q: %w", c.path, err)
	}
	return nil
}

// Reclaim closes the underlying file and removes the cache path. Reclaim is
// idempotent; a missing cache file is not an error. Close and remove errors are
// joined.
func (c *Cache) Reclaim() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.reclaimed {
		return nil
	}
	var errs []error
	c.closed = true
	if c.file != nil {
		if err := c.file.Close(); err != nil {
			errs = append(errs, fmt.Errorf("fs: close cache %q: %w", c.path, err))
		}
		c.file = nil
	}
	if err := os.Remove(c.path); err != nil && !errors.Is(err, os.ErrNotExist) {
		errs = append(errs, fmt.Errorf("fs: remove cache %q: %w", c.path, err))
	} else {
		c.reclaimed = true
	}
	return errors.Join(errs...)
}
