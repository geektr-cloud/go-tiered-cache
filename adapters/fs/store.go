package fs

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/geektr-cloud/go-tiered-cache"
)

// Store is a per-object file that is written sequentially to a temporary file
// and published with an atomic rename. It implements tiered.Store and
// tiered.CacheHandoff. Store is safe for concurrent use.
type Store struct {
	path     string
	sync     bool
	hardLink bool

	mu        sync.RWMutex
	writeFile *os.File
	readFile  *os.File
	tempPath  string
	written   int64
	finalized bool
	closed    bool
	published bool
}

var (
	_ tiered.Store        = (*Store)(nil)
	_ tiered.CacheHandoff = (*Store)(nil)
)

// NewStore creates a Store for path. The parent directory must already exist.
// A temporary file is created in that directory and mode 0600. NewStore also
// probes hard-link support in the parent directory; a failed probe makes
// HardLinkSupported report false without failing construction.
func NewStore(path string, opts ...Option) (*Store, error) {
	if path == "" {
		return nil, errors.New("fs: empty store path")
	}
	options := resolveOptions(opts)
	store := &Store{
		path:     path,
		sync:     options.sync,
		hardLink: probeHardLink(filepath.Dir(path)),
	}
	if err := store.createTempLocked(); err != nil {
		return nil, err
	}
	return store, nil
}

// Path returns the final object path.
func (s *Store) Path() string {
	return s.path
}

// HardLinkSupported reports whether a hard-link probe succeeded in the store
// directory. A false result means a direct handoff must fall back to copying.
func (s *Store) HardLinkSupported() bool {
	return s.hardLink
}

// Write appends bytes to the temporary file. Write fails after Finalize or
// Close, and after a successful direct handoff.
func (s *Store) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.writeFile == nil {
		return 0, fmt.Errorf("fs: store write: %w", tiered.ErrClosed)
	}
	if s.finalized || s.published {
		return 0, fmt.Errorf("fs: store write after finalize: %w", tiered.ErrClosed)
	}
	n, err := s.writeFile.Write(p)
	s.written += int64(n)
	if err != nil {
		return n, fmt.Errorf("fs: write store %q: %w", s.path, err)
	}
	return n, nil
}

// ReadAt implements io.ReaderAt. It fails until Finalize or a direct handoff has
// published the object, for a negative offset, and after Close.
func (s *Store) ReadAt(p []byte, offset int64) (int, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return 0, fmt.Errorf("fs: store read at %d: %w", offset, tiered.ErrClosed)
	}
	if !s.finalized || s.readFile == nil {
		return 0, fmt.Errorf("fs: store read at %d: store is not finalized", offset)
	}
	if offset < 0 {
		return 0, fmt.Errorf("fs: store read at %d: %w", offset, tiered.ErrInvalidRange)
	}
	return s.readFile.ReadAt(p, offset)
}

// Finalize syncs the temporary file when configured, closes the write side,
// atomically renames the temporary file to the final path, and reopens the final
// object for reads. Finalize is idempotent.
func (s *Store) Finalize() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.finalized {
		return nil
	}
	if s.closed {
		return fmt.Errorf("fs: finalize store: %w", tiered.ErrClosed)
	}
	if s.published {
		return s.openPublishedLocked()
	}
	if s.writeFile == nil {
		return fmt.Errorf("fs: finalize store: %w", tiered.ErrClosed)
	}

	if s.sync {
		if err := s.writeFile.Sync(); err != nil {
			return fmt.Errorf("fs: sync store %q: %w", s.path, err)
		}
	}
	if err := s.writeFile.Close(); err != nil {
		s.writeFile = nil
		return fmt.Errorf("fs: close store temp for %q: %w", s.path, err)
	}
	s.writeFile = nil

	tempPath := s.tempPath
	if err := os.Rename(tempPath, s.path); err != nil {
		// Keep the Store usable so a later Finalize, or the core copy fallback,
		// can still write to the temporary file.
		if file, reopenErr := os.OpenFile(tempPath, os.O_WRONLY|os.O_APPEND, 0o600); reopenErr == nil {
			s.writeFile = file
		}
		return fmt.Errorf("fs: publish store %q: %w", s.path, err)
	}
	s.tempPath = ""
	s.published = true
	return s.openPublishedLocked()
}

func (s *Store) openPublishedLocked() error {
	file, err := os.Open(s.path)
	if err != nil {
		return fmt.Errorf("fs: reopen published store %q: %w", s.path, err)
	}
	s.readFile = file
	s.finalized = true
	return nil
}

// FinalizeFromCache implements tiered.CacheHandoff. When the Cache is a *Cache
// and both sides support hard links, it publishes the cache file directly at the
// Store path without copying. It never reclaims the Cache. Any hard-link failure
// is joined with tiered.ErrHandoffUnsupported so the core can fall back to
// copying.
func (s *Store) FinalizeFromCache(ctx context.Context, cache tiered.Cache, end int64) error {
	if end < 0 {
		return fmt.Errorf("fs: handoff end %d: %w", end, tiered.ErrInvalidRange)
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("fs: handoff canceled: %w", err)
		}
	}

	cacheFile, ok := cache.(*Cache)
	if !ok || cacheFile == nil {
		return fmt.Errorf("fs: handoff from %T: %w", cache, tiered.ErrHandoffUnsupported)
	}
	same, err := samePath(s.path, cacheFile.path)
	if err != nil {
		return err
	}
	if same {
		return fmt.Errorf("fs: cache and store must use different paths: %q", s.path)
	}
	if !s.hardLink || !cacheFile.HardLinkSupported() {
		return fmt.Errorf("fs: hard link unsupported: %w", tiered.ErrHandoffUnsupported)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return fmt.Errorf("fs: handoff store: %w", tiered.ErrClosed)
	}
	if s.finalized {
		return nil
	}
	if s.published {
		return s.openPublishedLocked()
	}

	// Open the cache file before removing the temporary file or publishing the
	// link. The descriptor keeps the inode readable after Cache.Reclaim removes
	// the cache name.
	cacheFile.mu.RLock()
	if cacheFile.closed || cacheFile.reclaimed || cacheFile.file == nil {
		cacheFile.mu.RUnlock()
		return fmt.Errorf("fs: handoff cache: %w", tiered.ErrClosed)
	}
	if s.sync || cacheFile.sync {
		if err := cacheFile.file.Sync(); err != nil {
			cacheFile.mu.RUnlock()
			return unsupportedHandoff(fmt.Errorf("fs: sync cache %q: %w", cacheFile.path, err))
		}
	}
	info, err := cacheFile.file.Stat()
	if err != nil {
		cacheFile.mu.RUnlock()
		return unsupportedHandoff(fmt.Errorf("fs: stat cache %q: %w", cacheFile.path, err))
	}
	if info.Size() != end {
		cacheFile.mu.RUnlock()
		return fmt.Errorf("fs: handoff cache size %d does not match end %d", info.Size(), end)
	}
	cachePath := cacheFile.path
	pathInfo, err := os.Lstat(cachePath)
	if err != nil {
		cacheFile.mu.RUnlock()
		return unsupportedHandoff(fmt.Errorf("fs: inspect cache path %q for handoff: %w", cachePath, err))
	}
	if pathInfo.Mode()&os.ModeSymlink != 0 || !os.SameFile(info, pathInfo) {
		cacheFile.mu.RUnlock()
		return unsupportedHandoff(fmt.Errorf("fs: cache path %q changed or is a symbolic link", cachePath))
	}
	readFile, err := os.Open(cachePath)
	cacheFile.mu.RUnlock()
	if err != nil {
		return unsupportedHandoff(fmt.Errorf("fs: open cache %q for handoff: %w", cachePath, err))
	}
	readInfo, err := readFile.Stat()
	if err != nil {
		handoffErr := unsupportedHandoff(fmt.Errorf("fs: stat handoff cache %q: %w", cachePath, err))
		if closeErr := readFile.Close(); closeErr != nil {
			return errors.Join(handoffErr, fmt.Errorf("fs: close handoff read file %q: %w", cachePath, closeErr))
		}
		return handoffErr
	}
	if !os.SameFile(info, readInfo) {
		if closeErr := readFile.Close(); closeErr != nil {
			return errors.Join(tiered.ErrHandoffUnsupported, fmt.Errorf("fs: cache path %q changed before handoff", cachePath), fmt.Errorf("fs: close handoff read file %q: %w", cachePath, closeErr))
		}
		return unsupportedHandoff(fmt.Errorf("fs: cache path %q changed before handoff", cachePath))
	}
	if readInfo.Size() != end {
		if closeErr := readFile.Close(); closeErr != nil {
			return errors.Join(fmt.Errorf("fs: handoff cache size %d does not match end %d", readInfo.Size(), end), fmt.Errorf("fs: close handoff read file %q: %w", cachePath, closeErr))
		}
		return fmt.Errorf("fs: handoff cache size %d does not match end %d", readInfo.Size(), end)
	}

	// Discard the temporary file first so a successful link leaves no stray
	// temporary name and a failed link can be retried through the copy path.
	if err := s.discardTempLocked(); err != nil {
		if closeErr := readFile.Close(); closeErr != nil {
			return errors.Join(err, fmt.Errorf("fs: close handoff read file %q: %w", cachePath, closeErr))
		}
		return err
	}
	if err := os.Link(cachePath, s.path); err != nil {
		linkErr := unsupportedHandoff(fmt.Errorf("fs: link cache %q to store %q: %w", cachePath, s.path, err))
		if closeErr := readFile.Close(); closeErr != nil {
			linkErr = errors.Join(linkErr, fmt.Errorf("fs: close handoff read file %q: %w", cachePath, closeErr))
		}
		if resetErr := s.createTempLocked(); resetErr != nil {
			return errors.Join(linkErr, resetErr)
		}
		return linkErr
	}

	// The link is published. Commit even if the context is canceled from here on.
	s.readFile = readFile
	s.published = true
	s.finalized = true
	s.written = end
	return nil
}

func unsupportedHandoff(err error) error {
	return errors.Join(tiered.ErrHandoffUnsupported, err)
}

func samePath(a, b string) (bool, error) {
	canonicalA, err := canonicalPath(a)
	if err != nil {
		return false, err
	}
	canonicalB, err := canonicalPath(b)
	if err != nil {
		return false, err
	}
	return canonicalA == canonicalB, nil
}

func canonicalPath(path string) (string, error) {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return "", fmt.Errorf("fs: resolve path %q: %w", path, err)
	}
	directory, err := filepath.EvalSymlinks(filepath.Dir(absolute))
	if err != nil {
		return "", fmt.Errorf("fs: resolve parent directory for %q: %w", path, err)
	}
	return filepath.Join(directory, filepath.Base(absolute)), nil
}

func (s *Store) createTempLocked() error {
	file, err := os.CreateTemp(filepath.Dir(s.path), ".store-*.tmp")
	if err != nil {
		return fmt.Errorf("fs: create store temp for %q: %w", s.path, err)
	}
	s.writeFile = file
	s.tempPath = file.Name()
	s.written = 0
	return nil
}

func (s *Store) discardTempLocked() error {
	var errs []error
	if s.writeFile != nil {
		if err := s.writeFile.Close(); err != nil {
			errs = append(errs, fmt.Errorf("fs: close store temp for %q: %w", s.path, err))
		}
		s.writeFile = nil
	}
	if s.tempPath != "" {
		if err := os.Remove(s.tempPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, fmt.Errorf("fs: remove store temp %q: %w", s.tempPath, err))
		} else {
			s.tempPath = ""
		}
	}
	return errors.Join(errs...)
}

// Close closes open descriptors. If the object was never published, Close also
// removes the temporary file; a published object is left in place. Close is
// idempotent.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true

	var errs []error
	if s.readFile != nil {
		if err := s.readFile.Close(); err != nil {
			errs = append(errs, fmt.Errorf("fs: close store read file %q: %w", s.path, err))
		}
		s.readFile = nil
	}
	if s.writeFile != nil {
		if err := s.writeFile.Close(); err != nil {
			errs = append(errs, fmt.Errorf("fs: close store temp for %q: %w", s.path, err))
		}
		s.writeFile = nil
	}
	if !s.published && s.tempPath != "" {
		if err := os.Remove(s.tempPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, fmt.Errorf("fs: remove store temp %q: %w", s.tempPath, err))
		}
		s.tempPath = ""
	}
	return errors.Join(errs...)
}
