package tiered

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/spf13/afero"
)

type sourceFunc func(context.Context, int64, int64, chan<- Extent) (io.ReadCloser, error)

func (f sourceFunc) ReadSection(ctx context.Context, offset, size int64, extents chan<- Extent) (io.ReadCloser, error) {
	return f(ctx, offset, size, extents)
}

type staticSource struct {
	data         []byte
	reportExtent bool
	openErr      error

	mu    sync.Mutex
	calls []interval
}

func (s *staticSource) ReadSection(ctx context.Context, offset, size int64, extents chan<- Extent) (io.ReadCloser, error) {
	s.mu.Lock()
	s.calls = append(s.calls, interval{start: offset, end: offset + size})
	openErr := s.openErr
	reportExtent := s.reportExtent
	s.mu.Unlock()
	if openErr != nil {
		return nil, openErr
	}
	if reportExtent {
		select {
		case extents <- Extent{End: int64(len(s.data))}:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if offset >= int64(len(s.data)) {
		return io.NopCloser(bytes.NewReader(nil)), nil
	}
	end := min(offset+size, int64(len(s.data)))
	return io.NopCloser(bytes.NewReader(s.data[offset:end])), nil
}

func (s *staticSource) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.calls)
}

type aferoCache struct {
	fs   afero.Fs
	path string
	file afero.File

	// afero's in-memory ReadAt temporarily changes the shared file offset, so
	// this adapter serializes operations to provide the ReaderAt concurrency
	// contract expected by the framework.
	mu         sync.Mutex
	readErr    error
	writeErr   error
	reclaimErr error
	reclaimed  bool
	reclaims   int
}

func newAferoCache(t testing.TB) *aferoCache {
	t.Helper()
	fs := afero.NewMemMapFs()
	file, err := fs.Create("cache")
	if err != nil {
		t.Fatal(err)
	}
	cache := &aferoCache{fs: fs, path: "cache", file: file}
	t.Cleanup(func() {
		cache.mu.Lock()
		defer cache.mu.Unlock()
		if cache.file != nil {
			if err := cache.file.Close(); err != nil {
				t.Errorf("close cache file: %v", err)
			}
		}
	})
	return cache
}

func (c *aferoCache) ReadAt(p []byte, offset int64) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.reclaimed {
		return 0, errors.New("read reclaimed cache")
	}
	if c.readErr != nil {
		return 0, c.readErr
	}
	return c.file.ReadAt(p, offset)
}

func (c *aferoCache) WriteAt(p []byte, offset int64) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.reclaimed {
		return 0, errors.New("write reclaimed cache")
	}
	if c.writeErr != nil {
		return 0, c.writeErr
	}
	return c.file.WriteAt(p, offset)
}

func (c *aferoCache) Reclaim() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.reclaims++
	if c.reclaimErr != nil {
		return c.reclaimErr
	}
	c.reclaimed = true
	file := c.file
	if err := file.Truncate(0); err != nil {
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	c.file = nil
	return c.fs.Remove(c.path)
}

func (c *aferoCache) reclaimCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.reclaims
}

type aferoStore struct {
	file afero.File

	mu          sync.Mutex
	finalized   bool
	finalizeErr error
	writeErr    error
	readErr     error
	writes      int
}

func newAferoStore(t testing.TB) *aferoStore {
	t.Helper()
	file, err := afero.NewMemMapFs().Create("store")
	if err != nil {
		t.Fatal(err)
	}
	store := &aferoStore{file: file}
	t.Cleanup(func() {
		if err := file.Close(); err != nil {
			t.Errorf("close store file: %v", err)
		}
	})
	return store
}

func (s *aferoStore) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.writeErr != nil {
		return 0, s.writeErr
	}
	n, err := s.file.Write(p)
	s.writes += n
	return n, err
}

func (s *aferoStore) ReadAt(p []byte, offset int64) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.finalized {
		return 0, errors.New("store is not finalized")
	}
	if s.readErr != nil {
		return 0, s.readErr
	}
	return s.file.ReadAt(p, offset)
}

func (s *aferoStore) Finalize() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.finalizeErr != nil {
		return s.finalizeErr
	}
	s.finalized = true
	return nil
}

func (s *aferoStore) isFinalized() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.finalized
}

func (s *aferoStore) writtenBytes() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.writes
}

type gatedSource struct {
	data []byte
	gate chan struct{}

	mu    sync.Mutex
	calls []interval
}

func newGatedSource(data []byte) *gatedSource {
	return &gatedSource{data: data, gate: make(chan struct{})}
}

func (s *gatedSource) ReadSection(ctx context.Context, offset, size int64, _ chan<- Extent) (io.ReadCloser, error) {
	s.mu.Lock()
	s.calls = append(s.calls, interval{start: offset, end: offset + size})
	s.mu.Unlock()
	end := min(offset+size, int64(len(s.data)))
	reader := &gatedReader{
		ctx:    ctx,
		reader: bytes.NewReader(s.data[offset:end]),
		gate:   s.gate,
		done:   make(chan struct{}),
	}
	return reader, nil
}

func (s *gatedSource) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.calls)
}

type gatedReader struct {
	ctx    context.Context
	reader *bytes.Reader
	gate   <-chan struct{}
	done   chan struct{}
	once   sync.Once
}

func (r *gatedReader) Read(p []byte) (int, error) {
	select {
	case <-r.gate:
		return r.reader.Read(p)
	case <-r.done:
		return 0, ErrClosed
	case <-r.ctx.Done():
		return 0, r.ctx.Err()
	}
}

func (r *gatedReader) Close() error {
	r.once.Do(func() { close(r.done) })
	return nil
}

func newTestCache(t *testing.T, config Config) (*PassiveCache, *aferoCache) {
	t.Helper()
	cache := newAferoCache(t)
	config.Cache = cache
	c, err := New(config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := c.Close(); err != nil {
			t.Errorf("close passive cache: %v", err)
		}
	})
	return c, cache
}

func readAll(t *testing.T, reader io.ReadCloser) ([]byte, error) {
	t.Helper()
	defer reader.Close()
	return io.ReadAll(reader)
}

func waitFor(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatal("condition was not satisfied before timeout")
		}
		time.Sleep(time.Millisecond)
	}
}
