package tiered

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/spf13/afero"
)

type handoffStore struct {
	*aferoStore
	handoff func(context.Context, Cache, int64) error
	calls   atomic.Int64
}

func (s *handoffStore) FinalizeFromCache(ctx context.Context, cache Cache, end int64) error {
	s.calls.Add(1)
	return s.handoff(ctx, cache, end)
}

func (s *handoffStore) finalizeFromCache(cache Cache, end int64) error {
	if _, err := io.Copy(s.aferoStore, io.NewSectionReader(cache, 0, end)); err != nil {
		return err
	}
	s.mu.Lock()
	s.finalized = true
	s.mu.Unlock()
	return nil
}

func TestCacheHandoffHardLink(t *testing.T) {
	data := bytes.Repeat([]byte("hard-linked-store-"), 128)
	source := &staticSource{data: data, reportExtent: true}
	cache, store := newHardlinkAdapters(t)
	c, err := New(Config{Source: source, Cache: cache, Store: store})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := c.Close(); err != nil {
			t.Errorf("close passive cache: %v", err)
		}
	})

	reader, err := c.ReadSection(t.Context(), 0, int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	if got, err := readAll(t, reader); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("initial read: err=%v bytes=%d", err, len(got))
	}
	waitFor(t, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.useStore && !c.storeActive
	})

	calls, writes, finalizes, sameFile := store.state()
	if calls != 1 || writes != 0 || finalizes != 0 || !sameFile {
		t.Fatalf("hard link handoff: calls=%d writes=%d finalizes=%d same file=%v", calls, writes, finalizes, sameFile)
	}
	if cache.reclaimCount() != 1 {
		t.Fatalf("reclaims = %d, want 1", cache.reclaimCount())
	}
	if _, err := cache.fs.Stat(cache.path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("cache path still exists or stat failed: %v", err)
	}

	reader, err = c.ReadSection(t.Context(), 127, 513)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := readAll(t, reader); err != nil || !bytes.Equal(got, data[127:640]) {
		t.Fatalf("linked store read: err=%v bytes=%d", err, len(got))
	}
}

func TestCacheHandoffUnsupportedFallsBack(t *testing.T) {
	data := []byte("copy when direct handoff is unsupported")
	store := &handoffStore{aferoStore: newAferoStore(t)}
	store.handoff = func(context.Context, Cache, int64) error {
		return fmt.Errorf("different filesystems: %w", ErrHandoffUnsupported)
	}
	c, cache := newTestCache(t, Config{
		Source: &staticSource{data: data, reportExtent: true},
		Store:  store,
	})

	reader, err := c.ReadSection(t.Context(), 0, int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	if got, err := readAll(t, reader); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("initial read = %q, %v", got, err)
	}
	waitFor(t, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.useStore && !c.storeActive
	})
	if store.calls.Load() != 1 || !store.isFinalized() || store.writtenBytes() != len(data) || cache.reclaimCount() != 1 {
		t.Fatalf("fallback: calls=%d finalized=%v writes=%d reclaims=%d", store.calls.Load(), store.isFinalized(), store.writtenBytes(), cache.reclaimCount())
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCacheHandoffFailureKeepsCache(t *testing.T) {
	data := []byte("retained after direct handoff failure")
	handoffErr := errors.New("hard link failed")
	store := &handoffStore{aferoStore: newAferoStore(t)}
	store.handoff = func(context.Context, Cache, int64) error { return handoffErr }
	cache := newAferoCache(t)
	c, err := New(Config{
		Source: &staticSource{data: data, reportExtent: true},
		Cache:  cache,
		Store:  store,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := c.Close(); !errors.Is(err, handoffErr) {
			t.Errorf("close error = %v, want handoff error", err)
		}
	})

	reader, err := c.ReadSection(t.Context(), 0, int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	if got, err := readAll(t, reader); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("initial read = %q, %v", got, err)
	}
	waitFor(t, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.storeFailed && !c.storeActive
	})
	if store.calls.Load() != 1 || store.isFinalized() || store.writtenBytes() != 0 || cache.reclaimCount() != 0 {
		t.Fatalf("failed handoff: calls=%d finalized=%v writes=%d reclaims=%d", store.calls.Load(), store.isFinalized(), store.writtenBytes(), cache.reclaimCount())
	}

	reader, err = c.ReadSection(t.Context(), 0, int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	if got, err := readAll(t, reader); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("cache fallback read = %q, %v", got, err)
	}
	if err := c.Close(); !errors.Is(err, handoffErr) {
		t.Fatalf("close error = %v, want handoff error", err)
	}
}

func TestCacheHandoffWaitsForCompleteCache(t *testing.T) {
	data := []byte("complete coverage required")
	store := &handoffStore{aferoStore: newAferoStore(t)}
	var handoffEnd atomic.Int64
	store.handoff = func(_ context.Context, cache Cache, end int64) error {
		handoffEnd.Store(end)
		return store.finalizeFromCache(cache, end)
	}
	c, _ := newTestCache(t, Config{
		Source: &staticSource{data: data, reportExtent: true},
		Store:  store,
	})

	reader, err := c.ReadSection(t.Context(), 0, 4)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := readAll(t, reader); err != nil || !bytes.Equal(got, data[:4]) {
		t.Fatalf("partial read = %q, %v", got, err)
	}
	waitFor(t, func() bool { return c.StalledTime() > 0 })
	if store.calls.Load() != 0 {
		t.Fatal("direct handoff started before complete cache coverage")
	}

	reader, err = c.ReadSection(t.Context(), 4, int64(len(data)-4))
	if err != nil {
		t.Fatal(err)
	}
	if got, err := readAll(t, reader); err != nil || !bytes.Equal(got, data[4:]) {
		t.Fatalf("remaining read = %q, %v", got, err)
	}
	waitFor(t, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.useStore && !c.storeActive
	})
	if store.calls.Load() != 1 || handoffEnd.Load() != int64(len(data)) {
		t.Fatalf("handoff calls=%d end=%d, want 1 call at %d", store.calls.Load(), handoffEnd.Load(), len(data))
	}
}

func TestEmptyObjectCacheHandoff(t *testing.T) {
	store := &handoffStore{aferoStore: newAferoStore(t)}
	store.handoff = func(_ context.Context, cache Cache, end int64) error {
		if end != 0 {
			return fmt.Errorf("handoff end = %d, want 0", end)
		}
		return store.finalizeFromCache(cache, end)
	}
	c, cache := newTestCache(t, Config{Source: &staticSource{}, Store: store})

	reader, err := c.ReadSection(t.Context(), 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := readAll(t, reader); !errors.Is(err, io.ErrUnexpectedEOF) || len(got) != 0 {
		t.Fatalf("empty object read = %x, %v", got, err)
	}
	waitFor(t, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.useStore && !c.storeActive
	})
	if store.calls.Load() != 1 || store.writtenBytes() != 0 || cache.reclaimCount() != 1 {
		t.Fatalf("empty direct handoff: calls=%d writes=%d reclaims=%d", store.calls.Load(), store.writtenBytes(), cache.reclaimCount())
	}
}

func TestCloseCancelsCacheHandoff(t *testing.T) {
	data := []byte("cancel direct handoff")
	started := make(chan struct{})
	store := &handoffStore{aferoStore: newAferoStore(t)}
	store.handoff = func(ctx context.Context, _ Cache, _ int64) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	}
	cache := newAferoCache(t)
	c, err := New(Config{
		Source: &staticSource{data: data, reportExtent: true},
		Cache:  cache,
		Store:  store,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := c.Close(); err != nil {
			t.Errorf("close passive cache: %v", err)
		}
	})

	reader, err := c.ReadSection(t.Context(), 0, int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	if got, err := readAll(t, reader); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("initial read = %q, %v", got, err)
	}
	<-started
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if cache.reclaimCount() != 0 {
		t.Fatal("cache reclaimed after canceled handoff")
	}
}

type hardlinkCache struct {
	fs   afero.Fs
	path string

	mu       sync.Mutex
	file     afero.File
	reclaims int
}

func newHardlinkAdapters(t *testing.T) (*hardlinkCache, *hardlinkStore) {
	t.Helper()
	fs := afero.NewOsFs()
	root := t.TempDir()
	cacheDir := filepath.Join(root, "cache")
	storeDir := filepath.Join(root, "store")
	if err := fs.MkdirAll(cacheDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := fs.MkdirAll(storeDir, 0o755); err != nil {
		t.Fatal(err)
	}

	cachePath := filepath.Join(cacheDir, "object")
	file, err := fs.Create(cachePath)
	if err != nil {
		t.Fatal(err)
	}
	cache := &hardlinkCache{fs: fs, path: cachePath, file: file}
	store := &hardlinkStore{fs: fs, path: filepath.Join(storeDir, "object")}
	t.Cleanup(func() {
		if err := cache.close(); err != nil {
			t.Errorf("close cache: %v", err)
		}
		if err := store.close(); err != nil {
			t.Errorf("close store: %v", err)
		}
	})
	return cache, store
}

func (c *hardlinkCache) ReadAt(p []byte, offset int64) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.file == nil {
		return 0, errors.New("read reclaimed cache")
	}
	return c.file.ReadAt(p, offset)
}

func (c *hardlinkCache) WriteAt(p []byte, offset int64) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.file == nil {
		return 0, errors.New("write reclaimed cache")
	}
	return c.file.WriteAt(p, offset)
}

func (c *hardlinkCache) Reclaim() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.reclaims++
	if err := c.closeLocked(); err != nil {
		return err
	}
	return c.fs.Remove(c.path)
}

func (c *hardlinkCache) reclaimCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.reclaims
}

func (c *hardlinkCache) close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closeLocked()
}

func (c *hardlinkCache) closeLocked() error {
	if c.file == nil {
		return nil
	}
	err := c.file.Close()
	c.file = nil
	return err
}

type hardlinkStore struct {
	fs   afero.Fs
	path string

	mu            sync.Mutex
	file          afero.File
	finalized     bool
	sameFile      bool
	handoffCalls  int
	writes        int
	finalizeCalls int
}

func (s *hardlinkStore) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.finalized {
		return 0, errors.New("write finalized store")
	}
	if s.file == nil {
		file, err := s.fs.Create(s.path)
		if err != nil {
			return 0, err
		}
		s.file = file
	}
	n, err := s.file.Write(p)
	s.writes += n
	return n, err
}

func (s *hardlinkStore) ReadAt(p []byte, offset int64) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.finalized {
		return 0, errors.New("store is not finalized")
	}
	return s.file.ReadAt(p, offset)
}

func (s *hardlinkStore) Finalize() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.finalizeCalls++
	s.finalized = true
	return nil
}

func (s *hardlinkStore) FinalizeFromCache(ctx context.Context, cache Cache, end int64) error {
	s.mu.Lock()
	s.handoffCalls++
	s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	source, ok := cache.(*hardlinkCache)
	if !ok {
		return ErrHandoffUnsupported
	}

	source.mu.Lock()
	if source.file == nil {
		source.mu.Unlock()
		return errors.New("cache is closed")
	}
	if err := source.file.Sync(); err != nil {
		source.mu.Unlock()
		return err
	}
	cacheInfo, err := source.file.Stat()
	source.mu.Unlock()
	if err != nil {
		return err
	}
	if cacheInfo.Size() != end {
		return fmt.Errorf("cache size = %d, want %d", cacheInfo.Size(), end)
	}
	if err := os.Link(source.path, s.path); err != nil {
		return err
	}
	storeInfo, err := os.Stat(s.path)
	if err != nil {
		return err
	}
	file, err := s.fs.Open(s.path)
	if err != nil {
		return err
	}

	s.mu.Lock()
	s.file = file
	s.sameFile = os.SameFile(cacheInfo, storeInfo)
	s.finalized = true
	s.mu.Unlock()
	return nil
}

func (s *hardlinkStore) state() (calls, writes, finalizes int, sameFile bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.handoffCalls, s.writes, s.finalizeCalls, s.sameFile
}

func (s *hardlinkStore) close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file == nil {
		return nil
	}
	err := s.file.Close()
	s.file = nil
	return err
}

var _ CacheHandoff = (*handoffStore)(nil)
var _ CacheHandoff = (*hardlinkStore)(nil)
