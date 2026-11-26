package tiered

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type sequentialSourceFunc func(context.Context, chan<- Extent) (io.ReadCloser, error)

func (f sequentialSourceFunc) Open(ctx context.Context, extents chan<- Extent) (io.ReadCloser, error) {
	return f(ctx, extents)
}

type staticSequentialSource struct {
	data         []byte
	reportExtent bool
	calls        atomic.Int64
}

func (s *staticSequentialSource) Open(ctx context.Context, extents chan<- Extent) (io.ReadCloser, error) {
	s.calls.Add(1)
	if s.reportExtent {
		select {
		case extents <- Extent{End: int64(len(s.data))}:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return io.NopCloser(bytes.NewReader(s.data)), nil
}

func newSequentialTestCache(t *testing.T, config SequentialConfig) (*SequentialCache, *aferoCache) {
	t.Helper()
	cache := newAferoCache(t)
	config.Cache = cache
	c, err := NewSequential(config)
	if err != nil {
		t.Fatal(err)
	}
	closeSequentialOnCleanup(t, c, nil)
	return c, cache
}

func closeSequentialOnCleanup(t *testing.T, c *SequentialCache, want error) {
	t.Helper()
	t.Cleanup(func() {
		err := c.Close()
		if want != nil && !errors.Is(err, want) {
			t.Errorf("close error = %v, want %v", err, want)
		}
		if want == nil && err != nil {
			t.Errorf("close sequential cache: %v", err)
		}
	})
}

func TestSequentialCacheReadsFromStart(t *testing.T) {
	data := bytes.Repeat([]byte("sequential-"), 1000)
	for _, test := range []struct {
		name         string
		reportExtent bool
	}{
		{name: "extent metadata", reportExtent: true},
		{name: "extent from EOF", reportExtent: false},
	} {
		t.Run(test.name, func(t *testing.T) {
			source := &staticSequentialSource{data: data, reportExtent: test.reportExtent}
			c, _ := newSequentialTestCache(t, SequentialConfig{Source: source, BufferSize: 31})

			for range 2 {
				reader, err := c.Read(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				got, err := readAll(t, reader)
				if err != nil || !bytes.Equal(got, data) {
					t.Fatalf("read: err=%v bytes=%d", err, len(got))
				}
			}
			if source.calls.Load() != 1 {
				t.Fatalf("source opens = %d, want 1", source.calls.Load())
			}
			waitFor(t, func() bool { return c.StalledTime() > 0 })
		})
	}
}

func TestSequentialCacheSharesActiveStream(t *testing.T) {
	data := bytes.Repeat([]byte("shared-stream-"), 1000)
	source := newPacedSequentialSource(data, 64)
	c, _ := newSequentialTestCache(t, SequentialConfig{Source: source, BufferSize: 128})

	first, err := c.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	type result struct {
		data []byte
		err  error
	}
	firstResult := make(chan result, 1)
	go func() {
		got, err := io.ReadAll(first)
		firstResult <- result{data: got, err: err}
	}()

	<-source.started
	source.allow <- struct{}{}
	waitFor(t, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.cachedEnd >= 64
	})

	second, err := c.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	secondResult := make(chan result, 1)
	go func() {
		got, err := io.ReadAll(second)
		secondResult <- result{data: got, err: err}
	}()
	close(source.allow)

	for _, got := range []result{<-firstResult, <-secondResult} {
		if got.err != nil || !bytes.Equal(got.data, data) {
			t.Fatalf("shared read: err=%v bytes=%d", got.err, len(got.data))
		}
	}
	if source.calls.Load() != 1 {
		t.Fatalf("source opens = %d, want 1", source.calls.Load())
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestSequentialCacheUpstreamFailuresAreLocal(t *testing.T) {
	data := []byte("cached prefix and the complete object")
	for _, test := range []struct {
		name string
		open func(*atomic.Int64, context.Context, chan<- Extent) (io.ReadCloser, error)
	}{
		{
			name: "open",
			open: func(calls *atomic.Int64, _ context.Context, _ chan<- Extent) (io.ReadCloser, error) {
				if calls.Add(1) == 1 {
					return nil, errors.New("open failed")
				}
				return io.NopCloser(bytes.NewReader(data)), nil
			},
		},
		{
			name: "read after prefix",
			open: func(calls *atomic.Int64, _ context.Context, _ chan<- Extent) (io.ReadCloser, error) {
				if calls.Add(1) == 1 {
					return io.NopCloser(io.MultiReader(
						bytes.NewReader(data[:13]),
						errorReader{err: errors.New("read failed")}),
					), nil
				}
				return io.NopCloser(bytes.NewReader(data)), nil
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			var calls atomic.Int64
			source := sequentialSourceFunc(func(ctx context.Context, extents chan<- Extent) (io.ReadCloser, error) {
				return test.open(&calls, ctx, extents)
			})
			c, cache := newSequentialTestCache(t, SequentialConfig{Source: source, BufferSize: 8})

			reader, err := c.Read(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := readAll(t, reader); err == nil {
				t.Fatal("first read succeeded, want upstream failure")
			}
			if calls.Load() != 1 {
				t.Fatalf("source opens = %d, want 1", calls.Load())
			}

			reader, err = c.Read(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			got, err := readAll(t, reader)
			if err != nil || !bytes.Equal(got, data) {
				t.Fatalf("retry read = %q, %v", got, err)
			}
			if calls.Load() != 2 {
				t.Fatalf("source opens = %d, want 2", calls.Load())
			}
			if test.name == "read after prefix" {
				c.mu.Lock()
				cachedEnd := c.cachedEnd
				c.mu.Unlock()
				if cachedEnd != int64(len(data)) {
					t.Fatalf("cached end = %d, want %d", cachedEnd, len(data))
				}
			}
			if cache.reclaimCount() != 0 {
				t.Fatal("cache reclaimed without Store")
			}
		})
	}
}

func TestSequentialCacheStoreHandoff(t *testing.T) {
	data := bytes.Repeat([]byte("sequential-store-"), 100)
	store := newAferoStore(t)
	c, cache := newSequentialTestCache(t, SequentialConfig{
		Source:     &staticSequentialSource{data: data},
		Store:      store,
		BufferSize: 127,
	})

	reader, err := c.Read(t.Context())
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
	if !store.isFinalized() || store.writtenBytes() != len(data) || cache.reclaimCount() != 1 {
		t.Fatalf("handoff: finalized=%v writes=%d reclaims=%d", store.isFinalized(), store.writtenBytes(), cache.reclaimCount())
	}

	reader, err = c.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if got, err := readAll(t, reader); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("store read: err=%v bytes=%d", err, len(got))
	}
}

func TestSequentialCacheDirectHandoff(t *testing.T) {
	data := bytes.Repeat([]byte("sequential-hard-link-"), 100)
	cache, store := newHardlinkAdapters(t)
	c, err := NewSequential(SequentialConfig{
		Source: &staticSequentialSource{data: data},
		Cache:  cache,
		Store:  store,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := c.Close(); err != nil {
			t.Errorf("close sequential cache: %v", err)
		}
	})

	reader, err := c.Read(t.Context())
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
	if calls != 1 || writes != 0 || finalizes != 0 || !sameFile || cache.reclaimCount() != 1 {
		t.Fatalf("direct handoff: calls=%d writes=%d finalizes=%d same file=%v reclaims=%d", calls, writes, finalizes, sameFile, cache.reclaimCount())
	}

	reader, err = c.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if got, err := readAll(t, reader); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("linked store read: err=%v bytes=%d", err, len(got))
	}
}

func TestSequentialCacheHandoffOutcomes(t *testing.T) {
	data := []byte("sequential handoff outcome")
	for _, test := range []struct {
		name        string
		handoff     func(error) error
		wantFailure bool
	}{
		{
			name: "unsupported falls back",
			handoff: func(err error) error {
				return fmt.Errorf("not supported: %w", err)
			},
		},
		{
			name: "failure retains cache",
			handoff: func(err error) error {
				return err
			},
			wantFailure: true,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			handoffErr := ErrHandoffUnsupported
			if test.wantFailure {
				handoffErr = errors.New("handoff failed")
			}
			store := &handoffStore{aferoStore: newAferoStore(t)}
			store.handoff = func(context.Context, Cache, int64) error {
				return test.handoff(handoffErr)
			}
			cache := newAferoCache(t)
			c, err := NewSequential(SequentialConfig{
				Source: &staticSequentialSource{data: data},
				Cache:  cache,
				Store:  store,
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				err := c.Close()
				if test.wantFailure && !errors.Is(err, handoffErr) {
					t.Errorf("close error = %v, want handoff error", err)
				}
				if !test.wantFailure && err != nil {
					t.Errorf("close sequential cache: %v", err)
				}
			})

			reader, err := c.Read(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if got, err := readAll(t, reader); err != nil || !bytes.Equal(got, data) {
				t.Fatalf("initial read = %q, %v", got, err)
			}
			waitFor(t, func() bool {
				c.mu.Lock()
				defer c.mu.Unlock()
				return !c.storeActive && (c.useStore || c.storeFailed)
			})

			reader, err = c.Read(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if got, err := readAll(t, reader); err != nil || !bytes.Equal(got, data) {
				t.Fatalf("post-handoff read = %q, %v", got, err)
			}
			if test.wantFailure {
				if cache.reclaimCount() != 0 || store.writtenBytes() != 0 {
					t.Fatalf("failed handoff reclaims=%d writes=%d", cache.reclaimCount(), store.writtenBytes())
				}
				return
			}
			if cache.reclaimCount() != 1 || store.writtenBytes() != len(data) || !store.isFinalized() {
				t.Fatalf("fallback reclaims=%d writes=%d finalized=%v", cache.reclaimCount(), store.writtenBytes(), store.isFinalized())
			}
		})
	}
}

func TestSequentialCacheEmptyObject(t *testing.T) {
	store := newAferoStore(t)
	c, cache := newSequentialTestCache(t, SequentialConfig{
		Source: &staticSequentialSource{},
		Store:  store,
	})

	reader, err := c.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if got, err := readAll(t, reader); err != nil || len(got) != 0 {
		t.Fatalf("empty read = %x, %v", got, err)
	}
	waitFor(t, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.useStore && !c.storeActive
	})
	if !store.isFinalized() || store.writtenBytes() != 0 || cache.reclaimCount() != 1 {
		t.Fatalf("empty handoff: finalized=%v writes=%d reclaims=%d", store.isFinalized(), store.writtenBytes(), cache.reclaimCount())
	}

	reader, err = c.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if got, err := readAll(t, reader); err != nil || len(got) != 0 {
		t.Fatalf("second empty read = %x, %v", got, err)
	}
}

func TestSequentialCacheReaderCancellation(t *testing.T) {
	data := bytes.Repeat([]byte("cancel-one-reader-"), 100)
	source := newPacedSequentialSource(data, 32)
	c, _ := newSequentialTestCache(t, SequentialConfig{Source: source})

	cancelled, err := c.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	remaining, err := c.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := cancelled.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := cancelled.Read(make([]byte, 1)); !errors.Is(err, ErrClosed) {
		t.Fatalf("cancelled read error = %v", err)
	}

	result := make(chan error, 1)
	go func() {
		got, err := io.ReadAll(remaining)
		if err == nil && !bytes.Equal(got, data) {
			err = errors.New("remaining reader received corrupt data")
		}
		result <- err
	}()
	<-source.started
	close(source.allow)
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	if source.calls.Load() != 1 {
		t.Fatalf("source opens = %d, want 1", source.calls.Load())
	}
	if err := remaining.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestSequentialCacheLastReaderCancellationRestartsFromZero(t *testing.T) {
	data := bytes.Repeat([]byte("restart-from-zero-"), 100)
	var calls atomic.Int64
	firstStarted := make(chan struct{})
	firstAllow := make(chan struct{})
	source := sequentialSourceFunc(func(ctx context.Context, _ chan<- Extent) (io.ReadCloser, error) {
		if calls.Add(1) == 1 {
			close(firstStarted)
			return &pacedSequentialReader{
				ctx:   ctx,
				data:  data,
				chunk: 32,
				allow: firstAllow,
			}, nil
		}
		return io.NopCloser(bytes.NewReader(data)), nil
	})
	c, _ := newSequentialTestCache(t, SequentialConfig{Source: source, BufferSize: 32})

	first, err := c.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	<-firstStarted
	firstAllow <- struct{}{}
	waitFor(t, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.cachedEnd >= 32
	})
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.upstream == nil
	})

	second, err := c.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if got, err := readAll(t, second); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("reopened read: err=%v bytes=%d", err, len(got))
	}
	if calls.Load() != 2 {
		t.Fatalf("source opens = %d, want 2", calls.Load())
	}
}

func TestSequentialCacheCloseUnblocksRead(t *testing.T) {
	source := newPacedSequentialSource([]byte("blocked"), 1)
	c, _ := newSequentialTestCache(t, SequentialConfig{Source: source})
	reader, err := c.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() {
		_, err := reader.Read(make([]byte, 1))
		result <- err
	}()
	<-source.started
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-result; !errors.Is(err, ErrClosed) {
		t.Fatalf("pending read error = %v", err)
	}
}

func TestSequentialCacheCloseCancelsOpen(t *testing.T) {
	started := make(chan struct{})
	source := sequentialSourceFunc(func(ctx context.Context, _ chan<- Extent) (io.ReadCloser, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	})
	c, _ := newSequentialTestCache(t, SequentialConfig{Source: source})
	reader, err := c.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() {
		_, err := reader.Read(make([]byte, 1))
		result <- err
	}()
	<-started
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-result; !errors.Is(err, ErrClosed) {
		t.Fatalf("pending open read error = %v", err)
	}
}

func TestSequentialCacheCacheFailureIsTerminal(t *testing.T) {
	writeErr := errors.New("cache write failed")
	cache := newAferoCache(t)
	cache.writeErr = writeErr
	c, err := NewSequential(SequentialConfig{
		Source: &staticSequentialSource{data: []byte("data")},
		Cache:  cache,
	})
	if err != nil {
		t.Fatal(err)
	}
	closeSequentialOnCleanup(t, c, writeErr)

	reader, err := c.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readAll(t, reader); !errors.Is(err, writeErr) {
		t.Fatalf("read error = %v", err)
	}
	if _, err := c.Read(t.Context()); !errors.Is(err, writeErr) {
		t.Fatalf("new reader error = %v", err)
	}
	if err := c.Close(); !errors.Is(err, writeErr) {
		t.Fatalf("close error = %v", err)
	}
}

func TestSequentialConfigValidationAndLimits(t *testing.T) {
	source := &staticSequentialSource{}
	cache := newAferoCache(t)
	for _, test := range []struct {
		name   string
		config SequentialConfig
	}{
		{name: "nil source", config: SequentialConfig{Cache: cache}},
		{name: "nil cache", config: SequentialConfig{Source: source}},
		{name: "negative buffer", config: SequentialConfig{Source: source, Cache: cache, BufferSize: -1}},
		{name: "negative downstreams", config: SequentialConfig{Source: source, Cache: cache, MaxDownstreams: -1}},
	} {
		t.Run(test.name, func(t *testing.T) {
			if c, err := NewSequential(test.config); err == nil {
				if closeErr := c.Close(); closeErr != nil {
					t.Errorf("close invalid cache: %v", closeErr)
				}
				t.Fatal("expected configuration error")
			}
		})
	}

	c, _ := newSequentialTestCache(t, SequentialConfig{
		Source:         newPacedSequentialSource([]byte("limited"), 1),
		MaxDownstreams: 1,
	})
	reader, err := c.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Read(t.Context()); !errors.Is(err, ErrTooManyDownstreams) {
		t.Fatalf("limit error = %v", err)
	}
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Read(nil); err == nil {
		t.Fatal("nil context was accepted")
	}
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := c.Read(cancelled); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled context error = %v", err)
	}
}

func TestSequentialCacheStoreFailuresKeepCache(t *testing.T) {
	data := []byte("sequential store failure")
	for _, test := range []struct {
		name      string
		configure func(*aferoStore, error)
	}{
		{name: "write", configure: func(s *aferoStore, err error) { s.writeErr = err }},
		{name: "finalize", configure: func(s *aferoStore, err error) { s.finalizeErr = err }},
	} {
		t.Run(test.name, func(t *testing.T) {
			storeErr := errors.New("store failed")
			store := newAferoStore(t)
			test.configure(store, storeErr)
			cache := newAferoCache(t)
			c, err := NewSequential(SequentialConfig{
				Source: &staticSequentialSource{data: data},
				Cache:  cache,
				Store:  store,
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := c.Close(); !errors.Is(err, storeErr) {
					t.Errorf("close error = %v, want Store error", err)
				}
			})

			for range 2 {
				reader, err := c.Read(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				if got, err := readAll(t, reader); err != nil || !bytes.Equal(got, data) {
					t.Fatalf("cache read = %q, %v", got, err)
				}
				if cache.reclaimCount() == 0 {
					waitFor(t, func() bool {
						c.mu.Lock()
						defer c.mu.Unlock()
						return c.storeFailed && !c.storeActive
					})
				}
			}
			if cache.reclaimCount() != 0 {
				t.Fatal("cache reclaimed after Store failure")
			}
			if err := c.Close(); !errors.Is(err, storeErr) {
				t.Fatalf("close error = %v, want Store error", err)
			}
		})
	}
}

func TestSequentialCacheStoreReadFailureIsTerminal(t *testing.T) {
	data := []byte("sequential store read failure")
	readErr := errors.New("store read failed")
	store := newAferoStore(t)
	c, err := NewSequential(SequentialConfig{
		Source: &staticSequentialSource{data: data},
		Cache:  newAferoCache(t),
		Store:  store,
	})
	if err != nil {
		t.Fatal(err)
	}
	closeSequentialOnCleanup(t, c, readErr)

	reader, err := c.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readAll(t, reader); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.useStore && !c.storeActive
	})
	store.mu.Lock()
	store.readErr = readErr
	store.mu.Unlock()

	reader, err = c.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readAll(t, reader); !errors.Is(err, readErr) {
		t.Fatalf("store read error = %v", err)
	}
	if err := c.Close(); !errors.Is(err, readErr) {
		t.Fatalf("close error = %v", err)
	}
}

func TestSequentialCacheReclaimFailureUsesStore(t *testing.T) {
	data := []byte("sequential reclaim failure")
	reclaimErr := errors.New("reclaim failed")
	store := newAferoStore(t)
	cache := newAferoCache(t)
	cache.reclaimErr = reclaimErr
	c, err := NewSequential(SequentialConfig{
		Source: &staticSequentialSource{data: data},
		Cache:  cache,
		Store:  store,
	})
	if err != nil {
		t.Fatal(err)
	}
	closeSequentialOnCleanup(t, c, reclaimErr)

	reader, err := c.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readAll(t, reader); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return cache.reclaimCount() == 1 })

	reader, err = c.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if got, err := readAll(t, reader); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("store read = %q, %v", got, err)
	}
	if err := c.Close(); !errors.Is(err, reclaimErr) {
		t.Fatalf("close error = %v", err)
	}
}

func TestSequentialCacheMalformedUpstream(t *testing.T) {
	for _, test := range []struct {
		name     string
		source   SequentialProvider
		want     error
		contains string
	}{
		{
			name: "nil reader",
			source: sequentialSourceFunc(func(context.Context, chan<- Extent) (io.ReadCloser, error) {
				return nil, nil
			}),
			contains: "nil reader",
		},
		{
			name: "no progress",
			source: sequentialSourceFunc(func(context.Context, chan<- Extent) (io.ReadCloser, error) {
				return io.NopCloser(readerFunc(func([]byte) (int, error) { return 0, nil })), nil
			}),
			want: io.ErrNoProgress,
		},
		{
			name: "invalid read count",
			source: sequentialSourceFunc(func(context.Context, chan<- Extent) (io.ReadCloser, error) {
				return io.NopCloser(readerFunc(func(p []byte) (int, error) { return len(p) + 1, nil })), nil
			}),
			contains: "invalid read count",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c, _ := newSequentialTestCache(t, SequentialConfig{Source: test.source})
			reader, err := c.Read(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			_, readErr := readAll(t, reader)
			if test.want != nil && !errors.Is(readErr, test.want) {
				t.Fatalf("read error = %v, want %v", readErr, test.want)
			}
			if test.contains != "" && (readErr == nil || !strings.Contains(readErr.Error(), test.contains)) {
				t.Fatalf("read error = %v, want text %q", readErr, test.contains)
			}
		})
	}
}

func TestSequentialCacheRejectsInvalidExtent(t *testing.T) {
	source := sequentialSourceFunc(func(ctx context.Context, extents chan<- Extent) (io.ReadCloser, error) {
		extents <- Extent{End: -1}
		return &pacedSequentialReader{
			ctx:   ctx,
			data:  []byte("blocked"),
			chunk: 1,
			allow: make(chan struct{}),
		}, nil
	})
	c, err := NewSequential(SequentialConfig{Source: source, Cache: newAferoCache(t)})
	if err != nil {
		t.Fatal(err)
	}
	closeSequentialOnCleanup(t, c, ErrInvalidRange)
	reader, err := c.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readAll(t, reader); !errors.Is(err, ErrInvalidRange) {
		t.Fatalf("read error = %v, want invalid range", err)
	}
	if err := c.Close(); !errors.Is(err, ErrInvalidRange) {
		t.Fatalf("close error = %v, want invalid range", err)
	}
}

type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) {
	return f(p)
}

type errorReader struct {
	err error
}

func (r errorReader) Read([]byte) (int, error) {
	return 0, r.err
}

type pacedSequentialSource struct {
	data    []byte
	chunk   int
	allow   chan struct{}
	started chan struct{}
	calls   atomic.Int64
}

func newPacedSequentialSource(data []byte, chunk int) *pacedSequentialSource {
	return &pacedSequentialSource{
		data:    data,
		chunk:   chunk,
		allow:   make(chan struct{}),
		started: make(chan struct{}),
	}
}

func (s *pacedSequentialSource) Open(ctx context.Context, _ chan<- Extent) (io.ReadCloser, error) {
	if s.calls.Add(1) == 1 {
		close(s.started)
	}
	return &pacedSequentialReader{
		ctx:   ctx,
		data:  s.data,
		chunk: s.chunk,
		allow: s.allow,
	}, nil
}

type pacedSequentialReader struct {
	ctx   context.Context
	data  []byte
	chunk int
	allow <-chan struct{}

	mu     sync.Mutex
	offset int
}

func (r *pacedSequentialReader) Read(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.offset == len(r.data) {
		return 0, io.EOF
	}
	select {
	case <-r.allow:
	case <-r.ctx.Done():
		return 0, r.ctx.Err()
	}
	n := min(len(p), r.chunk, len(r.data)-r.offset)
	copy(p, r.data[r.offset:r.offset+n])
	r.offset += n
	return n, nil
}

func (r *pacedSequentialReader) Close() error {
	return nil
}

func TestSequentialCacheConcurrentReaders(t *testing.T) {
	const readerCount = 64
	data := bytes.Repeat([]byte("concurrent-sequential-"), 4096)
	source := newPacedSequentialSource(data, 257)
	c, _ := newSequentialTestCache(t, SequentialConfig{Source: source, BufferSize: 1024})

	start := make(chan struct{})
	errCh := make(chan error, readerCount)
	var readers sync.WaitGroup
	for range readerCount {
		readers.Add(1)
		go func() {
			defer readers.Done()
			<-start
			reader, err := c.Read(t.Context())
			if err != nil {
				errCh <- err
				return
			}
			got, readErr := io.ReadAll(reader)
			closeErr := reader.Close()
			if readErr == nil && !bytes.Equal(got, data) {
				readErr = errors.New("concurrent reader received corrupt data")
			}
			errCh <- errors.Join(readErr, closeErr)
		}()
	}
	close(start)
	close(source.allow)
	readers.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatal(err)
		}
	}
	if source.calls.Load() != 1 {
		t.Fatalf("source opens = %d, want 1", source.calls.Load())
	}
	waitFor(t, func() bool { return c.StalledTime() > 0 })
}

func TestSequentialCacheCloseIsIdempotent(t *testing.T) {
	c, _ := newSequentialTestCache(t, SequentialConfig{Source: &staticSequentialSource{}})
	for range 2 {
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := c.Read(t.Context()); !errors.Is(err, ErrClosed) {
		t.Fatalf("read after close error = %v", err)
	}
	time.Sleep(time.Millisecond)
}
