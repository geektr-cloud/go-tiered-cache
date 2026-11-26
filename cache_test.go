package tiered

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"
)

func TestReadSectionCacheHit(t *testing.T) {
	data := []byte("0123456789abcdefghijklmnopqrstuvwxyz")
	source := &staticSource{data: data}
	c, cache := newTestCache(t, Config{Source: source, BufferSize: 3})

	for i := 0; i < 2; i++ {
		reader, err := c.ReadSection(t.Context(), 5, 12)
		if err != nil {
			t.Fatal(err)
		}
		got, err := readAll(t, reader)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, data[5:17]) {
			t.Fatalf("read = %q, want %q", got, data[5:17])
		}
	}
	if source.callCount() != 1 {
		t.Fatalf("source calls = %d, want 1", source.callCount())
	}
	if cache.reclaimCount() != 0 {
		t.Fatal("cache reclaimed without Store")
	}
}

func TestConcurrentOverlappingReaders(t *testing.T) {
	data := bytes.Repeat([]byte("0123456789abcdef"), 2048)
	source := &staticSource{data: data}
	c, _ := newTestCache(t, Config{Source: source, BufferSize: 127, PredictableWindow: 256})

	const readers = 24
	var wg sync.WaitGroup
	errCh := make(chan error, readers)
	for i := 0; i < readers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			offset := int64((i * 131) % 4096)
			size := int64(1024 + i*17)
			reader, err := c.ReadSection(t.Context(), offset, size)
			if err != nil {
				errCh <- err
				return
			}
			got, err := io.ReadAll(reader)
			if closeErr := reader.Close(); err == nil {
				err = closeErr
			}
			if err == nil && !bytes.Equal(got, data[offset:offset+size]) {
				mismatch := 0
				for mismatch < len(got) && got[mismatch] == data[offset+int64(mismatch)] {
					mismatch++
				}
				err = fmt.Errorf("reader %d range [%d,%d) mismatch at %d: got %x, want %x", i, offset, offset+size, mismatch, got[mismatch], data[offset+int64(mismatch)])
			}
			errCh <- err
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestEarlyEOFDefinesExtent(t *testing.T) {
	source := &staticSource{data: []byte("12345")}
	c, _ := newTestCache(t, Config{Source: source})

	reader, err := c.ReadSection(t.Context(), 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	got, err := readAll(t, reader)
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("read error = %v, want unexpected EOF", err)
	}
	if string(got) != "12345" {
		t.Fatalf("read = %q", got)
	}
	if _, err := c.ReadSection(t.Context(), 0, 6); !errors.Is(err, ErrOutOfRange) {
		t.Fatalf("out-of-range error = %v", err)
	}

	reader, err = c.ReadSection(t.Context(), 0, 5)
	if err != nil {
		t.Fatal(err)
	}
	got, err = readAll(t, reader)
	if err != nil || string(got) != "12345" {
		t.Fatalf("cached read = %q, %v", got, err)
	}
}

func TestExactRangeEOFDoesNotFinalizeStore(t *testing.T) {
	source := &staticSource{data: []byte("12345")}
	store := newAferoStore(t)
	c, cache := newTestCache(t, Config{Source: source, Store: store})

	reader, err := c.ReadSection(t.Context(), 0, 5)
	if err != nil {
		t.Fatal(err)
	}
	got, err := readAll(t, reader)
	if err != nil || string(got) != "12345" {
		t.Fatalf("read = %q, %v", got, err)
	}
	time.Sleep(10 * time.Millisecond)
	if store.isFinalized() || store.writtenBytes() != 0 || cache.reclaimCount() != 0 {
		t.Fatalf("unexpected handoff: finalized=%v writes=%d reclaims=%d", store.isFinalized(), store.writtenBytes(), cache.reclaimCount())
	}
}

func TestStoreHandoff(t *testing.T) {
	data := bytes.Repeat([]byte("store-handoff-"), 100)
	source := &staticSource{data: data, reportExtent: true}
	store := newAferoStore(t)
	c, cache := newTestCache(t, Config{Source: source, Store: store, BufferSize: 31})

	reader, err := c.ReadSection(t.Context(), 0, int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	got, err := readAll(t, reader)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("initial read: err=%v bytes=%d", err, len(got))
	}
	waitFor(t, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.useStore && !c.storeActive
	})
	if cache.reclaimCount() != 1 {
		t.Fatalf("reclaims = %d, want 1", cache.reclaimCount())
	}
	calls := source.callCount()

	reader, err = c.ReadSection(t.Context(), 100, 200)
	if err != nil {
		t.Fatal(err)
	}
	got, err = readAll(t, reader)
	if err != nil || !bytes.Equal(got, data[100:300]) {
		t.Fatalf("store read: err=%v", err)
	}
	if source.callCount() != calls {
		t.Fatal("store read opened another upstream")
	}
}

func TestNoStoreNeverReclaimsCache(t *testing.T) {
	source := &staticSource{data: []byte("complete"), reportExtent: true}
	c, cache := newTestCache(t, Config{Source: source})
	reader, err := c.ReadSection(t.Context(), 0, 8)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readAll(t, reader); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return c.StalledTime() > 0 })
	if cache.reclaimCount() != 0 {
		t.Fatal("cache reclaimed without Store")
	}
}

func TestStoreFailuresKeepCache(t *testing.T) {
	for _, test := range []struct {
		name      string
		configure func(*aferoStore, error)
	}{
		{name: "write", configure: func(s *aferoStore, err error) { s.writeErr = err }},
		{name: "finalize", configure: func(s *aferoStore, err error) { s.finalizeErr = err }},
	} {
		t.Run(test.name, func(t *testing.T) {
			storeErr := errors.New("store failed")
			source := &staticSource{data: []byte("retained"), reportExtent: true}
			store := newAferoStore(t)
			test.configure(store, storeErr)
			cache := newAferoCache(t)
			c, err := New(Config{Source: source, Cache: cache, Store: store})
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()

			reader, err := c.ReadSection(t.Context(), 0, 8)
			if err != nil {
				t.Fatal(err)
			}
			if got, err := readAll(t, reader); err != nil || string(got) != "retained" {
				t.Fatalf("read = %q, %v", got, err)
			}
			waitFor(t, func() bool {
				c.mu.Lock()
				defer c.mu.Unlock()
				return c.storeFailed && !c.storeActive
			})
			if cache.reclaimCount() != 0 {
				t.Fatal("cache reclaimed after Store failure")
			}

			reader, err = c.ReadSection(t.Context(), 0, 8)
			if err != nil {
				t.Fatal(err)
			}
			if got, err := readAll(t, reader); err != nil || string(got) != "retained" {
				t.Fatalf("cache fallback read = %q, %v", got, err)
			}
			if err := c.Close(); !errors.Is(err, storeErr) {
				t.Fatalf("close error = %v, want Store error", err)
			}
		})
	}
}

func TestReclaimFailureUsesStore(t *testing.T) {
	reclaimErr := errors.New("reclaim failed")
	data := []byte("complete store")
	source := &staticSource{data: data, reportExtent: true}
	store := newAferoStore(t)
	cache := newAferoCache(t)
	cache.reclaimErr = reclaimErr
	c, err := New(Config{Source: source, Cache: cache, Store: store})
	if err != nil {
		t.Fatal(err)
	}

	reader, err := c.ReadSection(t.Context(), 0, int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readAll(t, reader); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return cache.reclaimCount() == 1 })

	reader, err = c.ReadSection(t.Context(), 0, int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	if got, err := readAll(t, reader); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("store read = %q, %v", got, err)
	}
	if err := c.Close(); !errors.Is(err, reclaimErr) {
		t.Fatalf("close error = %v, want reclaim error", err)
	}
}

func TestUpstreamFailureDoesNotPoisonNextReader(t *testing.T) {
	openErr := errors.New("open failed")
	source := &staticSource{data: []byte("ok"), openErr: openErr}
	c, _ := newTestCache(t, Config{Source: source})

	reader, err := c.ReadSection(t.Context(), 0, 2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readAll(t, reader); !errors.Is(err, openErr) {
		t.Fatalf("read error = %v", err)
	}
	source.mu.Lock()
	source.openErr = nil
	source.mu.Unlock()

	reader, err = c.ReadSection(t.Context(), 0, 2)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := readAll(t, reader); err != nil || string(got) != "ok" {
		t.Fatalf("retry read = %q, %v", got, err)
	}
}

func TestPredictableWindow(t *testing.T) {
	data := bytes.Repeat([]byte("x"), 1024)
	for _, test := range []struct {
		name          string
		window        int64
		expectedCalls int
	}{
		{name: "wait", window: 128, expectedCalls: 1},
		{name: "open", window: 0, expectedCalls: 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			source := newGatedSource(data)
			c, _ := newTestCache(t, Config{Source: source, PredictableWindow: test.window})

			first, err := c.ReadSection(t.Context(), 0, 512)
			if err != nil {
				t.Fatal(err)
			}
			second, err := c.ReadSection(t.Context(), 64, 128)
			if err != nil {
				t.Fatal(err)
			}
			waitFor(t, func() bool { return source.callCount() == test.expectedCalls })
			time.Sleep(10 * time.Millisecond)
			if got := source.callCount(); got != test.expectedCalls {
				t.Fatalf("source calls = %d, want %d", got, test.expectedCalls)
			}
			close(source.gate)
			if _, err := readAll(t, first); err != nil {
				t.Fatal(err)
			}
			if _, err := readAll(t, second); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestResourceLimits(t *testing.T) {
	source := newGatedSource(make([]byte, 1024))
	c, _ := newTestCache(t, Config{Source: source, MaxUpstreams: 1, MaxDownstreams: 1})
	first, err := c.ReadSection(t.Context(), 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.ReadSection(t.Context(), 200, 100); !errors.Is(err, ErrTooManyDownstreams) {
		t.Fatalf("downstream limit error = %v", err)
	}
	close(source.gate)
	if _, err := readAll(t, first); err != nil {
		t.Fatal(err)
	}
}

func TestUpstreamLimit(t *testing.T) {
	source := newGatedSource(make([]byte, 1024))
	c, _ := newTestCache(t, Config{Source: source, MaxUpstreams: 1})
	first, err := c.ReadSection(t.Context(), 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	second, err := c.ReadSection(t.Context(), 500, 100)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readAll(t, second); !errors.Is(err, ErrTooManyUpstreams) {
		t.Fatalf("upstream limit error = %v", err)
	}
	close(source.gate)
	if _, err := readAll(t, first); err != nil {
		t.Fatal(err)
	}
}

func TestDownstreamCancellationAndStalledTime(t *testing.T) {
	source := newGatedSource(make([]byte, 1024))
	c, _ := newTestCache(t, Config{Source: source})
	waitFor(t, func() bool { return c.StalledTime() > 0 })

	ctx, cancel := context.WithCancel(t.Context())
	reader, err := c.ReadSection(ctx, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	if got := c.StalledTime(); got != 0 {
		t.Fatalf("active stalled time = %v", got)
	}
	cancel()
	waitFor(t, func() bool { return c.StalledTime() > 0 })
	if _, err := reader.Read(make([]byte, 1)); !errors.Is(err, context.Canceled) {
		t.Fatalf("read after cancellation = %v", err)
	}
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestExtentConflictIsTerminal(t *testing.T) {
	source := &staticSource{data: make([]byte, 10), reportExtent: true}
	cache := newAferoCache(t)
	c, err := New(Config{Source: source, Cache: cache})
	if err != nil {
		t.Fatal(err)
	}
	reader, err := c.ReadSection(t.Context(), 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readAll(t, reader); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.extentKnown
	})

	c.setExtent(Extent{End: 11})
	if _, err := c.ReadSection(t.Context(), 0, 1); !errors.Is(err, ErrExtentConflict) {
		t.Fatalf("extent conflict error = %v", err)
	}
	if err := c.Close(); !errors.Is(err, ErrExtentConflict) {
		t.Fatalf("close error = %v", err)
	}
}
