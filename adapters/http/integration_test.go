package http

import (
	"errors"
	"io"
	nethttp "net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"

	tiered "github.com/geektr-cloud/go-tiered-cache"
)

func TestPassiveCacheIntegration(t *testing.T) {
	data := "0123456789abcdefghijklmnopqrstuvwxyz"
	log := &requestLog{}
	server := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		log.add(r)
		w.Header().Set("Accept-Ranges", "bytes")
		serveBytes(w, r, data)
	}))
	defer server.Close()

	source, err := NewUpstreamFromURL(server.URL, WithClient(server.Client()))
	if err != nil {
		t.Fatal(err)
	}
	cache, err := tiered.New(tiered.Config{Source: source, Cache: newMemoryCache(), BufferSize: 7})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := cache.Close(); err != nil {
			t.Errorf("close cache: %v", err)
		}
	})

	for range 2 {
		reader, err := cache.Read(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if got := readAll(t, reader); got != data {
			t.Fatalf("read = %q, want %q", got, data)
		}
	}
	if log.count() != 1 {
		t.Fatalf("origin requests = %d, want 1", log.count())
	}
	if !source.SupportsRanges() {
		t.Fatal("HTTP range support was not discovered")
	}
}

func TestPassiveCacheResponseIntegration(t *testing.T) {
	data := "cached from an existing response"
	body := newTrackingBody(data)
	resp := testResponse(
		nethttp.StatusOK,
		"http://example.test/object",
		nethttp.Header{"Accept-Ranges": {"bytes"}},
		body,
		int64(len(data)),
	)
	source, err := NewUpstreamFromResponse(resp)
	if err != nil {
		t.Fatal(err)
	}
	cache, err := tiered.New(tiered.Config{Source: source, Cache: newMemoryCache(), BufferSize: 4})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := cache.Close(); err != nil {
			t.Errorf("close cache: %v", err)
		}
	})
	reader, err := cache.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if got := readAll(t, reader); got != data {
		t.Fatalf("read = %q, want %q", got, data)
	}
	waitFor(t, body.isClosed)
}

func TestPassiveCacheEmptyObjectIntegration(t *testing.T) {
	server := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		w.Header().Set("Accept-Ranges", "bytes")
		serveBytes(w, r, "")
	}))
	defer server.Close()
	source, err := NewUpstreamFromURL(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	cache, err := tiered.New(tiered.Config{Source: source, Cache: newMemoryCache()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := cache.Close(); err != nil {
			t.Errorf("close cache: %v", err)
		}
	})
	reader, err := cache.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if got := readAll(t, reader); got != "" {
		t.Fatalf("read = %q, want empty", got)
	}
}

func TestSequentialCacheIntegration(t *testing.T) {
	data := "sequential HTTP object"
	log := &requestLog{}
	server := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		log.add(r)
		w.Header().Set("Accept-Ranges", "none")
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		_, _ = io.WriteString(w, data)
	}))
	defer server.Close()

	source, err := NewUpstreamFromURL(server.URL, WithClient(server.Client()))
	if err != nil {
		t.Fatal(err)
	}
	cache, err := tiered.NewSequential(tiered.SequentialConfig{Source: source, Cache: newMemoryCache(), BufferSize: 5})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := cache.Close(); err != nil {
			t.Errorf("close cache: %v", err)
		}
	})

	for range 2 {
		reader, err := cache.Read(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if got := readAll(t, reader); got != data {
			t.Fatalf("read = %q, want %q", got, data)
		}
	}
	if log.count() != 1 {
		t.Fatalf("origin requests = %d, want 1", log.count())
	}
	if source.RangeSupport() != RangeSupportUnsupported {
		t.Fatalf("range support = %v, want unsupported", source.RangeSupport())
	}
}

type memoryCache struct {
	mu   sync.RWMutex
	data []byte
}

func newMemoryCache() *memoryCache {
	return &memoryCache{}
}

func (c *memoryCache) ReadAt(p []byte, offset int64) (int, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if offset < 0 {
		return 0, tiered.ErrInvalidRange
	}
	if offset >= int64(len(c.data)) {
		if len(p) == 0 && offset == int64(len(c.data)) {
			return 0, nil
		}
		return 0, io.EOF
	}
	n := copy(p, c.data[offset:])
	if n != len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (c *memoryCache) WriteAt(p []byte, offset int64) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if offset < 0 || int64(len(p)) > int64(^uint64(0)>>1)-offset {
		return 0, tiered.ErrInvalidRange
	}
	end := offset + int64(len(p))
	if end > int64(len(c.data)) {
		grown := make([]byte, int(end))
		copy(grown, c.data)
		c.data = grown
	}
	return copy(c.data[offset:end], p), nil
}

func (c *memoryCache) Reclaim() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.data == nil {
		return errors.New("cache already reclaimed")
	}
	c.data = nil
	return nil
}
