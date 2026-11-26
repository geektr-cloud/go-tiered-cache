package tiered

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"
)

func TestCacheWriteFailureIsTerminal(t *testing.T) {
	writeErr := errors.New("cache write failed")
	source := &staticSource{data: []byte("data")}
	cache := newAferoCache(t)
	cache.writeErr = writeErr
	c, err := New(Config{Source: source, Cache: cache})
	if err != nil {
		t.Fatal(err)
	}

	reader, err := c.ReadSection(t.Context(), 0, 4)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readAll(t, reader); !errors.Is(err, writeErr) {
		t.Fatalf("read error = %v", err)
	}
	if _, err := c.ReadSection(t.Context(), 0, 1); !errors.Is(err, writeErr) {
		t.Fatalf("new reader error = %v", err)
	}
	if err := c.Close(); !errors.Is(err, writeErr) {
		t.Fatalf("close error = %v", err)
	}
}

func TestStoreReadFailureAfterHandoffIsTerminal(t *testing.T) {
	readErr := errors.New("store read failed")
	source := &staticSource{data: []byte("data"), reportExtent: true}
	cache := newAferoCache(t)
	store := newAferoStore(t)
	c, err := New(Config{Source: source, Cache: cache, Store: store})
	if err != nil {
		t.Fatal(err)
	}

	reader, err := c.ReadSection(t.Context(), 0, 4)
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

	reader, err = c.ReadSection(t.Context(), 0, 4)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readAll(t, reader); !errors.Is(err, readErr) {
		t.Fatalf("read error = %v", err)
	}
	if err := c.Close(); !errors.Is(err, readErr) {
		t.Fatalf("close error = %v", err)
	}
}

func TestEarlyEOFWithStorePreservesUnexpectedEOF(t *testing.T) {
	source := &staticSource{data: []byte("12345")}
	cache := newAferoCache(t)
	store := newAferoStore(t)
	c, err := New(Config{Source: source, Cache: cache, Store: store})
	if err != nil {
		t.Fatal(err)
	}

	reader, err := c.ReadSection(t.Context(), 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	got, readErr := readAll(t, reader)
	if !errors.Is(readErr, io.ErrUnexpectedEOF) || string(got) != "12345" {
		t.Fatalf("read = %q, %v", got, readErr)
	}
	waitFor(t, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.useStore && !c.storeActive
	})
	if cache.reclaimCount() != 1 {
		t.Fatalf("reclaims = %d", cache.reclaimCount())
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCloseUnblocksPendingRead(t *testing.T) {
	source := newGatedSource(bytes.Repeat([]byte("x"), 100))
	cache := newAferoCache(t)
	c, err := New(Config{Source: source, Cache: cache})
	if err != nil {
		t.Fatal(err)
	}
	reader, err := c.ReadSection(t.Context(), 0, 100)
	if err != nil {
		t.Fatal(err)
	}

	readErr := make(chan error, 1)
	go func() {
		_, err := reader.Read(make([]byte, 1))
		readErr <- err
	}()
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-readErr; !errors.Is(err, ErrClosed) {
		t.Fatalf("pending read error = %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("second close = %v", err)
	}
}

func TestValidationAndEmptySections(t *testing.T) {
	source := &staticSource{data: []byte("12345"), reportExtent: true}
	c, _ := newTestCache(t, Config{Source: source})

	for _, test := range []struct {
		name   string
		offset int64
		size   int64
	}{
		{name: "negative offset", offset: -1, size: 1},
		{name: "negative size", offset: 0, size: -1},
		{name: "overflow", offset: 1, size: int64(^uint64(0) >> 1)},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := c.ReadSection(t.Context(), test.offset, test.size); !errors.Is(err, ErrInvalidRange) {
				t.Fatalf("range error = %v", err)
			}
		})
	}

	reader, err := c.ReadSection(t.Context(), 1000, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := readAll(t, reader); err != nil || len(got) != 0 {
		t.Fatalf("empty read = %x, %v", got, err)
	}
	if source.callCount() != 0 {
		t.Fatal("empty section opened an upstream")
	}
}

func TestInvalidConfig(t *testing.T) {
	cache := newAferoCache(t)
	source := &staticSource{}
	for _, test := range []struct {
		name   string
		config Config
	}{
		{name: "nil source", config: Config{Cache: cache}},
		{name: "nil cache", config: Config{Source: source}},
		{name: "negative buffer", config: Config{Source: source, Cache: cache, BufferSize: -1}},
		{name: "negative window", config: Config{Source: source, Cache: cache, PredictableWindow: -1}},
		{name: "negative upstreams", config: Config{Source: source, Cache: cache, MaxUpstreams: -1}},
		{name: "negative downstreams", config: Config{Source: source, Cache: cache, MaxDownstreams: -1}},
	} {
		t.Run(test.name, func(t *testing.T) {
			if c, err := New(test.config); err == nil {
				c.Close()
				t.Fatal("expected configuration error")
			}
		})
	}
}

func TestUpstreamFailureIsolated(t *testing.T) {
	openErr := errors.New("bad range")
	data := []byte("0123456789abcdefghijklmnopqrstuvwxyz")
	source := sourceFunc(func(ctx context.Context, offset, size int64, extents chan<- Extent) (io.ReadCloser, error) {
		if offset == 0 {
			return nil, openErr
		}
		return io.NopCloser(bytes.NewReader(data[offset : offset+size])), nil
	})
	c, _ := newTestCache(t, Config{Source: source})

	bad, err := c.ReadSection(t.Context(), 0, 5)
	if err != nil {
		t.Fatal(err)
	}
	good, err := c.ReadSection(t.Context(), 20, 5)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readAll(t, bad); !errors.Is(err, openErr) {
		t.Fatalf("failed range error = %v", err)
	}
	if got, err := readAll(t, good); err != nil || string(got) != string(data[20:25]) {
		t.Fatalf("independent range = %q, %v", got, err)
	}
}

func TestEmptyObjectStoreHandoff(t *testing.T) {
	source := &staticSource{data: nil}
	cache := newAferoCache(t)
	store := newAferoStore(t)
	c, err := New(Config{Source: source, Cache: cache, Store: store})
	if err != nil {
		t.Fatal(err)
	}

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
	if !store.isFinalized() || store.writtenBytes() != 0 || cache.reclaimCount() != 1 {
		t.Fatalf("empty handoff: finalized=%v writes=%d reclaims=%d", store.isFinalized(), store.writtenBytes(), cache.reclaimCount())
	}
	reader, err = c.ReadSection(t.Context(), 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := readAll(t, reader); err != nil || len(got) != 0 {
		t.Fatalf("empty section = %x, %v", got, err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestNilUpstreamReader(t *testing.T) {
	source := sourceFunc(func(context.Context, int64, int64, chan<- Extent) (io.ReadCloser, error) {
		return nil, nil
	})
	c, _ := newTestCache(t, Config{Source: source})
	reader, err := c.ReadSection(t.Context(), 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readAll(t, reader); err == nil || !strings.Contains(err.Error(), "nil reader") {
		t.Fatalf("nil reader error = %v", err)
	}
}
