package tiered

import (
	"bytes"
	"context"
	"crypto/sha256"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/geektr-cloud/go-tiered-cache/adapters/digest"
)

// permitSource lets a test drive each upstream one Read at a time.
type permitSource struct {
	data []byte

	mu      sync.Mutex
	readers map[int64]chan struct{}
	opened  chan int64
}

func newPermitSource(data []byte) *permitSource {
	return &permitSource{data: data, readers: make(map[int64]chan struct{}), opened: make(chan int64, 32)}
}

func (s *permitSource) ReadSection(ctx context.Context, offset, size int64, _ chan<- Extent) (io.ReadCloser, error) {
	end := min(offset+size, int64(len(s.data)))
	permits := make(chan struct{}, 4096)
	s.mu.Lock()
	s.readers[offset] = permits
	s.mu.Unlock()
	s.opened <- offset
	return &permitReader{ctx: ctx, reader: bytes.NewReader(s.data[offset:end]), permits: permits}, nil
}

func (s *permitSource) permit(t *testing.T, offset int64, count int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		s.mu.Lock()
		permits, ok := s.readers[offset]
		s.mu.Unlock()
		if ok {
			for range count {
				permits <- struct{}{}
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("no reader opened at %d", offset)
		}
		time.Sleep(time.Millisecond)
	}
}

func (s *permitSource) waitOpen(t *testing.T) int64 {
	t.Helper()
	select {
	case offset := <-s.opened:
		return offset
	case <-time.After(5 * time.Second):
		t.Fatal("no upstream opened")
		return 0
	}
}

type permitReader struct {
	ctx     context.Context
	reader  *bytes.Reader
	permits chan struct{}
}

func (r *permitReader) Read(p []byte) (int, error) {
	select {
	case <-r.permits:
		return r.reader.Read(p)
	case <-r.ctx.Done():
		return 0, io.ErrClosedPipe
	}
}

func (r *permitReader) Close() error { return nil }

func TestPassivePrefixDigestUnknownExtentConcurrentEOF(t *testing.T) {
	const gapStart = 512
	const laterStart = 1024
	data := make([]byte, 4096)
	for i := range data {
		data[i] = byte(i * 3)
	}
	source := newPermitSource(data)
	sink := digest.NewSHA256()
	c, _ := newTestCache(t, Config{
		Source:      source,
		BufferSize:  64,
		PrefixSinks: []io.Writer{sink},
	})

	whole, err := c.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if offset := source.waitOpen(t); offset != 0 {
		t.Fatalf("first upstream offset = %d, want 0", offset)
	}
	source.permit(t, 0, gapStart/64)
	got := make([]byte, gapStart)
	if _, err := io.ReadFull(whole, got); err != nil {
		t.Fatal(err)
	}

	// Keep the middle upstream stalled while a later range discovers EOF.
	slow, err := c.ReadSection(t.Context(), gapStart, int64(len(data)-gapStart))
	if err != nil {
		t.Fatal(err)
	}
	defer slow.Close()
	later, err := c.ReadSection(t.Context(), laterStart, int64(len(data)-laterStart))
	if err != nil {
		t.Fatal(err)
	}
	seenLater := false
	for !seenLater {
		seenLater = source.waitOpen(t) == laterStart
	}
	source.permit(t, laterStart, 1+(len(data)-laterStart)/64)
	if _, err := io.Copy(io.Discard, later); err != nil {
		t.Fatal(err)
	}
	if err := later.Close(); err != nil {
		t.Fatal(err)
	}

	// Once EOF is known, the whole reader still needs the middle gap. It must
	// not interpret the requested tail beyond the new extent as a failure.
	// The original zero-based upstream was truncated at laterStart and covers
	// the middle gap, so resume that reader rather than expecting a new offset.
	source.permit(t, 0, (laterStart-gapStart)/64)
	rest, err := io.ReadAll(whole)
	got = append(got, rest...)
	if err != nil {
		t.Fatalf("whole-object Read = %d bytes, %v", len(got), err)
	}
	if err := whole.Close(); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("whole-object Read returned %d bytes, want %d", len(got), len(data))
	}
	expected := sha256.Sum256(data)
	if sum := sink.Sum(nil); !bytes.Equal(sum, expected[:]) {
		t.Fatalf("Sink SHA-256 = %x, want %x", sum, expected)
	}
}
