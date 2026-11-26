package tiered

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestHighThroughputRandomizedScheduling(t *testing.T) {
	const (
		seed        = int64(0x7eedcafe)
		objectSize  = 8 << 20
		readerCount = 384
	)

	data := make([]byte, objectSize)
	if _, err := rand.New(rand.NewSource(seed)).Read(data); err != nil {
		t.Fatal(err)
	}
	source := &randomizedSource{data: data, seed: seed + 1}
	cache := newAferoCache(t)
	store := newAferoStore(t)
	c, err := New(Config{
		BufferSize:        4 << 10,
		PredictableWindow: 32 << 10,
		Source:            source,
		Cache:             cache,
		Store:             store,
	})
	if err != nil {
		t.Fatal(err)
	}

	start := make(chan struct{})
	errCh := make(chan error, readerCount)
	var readers sync.WaitGroup
	for i := 0; i < readerCount; i++ {
		readers.Add(1)
		go func(i int) {
			defer readers.Done()
			rng := rand.New(rand.NewSource(seed + 2 + int64(i)))
			if !sleepWithContext(t.Context(), time.Duration(rng.Intn(1000))*time.Microsecond) {
				errCh <- t.Context().Err()
				return
			}
			<-start

			offset := int64(0)
			size := int64(len(data))
			if i > 0 {
				offset = rng.Int63n(int64(len(data) - 1))
				maxSize := min(int64(256<<10), int64(len(data))-offset)
				size = 1 + rng.Int63n(maxSize)
			}

			reader, err := c.ReadSection(t.Context(), offset, size)
			if err != nil {
				errCh <- fmt.Errorf("reader %d open [%d,%d): %w", i, offset, offset+size, err)
				return
			}
			buf := make([]byte, 32<<10)
			got := make([]byte, 0, min(size, int64(cap(buf))))
			for {
				width := 1 + rng.Intn(len(buf))
				if rng.Intn(8) == 0 {
					runtime.Gosched()
				}
				n, readErr := reader.Read(buf[:width])
				if n > 0 {
					got = append(got, buf[:n]...)
				}
				if readErr == io.EOF {
					break
				}
				if readErr != nil {
					closeErr := reader.Close()
					errCh <- errors.Join(fmt.Errorf("reader %d read [%d,%d): %w", i, offset, offset+size, readErr), closeErr)
					return
				}
			}
			closeErr := reader.Close()
			if !bytes.Equal(got, data[offset:offset+size]) {
				errCh <- errors.Join(fmt.Errorf("reader %d received corrupt data for [%d,%d)", i, offset, offset+size), closeErr)
				return
			}
			errCh <- closeErr
		}(i)
	}

	close(start)
	readers.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("randomized scheduling failed with seed %d: %v", seed, err)
		}
	}

	// Reader zero covers the entire object. Once all readers finish, that full
	// coverage must have gone through exactly one successful Store handoff.
	waitFor(t, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.useStore && !c.storeActive
	})
	if !store.isFinalized() || store.writtenBytes() != len(data) {
		t.Fatalf("store finalized=%v bytes=%d, want %d", store.isFinalized(), store.writtenBytes(), len(data))
	}
	if cache.reclaimCount() != 1 {
		t.Fatalf("cache reclaims = %d, want 1", cache.reclaimCount())
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
}

type randomizedSource struct {
	data []byte
	seed int64
	open atomic.Int64
}

func (s *randomizedSource) ReadSection(ctx context.Context, offset, size int64, extents chan<- Extent) (io.ReadCloser, error) {
	sequence := s.open.Add(1)
	rng := rand.New(rand.NewSource(s.seed + sequence))
	if rng.Intn(4) == 0 {
		if !sleepWithContext(ctx, time.Duration(rng.Intn(100))*time.Microsecond) {
			return nil, ctx.Err()
		}
	}
	select {
	case extents <- Extent{End: int64(len(s.data))}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	end := min(offset+size, int64(len(s.data)))
	return &randomizedReadCloser{
		ctx:    ctx,
		reader: bytes.NewReader(s.data[offset:end]),
		rng:    rng,
	}, nil
}

type randomizedReadCloser struct {
	ctx    context.Context
	reader *bytes.Reader
	rng    *rand.Rand
}

func (r *randomizedReadCloser) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if r.rng.Intn(32) == 0 {
		return 0, nil
	}
	if r.rng.Intn(3) == 0 {
		if !sleepWithContext(r.ctx, time.Duration(r.rng.Intn(40))*time.Microsecond) {
			return 0, r.ctx.Err()
		}
	}

	maxRead := min(len(p), 1+r.rng.Intn(8<<10))
	n, err := r.reader.Read(p[:maxRead])
	if err == nil && r.reader.Len() == 0 && r.rng.Intn(2) == 0 {
		// Exercise both legal forms of completing a Reader: returning the final
		// bytes with nil, and returning them together with EOF.
		err = io.EOF
	}
	return n, err
}

func (r *randomizedReadCloser) Close() error { return nil }

func sleepWithContext(ctx context.Context, delay time.Duration) bool {
	if delay <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(delay)
	defer func() {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}
