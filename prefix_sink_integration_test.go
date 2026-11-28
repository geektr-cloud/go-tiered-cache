package tiered

import (
	"bytes"
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"errors"
	"hash"
	"io"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/geektr-cloud/go-tiered-cache/adapters/digest"
)

func TestPassivePrefixDigestsAtEOF(t *testing.T) {
	data := bytes.Repeat([]byte("passive-prefix-digests-"), 4096)
	sha1Sink := digest.NewSHA1()
	sha256Sink := digest.NewSHA256()
	store := newAferoStore(t)
	c, _ := newTestCache(t, Config{
		Source:      &staticSource{data: data, reportExtent: true},
		Store:       store,
		BufferSize:  317,
		PrefixSinks: []io.Writer{sha1Sink, sha256Sink},
	})
	reader, err := c.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	got, err := readAll(t, reader)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("Read = %d bytes, %v", len(got), err)
	}
	assertDigests(t, data, sha1Sink, sha256Sink)
}

func TestSequentialPrefixDigestsAtEOF(t *testing.T) {
	data := bytes.Repeat([]byte("sequential-prefix-digests-"), 4096)
	sha1Sink := digest.NewSHA1()
	sha256Sink := digest.NewSHA256()
	store := newAferoStore(t)
	c, _ := newSequentialTestCache(t, SequentialConfig{
		Source:      &staticSequentialSource{data: data, reportExtent: true},
		Store:       store,
		BufferSize:  317,
		PrefixSinks: []io.Writer{sha1Sink, sha256Sink},
	})
	reader, err := c.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	got, err := readAll(t, reader)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("Read = %d bytes, %v", len(got), err)
	}
	assertDigests(t, data, sha1Sink, sha256Sink)
}

func TestPassivePrefixSinksConcurrentScheduling(t *testing.T) {
	data := make([]byte, 256<<10)
	for i := range data {
		data[i] = byte(i*17 + 3)
	}
	first := &recordingPrefixSink{}
	second := &recordingPrefixSink{}
	c, _ := newTestCache(t, Config{
		Source:      &randomizedSource{data: data, seed: 99},
		BufferSize:  1021,
		PrefixSinks: []io.Writer{first, second},
	})

	const readers = 24
	start := make(chan struct{})
	errCh := make(chan error, readers)
	var wg sync.WaitGroup
	for i := 0; i < readers; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			offset := int64((i * 7919) % len(data))
			size := int64(len(data)) - offset
			reader, err := c.ReadSection(t.Context(), offset, size)
			if err != nil {
				errCh <- err
				return
			}
			got, err := readAll(t, reader)
			if err == nil && !bytes.Equal(got, data[offset:]) {
				err = errors.New("downstream data mismatch")
			}
			errCh <- err
		}()
	}
	close(start)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatal(err)
		}
	}

	reader, err := c.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readAll(t, reader); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(first.Bytes(), data) || !bytes.Equal(second.Bytes(), data) {
		t.Fatal("concurrent PassiveCache prefix digest data mismatch")
	}
}

func TestPrefixSinksWaitForObjectStart(t *testing.T) {
	data := []byte("0123456789")
	sink := &recordingPrefixSink{}
	c, _ := newTestCache(t, Config{
		Source:      &staticSource{data: data, reportExtent: true},
		BufferSize:  2,
		PrefixSinks: []io.Writer{sink},
	})
	reader, err := c.ReadSection(t.Context(), 5, 2)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := readAll(t, reader); err != nil || string(got) != "56" {
		t.Fatalf("section = %q, %v", got, err)
	}
	if sink.Len() != 0 || sink.writes != 0 {
		t.Fatalf("Sink started without byte zero: %q", sink.Bytes())
	}
	reader, err = c.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readAll(t, reader); err != nil {
		t.Fatal(err)
	}
	if sink.String() != string(data) {
		t.Fatalf("Sink data = %q, want %q", sink.String(), data)
	}
}

func TestSequentialPrefixSinkDoesNotRepeatAfterReopen(t *testing.T) {
	data := bytes.Repeat([]byte("restart-prefix-"), 100)
	var calls atomic.Int64
	firstStarted := make(chan struct{})
	firstAllow := make(chan struct{})
	source := sequentialSourceFunc(func(ctx context.Context, _ chan<- Extent) (io.ReadCloser, error) {
		if calls.Add(1) == 1 {
			close(firstStarted)
			return &pacedSequentialReader{ctx: ctx, data: data, chunk: 32, allow: firstAllow}, nil
		}
		return io.NopCloser(bytes.NewReader(data)), nil
	})
	sink := &recordingPrefixSink{}
	c, _ := newSequentialTestCache(t, SequentialConfig{
		Source:      source,
		BufferSize:  32,
		PrefixSinks: []io.Writer{sink},
	})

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
	if !bytes.Equal(sink.Bytes(), data[:32]) {
		t.Fatalf("initial Sink prefix = %q, want %q", sink.Bytes(), data[:32])
	}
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
		t.Fatalf("reopened read: %d bytes, %v", len(got), err)
	}
	if calls.Load() != 2 || !bytes.Equal(sink.Bytes(), data) {
		t.Fatalf("calls = %d, Sink bytes = %d; want 2 and %d", calls.Load(), sink.Len(), len(data))
	}
}

func TestPrefixDigestEmptyObject(t *testing.T) {
	sha256Sink := digest.NewSHA256()
	c, _ := newTestCache(t, Config{
		Source:      &staticSource{},
		PrefixSinks: []io.Writer{sha256Sink},
	})
	reader, err := c.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if got, err := readAll(t, reader); err != nil || len(got) != 0 {
		t.Fatalf("empty Read = %q, %v", got, err)
	}
	expected := sha256.Sum256(nil)
	if got := sha256Sink.Sum(nil); !bytes.Equal(got, expected[:]) {
		t.Fatalf("empty SHA-256 = %x, want %x", got, expected)
	}
}

func TestPrefixSinkErrors(t *testing.T) {
	sentinel := errors.New("sink failure")
	for _, test := range []struct {
		name string
		open func(io.Writer) (io.ReadCloser, error)
	}{
		{
			name: "passive",
			open: func(sink io.Writer) (io.ReadCloser, error) {
				c, err := New(Config{Source: &staticSource{data: []byte("data")}, Cache: newAferoCache(t), PrefixSinks: []io.Writer{sink}})
				if err != nil {
					return nil, err
				}
				t.Cleanup(func() {
					if closeErr := c.Close(); !errors.Is(closeErr, sentinel) {
						t.Errorf("Close error = %v, want sentinel", closeErr)
					}
				})
				return c.Read(t.Context())
			},
		},
		{
			name: "sequential",
			open: func(sink io.Writer) (io.ReadCloser, error) {
				c, err := NewSequential(SequentialConfig{Source: &staticSequentialSource{data: []byte("data")}, Cache: newAferoCache(t), PrefixSinks: []io.Writer{sink}})
				if err != nil {
					return nil, err
				}
				closeSequentialOnCleanup(t, c, sentinel)
				return c.Read(t.Context())
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			reader, err := test.open(writerFunc(func([]byte) (int, error) { return 0, sentinel }))
			if err != nil {
				t.Fatal(err)
			}
			_, err = readAll(t, reader)
			if !errors.Is(err, sentinel) {
				t.Fatalf("Read error = %v, want sentinel", err)
			}
		})
	}
}

func TestPrefixSinkNilRejected(t *testing.T) {
	if _, err := New(Config{Source: &staticSource{}, Cache: newAferoCache(t), PrefixSinks: []io.Writer{nil}}); err == nil {
		t.Fatal("PassiveCache accepted nil PrefixSink")
	}
	if _, err := NewSequential(SequentialConfig{Source: &staticSequentialSource{}, Cache: newAferoCache(t), PrefixSinks: []io.Writer{nil}}); err == nil {
		t.Fatal("SequentialCache accepted nil PrefixSink")
	}
}

func assertDigests(t *testing.T, data []byte, sha1Sink, sha256Sink hash.Hash) {
	t.Helper()
	wantSHA1 := sha1.Sum(data)
	wantSHA256 := sha256.Sum256(data)
	if got := sha1Sink.Sum(nil); !bytes.Equal(got, wantSHA1[:]) {
		t.Fatalf("SHA-1 = %x, want %x", got, wantSHA1)
	}
	if got := sha256Sink.Sum(nil); !bytes.Equal(got, wantSHA256[:]) {
		t.Fatalf("SHA-256 = %x, want %x", got, wantSHA256)
	}
}
