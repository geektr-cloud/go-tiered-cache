package tiered

import (
	"bytes"
	"errors"
	"io"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
)

type recordingPrefixSink struct {
	bytes.Buffer
	writes int
}

func (s *recordingPrefixSink) Write(p []byte) (int, error) {
	s.writes++
	return s.Buffer.Write(p)
}

type countingPrefixCache struct {
	*aferoCache
	reads atomic.Int64
}

func (c *countingPrefixCache) ReadAt(p []byte, offset int64) (int, error) {
	c.reads.Add(1)
	return c.aferoCache.ReadAt(p, offset)
}

func TestPrefixSinkGroupCatchUpAndSourceFanout(t *testing.T) {
	cache := &countingPrefixCache{aferoCache: newAferoCache(t)}
	var storageMu sync.RWMutex
	first := &recordingPrefixSink{}
	second := &recordingPrefixSink{}
	group, err := newPrefixSinkGroup(cache, &storageMu, 2, []io.Writer{first, second})
	if err != nil {
		t.Fatal(err)
	}
	submit := func(start int64, fragment []byte) {
		t.Helper()
		storageMu.Lock()
		if _, err := cache.WriteAt(fragment, start); err != nil {
			storageMu.Unlock()
			t.Fatal(err)
		}
		storageMu.Unlock()
		if err := group.writeFragment(start, fragment); err != nil {
			t.Fatal(err)
		}
	}

	submit(3, []byte("345"))
	if first.Len() != 0 || second.Len() != 0 {
		t.Fatal("Sink started before object byte zero")
	}
	submit(0, []byte("012"))
	if got := cache.reads.Load(); got != 2 {
		t.Fatalf("Cache reads after catch-up = %d, want two small chunks", got)
	}
	if first.String() != "012345" || second.String() != "012345" {
		t.Fatalf("caught-up data = %q and %q", first.String(), second.String())
	}

	submit(6, []byte("678"))
	if got := cache.reads.Load(); got != 2 {
		t.Fatalf("Source fanout caused Cache reads, total = %d", got)
	}
	submit(4, []byte("45678"))
	submit(8, []byte("89"))
	if first.String() != "0123456789" || second.String() != "0123456789" {
		t.Fatalf("final data = %q and %q", first.String(), second.String())
	}
	if got := cache.reads.Load(); got != 2 {
		t.Fatalf("duplicate fragment caused Cache reads, total = %d", got)
	}
}

func TestPrefixSinkGroupConcurrentFragments(t *testing.T) {
	data := make([]byte, 4096)
	for i := range data {
		data[i] = byte(i*31 + 7)
	}
	cache := newAferoCache(t)
	var storageMu sync.RWMutex
	first := &recordingPrefixSink{}
	second := &recordingPrefixSink{}
	group, err := newPrefixSinkGroup(cache, &storageMu, 37, []io.Writer{first, second})
	if err != nil {
		t.Fatal(err)
	}

	type fragment struct {
		start int64
		end   int64
	}
	fragments := make([]fragment, 0, 64)
	for start := int64(0); start < int64(len(data)); {
		end := min(start+64, int64(len(data)))
		fragments = append(fragments, fragment{start: start, end: end})
		start = end
	}
	rng := rand.New(rand.NewSource(42))
	rng.Shuffle(len(fragments), func(i, j int) { fragments[i], fragments[j] = fragments[j], fragments[i] })

	start := make(chan struct{})
	errCh := make(chan error, len(fragments))
	var wg sync.WaitGroup
	for _, fragment := range fragments {
		fragment := fragment
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			part := data[fragment.start:fragment.end]
			storageMu.Lock()
			_, err := cache.WriteAt(part, fragment.start)
			storageMu.Unlock()
			if err == nil {
				err = group.writeFragment(fragment.start, part)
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
	if !bytes.Equal(first.Bytes(), data) || !bytes.Equal(second.Bytes(), data) {
		t.Fatal("concurrent fragments produced a corrupt prefix")
	}
	if group.next != int64(len(data)) || len(group.pending.ranges) != 0 {
		t.Fatalf("next = %d pending = %v", group.next, group.pending.ranges)
	}
}

func TestPrefixSinkGroupFailures(t *testing.T) {
	t.Run("writer error", func(t *testing.T) {
		sentinel := errors.New("sink failed")
		cache := newAferoCache(t)
		var storageMu sync.RWMutex
		group, err := newPrefixSinkGroup(cache, &storageMu, 4, []io.Writer{writerFunc(func([]byte) (int, error) {
			return 0, sentinel
		})})
		if err != nil {
			t.Fatal(err)
		}
		if err := group.writeFragment(0, []byte("data")); !errors.Is(err, sentinel) {
			t.Fatalf("error = %v, want sentinel", err)
		}
	})

	t.Run("short writer", func(t *testing.T) {
		cache := newAferoCache(t)
		var storageMu sync.RWMutex
		group, err := newPrefixSinkGroup(cache, &storageMu, 4, []io.Writer{writerFunc(func(p []byte) (int, error) {
			return len(p) - 1, nil
		})})
		if err != nil {
			t.Fatal(err)
		}
		if err := group.writeFragment(0, []byte("data")); !errors.Is(err, io.ErrShortWrite) {
			t.Fatalf("error = %v, want short write", err)
		}
	})

	t.Run("cache read error during catch-up", func(t *testing.T) {
		sentinel := errors.New("cache read failed")
		cache := newAferoCache(t)
		var storageMu sync.RWMutex
		group, err := newPrefixSinkGroup(cache, &storageMu, 4, []io.Writer{&recordingPrefixSink{}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := cache.WriteAt([]byte("later"), 4); err != nil {
			t.Fatal(err)
		}
		if err := group.writeFragment(4, []byte("later")); err != nil {
			t.Fatal(err)
		}
		if _, err := cache.WriteAt([]byte("zero"), 0); err != nil {
			t.Fatal(err)
		}
		cache.readErr = sentinel
		if err := group.writeFragment(0, []byte("zero")); !errors.Is(err, sentinel) {
			t.Fatalf("error = %v, want sentinel", err)
		}
	})
}

func TestPrefixSinkGroupConfiguration(t *testing.T) {
	cache := newAferoCache(t)
	var storageMu sync.RWMutex
	group, err := newPrefixSinkGroup(cache, &storageMu, 4, nil)
	if err != nil || group != nil {
		t.Fatalf("empty group = %+v, %v", group, err)
	}
	if _, err := newPrefixSinkGroup(cache, &storageMu, 4, []io.Writer{nil}); err == nil {
		t.Fatal("nil Sink was accepted")
	}

	first := &recordingPrefixSink{}
	second := &recordingPrefixSink{}
	sinks := []io.Writer{first}
	group, err = newPrefixSinkGroup(cache, &storageMu, 4, sinks)
	if err != nil {
		t.Fatal(err)
	}
	sinks[0] = second
	if err := group.writeFragment(0, []byte("data")); err != nil {
		t.Fatal(err)
	}
	if first.String() != "data" || second.Len() != 0 {
		t.Fatal("Sink configuration was not cloned")
	}
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }
