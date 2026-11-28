package tiered

import (
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"sync"
)

// prefixSinkGroup broadcasts one contiguous object prefix to a fixed set of
// synchronous writers. Source buffers are used whenever possible; pending
// intervals are backed by the Cache and require no fragment-sized copies.
type prefixSinkGroup struct {
	cache      Cache
	storageMu  *sync.RWMutex
	bufferSize int
	sinks      []io.Writer

	mu      sync.Mutex
	next    int64
	pending intervalSet
	buf     []byte
}

func newPrefixSinkGroup(cache Cache, storageMu *sync.RWMutex, bufferSize int, sinks []io.Writer) (*prefixSinkGroup, error) {
	if len(sinks) == 0 {
		return nil, nil
	}
	for i, sink := range sinks {
		if sink == nil {
			return nil, fmt.Errorf("tiered: nil prefix sink at index %d", i)
		}
	}
	return &prefixSinkGroup{
		cache:      cache,
		storageMu:  storageMu,
		bufferSize: bufferSize,
		sinks:      slices.Clone(sinks),
	}, nil
}

// writeFragment accepts a newly cached interval and its source bytes. Calls
// made by concurrent upstreams are serialized so every Sink observes the same
// byte sequence. The caller must not hold storageMu or the host cache lock.
func (g *prefixSinkGroup) writeFragment(start int64, fragment []byte) error {
	if g == nil || len(fragment) == 0 {
		return nil
	}
	if start < 0 || int64(len(fragment)) > math.MaxInt64-start {
		return fmt.Errorf("tiered: invalid prefix sink fragment at %d: %w", start, ErrInvalidRange)
	}

	g.mu.Lock()
	defer g.mu.Unlock()
	end := start + int64(len(fragment))
	if end <= g.next {
		return nil
	}
	if start > g.next {
		g.pending.add(start, end)
		return nil
	}
	if start < g.next {
		fragment = fragment[g.next-start:]
		start = g.next
	}
	if err := g.broadcast(start, fragment); err != nil {
		return err
	}
	g.next = start + int64(len(fragment))
	return g.drainPending()
}

// drainPending reads only intervals that could not be served directly from a
// Source buffer. Each Cache read is protected, while Sink calls run outside
// storageMu so arbitrary writers never execute under a host lock.
func (g *prefixSinkGroup) drainPending() error {
	for len(g.pending.ranges) > 0 {
		r := g.pending.ranges[0]
		if r.end <= g.next {
			g.pending.ranges = g.pending.ranges[1:]
			continue
		}
		if r.start > g.next {
			return nil
		}
		for g.next < r.end {
			want := min(int64(g.bufferSize), r.end-g.next)
			if g.buf == nil {
				g.buf = make([]byte, g.bufferSize)
			}
			part := g.buf[:int(want)]
			g.storageMu.RLock()
			n, readErr := g.cache.ReadAt(part, g.next)
			g.storageMu.RUnlock()
			if err := validateReadCount(n, int(want)); err != nil {
				return err
			}
			if readErr != nil && !(n == int(want) && errors.Is(readErr, io.EOF)) {
				return fmt.Errorf("tiered: read cache for prefix sinks at %d: %w", g.next, readErr)
			}
			if n != int(want) {
				return fmt.Errorf("tiered: read cache for prefix sinks at %d: %w", g.next, io.ErrUnexpectedEOF)
			}
			if err := g.broadcast(g.next, part[:n]); err != nil {
				return err
			}
			g.next += int64(n)
		}
		g.pending.ranges = g.pending.ranges[1:]
	}
	return nil
}

func (g *prefixSinkGroup) broadcast(offset int64, p []byte) error {
	for i, sink := range g.sinks {
		n, err := sink.Write(p)
		if err == nil && n != len(p) {
			err = io.ErrShortWrite
		}
		if err == nil && (n < 0 || n > len(p)) {
			err = fmt.Errorf("tiered: invalid prefix sink write count %d for buffer length %d", n, len(p))
		}
		if err != nil {
			return fmt.Errorf("tiered: write prefix sink %d at %d: %w", i, offset, err)
		}
	}
	return nil
}
