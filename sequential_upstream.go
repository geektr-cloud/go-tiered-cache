package tiered

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
)

type sequentialUpstream struct {
	cache  *SequentialCache
	ctx    context.Context
	cancel context.CancelFunc

	closeOnce sync.Once
	mu        sync.Mutex
	reader    io.ReadCloser
	destroyed bool

	// offset is the next position to consume from Source. Only the upstream
	// goroutine accesses it after Open returns.
	offset int64
}

func (u *sequentialUpstream) installReader(reader io.ReadCloser) bool {
	u.mu.Lock()
	if u.destroyed {
		u.mu.Unlock()
		if err := reader.Close(); err != nil {
			u.cache.recordSequentialCleanupError(err)
		}
		return false
	}
	u.reader = reader
	u.mu.Unlock()
	return true
}

func (u *sequentialUpstream) destroy() {
	u.closeOnce.Do(func() {
		u.cancel()
		u.mu.Lock()
		u.destroyed = true
		reader := u.reader
		u.mu.Unlock()
		if reader != nil {
			if err := reader.Close(); err != nil {
				u.cache.recordSequentialCleanupError(err)
			}
		}
	})
}

func (c *SequentialCache) ensureSequentialUpstreamLocked() {
	if c.upstream != nil || c.closed || c.terminalErr != nil || c.useStore {
		return
	}
	if c.extentKnown && c.cachedEnd >= c.extentEnd {
		return
	}

	ctx, cancel := context.WithCancel(c.ctx)
	u := &sequentialUpstream{cache: c, ctx: ctx, cancel: cancel}
	c.upstream = u
	c.refreshSequentialActivityLocked()
	c.wg.Add(1)
	go c.runSequentialUpstream(u)
}

func (c *SequentialCache) runSequentialUpstream(u *sequentialUpstream) {
	defer c.wg.Done()
	defer c.finishSequentialUpstream(u)
	defer u.destroy()

	reader, err := c.source.Open(u.ctx, c.extents)
	if err != nil {
		if reader != nil {
			if closeErr := reader.Close(); closeErr != nil {
				c.recordSequentialCleanupError(closeErr)
			}
		}
		c.failSequentialUpstream(u, fmt.Errorf("tiered: open sequential upstream: %w", err))
		return
	}
	if reader == nil {
		c.failSequentialUpstream(u, errors.New("tiered: open sequential upstream: nil reader"))
		return
	}
	if !u.installReader(reader) {
		return
	}

	buf := make([]byte, c.bufferSize)
	emptyReads := 0
	for {
		c.mu.Lock()
		if c.closed || c.terminalErr != nil || c.useStore || c.upstream != u {
			c.mu.Unlock()
			return
		}
		want := int64(len(buf))
		if c.extentKnown {
			remaining := c.extentEnd - u.offset
			if remaining <= 0 {
				c.mu.Unlock()
				return
			}
			want = min(want, remaining)
		}
		c.mu.Unlock()

		start := u.offset
		n, readErr := reader.Read(buf[:int(want)])
		if err := validateReadCount(n, int(want)); err != nil {
			c.failSequentialUpstream(u, err)
			return
		}

		if n > 0 {
			if !c.processSequentialFragment(u, start, buf[:n]) {
				return
			}
			emptyReads = 0
		} else if readErr == nil {
			emptyReads++
			if emptyReads >= maxConsecutiveEmptyReads {
				c.failSequentialUpstream(u, io.ErrNoProgress)
				return
			}
		}

		if readErr == nil {
			continue
		}

		c.mu.Lock()
		active := !c.closed && c.terminalErr == nil && !c.useStore && c.upstream == u
		c.mu.Unlock()
		if !active {
			return
		}
		if errors.Is(readErr, io.EOF) {
			c.setSequentialExtent(u.offset)
			return
		}
		c.failSequentialUpstream(u, fmt.Errorf("tiered: read sequential upstream: %w", readErr))
		return
	}
}

func (c *SequentialCache) processSequentialFragment(u *sequentialUpstream, start int64, buf []byte) bool {
	c.storageMu.Lock()
	c.mu.Lock()
	if c.closed || c.terminalErr != nil || c.useStore || c.upstream != u || u.offset != start {
		c.mu.Unlock()
		c.storageMu.Unlock()
		return false
	}
	if start > c.cachedEnd {
		c.mu.Unlock()
		c.storageMu.Unlock()
		c.terminateSequential(errors.New("tiered: non-contiguous sequential cache"))
		return false
	}

	end := start + int64(len(buf))
	writeStart := max(start, c.cachedEnd)
	shouldWrite := end > writeStart
	c.mu.Unlock()

	if shouldWrite {
		part := buf[int(writeStart-start):int(end-start)]
		written, err := c.cache.WriteAt(part, writeStart)
		if err == nil && written != len(part) {
			err = io.ErrShortWrite
		}
		if err == nil && (written < 0 || written > len(part)) {
			err = fmt.Errorf("tiered: invalid cache write count %d for buffer length %d", written, len(part))
		}
		if err != nil {
			c.storageMu.Unlock()
			c.terminateSequential(fmt.Errorf("tiered: write cache at %d: %w", writeStart, err))
			return false
		}

		if c.prefixSinks != nil {
			c.storageMu.Unlock()
			if err := c.prefixSinks.writeFragment(writeStart, part); err != nil {
				c.terminateSequential(err)
				return false
			}
			c.storageMu.Lock()
		}
	}

	c.mu.Lock()
	if c.closed || c.terminalErr != nil || c.useStore || c.upstream != u {
		c.mu.Unlock()
		c.storageMu.Unlock()
		return false
	}
	advanced := end > c.cachedEnd
	if advanced {
		c.cachedEnd = end
		c.signalSequentialLocked()
	}
	u.offset = end
	c.maybeStartSequentialStoreLocked()
	c.mu.Unlock()
	c.storageMu.Unlock()
	return true
}

func (c *SequentialCache) finishSequentialUpstream(u *sequentialUpstream) {
	c.mu.Lock()
	if c.upstream == u {
		c.upstream = nil
		c.refreshSequentialActivityLocked()
	}
	c.signalSequentialLocked()
	c.mu.Unlock()
}

func (c *SequentialCache) failSequentialUpstream(u *sequentialUpstream, err error) {
	c.mu.Lock()
	if c.upstream != u {
		c.mu.Unlock()
		return
	}
	c.upstream = nil
	c.refreshSequentialActivityLocked()
	if c.terminalErr == nil && !c.closed {
		for d := range c.downstreams {
			c.failSequentialDownstreamLocked(d, err)
		}
	}
	c.signalSequentialLocked()
	c.mu.Unlock()
}
