package tiered

import (
	"errors"
	"fmt"
	"io"
)

const maxConsecutiveEmptyReads = 100

func (c *PassiveCache) runUpstream(u *upstream) {
	defer c.wg.Done()
	defer u.destroy()

	buf := make([]byte, c.bufferSize)
	emptyReads := 0
	for {
		c.mu.Lock()
		if c.closed || c.terminalErr != nil || u.destroyed || u.offset >= u.end {
			complete := !u.destroyed && u.offset >= u.end && c.terminalErr == nil && !c.closed
			c.mu.Unlock()
			if complete {
				c.finishUpstream(u)
			}
			return
		}
		start := u.offset
		end := u.end
		c.mu.Unlock()

		want := min(int64(len(buf)), end-start)
		n, readErr := u.reader.Read(buf[:int(want)])
		if err := validateReadCount(n, int(want)); err != nil {
			c.failUpstream(u, err)
			return
		}

		if n > 0 {
			if !c.processFragment(u, start, n, buf[:n]) {
				return
			}
			emptyReads = 0
			c.scheduler.upstreamFragment(u, n)
		} else if readErr == nil {
			emptyReads++
			if emptyReads >= maxConsecutiveEmptyReads {
				c.failUpstream(u, io.ErrNoProgress)
				return
			}
		}

		if readErr == nil {
			continue
		}

		c.mu.Lock()
		destroyed := u.destroyed || c.closed || c.terminalErr != nil
		complete := u.offset >= u.end
		c.mu.Unlock()
		if destroyed {
			return
		}
		if complete {
			c.finishUpstream(u)
			return
		}
		if errors.Is(readErr, io.EOF) {
			// EOF before the provider's requested size is authoritative evidence
			// of the object end. EOF exactly at the requested size never reaches
			// this branch because complete is handled above.
			if !c.discoverExtent(u.offset) {
				return
			}
			c.failUpstream(u, io.ErrUnexpectedEOF)
			return
		}
		c.failUpstream(u, fmt.Errorf("tiered: read upstream: %w", readErr))
		return
	}
}

func (c *PassiveCache) processFragment(u *upstream, start int64, n int, buf []byte) bool {
	c.storageMu.Lock()
	c.mu.Lock()
	if c.closed || c.terminalErr != nil || c.useStore || u.destroyed || u.offset != start {
		c.mu.Unlock()
		c.storageMu.Unlock()
		return false
	}
	end := min(start+int64(n), u.end)
	if end <= start {
		c.mu.Unlock()
		c.storageMu.Unlock()
		return true
	}
	buf = buf[:int(end-start)]
	missing := c.cached.subtract(start, end)
	c.mu.Unlock()

	for _, r := range missing {
		part := buf[int(r.start-start):int(r.end-start)]
		written, err := c.cache.WriteAt(part, r.start)
		if err == nil && written != len(part) {
			err = io.ErrShortWrite
		}
		if err == nil && (written < 0 || written > len(part)) {
			err = fmt.Errorf("tiered: invalid cache write count %d for buffer length %d", written, len(part))
		}
		if err != nil {
			c.storageMu.Unlock()
			c.terminate(fmt.Errorf("tiered: write cache at %d: %w", r.start, err))
			return false
		}
	}

	if c.prefixSinks != nil {
		c.storageMu.Unlock()
		for _, r := range missing {
			part := buf[int(r.start-start):int(r.end-start)]
			if err := c.prefixSinks.writeFragment(r.start, part); err != nil {
				c.terminate(err)
				return false
			}
		}
		c.storageMu.Lock()
	}

	c.mu.Lock()
	if c.closed || c.terminalErr != nil || c.useStore || u.destroyed {
		c.mu.Unlock()
		c.storageMu.Unlock()
		return false
	}
	c.cached.add(start, end)
	u.offset = end
	c.scheduler.signalFragmentLocked(start, end)
	c.maybeStartStoreLocked()
	c.mu.Unlock()
	c.storageMu.Unlock()
	return true
}

func (c *PassiveCache) discoverExtent(end int64) bool {
	c.mu.Lock()
	if c.closed || c.terminalErr != nil {
		c.mu.Unlock()
		return false
	}
	if c.extentKnown {
		conflict := c.extentEnd != end
		knownEnd := c.extentEnd
		c.mu.Unlock()
		if conflict {
			c.terminate(fmt.Errorf("tiered: extent changed from %d to %d: %w", knownEnd, end, ErrExtentConflict))
			return false
		}
		return true
	}
	if len(c.cached.ranges) > 0 && c.cached.ranges[len(c.cached.ranges)-1].end > end {
		c.mu.Unlock()
		c.terminate(fmt.Errorf("tiered: extent %d excludes cached bytes: %w", end, ErrExtentConflict))
		return false
	}
	c.extentKnown = true
	c.extentEnd = end
	c.scheduler.signalAllLocked()
	c.maybeStartStoreLocked()
	c.mu.Unlock()
	return true
}

func (c *PassiveCache) finishUpstream(u *upstream) {
	c.mu.Lock()
	if _, ok := c.upstreams[u]; ok {
		delete(c.upstreams, u)
		c.refreshActivityLocked()
	}
	c.mu.Unlock()
	c.scheduler.requestReconcile()
}

func (c *PassiveCache) failUpstream(u *upstream, readErr error) {
	c.mu.Lock()
	_, active := c.upstreams[u]
	if active {
		delete(c.upstreams, u)
		c.refreshActivityLocked()
	}
	u.destroyed = true

	if active && c.terminalErr == nil && !c.closed {
		start := u.offset
		end := u.end
		for d := range c.downstreams {
			overlapStart := max(d.offset, start)
			overlapEnd := min(d.end, end)
			if c.extentKnown {
				// A whole-object reader opened before extent discovery extends
				// beyond EOF by construction. Only the requested section within
				// the authoritative extent can be failed by this upstream.
				overlapEnd = min(overlapEnd, c.extentEnd)
			}
			if overlapStart < overlapEnd && len(c.cached.subtract(overlapStart, overlapEnd)) > 0 {
				c.failDownstreamLocked(d, readErr)
			}
		}
	}
	c.mu.Unlock()
	c.scheduler.requestReconcile()
}
