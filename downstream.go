package tiered

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
)

type compatibleSequentialReader struct {
	io.ReadCloser
}

func (r *compatibleSequentialReader) Read(p []byte) (int, error) {
	n, err := r.ReadCloser.Read(p)
	if err == io.ErrUnexpectedEOF {
		err = io.EOF
	}
	return n, err
}

type downstream struct {
	cache *PassiveCache
	ctx   context.Context

	offset int64
	end    int64

	readMu     sync.Mutex
	notify     chan struct{}
	stopCancel func() bool
	err        error
	cancelled  bool
	finished   bool
}

func (d *downstream) Read(p []byte) (int, error) {
	d.readMu.Lock()
	defer d.readMu.Unlock()

	c := d.cache
	for {
		if err := d.ctx.Err(); err != nil {
			d.closeWithError(err)
			return 0, err
		}

		c.storageMu.RLock()
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			c.storageMu.RUnlock()
			return 0, ErrClosed
		}
		if c.terminalErr != nil {
			err := c.terminalErr
			c.mu.Unlock()
			c.storageMu.RUnlock()
			return 0, err
		}
		if d.cancelled {
			err := d.err
			if err == nil {
				err = ErrClosed
			}
			c.mu.Unlock()
			c.storageMu.RUnlock()
			return 0, err
		}
		if d.offset == d.end {
			_, active := c.downstreams[d]
			needsReconcile := active && !c.useStore
			d.finished = true
			c.deactivateDownstreamLocked(d)
			c.mu.Unlock()
			c.storageMu.RUnlock()
			if needsReconcile {
				c.requestReconcile()
			}
			return 0, io.EOF
		}

		if c.extentKnown && d.offset >= c.extentEnd {
			// A reader opened before the extent was discovered may extend past
			// EOF. This remains its own UnexpectedEOF even after Store handoff.
			err := d.err
			if err == nil {
				err = io.ErrUnexpectedEOF
			}
			c.failDownstreamLocked(d, err)
			c.mu.Unlock()
			c.storageMu.RUnlock()
			return 0, err
		}

		var source io.ReaderAt
		available := int64(0)
		if c.useStore {
			source = c.store
			available = min(d.end, c.extentEnd) - d.offset
		} else if cachedEnd, ok := c.cached.containing(d.offset); ok {
			source = c.cache
			available = min(cachedEnd, d.end) - d.offset
		}

		if source == nil {
			if d.err != nil {
				err := d.err
				c.mu.Unlock()
				c.storageMu.RUnlock()
				return 0, err
			}
			changed := c.changed
			c.mu.Unlock()
			c.storageMu.RUnlock()
			select {
			case <-d.notify:
			case <-changed:
			case <-d.ctx.Done():
				err := d.ctx.Err()
				d.closeWithError(err)
				return 0, err
			case <-c.done:
				return 0, ErrClosed
			}
			continue
		}

		if len(p) == 0 {
			c.mu.Unlock()
			c.storageMu.RUnlock()
			return 0, nil
		}
		want := min(int64(len(p)), available)
		offset := d.offset
		c.mu.Unlock()

		n, readErr := source.ReadAt(p[:int(want)], offset)
		var storageErr error
		if err := validateReadCount(n, int(want)); err != nil {
			storageErr = err
		} else if readErr != nil && !(n == int(want) && errors.Is(readErr, io.EOF)) {
			storageErr = fmt.Errorf("tiered: read storage at %d: %w", offset, readErr)
		} else if n != int(want) {
			storageErr = fmt.Errorf("tiered: read storage at %d: %w", offset, io.ErrUnexpectedEOF)
		}

		c.mu.Lock()
		if n > 0 && n <= int(want) {
			d.offset += int64(n)
		}
		_, active := c.downstreams[d]
		needsReconcile := false
		if d.offset == d.end && storageErr == nil {
			d.finished = true
			c.deactivateDownstreamLocked(d)
			needsReconcile = active && !c.useStore
		} else if active && storageErr == nil && !c.useStore {
			needsReconcile = !c.cached.contains(d.offset)
		}
		c.mu.Unlock()
		c.storageMu.RUnlock()

		if storageErr != nil {
			c.terminate(storageErr)
			if n < 0 || n > int(want) {
				return 0, storageErr
			}
			return n, storageErr
		}
		if needsReconcile {
			c.requestReconcile()
		}
		return n, nil
	}
}

func (d *downstream) Close() error {
	d.closeWithError(ErrClosed)
	return nil
}

func (d *downstream) closeWithError(err error) {
	if err == nil {
		err = ErrClosed
	}
	c := d.cache
	c.mu.Lock()
	_, active := c.downstreams[d]
	needsReconcile := active && !c.useStore
	if !d.finished {
		d.cancelled = true
		if d.err == nil {
			d.err = err
		}
		c.deactivateDownstreamLocked(d)
	}
	c.mu.Unlock()
	if needsReconcile {
		c.requestReconcile()
	}
}
