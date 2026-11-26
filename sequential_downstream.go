package tiered

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
)

type sequentialDownstream struct {
	cache *SequentialCache
	ctx   context.Context

	readMu     sync.Mutex
	offset     int64
	stopCancel func() bool
	err        error
	cancelled  bool
	finished   bool
}

func (d *sequentialDownstream) Read(p []byte) (int, error) {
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
		if c.extentKnown && d.offset == c.extentEnd {
			d.finished = true
			c.deactivateSequentialDownstreamLocked(d)
			c.mu.Unlock()
			c.storageMu.RUnlock()
			c.stopSequentialUpstreamIfIdle()
			return 0, io.EOF
		}
		if len(p) == 0 {
			c.mu.Unlock()
			c.storageMu.RUnlock()
			return 0, nil
		}

		var source io.ReaderAt
		var available int64
		if c.useStore {
			source = c.store
			available = c.extentEnd - d.offset
		} else if d.offset < c.cachedEnd {
			source = c.cache
			available = c.cachedEnd - d.offset
		}

		if source == nil {
			if c.upstream == nil && (!c.extentKnown || c.cachedEnd < c.extentEnd) {
				c.ensureSequentialUpstreamLocked()
			}
			changed := c.changed
			c.mu.Unlock()
			c.storageMu.RUnlock()
			select {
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
		c.mu.Unlock()
		c.storageMu.RUnlock()

		if storageErr != nil {
			c.terminateSequential(storageErr)
			if n < 0 || n > int(want) {
				return 0, storageErr
			}
			return n, storageErr
		}
		return n, nil
	}
}

func (d *sequentialDownstream) Close() error {
	d.closeWithError(ErrClosed)
	return nil
}

func (d *sequentialDownstream) closeWithError(err error) {
	if err == nil {
		err = ErrClosed
	}
	c := d.cache
	c.mu.Lock()
	if !d.finished {
		d.cancelled = true
		if d.err == nil {
			d.err = err
		}
		c.deactivateSequentialDownstreamLocked(d)
	}
	c.mu.Unlock()
	c.stopSequentialUpstreamIfIdle()
}
