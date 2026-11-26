package tiered

import (
	"errors"
	"fmt"
	"io"
)

// maybeStartSequentialStoreLocked starts the single handoff pass once the
// complete extent is cached. The caller must hold c.mu.
func (c *SequentialCache) maybeStartSequentialStoreLocked() {
	if c.store == nil || c.closed || c.terminalErr != nil || c.useStore || c.storeActive || c.storeFailed || !c.extentKnown {
		return
	}
	if c.cachedEnd != c.extentEnd {
		return
	}

	c.storeActive = true
	c.refreshSequentialActivityLocked()
	c.wg.Add(1)
	go c.runSequentialStore(c.extentEnd)
}

func (c *SequentialCache) runSequentialStore(end int64) {
	defer c.wg.Done()
	defer c.finishSequentialStoreActivity()

	if handoff, ok := c.store.(CacheHandoff); ok && c.sequentialStoreShouldContinue() {
		err := handoff.FinalizeFromCache(c.ctx, c.cache, end)
		switch {
		case err == nil:
			c.commitSequentialStore()
			return
		case !errors.Is(err, ErrHandoffUnsupported):
			c.failSequentialStore(fmt.Errorf("tiered: finalize store from cache: %w", err))
			return
		}
	}

	buf := make([]byte, c.bufferSize)
	for offset := int64(0); offset < end; {
		if !c.sequentialStoreShouldContinue() {
			return
		}
		want := min(int64(len(buf)), end-offset)

		c.storageMu.RLock()
		n, readErr := c.cache.ReadAt(buf[:int(want)], offset)
		c.storageMu.RUnlock()
		if err := validateReadCount(n, int(want)); err != nil {
			c.terminateSequential(err)
			return
		}
		if readErr != nil && !(n == int(want) && errors.Is(readErr, io.EOF)) {
			c.terminateSequential(fmt.Errorf("tiered: read cache for store at %d: %w", offset, readErr))
			return
		}
		if n != int(want) {
			c.terminateSequential(fmt.Errorf("tiered: read cache for store at %d: %w", offset, io.ErrUnexpectedEOF))
			return
		}

		if !c.sequentialStoreShouldContinue() {
			return
		}
		written, writeErr := c.store.Write(buf[:n])
		if writeErr == nil && written != n {
			writeErr = io.ErrShortWrite
		}
		if writeErr == nil && (written < 0 || written > n) {
			writeErr = fmt.Errorf("tiered: invalid store write count %d for buffer length %d", written, n)
		}
		if writeErr != nil {
			c.failSequentialStore(fmt.Errorf("tiered: write store at %d: %w", offset, writeErr))
			return
		}
		offset += int64(n)
	}

	if !c.sequentialStoreShouldContinue() {
		return
	}
	if err := c.store.Finalize(); err != nil {
		c.failSequentialStore(fmt.Errorf("tiered: finalize store: %w", err))
		return
	}
	c.commitSequentialStore()
}

func (c *SequentialCache) commitSequentialStore() {
	// Exclude in-flight Cache reads while atomically changing the read source.
	c.storageMu.Lock()
	c.mu.Lock()
	if c.closed || c.terminalErr != nil || c.useStore {
		c.mu.Unlock()
		c.storageMu.Unlock()
		return
	}
	c.useStore = true
	c.cachedEnd = 0
	c.signalSequentialLocked()
	c.mu.Unlock()
	c.storageMu.Unlock()

	// No Cache operation can still be in flight, and all future reads use Store.
	if err := c.cache.Reclaim(); err != nil {
		c.mu.Lock()
		c.reclaimErr = fmt.Errorf("tiered: reclaim cache: %w", err)
		c.mu.Unlock()
	}
}

func (c *SequentialCache) sequentialStoreShouldContinue() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return !c.closed && c.terminalErr == nil && c.storeActive && !c.useStore
}

func (c *SequentialCache) failSequentialStore(err error) {
	c.mu.Lock()
	if !c.closed && c.terminalErr == nil && c.storeErr == nil {
		c.storeErr = err
	}
	c.storeFailed = true
	c.mu.Unlock()
}

func (c *SequentialCache) finishSequentialStoreActivity() {
	c.mu.Lock()
	c.storeActive = false
	c.refreshSequentialActivityLocked()
	c.mu.Unlock()
}
