package tiered

import (
	"errors"
	"fmt"
	"io"
)

// maybeStartStoreLocked starts the single handoff pass once the complete
// extent is cached. The caller must hold c.mu.
func (c *PassiveCache) maybeStartStoreLocked() {
	if c.store == nil || c.closed || c.terminalErr != nil || c.useStore || c.storeActive || c.storeFailed || !c.extentKnown {
		return
	}
	if !c.cached.covers(0, c.extentEnd) {
		return
	}

	c.storeActive = true
	c.refreshActivityLocked()
	c.wg.Add(1)
	go c.runStore(c.extentEnd)
}

func (c *PassiveCache) runStore(end int64) {
	defer c.wg.Done()
	defer c.finishStoreActivity()

	if handoff, ok := c.store.(CacheHandoff); ok && c.storeShouldContinue() {
		err := handoff.FinalizeFromCache(c.ctx, c.cache, end)
		switch {
		case err == nil:
			c.commitStore()
			return
		case !errors.Is(err, ErrHandoffUnsupported):
			c.failStore(fmt.Errorf("tiered: finalize store from cache: %w", err))
			return
		}
	}

	buf := make([]byte, c.bufferSize)
	for offset := int64(0); offset < end; {
		if !c.storeShouldContinue() {
			return
		}
		want := min(int64(len(buf)), end-offset)

		c.storageMu.RLock()
		n, readErr := c.cache.ReadAt(buf[:int(want)], offset)
		c.storageMu.RUnlock()
		if err := validateReadCount(n, int(want)); err != nil {
			c.terminate(err)
			return
		}
		if readErr != nil && !(n == int(want) && errors.Is(readErr, io.EOF)) {
			c.terminate(fmt.Errorf("tiered: read cache for store at %d: %w", offset, readErr))
			return
		}
		if n != int(want) {
			c.terminate(fmt.Errorf("tiered: read cache for store at %d: %w", offset, io.ErrUnexpectedEOF))
			return
		}

		if !c.storeShouldContinue() {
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
			c.failStore(fmt.Errorf("tiered: write store at %d: %w", offset, writeErr))
			return
		}
		offset += int64(n)
	}

	if !c.storeShouldContinue() {
		return
	}
	if err := c.store.Finalize(); err != nil {
		c.failStore(fmt.Errorf("tiered: finalize store: %w", err))
		return
	}
	c.commitStore()
}

func (c *PassiveCache) commitStore() {
	// Exclude in-flight Cache reads while atomically changing the read source.
	c.storageMu.Lock()
	c.mu.Lock()
	if c.closed || c.terminalErr != nil || c.useStore {
		c.mu.Unlock()
		c.storageMu.Unlock()
		return
	}
	c.useStore = true
	c.cached = intervalSet{}
	c.signalAllLocked()
	c.mu.Unlock()
	c.storageMu.Unlock()

	// No Cache operation can still be in flight, and all future reads use Store.
	if err := c.cache.Reclaim(); err != nil {
		c.mu.Lock()
		c.reclaimErr = fmt.Errorf("tiered: reclaim cache: %w", err)
		c.mu.Unlock()
	}
	c.requestReconcile()
}

func (c *PassiveCache) storeShouldContinue() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return !c.closed && c.terminalErr == nil && c.storeActive && !c.useStore
}

func (c *PassiveCache) failStore(err error) {
	c.mu.Lock()
	if !c.closed && c.terminalErr == nil && c.storeErr == nil {
		c.storeErr = err
	}
	c.storeFailed = true
	c.mu.Unlock()
}

func (c *PassiveCache) finishStoreActivity() {
	c.mu.Lock()
	c.storeActive = false
	c.refreshActivityLocked()
	c.mu.Unlock()
}
