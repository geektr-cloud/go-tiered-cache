package tiered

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

	result := (storeHandoff{
		ctx: c.ctx, cache: c.cache, store: c.store, bufferSize: c.bufferSize, host: c,
	}).run(end)
	if result.cacheErr != nil {
		c.terminateSequential(result.cacheErr)
	}
	if result.storeErr != nil {
		c.failSequentialStore(result.storeErr)
	}
	if result.reclaimErr != nil {
		c.mu.Lock()
		c.reclaimErr = result.reclaimErr
		c.mu.Unlock()
	}
}

// commitSequentialStoreHandoff atomically changes the read source while
// excluding in-flight Cache reads. Reclaim follows only after this succeeds.
func (c *SequentialCache) commitStoreHandoff() bool {
	c.storageMu.Lock()
	c.mu.Lock()
	if c.closed || c.terminalErr != nil || c.useStore {
		c.mu.Unlock()
		c.storageMu.Unlock()
		return false
	}
	c.useStore = true
	c.cachedEnd = 0
	c.signalSequentialLocked()
	c.mu.Unlock()
	c.storageMu.Unlock()
	return true
}

func (c *SequentialCache) shouldContinueStoreHandoff() bool {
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
