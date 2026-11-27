package tiered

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

	result := (storeHandoff{
		ctx: c.ctx, cache: c.cache, store: c.store, bufferSize: c.bufferSize, host: c,
	}).run(end)
	if result.cacheErr != nil {
		c.terminate(result.cacheErr)
	}
	if result.storeErr != nil {
		c.failStore(result.storeErr)
	}
	if result.reclaimErr != nil {
		c.mu.Lock()
		c.reclaimErr = result.reclaimErr
		c.mu.Unlock()
	}
	if result.committed {
		c.scheduler.requestReconcile()
	}
}

// commitStoreHandoff atomically changes the read source while excluding
// in-flight Cache reads. Reclaim is run by storeHandoff after this succeeds.
func (c *PassiveCache) commitStoreHandoff() bool {
	c.storageMu.Lock()
	c.mu.Lock()
	if c.closed || c.terminalErr != nil || c.useStore {
		c.mu.Unlock()
		c.storageMu.Unlock()
		return false
	}
	c.useStore = true
	c.cached = intervalSet{}
	c.scheduler.signalAllLocked()
	c.mu.Unlock()
	c.storageMu.Unlock()
	return true
}

func (c *PassiveCache) shouldContinueStoreHandoff() bool {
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
