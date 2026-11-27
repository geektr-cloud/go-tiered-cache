package tiered

import (
	"context"
	"fmt"
	"io"
	"slices"
	"sync"
)

// scheduler owns PassiveCache planning, reconcile triggering, and downstream
// notification policy. The cache retains all shared object state and locks.
type scheduler struct {
	cache *PassiveCache

	reconcileCh chan struct{}
	changed     chan struct{}
	reconcileMu sync.Mutex
}

func newScheduler(cache *PassiveCache) *scheduler {
	return &scheduler{
		cache:       cache,
		reconcileCh: make(chan struct{}, 1),
		changed:     make(chan struct{}),
	}
}

// requestReconcile coalesces requests without blocking an I/O or read path.
func (s *scheduler) requestReconcile() {
	select {
	case s.reconcileCh <- struct{}{}:
	default:
	}
}

// downstreamStoppedLocked reports an active downstream leaving the working
// set. The caller holds cache.mu.
func (s *scheduler) downstreamStoppedLocked(active bool) {
	if active && !s.cache.useStore {
		s.requestReconcile()
	}
}

// downstreamAdvancedLocked reports a successful read that may have reached a
// cache gap. The caller holds cache.mu.
func (s *scheduler) downstreamAdvancedLocked(d *downstream, active bool) {
	if active && !s.cache.useStore && !s.cache.cached.contains(d.offset) {
		s.requestReconcile()
	}
}

// upstreamFragment reports bytes accepted from one upstream. Reconcile
// progress remains per-upstream, so concurrent upstreams need no shared lock.
func (s *scheduler) upstreamFragment(u *upstream, n int) {
	quantum := max(int64(s.cache.bufferSize), s.cache.predictableWindow)
	if int64(n) >= quantum-u.reconcilePending {
		u.reconcilePending = 0
		s.requestReconcile()
	} else {
		u.reconcilePending += int64(n)
	}
}

func (s *scheduler) loop() {
	c := s.cache
	defer c.wg.Done()
	for {
		select {
		case <-c.done:
			return
		case <-s.reconcileCh:
			s.reconcile()
		}
	}
}

func (s *scheduler) wait() {
	s.reconcileMu.Lock()
	s.reconcileMu.Unlock()
}

// signalAllLocked wakes all waiters and installs the next generation channel.
// The caller holds cache.mu.
func (s *scheduler) signalAllLocked() {
	close(s.changed)
	s.changed = make(chan struct{})
}

// signalDownstreamLocked wakes one downstream without blocking. The caller
// holds cache.mu.
func (s *scheduler) signalDownstreamLocked(d *downstream) {
	select {
	case d.notify <- struct{}{}:
	default:
	}
}

// signalFragmentLocked wakes only downstreams positioned in the new fragment.
// The caller holds cache.mu.
func (s *scheduler) signalFragmentLocked(start, end int64) {
	for d := range s.cache.downstreams {
		if d.offset >= start && d.offset < end {
			s.signalDownstreamLocked(d)
		}
	}
}

type upstream struct {
	cache  *PassiveCache
	reader io.ReadCloser
	ctx    context.Context
	cancel context.CancelFunc

	offset           int64
	end              int64
	reconcilePending int64
	destroyed        bool

	closeOnce sync.Once
}

func (u *upstream) destroy() {
	u.closeOnce.Do(func() {
		u.cancel()
		if err := u.reader.Close(); err != nil {
			u.cache.recordCleanupError(err)
		}
	})
}

type upstreamPlan struct {
	start int64
	end   int64
}

func (s *scheduler) reconcile() {
	c := s.cache
	s.reconcileMu.Lock()
	defer s.reconcileMu.Unlock()

	for {
		c.mu.Lock()
		if c.closed || c.terminalErr != nil {
			c.mu.Unlock()
			return
		}

		removed := s.pruneUpstreamsLocked()
		if len(removed) > 0 {
			c.mu.Unlock()
			for _, u := range removed {
				u.destroy()
			}
			continue
		}
		if c.useStore || c.storeActive {
			c.mu.Unlock()
			return
		}

		plan, ok := s.nextUpstreamPlanLocked()
		if !ok {
			c.mu.Unlock()
			return
		}
		c.mu.Unlock()

		u, err := c.openUpstream(plan)
		if err != nil {
			s.failUpstreamPlan(plan, err)
			continue
		}

		c.mu.Lock()
		if c.closed || c.terminalErr != nil || c.useStore || c.storeActive || !s.planStillNeededLocked(plan) {
			c.mu.Unlock()
			u.destroy()
			if s.isStopped() {
				return
			}
			continue
		}
		c.upstreams[u] = struct{}{}
		c.refreshActivityLocked()
		c.wg.Add(1)
		c.mu.Unlock()
		go c.runUpstream(u)
	}
}

func (c *PassiveCache) openUpstream(plan upstreamPlan) (*upstream, error) {
	ctx, cancel := context.WithCancel(c.ctx)
	reader, err := c.source.ReadSection(ctx, plan.start, plan.end-plan.start, c.extents)
	if err != nil {
		cancel()
		if reader != nil {
			if closeErr := reader.Close(); closeErr != nil {
				c.recordCleanupError(closeErr)
			}
		}
		return nil, fmt.Errorf("tiered: open upstream [%d,%d): %w", plan.start, plan.end, err)
	}
	if reader == nil {
		cancel()
		return nil, fmt.Errorf("tiered: open upstream [%d,%d): nil reader", plan.start, plan.end)
	}
	return &upstream{
		cache:  c,
		reader: reader,
		ctx:    ctx,
		cancel: cancel,
		offset: plan.start,
		end:    plan.end,
	}, nil
}

func (s *scheduler) pruneUpstreamsLocked() []*upstream {
	c := s.cache
	required := intervalSet{}
	for d := range c.downstreams {
		end := d.end
		if c.extentKnown {
			end = min(end, c.extentEnd)
		}
		for _, missing := range c.cached.subtract(d.offset, end) {
			required.add(missing.start, missing.end)
		}
	}

	var removed []*upstream
	for u := range c.upstreams {
		remove := c.useStore || u.destroyed || u.offset >= u.end || !required.intersects(u.offset, u.end)
		if !remove {
			var requiredEnd int64
			for _, r := range required.ranges {
				if r.end <= u.offset || r.start >= u.end {
					continue
				}
				requiredEnd = max(requiredEnd, r.end)
			}
			if requiredEnd < u.end {
				u.end = requiredEnd
			}
			remove = u.offset >= u.end
		}
		if remove {
			u.destroyed = true
			delete(c.upstreams, u)
			removed = append(removed, u)
		}
	}
	if len(removed) > 0 {
		c.refreshActivityLocked()
	}
	return removed
}

func (s *scheduler) nextUpstreamPlanLocked() (upstreamPlan, bool) {
	c := s.cache
	downstreams := make([]*downstream, 0, len(c.downstreams))
	for d := range c.downstreams {
		downstreams = append(downstreams, d)
	}
	slices.SortFunc(downstreams, func(a, b *downstream) int {
		switch {
		case a.offset < b.offset:
			return -1
		case a.offset > b.offset:
			return 1
		default:
			return 0
		}
	})

	changed := false
	for _, d := range downstreams {
		if _, active := c.downstreams[d]; !active {
			continue
		}
		end := d.end
		if c.extentKnown {
			end = min(end, c.extentEnd)
		}
		if d.offset >= end {
			if d.offset < d.end {
				c.failDownstreamLocked(d, io.ErrUnexpectedEOF)
				changed = true
			}
			continue
		}
		if c.cached.contains(d.offset) {
			continue
		}

		if s.coveredByPredictableLocked(d.offset) {
			continue
		}

		plan := upstreamPlan{start: d.offset, end: end}
		for _, r := range c.cached.ranges {
			if r.start > d.offset && r.start < plan.end {
				plan.end = r.start
				break
			}
		}

		for u := range c.upstreams {
			if u.offset < plan.start && plan.start < u.end {
				oldEnd := u.end
				u.end = plan.start
				if oldEnd > plan.end {
					plan.end = oldEnd
				}
			}
		}

		if c.maxUpstreams > 0 && len(c.upstreams) >= c.maxUpstreams {
			c.failDownstreamLocked(d, ErrTooManyUpstreams)
			changed = true
			continue
		}
		if changed {
			// Restart after changing the downstream set so limits and activity are
			// evaluated against one consistent snapshot.
			s.requestReconcile()
			return upstreamPlan{}, false
		}
		return plan, true
	}
	if changed {
		s.requestReconcile()
	}
	return upstreamPlan{}, false
}

func (s *scheduler) coveredByPredictableLocked(offset int64) bool {
	c := s.cache
	for u := range c.upstreams {
		if u.destroyed || offset < u.offset || offset >= u.end {
			continue
		}
		if offset == u.offset {
			return true
		}
		if c.predictableWindow == 0 {
			continue
		}
		predictableEnd := u.end
		if c.predictableWindow < predictableEnd-u.offset {
			predictableEnd = u.offset + c.predictableWindow
		}
		if offset < predictableEnd {
			return true
		}
	}
	return false
}

func (s *scheduler) planStillNeededLocked(plan upstreamPlan) bool {
	c := s.cache
	for d := range c.downstreams {
		end := min(d.end, plan.end)
		if c.extentKnown {
			end = min(end, c.extentEnd)
		}
		start := max(d.offset, plan.start)
		if start < end && len(c.cached.subtract(start, end)) > 0 {
			return true
		}
	}
	return false
}

func (s *scheduler) failUpstreamPlan(plan upstreamPlan, err error) {
	c := s.cache
	c.mu.Lock()
	for d := range c.downstreams {
		start := max(d.offset, plan.start)
		end := min(d.end, plan.end)
		if start < end && len(c.cached.subtract(start, end)) > 0 {
			c.failDownstreamLocked(d, err)
		}
	}
	c.mu.Unlock()
}

func (s *scheduler) isStopped() bool {
	c := s.cache
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed || c.terminalErr != nil
}
