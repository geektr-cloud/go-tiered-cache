package tiered

import (
	"context"
	"fmt"
	"io"
	"slices"
	"sync"
)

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

func (c *PassiveCache) reconcile() {
	c.reconcileMu.Lock()
	defer c.reconcileMu.Unlock()

	for {
		c.mu.Lock()
		if c.closed || c.terminalErr != nil {
			c.mu.Unlock()
			return
		}

		removed := c.pruneUpstreamsLocked()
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

		plan, ok := c.nextUpstreamPlanLocked()
		if !ok {
			c.mu.Unlock()
			return
		}
		c.mu.Unlock()

		u, err := c.openUpstream(plan)
		if err != nil {
			c.failUpstreamPlan(plan, err)
			continue
		}

		c.mu.Lock()
		if c.closed || c.terminalErr != nil || c.useStore || c.storeActive || !c.planStillNeededLocked(plan) {
			c.mu.Unlock()
			u.destroy()
			if c.isStopped() {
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

func (c *PassiveCache) pruneUpstreamsLocked() []*upstream {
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

func (c *PassiveCache) nextUpstreamPlanLocked() (upstreamPlan, bool) {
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

		if c.coveredByPredictableLocked(d.offset) {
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
			c.requestReconcile()
			return upstreamPlan{}, false
		}
		return plan, true
	}
	if changed {
		c.requestReconcile()
	}
	return upstreamPlan{}, false
}

func (c *PassiveCache) coveredByPredictableLocked(offset int64) bool {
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

func (c *PassiveCache) planStillNeededLocked(plan upstreamPlan) bool {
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

func (c *PassiveCache) failUpstreamPlan(plan upstreamPlan, err error) {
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

func (c *PassiveCache) isStopped() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed || c.terminalErr != nil
}
