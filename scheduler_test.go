package tiered

import "testing"

func newSchedulerTestCache() (*PassiveCache, *scheduler) {
	c := &PassiveCache{
		bufferSize:  4,
		upstreams:   make(map[*upstream]struct{}),
		downstreams: make(map[*downstream]struct{}),
	}
	return c, newScheduler(c)
}

func requireReconcileRequest(t *testing.T, s *scheduler, want bool) {
	t.Helper()
	select {
	case <-s.reconcileCh:
		if !want {
			t.Fatal("unexpected reconcile request")
		}
	default:
		if want {
			t.Fatal("missing reconcile request")
		}
	}
}

func TestSchedulerReconcileRequests(t *testing.T) {
	t.Run("requests coalesce", func(t *testing.T) {
		_, s := newSchedulerTestCache()
		s.requestReconcile()
		s.requestReconcile()
		if got := len(s.reconcileCh); got != 1 {
			t.Fatalf("queued requests = %d, want 1", got)
		}
		requireReconcileRequest(t, s, true)
		requireReconcileRequest(t, s, false)
	})

	for _, test := range []struct {
		name   string
		active bool
		store  bool
		want   bool
	}{
		{name: "active downstream stops", active: true, want: true},
		{name: "inactive downstream stops", active: false},
		{name: "downstream stops after store commit", active: true, store: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			c, s := newSchedulerTestCache()
			c.useStore = test.store
			c.mu.Lock()
			s.downstreamStoppedLocked(test.active)
			c.mu.Unlock()
			requireReconcileRequest(t, s, test.want)
		})
	}

	for _, test := range []struct {
		name   string
		active bool
		store  bool
		cached bool
		want   bool
	}{
		{name: "downstream reaches gap", active: true, want: true},
		{name: "downstream remains cached", active: true, cached: true},
		{name: "inactive downstream advances", active: false},
		{name: "downstream advances from store", active: true, store: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			c, s := newSchedulerTestCache()
			c.useStore = test.store
			if !test.cached {
				c.cached.add(0, 10)
			}
			d := &downstream{offset: 10}
			if test.cached {
				c.cached.add(10, 20)
			}
			c.mu.Lock()
			s.downstreamAdvancedLocked(d, test.active)
			c.mu.Unlock()
			requireReconcileRequest(t, s, test.want)
		})
	}
}

func TestSchedulerUpstreamFragmentQuantum(t *testing.T) {
	for _, test := range []struct {
		name   string
		window int64
		steps  []int
	}{
		{name: "buffer size", steps: []int{2, 1, 1}},
		{name: "predictable window", window: 8, steps: []int{4, 3, 1}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c, s := newSchedulerTestCache()
			c.predictableWindow = test.window
			u := &upstream{}
			for i, n := range test.steps[:len(test.steps)-1] {
				s.upstreamFragment(u, n)
				requireReconcileRequest(t, s, false)
				if u.reconcilePending != int64(sumInts(test.steps[:i+1])) {
					t.Fatalf("pending = %d after step %d", u.reconcilePending, i+1)
				}
			}
			s.upstreamFragment(u, test.steps[len(test.steps)-1])
			requireReconcileRequest(t, s, true)
			if u.reconcilePending != 0 {
				t.Fatalf("pending = %d after quantum, want 0", u.reconcilePending)
			}
		})
	}
}

func TestSchedulerNotifications(t *testing.T) {
	c, s := newSchedulerTestCache()
	inside := &downstream{offset: 5, notify: make(chan struct{}, 1)}
	atEnd := &downstream{offset: 6, notify: make(chan struct{}, 1)}
	before := &downstream{offset: 3, notify: make(chan struct{}, 1)}
	c.downstreams[inside] = struct{}{}
	c.downstreams[atEnd] = struct{}{}
	c.downstreams[before] = struct{}{}

	c.mu.Lock()
	s.signalFragmentLocked(4, 6)
	s.signalDownstreamLocked(inside)
	c.mu.Unlock()
	if got := len(inside.notify); got != 1 {
		t.Fatalf("coalesced notification count = %d, want 1", got)
	}
	for _, test := range []struct {
		name string
		d    *downstream
		want bool
	}{
		{name: "inside fragment", d: inside, want: true},
		{name: "at fragment end", d: atEnd},
		{name: "before fragment", d: before},
	} {
		t.Run(test.name, func(t *testing.T) {
			select {
			case <-test.d.notify:
				if !test.want {
					t.Fatal("unexpected downstream notification")
				}
			default:
				if test.want {
					t.Fatal("missing downstream notification")
				}
			}
		})
	}
	if got := len(inside.notify); got != 0 {
		t.Fatalf("coalesced notification count = %d after receive", got)
	}

	oldChanged := s.changed
	c.mu.Lock()
	s.signalAllLocked()
	c.mu.Unlock()
	select {
	case _, open := <-oldChanged:
		if open {
			t.Fatal("old changed channel received a value instead of closing")
		}
	default:
		t.Fatal("old changed channel remains open")
	}
	select {
	case <-s.changed:
		t.Fatal("new changed channel is already closed")
	default:
	}
}

func sumInts(values []int) int {
	total := 0
	for _, value := range values {
		total += value
	}
	return total
}
