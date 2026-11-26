package tiered

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"
)

// PassiveCache shares upstream range requests and cached bytes among readers of
// one immutable object. Create one with New and call Close when it is no longer
// needed.
type PassiveCache struct {
	source            UpstreamProvider
	cache             Cache
	store             Store
	bufferSize        int
	predictableWindow int64
	maxUpstreams      int
	maxDownstreams    int

	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}

	extents     chan Extent
	reconcileCh chan struct{}
	changed     chan struct{}
	closeDone   chan struct{}

	mu          sync.Mutex
	closed      bool
	terminalErr error
	extentKnown bool
	extentEnd   int64
	cached      intervalSet
	upstreams   map[*upstream]struct{}
	downstreams map[*downstream]struct{}
	storeActive bool
	storeFailed bool
	useStore    bool
	storeErr    error
	reclaimErr  error
	cleanupErr  error
	wasActive   bool
	lastActive  time.Time

	storageMu   sync.RWMutex
	reconcileMu sync.Mutex
	wg          sync.WaitGroup
	closeOnce   sync.Once
	closeErr    error
}

// New constructs and starts a PassiveCache.
func New(config Config) (*PassiveCache, error) {
	if config.Source == nil {
		return nil, errors.New("tiered: nil source")
	}
	if config.Cache == nil {
		return nil, errors.New("tiered: nil cache")
	}
	if config.BufferSize < 0 {
		return nil, errors.New("tiered: negative buffer size")
	}
	if config.PredictableWindow < 0 {
		return nil, errors.New("tiered: negative predictable window")
	}
	if config.MaxUpstreams < 0 || config.MaxDownstreams < 0 {
		return nil, errors.New("tiered: negative resource limit")
	}
	if config.BufferSize == 0 {
		config.BufferSize = defaultBufferSize
	}

	ctx, cancel := context.WithCancel(context.Background())
	c := &PassiveCache{
		source:            config.Source,
		cache:             config.Cache,
		store:             config.Store,
		bufferSize:        config.BufferSize,
		predictableWindow: config.PredictableWindow,
		maxUpstreams:      config.MaxUpstreams,
		maxDownstreams:    config.MaxDownstreams,
		ctx:               ctx,
		cancel:            cancel,
		done:              make(chan struct{}),
		extents:           make(chan Extent, 16),
		reconcileCh:       make(chan struct{}, 1),
		changed:           make(chan struct{}),
		closeDone:         make(chan struct{}),
		upstreams:         make(map[*upstream]struct{}),
		downstreams:       make(map[*downstream]struct{}),
		lastActive:        time.Now(),
	}

	c.wg.Add(2)
	go c.schedulerLoop()
	go c.extentLoop()
	return c, nil
}

// Read opens a reader for the complete object, from offset zero through EOF.
// It is the range-cache counterpart of SequentialCache.Read. If the object's
// extent is initially unknown, Read discovers it from upstream metadata or the
// first upstream EOF instead of returning an error for an unknown size.
func (c *PassiveCache) Read(ctx context.Context) (io.ReadCloser, error) {
	for {
		c.storageMu.RLock()
		c.mu.Lock()
		known := c.extentKnown
		end := c.extentEnd
		c.mu.Unlock()
		c.storageMu.RUnlock()

		if known {
			return c.ReadSection(ctx, 0, end)
		}

		reader, err := c.ReadSection(ctx, 0, maxSequentialReadSize)
		if errors.Is(err, ErrOutOfRange) {
			c.mu.Lock()
			known = c.extentKnown
			c.mu.Unlock()
			if known {
				// Another reader discovered the extent between the check above and
				// ReadSection. Retry with the now-known exact size.
				continue
			}
		}
		if err != nil {
			return nil, err
		}
		return &compatibleSequentialReader{ReadCloser: reader}, nil
	}
}

// ReadSection opens a reader for exactly size bytes at offset. Source and
// storage failures that occur after validation are returned by the reader.
// Cancelling ctx or closing the reader cancels only this downstream.
func (c *PassiveCache) ReadSection(ctx context.Context, offset, size int64) (io.ReadCloser, error) {
	if ctx == nil {
		return nil, errors.New("tiered: nil context")
	}
	if offset < 0 || size < 0 || size > int64(^uint64(0)>>1)-offset {
		return nil, ErrInvalidRange
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, ErrClosed
	}
	if c.terminalErr != nil {
		err := c.terminalErr
		c.mu.Unlock()
		return nil, err
	}
	if c.extentKnown && (offset > c.extentEnd || size > c.extentEnd-offset) {
		c.mu.Unlock()
		return nil, ErrOutOfRange
	}
	if size == 0 {
		c.mu.Unlock()
		return emptySection{}, nil
	}
	if c.maxDownstreams > 0 && len(c.downstreams) >= c.maxDownstreams {
		c.mu.Unlock()
		return nil, ErrTooManyDownstreams
	}

	d := &downstream{
		cache:  c,
		ctx:    ctx,
		offset: offset,
		end:    offset + size,
		notify: make(chan struct{}, 1),
	}
	c.downstreams[d] = struct{}{}
	c.refreshActivityLocked()

	c.wg.Add(1)
	d.stopCancel = context.AfterFunc(ctx, func() {
		defer c.wg.Done()
		d.closeWithError(ctx.Err())
	})
	c.mu.Unlock()

	// Source I/O belongs to the scheduler. In particular, a slow provider must
	// not make ReadSection unresponsive to cancellation of this downstream.
	c.requestReconcile()
	return d, nil
}

// StalledTime returns the current continuous period with no downstream,
// upstream, or Store finalization activity. It returns zero while active.
func (c *PassiveCache) StalledTime() time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.wasActive {
		return 0
	}
	return max(time.Since(c.lastActive), 0)
}

// Close stops all cache activity and waits for goroutines owned by the cache to
// finish. It does not close the configured Cache or Store. Close is idempotent.
func (c *PassiveCache) Close() error {
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		close(c.done)
		c.cancel()

		readers := make([]*upstream, 0, len(c.upstreams))
		for u := range c.upstreams {
			u.destroyed = true
			readers = append(readers, u)
		}
		clear(c.upstreams)
		for d := range c.downstreams {
			if d.err == nil {
				d.err = ErrClosed
			}
			c.stopDownstreamCancelLocked(d)
		}
		clear(c.downstreams)
		c.refreshActivityLocked()
		c.signalAllLocked()
		c.mu.Unlock()

		for _, u := range readers {
			u.destroy()
		}

		// A provider invocation may have started before cancellation. Waiting for
		// the reconciliation lock prevents it from adding work after the wait.
		c.reconcileMu.Lock()
		c.reconcileMu.Unlock()
		c.wg.Wait()

		c.mu.Lock()
		c.closeErr = errors.Join(c.terminalErr, c.storeErr, c.reclaimErr, c.cleanupErr)
		c.mu.Unlock()
		close(c.closeDone)
	})
	<-c.closeDone
	return c.closeErr
}

func (c *PassiveCache) schedulerLoop() {
	defer c.wg.Done()
	for {
		select {
		case <-c.done:
			return
		case <-c.reconcileCh:
			c.reconcile()
		}
	}
}

func (c *PassiveCache) extentLoop() {
	defer c.wg.Done()
	for {
		select {
		case <-c.done:
			return
		case extent := <-c.extents:
			c.setExtent(extent)
		}
	}
}

func (c *PassiveCache) requestReconcile() {
	select {
	case c.reconcileCh <- struct{}{}:
	default:
	}
}

func (c *PassiveCache) setExtent(extent Extent) {
	if extent.End < 0 {
		c.terminate(fmt.Errorf("tiered: negative object extent: %w", ErrInvalidRange))
		return
	}

	c.mu.Lock()
	if c.closed || c.terminalErr != nil {
		c.mu.Unlock()
		return
	}
	if c.extentKnown {
		knownEnd := c.extentEnd
		if knownEnd != extent.End {
			c.mu.Unlock()
			c.terminate(fmt.Errorf("tiered: extent changed from %d to %d: %w", knownEnd, extent.End, ErrExtentConflict))
			return
		}
		c.mu.Unlock()
		return
	}
	if len(c.cached.ranges) > 0 && c.cached.ranges[len(c.cached.ranges)-1].end > extent.End {
		c.mu.Unlock()
		c.terminate(fmt.Errorf("tiered: extent %d excludes cached bytes: %w", extent.End, ErrExtentConflict))
		return
	}

	c.extentKnown = true
	c.extentEnd = extent.End
	c.signalAllLocked()
	c.maybeStartStoreLocked()
	c.mu.Unlock()
	c.requestReconcile()
}

func (c *PassiveCache) signalAllLocked() {
	close(c.changed)
	c.changed = make(chan struct{})
}

func (c *PassiveCache) signalDownstreamLocked(d *downstream) {
	select {
	case d.notify <- struct{}{}:
	default:
	}
}

func (c *PassiveCache) signalFragmentLocked(start, end int64) {
	for d := range c.downstreams {
		if d.offset >= start && d.offset < end {
			c.signalDownstreamLocked(d)
		}
	}
}

func (c *PassiveCache) refreshActivityLocked() {
	active := len(c.downstreams) > 0 || len(c.upstreams) > 0 || c.storeActive
	now := time.Now()
	if active || c.wasActive {
		c.lastActive = now
	}
	c.wasActive = active
}

func (c *PassiveCache) stopDownstreamCancelLocked(d *downstream) {
	if d.stopCancel == nil {
		return
	}
	stop := d.stopCancel
	d.stopCancel = nil
	if stop() {
		c.wg.Done()
	}
}

func (c *PassiveCache) deactivateDownstreamLocked(d *downstream) {
	if _, ok := c.downstreams[d]; ok {
		delete(c.downstreams, d)
		c.refreshActivityLocked()
	}
	c.stopDownstreamCancelLocked(d)
	c.signalDownstreamLocked(d)
}

func (c *PassiveCache) failDownstreamLocked(d *downstream, err error) {
	if d.err == nil {
		d.err = err
	}
	c.deactivateDownstreamLocked(d)
}

func (c *PassiveCache) terminate(err error) {
	if err == nil {
		return
	}

	c.mu.Lock()
	if c.closed || c.terminalErr != nil {
		c.mu.Unlock()
		return
	}
	c.terminalErr = err
	c.cancel()

	readers := make([]*upstream, 0, len(c.upstreams))
	for u := range c.upstreams {
		u.destroyed = true
		readers = append(readers, u)
	}
	clear(c.upstreams)
	for d := range c.downstreams {
		if d.err == nil {
			d.err = err
		}
		c.stopDownstreamCancelLocked(d)
	}
	clear(c.downstreams)
	c.refreshActivityLocked()
	c.signalAllLocked()
	c.mu.Unlock()

	for _, u := range readers {
		u.destroy()
	}
}

func (c *PassiveCache) recordCleanupError(err error) {
	if err == nil {
		return
	}
	c.mu.Lock()
	c.cleanupErr = errors.Join(c.cleanupErr, fmt.Errorf("tiered: close upstream: %w", err))
	c.mu.Unlock()
}

func validateReadCount(n int, available int) error {
	if n < 0 || n > available {
		return fmt.Errorf("tiered: invalid read count %d for buffer length %d", n, available)
	}
	return nil
}

type emptySection struct{}

func (emptySection) Read([]byte) (int, error) { return 0, io.EOF }
func (emptySection) Close() error             { return nil }
