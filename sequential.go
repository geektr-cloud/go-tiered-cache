package tiered

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"
)

const maxSequentialReadSize = int64(^uint64(0) >> 1)

// SequentialFromRanges adapts a range-capable provider to SequentialProvider.
// Open requests the largest valid range from offset zero; SequentialCache uses
// source metadata or early EOF to establish the actual extent. The adaptation
// is one-way and returns nil when source is nil.
func SequentialFromRanges(source UpstreamProvider) SequentialProvider {
	if source == nil {
		return nil
	}
	return sequentialRangeProvider{source: source}
}

type sequentialRangeProvider struct {
	source UpstreamProvider
}

func (p sequentialRangeProvider) Open(ctx context.Context, extents chan<- Extent) (io.ReadCloser, error) {
	return p.source.ReadSection(ctx, 0, maxSequentialReadSize, extents)
}

// SequentialCache shares one sequential object stream among readers that all
// start at offset zero. Create one with NewSequential and call Close when it is
// no longer needed.
type SequentialCache struct {
	source         SequentialProvider
	cache          Cache
	store          Store
	bufferSize     int
	maxDownstreams int

	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}

	extents   chan Extent
	changed   chan struct{}
	closeDone chan struct{}

	prefixSinks *prefixSinkGroup

	mu          sync.Mutex
	closed      bool
	terminalErr error
	extentKnown bool
	extentEnd   int64
	cachedEnd   int64
	upstream    *sequentialUpstream
	downstreams map[*sequentialDownstream]struct{}
	storeActive bool
	storeFailed bool
	useStore    bool
	storeErr    error
	reclaimErr  error
	cleanupErr  error
	wasActive   bool
	lastActive  time.Time

	storageMu sync.RWMutex
	wg        sync.WaitGroup
	closeOnce sync.Once
	closeErr  error
}

// NewSequential constructs and starts a SequentialCache.
func NewSequential(config SequentialConfig) (*SequentialCache, error) {
	if config.Source == nil {
		return nil, errors.New("tiered: nil sequential source")
	}
	if config.Cache == nil {
		return nil, errors.New("tiered: nil cache")
	}
	if config.BufferSize < 0 {
		return nil, errors.New("tiered: negative buffer size")
	}
	if config.MaxDownstreams < 0 {
		return nil, errors.New("tiered: negative resource limit")
	}
	if config.BufferSize == 0 {
		config.BufferSize = defaultBufferSize
	}

	ctx, cancel := context.WithCancel(context.Background())
	c := &SequentialCache{
		source:         config.Source,
		cache:          config.Cache,
		store:          config.Store,
		bufferSize:     config.BufferSize,
		maxDownstreams: config.MaxDownstreams,
		ctx:            ctx,
		cancel:         cancel,
		done:           make(chan struct{}),
		extents:        make(chan Extent, 16),
		changed:        make(chan struct{}),
		closeDone:      make(chan struct{}),
		downstreams:    make(map[*sequentialDownstream]struct{}),
		lastActive:     time.Now(),
	}
	var err error
	c.prefixSinks, err = newPrefixSinkGroup(c.cache, &c.storageMu, c.bufferSize, config.PrefixSinks)
	if err != nil {
		cancel()
		return nil, err
	}
	c.wg.Add(1)
	go c.sequentialExtentLoop()
	return c, nil
}

// Read opens an independent reader that produces the object from offset zero
// through EOF. Cancelling ctx or closing the reader cancels only this reader.
func (c *SequentialCache) Read(ctx context.Context) (io.ReadCloser, error) {
	if ctx == nil {
		return nil, errors.New("tiered: nil context")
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
	if c.extentKnown && c.extentEnd == 0 {
		c.mu.Unlock()
		return emptySection{}, nil
	}
	if c.maxDownstreams > 0 && len(c.downstreams) >= c.maxDownstreams {
		c.mu.Unlock()
		return nil, ErrTooManyDownstreams
	}

	d := &sequentialDownstream{cache: c, ctx: ctx}
	c.downstreams[d] = struct{}{}
	c.refreshSequentialActivityLocked()
	c.wg.Add(1)
	d.stopCancel = context.AfterFunc(ctx, func() {
		defer c.wg.Done()
		d.closeWithError(ctx.Err())
	})
	if !c.useStore && (!c.extentKnown || c.cachedEnd < c.extentEnd) {
		c.ensureSequentialUpstreamLocked()
	}
	c.mu.Unlock()
	return d, nil
}

// StalledTime returns the current continuous period with no reader, upstream,
// or Store finalization activity. It returns zero while active.
func (c *SequentialCache) StalledTime() time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.wasActive {
		return 0
	}
	return max(time.Since(c.lastActive), 0)
}

// Close stops all cache activity and waits for goroutines owned by the cache to
// finish. It does not close the configured Cache or Store. Close is idempotent.
func (c *SequentialCache) Close() error {
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		close(c.done)
		c.cancel()

		u := c.upstream
		c.upstream = nil
		for d := range c.downstreams {
			if d.err == nil {
				d.err = ErrClosed
			}
			c.stopSequentialDownstreamCancelLocked(d)
		}
		clear(c.downstreams)
		c.refreshSequentialActivityLocked()
		c.signalSequentialLocked()
		c.mu.Unlock()

		if u != nil {
			u.destroy()
		}
		c.wg.Wait()

		c.mu.Lock()
		c.closeErr = errors.Join(c.terminalErr, c.storeErr, c.reclaimErr, c.cleanupErr)
		c.mu.Unlock()
		close(c.closeDone)
	})
	<-c.closeDone
	return c.closeErr
}

func (c *SequentialCache) sequentialExtentLoop() {
	defer c.wg.Done()
	for {
		select {
		case <-c.done:
			return
		case extent := <-c.extents:
			c.setSequentialExtent(extent.End)
		}
	}
}

func (c *SequentialCache) setSequentialExtent(end int64) bool {
	if end < 0 {
		c.terminateSequential(fmt.Errorf("tiered: negative object extent: %w", ErrInvalidRange))
		return false
	}

	c.mu.Lock()
	if c.closed || c.terminalErr != nil {
		c.mu.Unlock()
		return false
	}
	if c.extentKnown {
		knownEnd := c.extentEnd
		if knownEnd != end {
			c.mu.Unlock()
			c.terminateSequential(fmt.Errorf("tiered: extent changed from %d to %d: %w", knownEnd, end, ErrExtentConflict))
			return false
		}
		c.mu.Unlock()
		return true
	}
	if c.cachedEnd > end {
		c.mu.Unlock()
		c.terminateSequential(fmt.Errorf("tiered: extent %d excludes cached bytes: %w", end, ErrExtentConflict))
		return false
	}

	c.extentKnown = true
	c.extentEnd = end
	c.signalSequentialLocked()
	c.maybeStartSequentialStoreLocked()
	c.mu.Unlock()
	return true
}

func (c *SequentialCache) signalSequentialLocked() {
	close(c.changed)
	c.changed = make(chan struct{})
}

func (c *SequentialCache) refreshSequentialActivityLocked() {
	active := len(c.downstreams) > 0 || c.upstream != nil || c.storeActive
	now := time.Now()
	if active || c.wasActive {
		c.lastActive = now
	}
	c.wasActive = active
}

func (c *SequentialCache) stopSequentialDownstreamCancelLocked(d *sequentialDownstream) {
	if d.stopCancel == nil {
		return
	}
	stop := d.stopCancel
	d.stopCancel = nil
	if stop() {
		c.wg.Done()
	}
}

func (c *SequentialCache) deactivateSequentialDownstreamLocked(d *sequentialDownstream) {
	if _, ok := c.downstreams[d]; ok {
		delete(c.downstreams, d)
		c.refreshSequentialActivityLocked()
	}
	c.stopSequentialDownstreamCancelLocked(d)
	c.signalSequentialLocked()
}

func (c *SequentialCache) failSequentialDownstreamLocked(d *sequentialDownstream, err error) {
	if d.err == nil {
		d.err = err
	}
	d.cancelled = true
	c.deactivateSequentialDownstreamLocked(d)
}

func (c *SequentialCache) stopSequentialUpstreamIfIdle() {
	c.mu.Lock()
	if len(c.downstreams) != 0 || c.closed || c.terminalErr != nil || c.useStore || c.storeActive {
		c.mu.Unlock()
		return
	}
	u := c.upstream
	if u != nil {
		c.upstream = nil
		c.refreshSequentialActivityLocked()
	}
	c.mu.Unlock()
	if u != nil {
		u.destroy()
	}
}

func (c *SequentialCache) terminateSequential(err error) {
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

	u := c.upstream
	c.upstream = nil
	for d := range c.downstreams {
		if d.err == nil {
			d.err = err
		}
		c.stopSequentialDownstreamCancelLocked(d)
	}
	clear(c.downstreams)
	c.refreshSequentialActivityLocked()
	c.signalSequentialLocked()
	c.mu.Unlock()

	if u != nil {
		u.destroy()
	}
}

func (c *SequentialCache) recordSequentialCleanupError(err error) {
	if err == nil {
		return
	}
	c.mu.Lock()
	c.cleanupErr = errors.Join(c.cleanupErr, fmt.Errorf("tiered: close upstream: %w", err))
	c.mu.Unlock()
}
