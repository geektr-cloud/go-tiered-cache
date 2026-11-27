package tiered

import (
	"context"
	"errors"
	"fmt"
	"io"
)

// storeHandoffHost lets a cache model retain its own locking and read-source
// state while storeHandoff owns the handoff protocol. Implementations must not
// call back into storeHandoff.
type storeHandoffHost interface {
	shouldContinueStoreHandoff() bool
	commitStoreHandoff() bool
}

type storeHandoff struct {
	ctx        context.Context
	cache      Cache
	store      Store
	bufferSize int
	host       storeHandoffHost
}

type storeHandoffResult struct {
	committed  bool
	storeErr   error
	cacheErr   error
	reclaimErr error
}

// run executes one complete Store handoff. It never holds host locks: the host
// interface contains only lock-owning decisions, not host state itself.
func (h storeHandoff) run(end int64) storeHandoffResult {
	if handoff, ok := h.store.(CacheHandoff); ok && h.host.shouldContinueStoreHandoff() {
		err := handoff.FinalizeFromCache(h.ctx, h.cache, end)
		switch {
		case err == nil:
			return h.commit()
		case !h.host.shouldContinueStoreHandoff():
			return storeHandoffResult{}
		case !errors.Is(err, ErrHandoffUnsupported):
			return storeHandoffResult{storeErr: fmt.Errorf("tiered: finalize store from cache: %w", err)}
		}
	}

	buf := make([]byte, h.bufferSize)
	for offset := int64(0); offset < end; {
		if !h.host.shouldContinueStoreHandoff() {
			return storeHandoffResult{}
		}
		want := min(int64(len(buf)), end-offset)

		n, readErr := h.cache.ReadAt(buf[:int(want)], offset)
		if err := validateReadCount(n, int(want)); err != nil {
			return storeHandoffResult{cacheErr: err}
		}
		if readErr != nil && !(n == int(want) && errors.Is(readErr, io.EOF)) {
			return storeHandoffResult{cacheErr: fmt.Errorf("tiered: read cache for store at %d: %w", offset, readErr)}
		}
		if n != int(want) {
			return storeHandoffResult{cacheErr: fmt.Errorf("tiered: read cache for store at %d: %w", offset, io.ErrUnexpectedEOF)}
		}

		if !h.host.shouldContinueStoreHandoff() {
			return storeHandoffResult{}
		}
		written, writeErr := h.store.Write(buf[:n])
		if writeErr == nil && written != n {
			writeErr = io.ErrShortWrite
		}
		if writeErr == nil && (written < 0 || written > n) {
			writeErr = fmt.Errorf("tiered: invalid store write count %d for buffer length %d", written, n)
		}
		if writeErr != nil {
			return storeHandoffResult{storeErr: fmt.Errorf("tiered: write store at %d: %w", offset, writeErr)}
		}
		offset += int64(n)
	}

	if !h.host.shouldContinueStoreHandoff() {
		return storeHandoffResult{}
	}
	if err := h.store.Finalize(); err != nil {
		return storeHandoffResult{storeErr: fmt.Errorf("tiered: finalize store: %w", err)}
	}
	return h.commit()
}

func (h storeHandoff) commit() storeHandoffResult {
	if !h.host.commitStoreHandoff() {
		return storeHandoffResult{}
	}
	if err := h.cache.Reclaim(); err != nil {
		return storeHandoffResult{committed: true, reclaimErr: fmt.Errorf("tiered: reclaim cache: %w", err)}
	}
	return storeHandoffResult{committed: true}
}
