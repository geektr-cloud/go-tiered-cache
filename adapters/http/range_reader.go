package http

import (
	"context"
	"errors"
	"fmt"
	"io"
	nethttp "net/http"
	"strings"
	"sync"
	"sync/atomic"

	tiered "github.com/geektr-cloud/go-tiered-cache"
)

// rangeReader serves one requested section across one or more 206 fragments.
// It hides fragment boundaries from the tiered core so a short fragment never
// looks like the end of the object unless Content-Range or a follow-up 416
// confirms it.
type rangeReader struct {
	upstream *Upstream
	ctx      context.Context
	cancel   context.CancelFunc
	extents  chan<- tiered.Extent

	// offset is the next absolute byte to read. requestedEnd is the inclusive
	// end of the original request. remaining is the number of bytes still owed
	// to the caller.
	offset       int64
	requestedEnd int64
	remaining    int64

	mu               sync.Mutex
	current          *bodyReader
	currentRemaining int64
	currentEnd       int64

	atEOF      bool
	total      int64
	totalKnown bool

	err       error
	closed    atomic.Bool
	closeOnce sync.Once
	closeErr  error
}

func newRangeReader(upstream *Upstream, ctx context.Context, extents chan<- tiered.Extent, start, requestedEnd int64, parsed contentRange, body io.ReadCloser) *rangeReader {
	readerCtx, cancel := context.WithCancel(ctx)
	return &rangeReader{
		upstream:         upstream,
		ctx:              readerCtx,
		cancel:           cancel,
		extents:          extents,
		offset:           start,
		requestedEnd:     requestedEnd,
		remaining:        requestedEnd - start + 1,
		current:          newBodyReader(readerCtx, body),
		currentRemaining: parsed.end - parsed.start + 1,
		currentEnd:       parsed.end,
		atEOF:            parsed.totalKnown && parsed.end+1 == parsed.total,
		total:            parsed.total,
		totalKnown:       parsed.totalKnown,
	}
}

func (r *rangeReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if r.err != nil {
		return 0, r.err
	}

	for {
		if r.closed.Load() {
			return 0, r.fail(ErrClosed)
		}
		if r.remaining <= 0 {
			return 0, io.EOF
		}

		r.mu.Lock()
		body := r.current
		r.mu.Unlock()
		if body == nil {
			if r.atEOF {
				return 0, io.EOF
			}
			if openErr := r.openNext(); openErr != nil {
				return 0, r.fail(openErr)
			}
			continue
		}

		limit := int64(len(p))
		if limit > r.remaining {
			limit = r.remaining
		}
		if limit > r.currentRemaining {
			limit = r.currentRemaining
		}
		if limit <= 0 {
			if closeErr := r.closeCurrent(); closeErr != nil {
				return 0, r.fail(closeErr)
			}
			if r.remaining <= 0 || r.atEOF {
				return 0, io.EOF
			}
			continue
		}

		n, readErr := body.Read(p[:limit])
		if n > 0 {
			r.offset += int64(n)
			r.remaining -= int64(n)
			r.currentRemaining -= int64(n)
		}

		if readErr != nil {
			if !errors.Is(readErr, io.EOF) {
				return n, r.fail(readErr)
			}
			if r.currentRemaining > 0 {
				return n, r.fail(fmt.Errorf("tiered/http: range fragment at %d ended before declared end %d: %w", r.offset, r.currentEnd, io.ErrUnexpectedEOF))
			}
			if closeErr := r.closeCurrent(); closeErr != nil {
				return n, r.fail(closeErr)
			}
			if r.remaining <= 0 || r.atEOF {
				return n, io.EOF
			}
			if n > 0 {
				return n, nil
			}
			continue
		}

		if r.currentRemaining == 0 {
			if closeErr := r.closeCurrent(); closeErr != nil {
				return n, r.fail(closeErr)
			}
			if r.remaining <= 0 || r.atEOF {
				return n, io.EOF
			}
			if n > 0 {
				return n, nil
			}
			continue
		}
		return n, nil
	}
}

func (r *rangeReader) openNext() error {
	if r.closed.Load() {
		return ErrClosed
	}
	resp, err := r.upstream.doRangeRequest(r.ctx, r.offset, r.requestedEnd)
	if err != nil {
		return err
	}
	body := resp.Body
	if body == nil {
		body = nethttp.NoBody
	}

	switch resp.StatusCode {
	case nethttp.StatusPartialContent:
		r.upstream.markSupported()
		parsed, validateErr := r.upstream.validateRangeFragment(resp, r.offset, r.requestedEnd)
		if validateErr != nil {
			closeResponseBody(body)
			return validateErr
		}
		if r.totalKnown && parsed.totalKnown && parsed.total != r.total {
			closeResponseBody(body)
			return fmt.Errorf("tiered/http: range GET %s bytes=%d-%d: total changed from %d to %d: %w", r.upstream.target, r.offset, r.requestedEnd, r.total, parsed.total, tiered.ErrExtentConflict)
		}
		if r.totalKnown && parsed.end >= r.total {
			closeResponseBody(body)
			return fmt.Errorf("tiered/http: range GET %s bytes=%d-%d: fragment exceeds known total %d: %w", r.upstream.target, r.offset, r.requestedEnd, r.total, tiered.ErrExtentConflict)
		}
		if parsed.totalKnown {
			r.total = parsed.total
			r.totalKnown = true
			sendExtent(r.ctx, r.extents, tiered.Extent{End: parsed.total})
		}
		current := newBodyReader(r.ctx, body)
		r.mu.Lock()
		if r.closed.Load() {
			r.mu.Unlock()
			_ = current.Close()
			return ErrClosed
		}
		r.current = current
		r.mu.Unlock()
		r.currentRemaining = parsed.end - parsed.start + 1
		r.currentEnd = parsed.end
		if r.totalKnown && parsed.end+1 == r.total {
			r.atEOF = true
		}
		return nil

	case nethttp.StatusRequestedRangeNotSatisfiable:
		r.upstream.markSupported()
		contentRangeHeader := strings.TrimSpace(resp.Header.Get("Content-Range"))
		if contentRangeHeader == "" {
			closeResponseBody(body)
			if r.totalKnown && r.total != r.offset {
				return fmt.Errorf("tiered/http: range GET %s bytes=%d-%d: 416 without Content-Range conflicts with known total %d: %w", r.upstream.target, r.offset, r.requestedEnd, r.total, tiered.ErrExtentConflict)
			}
			r.total = r.offset
			r.totalKnown = true
			r.atEOF = true
			sendExtent(r.ctx, r.extents, tiered.Extent{End: r.offset})
			return nil
		}

		parsed, parseErr := parseContentRange(contentRangeHeader)
		if parseErr != nil {
			closeResponseBody(body)
			return fmt.Errorf("tiered/http: range GET %s bytes=%d-%d: %w", r.upstream.target, r.offset, r.requestedEnd, parseErr)
		}
		if !parsed.unsatisfied {
			closeResponseBody(body)
			return fmt.Errorf("tiered/http: range GET %s bytes=%d-%d: 416 Content-Range %q is not unsatisfied: %w", r.upstream.target, r.offset, r.requestedEnd, contentRangeHeader, ErrInvalidContentRange)
		}
		if parsed.total != r.offset {
			closeResponseBody(body)
			return fmt.Errorf("tiered/http: range GET %s bytes=%d-%d: 416 total %d does not match next offset %d: %w", r.upstream.target, r.offset, r.requestedEnd, parsed.total, r.offset, ErrInvalidContentRange)
		}
		if r.totalKnown && parsed.total != r.total {
			closeResponseBody(body)
			return fmt.Errorf("tiered/http: range GET %s bytes=%d-%d: total changed from %d to %d: %w", r.upstream.target, r.offset, r.requestedEnd, r.total, parsed.total, tiered.ErrExtentConflict)
		}
		closeResponseBody(body)
		r.total = parsed.total
		r.totalKnown = true
		r.atEOF = true
		sendExtent(r.ctx, r.extents, tiered.Extent{End: parsed.total})
		return nil

	case nethttp.StatusOK:
		r.upstream.markUnsupported()
		closeResponseBody(body)
		return fmt.Errorf("tiered/http: range GET %s bytes=%d-%d: server ignored Range and returned 200: %w", r.upstream.target, r.offset, r.requestedEnd, ErrRangeUnsupported)

	default:
		closeResponseBody(body)
		return &HTTPStatusError{
			StatusCode: resp.StatusCode,
			Status:     resp.Status,
			URL:        targetString(r.upstream.target),
		}
	}
}

func (r *rangeReader) Close() error {
	r.closeOnce.Do(func() {
		r.closed.Store(true)
		r.cancel()
		r.mu.Lock()
		body := r.current
		r.current = nil
		r.mu.Unlock()
		if body != nil {
			r.closeErr = body.Close()
		}
	})
	return r.closeErr
}

func (r *rangeReader) fail(err error) error {
	if closeErr := r.closeCurrent(); closeErr != nil {
		err = errors.Join(err, closeErr)
	}
	if r.err == nil {
		r.err = err
	}
	return r.err
}

func (r *rangeReader) closeCurrent() error {
	r.mu.Lock()
	body := r.current
	r.current = nil
	r.mu.Unlock()
	if body == nil {
		return nil
	}
	return body.Close()
}
