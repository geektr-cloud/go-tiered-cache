package http

import (
	"context"
	"errors"
	"fmt"
	"io"
	nethttp "net/http"
	"sync"
)

// PendingResponseReader is implemented by readers that consume the response
// body supplied to NewUpstreamFromResponse. Readers from new HTTP requests and
// empty readers do not implement it.
type PendingResponseReader interface {
	io.ReadCloser
	UsedPendingResponse() bool
}

type pendingResponseReader struct {
	io.ReadCloser
}

var _ PendingResponseReader = (*pendingResponseReader)(nil)

func newPendingResponseReader(reader io.ReadCloser) io.ReadCloser {
	return &pendingResponseReader{ReadCloser: reader}
}

func (*pendingResponseReader) UsedPendingResponse() bool { return true }

// bodyReader closes a response body when its context is cancelled. Close stops
// the cancellation callback and closes the body exactly once.
type bodyReader struct {
	ctx  context.Context
	body io.ReadCloser
	stop func() bool

	closeOnce sync.Once
	closeErr  error
}

func newBodyReader(ctx context.Context, body io.ReadCloser) *bodyReader {
	if body == nil {
		body = nethttp.NoBody
	}
	r := &bodyReader{ctx: ctx, body: body}
	r.stop = context.AfterFunc(ctx, func() {
		_ = r.close()
	})
	return r
}

func (r *bodyReader) Read(p []byte) (int, error) {
	n, err := r.body.Read(p)
	if err != nil && r.ctx.Err() != nil {
		return n, fmt.Errorf("tiered/http: read response body: %w", r.ctx.Err())
	}
	return n, err
}

func (r *bodyReader) Close() error {
	if r.stop != nil {
		r.stop()
	}
	return r.close()
}

func (r *bodyReader) close() error {
	r.closeOnce.Do(func() {
		r.closeErr = r.body.Close()
	})
	return r.closeErr
}

// exactBodyReader exposes exactly the length declared by response metadata.
// Clean EOF before that length is a malformed response, not object EOF.
type exactBodyReader struct {
	body      *bodyReader
	remaining int64
}

func newExactBodyReader(ctx context.Context, body io.ReadCloser, size int64) io.ReadCloser {
	return &exactBodyReader{body: newBodyReader(ctx, body), remaining: size}
}

func (r *exactBodyReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if r.remaining == 0 {
		return 0, io.EOF
	}
	if int64(len(p)) > r.remaining {
		p = p[:r.remaining]
	}
	n, err := r.body.Read(p)
	r.remaining -= int64(n)
	if errors.Is(err, io.EOF) && r.remaining > 0 {
		return n, fmt.Errorf("tiered/http: response body ended with %d declared bytes unread: %w", r.remaining, io.ErrUnexpectedEOF)
	}
	return n, err
}

func (r *exactBodyReader) Close() error {
	return r.body.Close()
}

// sectionReader discards bytes before a requested offset and then exposes at
// most remaining bytes from one response body. bodyRemaining is the complete
// fragment length, or -1 when a 200 response has no declared length.
type sectionReader struct {
	body          *bodyReader
	skip          int64
	remaining     int64
	bodyRemaining int64
}

func (r *sectionReader) Read(p []byte) (int, error) {
	if r.skip > 0 {
		skipped, err := io.CopyN(io.Discard, r.body, r.skip)
		r.skip -= skipped
		if r.bodyRemaining >= 0 {
			r.bodyRemaining -= skipped
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return 0, fmt.Errorf("tiered/http: response body ended before section offset: %w", io.ErrUnexpectedEOF)
			}
			return 0, err
		}
	}
	if r.remaining <= 0 || r.bodyRemaining == 0 {
		return 0, io.EOF
	}
	limit := int64(len(p))
	if limit > r.remaining {
		limit = r.remaining
	}
	if r.bodyRemaining > 0 && limit > r.bodyRemaining {
		limit = r.bodyRemaining
	}
	n, err := r.body.Read(p[:limit])
	r.remaining -= int64(n)
	if r.bodyRemaining >= 0 {
		r.bodyRemaining -= int64(n)
	}
	if errors.Is(err, io.EOF) && r.bodyRemaining > 0 {
		return n, fmt.Errorf("tiered/http: response fragment ended with %d declared bytes unread: %w", r.bodyRemaining, io.ErrUnexpectedEOF)
	}
	return n, err
}

func (r *sectionReader) Close() error {
	return r.body.Close()
}

type emptyReader struct{}

func (emptyReader) Read([]byte) (int, error) { return 0, io.EOF }
func (emptyReader) Close() error             { return nil }
