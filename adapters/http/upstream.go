package http

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	nethttp "net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	tiered "github.com/geektr-cloud/go-tiered-cache"
)

// Upstream serves one immutable HTTP object through tiered.UpstreamProvider and
// tiered.SequentialProvider. It issues byte-range requests for ReadSection and
// plain GET requests for Open.
type Upstream struct {
	client  *nethttp.Client
	target  *url.URL
	headers nethttp.Header

	rangeSupport atomic.Int32

	representation *representationExpectation

	mu        sync.Mutex
	pending   *pendingResponse
	closed    bool
	closeOnce sync.Once
	closeErr  error
}

type pendingResponse struct {
	body          io.ReadCloser
	status        int
	contentLength int64
	contentRange  contentRange
}

var (
	_ tiered.UpstreamProvider   = (*Upstream)(nil)
	_ tiered.SequentialProvider = (*Upstream)(nil)
)

// NewUpstreamFromURL constructs an Upstream for rawURL. Range capability starts
// unknown and is discovered from responses. WithExpectedRepresentation is
// rejected because this constructor has no initial response baseline.
func NewUpstreamFromURL(rawURL string, opts ...Option) (*Upstream, error) {
	cfg, err := applyOptions(opts)
	if err != nil {
		return nil, err
	}
	if cfg.expectedRepresentation != nil {
		return nil, errors.New("tiered/http: WithExpectedRepresentation requires an initial response; use NewUpstreamFromResponse")
	}
	target, err := parseTargetURL(rawURL)
	if err != nil {
		return nil, err
	}
	return &Upstream{
		client:  cfg.buildClient(),
		target:  target,
		headers: cloneHeader(cfg.header),
	}, nil
}

// NewUpstreamFromResponse constructs an Upstream from an existing response and
// takes ownership of resp.Body. A 200 body can serve Open, and can also serve a
// first ReadSection when the response advertises byte-range support. A 206 body
// can serve a first ReadSection that it fully contains, and can serve Open when
// it covers the complete object. New requests use resp.Request.URL and inherit
// a copy of its headers with Range removed. A response without a request URL can
// still serve a compatible pending body, but cannot initiate later requests.
func NewUpstreamFromResponse(resp *nethttp.Response, opts ...Option) (*Upstream, error) {
	if resp == nil {
		return nil, errors.New("tiered/http: nil response")
	}
	cfg, err := applyOptions(opts)
	if err != nil {
		closeResponseBody(resp.Body)
		return nil, err
	}
	var target *url.URL
	var headers nethttp.Header
	if resp.Request != nil {
		headers = canonicalHeader(resp.Request.Header)
		if resp.Request.URL != nil {
			var err error
			target, err = validateTargetURL(resp.Request.URL)
			if err != nil {
				closeResponseBody(resp.Body)
				return nil, err
			}
		}
	}
	if resp.StatusCode != nethttp.StatusOK && resp.StatusCode != nethttp.StatusPartialContent {
		closeResponseBody(resp.Body)
		return nil, &HTTPStatusError{
			StatusCode: resp.StatusCode,
			Status:     resp.Status,
			URL:        targetString(target),
		}
	}
	var representation *representationExpectation
	if cfg.expectedRepresentation != nil {
		representation = newRepresentationExpectation(*cfg.expectedRepresentation, resp.Header)
		if err := representation.validateInitial(resp, targetString(target)); err != nil {
			closeResponseBody(resp.Body)
			return nil, err
		}
	}
	if encoding := strings.TrimSpace(resp.Header.Get("Content-Encoding")); encoding != "" && !strings.EqualFold(encoding, "identity") {
		closeResponseBody(resp.Body)
		return nil, fmt.Errorf("tiered/http: response %s uses %q: %w", targetString(target), encoding, ErrUnsupportedContentEncoding)
	}

	removeHeader(headers, "Range")
	// An inherited gzip encoding would make byte offsets meaningless once the
	// transport transparently decompresses the body.
	removeHeader(headers, "Accept-Encoding")
	headers = mergeHeader(headers, cfg.header)

	u := &Upstream{
		client:         cfg.buildClient(),
		target:         target,
		headers:        headers,
		representation: representation,
	}

	body := resp.Body
	if body == nil {
		body = nethttp.NoBody
	}
	if resp.StatusCode == nethttp.StatusPartialContent {
		parsed, parseErr := parseContentRange(resp.Header.Get("Content-Range"))
		if parseErr != nil {
			closeResponseBody(body)
			return nil, fmt.Errorf("tiered/http: response %s: %w", targetString(target), parseErr)
		}
		if parsed.unsatisfied {
			closeResponseBody(body)
			return nil, fmt.Errorf("tiered/http: response %s: unsatisfied Content-Range for 206: %w", targetString(target), ErrInvalidContentRange)
		}
		expected := parsed.end - parsed.start + 1
		if expected <= 0 {
			closeResponseBody(body)
			return nil, fmt.Errorf("tiered/http: response %s: invalid Content-Range length: %w", targetString(target), ErrInvalidContentRange)
		}
		contentLength := responseContentLength(resp)
		if contentLength >= 0 && contentLength != expected {
			closeResponseBody(body)
			return nil, fmt.Errorf("tiered/http: response %s: Content-Length %d does not match Content-Range %q: %w", targetString(target), contentLength, resp.Header.Get("Content-Range"), ErrInvalidContentRange)
		}
		u.rangeSupport.Store(int32(RangeSupportSupported))
		u.pending = &pendingResponse{
			body:          body,
			status:        resp.StatusCode,
			contentLength: contentLength,
			contentRange:  parsed,
		}
	} else {
		u.observeAcceptRanges(resp.Header)
		u.pending = &pendingResponse{
			body:          body,
			status:        resp.StatusCode,
			contentLength: responseContentLength(resp),
		}
	}
	return u, nil
}

// RangeSupport reports the currently known range capability.
func (u *Upstream) RangeSupport() RangeSupport {
	return RangeSupport(u.rangeSupport.Load())
}

// SupportsRanges reports whether byte-range requests are known to work.
func (u *Upstream) SupportsRanges() bool {
	return u.RangeSupport() == RangeSupportSupported
}

// Close releases an existing response body that has not been handed to a
// reader. Bodies returned by Open and ReadSection are owned by the caller and
// must be closed by it. Close is idempotent.
func (u *Upstream) Close() error {
	u.closeOnce.Do(func() {
		u.mu.Lock()
		u.closed = true
		pending := u.pending
		u.pending = nil
		u.mu.Unlock()
		if pending != nil && pending.body != nil {
			u.closeErr = pending.body.Close()
		}
	})
	return u.closeErr
}

// Open starts a plain GET without a Range header. A 200 response is served as
// the complete object. A pending response from NewUpstreamFromResponse is
// reused when it is a 200 or a 206 covering the complete object.
func (u *Upstream) Open(ctx context.Context, extents chan<- tiered.Extent) (io.ReadCloser, error) {
	if ctx == nil {
		return nil, errors.New("tiered/http: nil context")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	pending, err := u.takePending()
	if err != nil {
		return nil, err
	}
	if pending != nil {
		if pending.status == nethttp.StatusOK {
			if pending.contentLength >= 0 {
				sendExtent(ctx, extents, tiered.Extent{End: pending.contentLength})
				return newPendingResponseReader(newExactBodyReader(ctx, pending.body, pending.contentLength)), nil
			}
			return newPendingResponseReader(newBodyReader(ctx, pending.body)), nil
		}
		if pending.contentRange.start == 0 && pending.contentRange.totalKnown && pending.contentRange.end+1 == pending.contentRange.total {
			sendExtent(ctx, extents, tiered.Extent{End: pending.contentRange.total})
			return newPendingResponseReader(newExactBodyReader(ctx, pending.body, pending.contentRange.total)), nil
		}
		if closeErr := pending.body.Close(); closeErr != nil {
			return nil, fmt.Errorf("tiered/http: discard pending response: %w", closeErr)
		}
	}
	return u.openSequential(ctx, extents)
}

// ReadSection requests exactly size bytes at offset. Each 206 must start at the
// next requested offset and must not extend past the requested end; a shorter
// fragment is followed by another range request until the section is complete
// or the object EOF is confirmed. A 200 response means the server ignored
// Range; it is reported as ErrRangeUnsupported. An initial 416 reports the
// object extent when possible and wraps tiered.ErrOutOfRange.
func (u *Upstream) ReadSection(ctx context.Context, offset, size int64, extents chan<- tiered.Extent) (io.ReadCloser, error) {
	if ctx == nil {
		return nil, errors.New("tiered/http: nil context")
	}
	if offset < 0 || size < 0 || size > math.MaxInt64-offset {
		return nil, fmt.Errorf("tiered/http: invalid range offset=%d size=%d: %w", offset, size, tiered.ErrInvalidRange)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if size == 0 {
		return emptyReader{}, nil
	}

	pending, err := u.takePending()
	if err != nil {
		return nil, err
	}
	if pending != nil {
		reader, used, reuseErr := u.reusePending(ctx, pending, offset, size, extents)
		if used {
			return reader, reuseErr
		}
		if closeErr := pending.body.Close(); closeErr != nil {
			return nil, fmt.Errorf("tiered/http: discard pending response: %w", closeErr)
		}
	}
	return u.openSection(ctx, offset, size, extents)
}

func (u *Upstream) reusePending(ctx context.Context, pending *pendingResponse, offset, size int64, extents chan<- tiered.Extent) (io.ReadCloser, bool, error) {
	if pending.status == nethttp.StatusOK {
		if !u.SupportsRanges() {
			return nil, false, nil
		}
		if pending.contentLength >= 0 {
			if offset > pending.contentLength {
				closeResponseBody(pending.body)
				sendExtent(ctx, extents, tiered.Extent{End: pending.contentLength})
				return nil, true, fmt.Errorf("tiered/http: section [%d,%d) starts outside extent %d: %w", offset, offset+size, pending.contentLength, tiered.ErrOutOfRange)
			}
			// The pending 200 is the complete representation. A request extending
			// past its end must be allowed to reach EOF so the tiered cache can
			// apply its normal extent-discovery and strict-section semantics.
			sendExtent(ctx, extents, tiered.Extent{End: pending.contentLength})
		}
		return newPendingResponseReader(&sectionReader{
			body:          newBodyReader(ctx, pending.body),
			skip:          offset,
			remaining:     size,
			bodyRemaining: pending.contentLength,
		}), true, nil
	}

	if !pending.contentRange.canServe(offset, size) {
		if pending.contentRange.totalKnown && offset >= pending.contentRange.total {
			closeResponseBody(pending.body)
			sendExtent(ctx, extents, tiered.Extent{End: pending.contentRange.total})
			return nil, true, fmt.Errorf("tiered/http: section [%d,%d) outside extent %d: %w", offset, offset+size, pending.contentRange.total, tiered.ErrOutOfRange)
		}
		return nil, false, nil
	}
	if pending.contentRange.totalKnown {
		sendExtent(ctx, extents, tiered.Extent{End: pending.contentRange.total})
	}
	return newPendingResponseReader(&sectionReader{
		body:          newBodyReader(ctx, pending.body),
		skip:          offset - pending.contentRange.start,
		remaining:     size,
		bodyRemaining: pending.contentRange.end - pending.contentRange.start + 1,
	}), true, nil
}

func (u *Upstream) openSequential(ctx context.Context, extents chan<- tiered.Extent) (io.ReadCloser, error) {
	req, err := u.newRequest(ctx)
	if err != nil {
		return nil, err
	}
	removeHeader(req.Header, "Range")

	resp, err := u.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("tiered/http: GET %s: %w", u.target, err)
	}
	body := resp.Body
	if body == nil {
		body = nethttp.NoBody
	}
	if resp.StatusCode != nethttp.StatusOK {
		closeResponseBody(body)
		if resp.StatusCode == nethttp.StatusPartialContent {
			u.markSupported()
		}
		return nil, &HTTPStatusError{
			StatusCode: resp.StatusCode,
			Status:     resp.Status,
			URL:        u.target.String(),
		}
	}
	u.observeAcceptRanges(resp.Header)
	if u.representation != nil {
		if err := u.representation.validateFull(resp, u.target.String()); err != nil {
			closeResponseBody(body)
			return nil, err
		}
	}
	if contentLength := responseContentLength(resp); contentLength >= 0 {
		sendExtent(ctx, extents, tiered.Extent{End: contentLength})
		return newExactBodyReader(ctx, body, contentLength), nil
	}
	return newBodyReader(ctx, body), nil
}

func (u *Upstream) openSection(ctx context.Context, offset, size int64, extents chan<- tiered.Extent) (io.ReadCloser, error) {
	requestedEnd := offset + size - 1
	resp, err := u.doRangeRequest(ctx, offset, requestedEnd)
	if err != nil {
		return nil, err
	}
	transition, err := u.transitionRangeResponse(resp, offset, requestedEnd)
	if err != nil {
		return nil, err
	}
	if transition.fragment != nil {
		if transition.extentKnown {
			sendExtent(ctx, extents, transition.extent)
		}
		fragment := transition.fragment
		return newRangeReader(u, ctx, extents, offset, requestedEnd, fragment.contentRange, fragment.body), nil
	}

	if transition.extentKnown {
		sendExtent(ctx, extents, transition.extent)
	}
	if offset == 0 && (!transition.extentKnown || transition.extent.End == 0) {
		// A range request starting at zero is unsatisfiable only when the
		// object itself is empty. A missing Content-Range cannot establish a
		// nonzero extent for this special case.
		if !transition.extentKnown {
			sendExtent(ctx, extents, tiered.Extent{End: 0})
		}
		return emptyReader{}, nil
	}
	return nil, fmt.Errorf("tiered/http: range GET %s bytes=%d-%d: not satisfiable: %w", u.target, offset, requestedEnd, tiered.ErrOutOfRange)
}

func (u *Upstream) doRangeRequest(ctx context.Context, start, end int64) (*nethttp.Response, error) {
	req, err := u.newRequest(ctx)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end))
	resp, err := u.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("tiered/http: range GET %s bytes=%d-%d: %w", u.target, start, end, err)
	}
	return resp, nil
}

// validateRangeFragment accepts a 206 whose start matches the request and
// whose end does not exceed it. A shorter end is valid when the server split
// the range or reached the object EOF; the reader hides fragment boundaries
// from the tiered core.
func (u *Upstream) validateRangeFragment(resp *nethttp.Response, start, requestedEnd int64) (contentRange, error) {
	parsed, err := parseContentRange(resp.Header.Get("Content-Range"))
	if err != nil {
		return contentRange{}, fmt.Errorf("tiered/http: range GET %s bytes=%d-%d: %w", u.target, start, requestedEnd, err)
	}
	if parsed.unsatisfied || parsed.start != start || parsed.end > requestedEnd {
		return contentRange{}, fmt.Errorf("tiered/http: range GET %s bytes=%d-%d: Content-Range %q does not match request: %w", u.target, start, requestedEnd, resp.Header.Get("Content-Range"), ErrInvalidContentRange)
	}
	responseSize := parsed.end - parsed.start + 1
	if contentLength := responseContentLength(resp); contentLength >= 0 && contentLength != responseSize {
		return contentRange{}, fmt.Errorf("tiered/http: range GET %s bytes=%d-%d: Content-Length %d does not match fragment size %d: %w", u.target, start, requestedEnd, contentLength, responseSize, ErrInvalidContentRange)
	}
	return parsed, nil
}

func (u *Upstream) newRequest(ctx context.Context) (*nethttp.Request, error) {
	if u.target == nil {
		return nil, errors.New("tiered/http: response has no request URL for a new request")
	}
	req, err := nethttp.NewRequestWithContext(ctx, nethttp.MethodGet, u.target.String(), nil)
	if err != nil {
		return nil, fmt.Errorf("tiered/http: build request for %s: %w", u.target, err)
	}
	for key, values := range u.headers {
		req.Header[key] = append([]string(nil), values...)
	}
	stripUnsafeRequestHeaders(req.Header)
	removeHeader(req.Header, "Range")
	// Byte offsets refer to the encoded representation. Always request an
	// unencoded body, even when an injected header asks for compression.
	removeHeader(req.Header, "Accept-Encoding")
	req.Header.Set("Accept-Encoding", "identity")
	return req, nil
}

func (u *Upstream) takePending() (*pendingResponse, error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.closed {
		return nil, ErrClosed
	}
	pending := u.pending
	u.pending = nil
	return pending, nil
}

func (u *Upstream) observeAcceptRanges(header nethttp.Header) {
	values := header.Values("Accept-Ranges")
	if len(values) == 0 {
		return
	}
	for _, value := range values {
		for _, token := range strings.Split(value, ",") {
			if strings.EqualFold(strings.TrimSpace(token), "bytes") {
				u.markSupported()
				return
			}
		}
	}
	u.markUnsupported()
}

func (u *Upstream) markSupported() {
	u.rangeSupport.Store(int32(RangeSupportSupported))
}

func (u *Upstream) markUnsupported() {
	u.rangeSupport.Store(int32(RangeSupportUnsupported))
}

func parseTargetURL(rawURL string) (*url.URL, error) {
	if strings.TrimSpace(rawURL) == "" {
		return nil, errors.New("tiered/http: empty URL")
	}
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("tiered/http: parse URL %q: %w", rawURL, err)
	}
	return validateTargetURL(parsed)
}

func targetString(target *url.URL) string {
	if target == nil {
		return "<unknown>"
	}
	return target.String()
}

func validateTargetURL(target *url.URL) (*url.URL, error) {
	if target == nil {
		return nil, errors.New("tiered/http: nil URL")
	}
	if target.Scheme != "http" && target.Scheme != "https" {
		return nil, fmt.Errorf("tiered/http: unsupported URL scheme %q", target.Scheme)
	}
	if target.Host == "" {
		return nil, fmt.Errorf("tiered/http: URL %q has no host", target.String())
	}
	clone := *target
	return &clone, nil
}

func sendExtent(ctx context.Context, extents chan<- tiered.Extent, extent tiered.Extent) {
	if extents == nil {
		return
	}
	select {
	case extents <- extent:
	case <-ctx.Done():
	}
}

// responseContentLength returns the declared body length, or -1 when it is not
// known. It prefers the Content-Length header so that a zero-valued
// http.Response built by hand is not mistaken for an empty body.
func responseContentLength(resp *nethttp.Response) int64 {
	if resp == nil {
		return -1
	}
	if value := strings.TrimSpace(resp.Header.Get("Content-Length")); value != "" {
		if parsed, err := strconv.ParseInt(value, 10, 64); err == nil && parsed >= 0 {
			return parsed
		}
	}
	if resp.ContentLength > 0 {
		return resp.ContentLength
	}
	return -1
}

func closeResponseBody(body io.ReadCloser) {
	if body != nil {
		_ = body.Close()
	}
}
