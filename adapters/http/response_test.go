package http

import (
	"context"
	"errors"
	"io"
	nethttp "net/http"
	"testing"
	"time"

	tiered "github.com/geektr-cloud/go-tiered-cache"
)

func TestResponseOpenReuses200(t *testing.T) {
	body := newTrackingBody("hello")
	transport := &countingTransport{body: "ab"}
	resp := testResponse(
		nethttp.StatusOK,
		"http://example.test/object",
		nethttp.Header{"Accept-Ranges": {"bytes"}},
		body,
		5,
	)
	u, err := NewUpstreamFromResponse(resp, WithTransport(transport))
	if err != nil {
		t.Fatalf("NewUpstreamFromResponse: %v", err)
	}
	if !u.SupportsRanges() {
		t.Fatalf("RangeSupport = %v, want supported from Accept-Ranges", u.RangeSupport())
	}

	extents := make(chan tiered.Extent, 1)
	reader, err := u.Open(context.Background(), extents)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	requirePendingResponseMarker(t, reader, true)
	if got := readAll(t, reader); got != "hello" {
		t.Fatalf("Open body = %q, want hello", got)
	}
	if extent := wantExtent(t, extents); extent.End != 5 {
		t.Fatalf("extent = %+v, want end 5", extent)
	}
	if got := transport.calls.Load(); got != 0 {
		t.Fatalf("transport calls = %d, want 0 (pending body reused)", got)
	}
	if !body.isClosed() {
		t.Fatal("pending body not closed after reader close")
	}
}

func TestResponseWithoutRequestURLReusesBody(t *testing.T) {
	for _, withRequest := range []bool{false, true} {
		name := "missing request"
		if withRequest {
			name = "missing request URL"
		}
		t.Run(name, func(t *testing.T) {
			body := newTrackingBody("hello")
			resp := &nethttp.Response{
				StatusCode:    nethttp.StatusOK,
				Header:        make(nethttp.Header),
				Body:          body,
				ContentLength: 5,
			}
			if withRequest {
				resp.Request = &nethttp.Request{}
			}
			u, err := NewUpstreamFromResponse(resp)
			if err != nil {
				t.Fatal(err)
			}
			reader, err := u.Open(t.Context(), nil)
			if err != nil {
				t.Fatal(err)
			}
			if got := readAll(t, reader); got != "hello" {
				t.Fatalf("body = %q, want hello", got)
			}
		})
	}
}

func TestResponseWithoutURLReusesFinal206ForOverlongSection(t *testing.T) {
	body := newTrackingBody("hello")
	resp := &nethttp.Response{
		StatusCode:    nethttp.StatusPartialContent,
		Header:        nethttp.Header{"Content-Range": {"bytes 0-4/5"}},
		Body:          body,
		ContentLength: 5,
	}
	u, err := NewUpstreamFromResponse(resp)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := u.ReadSection(t.Context(), 0, 10, nil)
	if err != nil {
		t.Fatal(err)
	}
	requirePendingResponseMarker(t, reader, true)
	if got := readAll(t, reader); got != "hello" {
		t.Fatalf("body = %q, want hello", got)
	}
}

func TestResponseWithoutURLCannotMakeNewRequest(t *testing.T) {
	body := newTrackingBody("cde")
	resp := &nethttp.Response{
		StatusCode:    nethttp.StatusPartialContent,
		Header:        nethttp.Header{"Content-Range": {"bytes 2-4/10"}},
		Body:          body,
		ContentLength: 3,
	}
	u, err := NewUpstreamFromResponse(resp)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := u.Open(t.Context(), nil); err == nil {
		t.Fatal("Open succeeded without a URL for the required new request")
	}
	if !body.isClosed() {
		t.Fatal("partial response body was not closed")
	}
}

func TestResponseOpenReusesComplete206(t *testing.T) {
	body := newTrackingBody("hello")
	header := nethttp.Header{"Content-Range": {"bytes 0-4/5"}}
	resp := testResponse(nethttp.StatusPartialContent, "http://example.test/object", header, body, 5)
	transport := &countingTransport{body: "ab"}
	u, err := NewUpstreamFromResponse(resp, WithTransport(transport))
	if err != nil {
		t.Fatalf("NewUpstreamFromResponse: %v", err)
	}

	extents := make(chan tiered.Extent, 1)
	reader, err := u.Open(context.Background(), extents)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	requirePendingResponseMarker(t, reader, true)
	if got := readAll(t, reader); got != "hello" {
		t.Fatalf("Open body = %q, want hello", got)
	}
	if extent := wantExtent(t, extents); extent.End != 5 {
		t.Fatalf("extent = %+v, want end 5", extent)
	}
	if got := transport.calls.Load(); got != 0 {
		t.Fatalf("transport calls = %d, want 0", got)
	}
}

func TestResponseOpenDiscardsPartial206(t *testing.T) {
	oldBody := newTrackingBody("cde")
	header := nethttp.Header{"Content-Range": {"bytes 2-4/10"}}
	resp := testResponse(nethttp.StatusPartialContent, "http://example.test/object", header, oldBody, 3)
	transport := roundTripFunc(func(req *nethttp.Request) (*nethttp.Response, error) {
		return testResponseWithRequest(req, nethttp.StatusOK, nethttp.Header{"Accept-Ranges": {"bytes"}}, newTrackingBody("0123456789"), 10), nil
	})
	u, err := NewUpstreamFromResponse(resp, WithTransport(transport))
	if err != nil {
		t.Fatalf("NewUpstreamFromResponse: %v", err)
	}

	extents := make(chan tiered.Extent, 1)
	reader, err := u.Open(context.Background(), extents)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	requirePendingResponseMarker(t, reader, false)
	if got := readAll(t, reader); got != "0123456789" {
		t.Fatalf("Open body = %q, want whole object", got)
	}
	if extent := wantExtent(t, extents); extent.End != 10 {
		t.Fatalf("extent = %+v, want end 10", extent)
	}
	if !oldBody.isClosed() {
		t.Fatal("partial 206 body was not closed when discarded")
	}
}

func TestResponseFirstReadSectionReuses200(t *testing.T) {
	body := newTrackingBody("hello")
	resp := testResponse(
		nethttp.StatusOK,
		"http://example.test/object",
		nethttp.Header{"Accept-Ranges": {"bytes"}},
		body,
		5,
	)
	transport := &countingTransport{body: "ab"}
	u, err := NewUpstreamFromResponse(resp, WithTransport(transport))
	if err != nil {
		t.Fatalf("NewUpstreamFromResponse: %v", err)
	}

	extents := make(chan tiered.Extent, 1)
	reader, err := u.ReadSection(context.Background(), 3, 2, extents)
	if err != nil {
		t.Fatalf("ReadSection: %v", err)
	}
	requirePendingResponseMarker(t, reader, true)
	if got := readAll(t, reader); got != "lo" {
		t.Fatalf("section = %q, want lo", got)
	}
	if extent := wantExtent(t, extents); extent.End != 5 {
		t.Fatalf("extent = %+v, want end 5", extent)
	}
	if got := transport.calls.Load(); got != 0 {
		t.Fatalf("transport calls = %d, want 0 (pending body reused)", got)
	}
	if got := body.closeCount(); got != 1 {
		t.Fatalf("body close count = %d, want 1", got)
	}
}

func TestResponseFirstReadSectionSkipsIntoContained206(t *testing.T) {
	body := newTrackingBody("cde")
	header := nethttp.Header{"Content-Range": {"bytes 2-4/10"}}
	resp := testResponse(nethttp.StatusPartialContent, "http://example.test/object", header, body, 3)
	transport := &countingTransport{body: "ab"}
	u, err := NewUpstreamFromResponse(resp, WithTransport(transport))
	if err != nil {
		t.Fatalf("NewUpstreamFromResponse: %v", err)
	}

	extents := make(chan tiered.Extent, 1)
	reader, err := u.ReadSection(context.Background(), 3, 2, extents)
	if err != nil {
		t.Fatalf("ReadSection: %v", err)
	}
	requirePendingResponseMarker(t, reader, true)
	if got := readAll(t, reader); got != "de" {
		t.Fatalf("section = %q, want de", got)
	}
	if extent := wantExtent(t, extents); extent.End != 10 {
		t.Fatalf("extent = %+v, want end 10", extent)
	}
	if got := transport.calls.Load(); got != 0 {
		t.Fatalf("transport calls = %d, want 0", got)
	}
}

func TestResponse206NotContainedDiscardsPending(t *testing.T) {
	oldBody := newTrackingBody("01")
	header := nethttp.Header{"Content-Range": {"bytes 0-1/10"}}
	resp := testResponse(nethttp.StatusPartialContent, "http://example.test/object", header, oldBody, 2)
	transport := roundTripFunc(func(req *nethttp.Request) (*nethttp.Response, error) {
		header := nethttp.Header{"Content-Range": {"bytes 5-6/10"}}
		return testResponseWithRequest(req, nethttp.StatusPartialContent, header, newTrackingBody("56"), 2), nil
	})
	u, err := NewUpstreamFromResponse(resp, WithTransport(transport))
	if err != nil {
		t.Fatalf("NewUpstreamFromResponse: %v", err)
	}

	extents := make(chan tiered.Extent, 1)
	reader, err := u.ReadSection(context.Background(), 5, 2, extents)
	if err != nil {
		t.Fatalf("ReadSection: %v", err)
	}
	requirePendingResponseMarker(t, reader, false)
	if got := readAll(t, reader); got != "56" {
		t.Fatalf("section = %q, want 56", got)
	}
	if extent := wantExtent(t, extents); extent.End != 10 {
		t.Fatalf("extent = %+v, want end 10", extent)
	}
	if !oldBody.isClosed() {
		t.Fatal("pending 206 body was not closed")
	}
}

func TestResponse200WithoutRangeAdvertiseIsNotReused(t *testing.T) {
	body := newTrackingBody("hello")
	resp := testResponse(
		nethttp.StatusOK,
		"http://example.test/object",
		nethttp.Header{"Accept-Ranges": {"none"}},
		body,
		5,
	)
	transport := roundTripFunc(func(req *nethttp.Request) (*nethttp.Response, error) {
		header := nethttp.Header{"Content-Range": {"bytes 0-1/5"}}
		return testResponseWithRequest(req, nethttp.StatusPartialContent, header, newTrackingBody("he"), 2), nil
	})
	u, err := NewUpstreamFromResponse(resp, WithTransport(transport))
	if err != nil {
		t.Fatalf("NewUpstreamFromResponse: %v", err)
	}

	reader, err := u.ReadSection(context.Background(), 0, 2, nil)
	if err != nil {
		t.Fatalf("ReadSection: %v", err)
	}
	requirePendingResponseMarker(t, reader, false)
	if got := readAll(t, reader); got != "he" {
		t.Fatalf("section = %q, want he", got)
	}
	if !body.isClosed() {
		t.Fatal("unusable pending body was not closed")
	}
}

func TestResponseShortBodyIsUnexpectedEOF(t *testing.T) {
	tests := []struct {
		name        string
		status      int
		header      nethttp.Header
		length      int64
		readSection bool
	}{
		{name: "open 200", status: nethttp.StatusOK, length: 5},
		{name: "section 200", status: nethttp.StatusOK, header: nethttp.Header{"Accept-Ranges": {"bytes"}}, length: 5, readSection: true},
		{name: "section 206 unknown total", status: nethttp.StatusPartialContent, header: nethttp.Header{"Content-Range": {"bytes 0-4/*"}}, length: -1, readSection: true},
		{name: "section 206 known total", status: nethttp.StatusPartialContent, header: nethttp.Header{"Content-Range": {"bytes 0-4/100"}}, length: 5, readSection: true},
		{name: "open complete 206", status: nethttp.StatusPartialContent, header: nethttp.Header{"Content-Range": {"bytes 0-4/5"}}, length: 5},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			body := newTrackingBody("he")
			resp := testResponse(test.status, "http://example.test/object", test.header, body, test.length)
			u, err := NewUpstreamFromResponse(resp)
			if err != nil {
				t.Fatal(err)
			}
			var reader io.ReadCloser
			if test.readSection {
				reader, err = u.ReadSection(t.Context(), 0, 5, nil)
			} else {
				reader, err = u.Open(t.Context(), nil)
			}
			if err != nil {
				t.Fatal(err)
			}
			data, err := io.ReadAll(reader)
			if string(data) != "he" || !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("read = %q, %v; want he and unexpected EOF", data, err)
			}
			if err := reader.Close(); err != nil {
				t.Fatal(err)
			}
			if !body.isClosed() {
				t.Fatal("response body was not closed")
			}
		})
	}
}

func TestResponseRejectsContentEncoding(t *testing.T) {
	body := newTrackingBody("compressed bytes")
	resp := testResponse(nethttp.StatusOK, "http://example.test/object", nethttp.Header{"Content-Encoding": {"gzip"}}, body, -1)
	if _, err := NewUpstreamFromResponse(resp); !errors.Is(err, ErrUnsupportedContentEncoding) {
		t.Fatalf("error = %v, want ErrUnsupportedContentEncoding", err)
	}
	if !body.isClosed() {
		t.Fatal("encoded response body was not closed")
	}
}

func TestResponseConstructionErrors(t *testing.T) {
	t.Run("nil response", func(t *testing.T) {
		if _, err := NewUpstreamFromResponse(nil); err == nil {
			t.Fatal("expected error")
		}
	})

	t.Run("unexpected status", func(t *testing.T) {
		body := newTrackingBody("")
		resp := testResponse(nethttp.StatusNotFound, "http://example.test/object", nil, body, 0)
		_, err := NewUpstreamFromResponse(resp)
		var statusErr *HTTPStatusError
		if !errors.As(err, &statusErr) || statusErr.StatusCode != nethttp.StatusNotFound {
			t.Fatalf("error = %v, want 404 HTTPStatusError", err)
		}
		if !body.isClosed() {
			t.Fatal("body was not closed on construction error")
		}
	})

	t.Run("malformed content range", func(t *testing.T) {
		body := newTrackingBody("ab")
		resp := testResponse(
			nethttp.StatusPartialContent,
			"http://example.test/object",
			nethttp.Header{"Content-Range": {"bytes 0-1"}},
			body,
			2,
		)
		if _, err := NewUpstreamFromResponse(resp); !errors.Is(err, ErrInvalidContentRange) {
			t.Fatalf("error = %v, want ErrInvalidContentRange", err)
		}
		if !body.isClosed() {
			t.Fatal("body was not closed on construction error")
		}
	})

	t.Run("content length mismatch", func(t *testing.T) {
		body := newTrackingBody("abc")
		resp := testResponse(
			nethttp.StatusPartialContent,
			"http://example.test/object",
			nethttp.Header{"Content-Range": {"bytes 0-1/10"}},
			body,
			3,
		)
		if _, err := NewUpstreamFromResponse(resp); !errors.Is(err, ErrInvalidContentRange) {
			t.Fatalf("error = %v, want ErrInvalidContentRange", err)
		}
		if !body.isClosed() {
			t.Fatal("body was not closed on construction error")
		}
	})
}

func TestResponseNilBody(t *testing.T) {
	resp := testResponse(nethttp.StatusOK, "http://example.test/object", nil, nil, -1)
	u, err := NewUpstreamFromResponse(resp)
	if err != nil {
		t.Fatalf("NewUpstreamFromResponse: %v", err)
	}
	reader, err := u.Open(context.Background(), nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if got := readAll(t, reader); got != "" {
		t.Fatalf("body = %q, want empty", got)
	}
	if err := u.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestResponseClosePendingBody(t *testing.T) {
	body := newTrackingBody("hello")
	resp := testResponse(nethttp.StatusOK, "http://example.test/object", nil, body, 5)
	u, err := NewUpstreamFromResponse(resp)
	if err != nil {
		t.Fatalf("NewUpstreamFromResponse: %v", err)
	}
	if err := u.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := u.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if !body.isClosed() {
		t.Fatal("pending body was not closed")
	}
	if got := body.closeCount(); got != 1 {
		t.Fatalf("close count = %d, want 1", got)
	}
}

func TestResponseCloseDoesNotCloseHandedOffBody(t *testing.T) {
	body := newTrackingBody("hello")
	resp := testResponse(nethttp.StatusOK, "http://example.test/object", nil, body, 5)
	u, err := NewUpstreamFromResponse(resp)
	if err != nil {
		t.Fatalf("NewUpstreamFromResponse: %v", err)
	}
	reader, err := u.Open(context.Background(), nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := u.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if body.isClosed() {
		t.Fatal("Upstream.Close closed a body already handed to a reader")
	}
	if got := readAll(t, reader); got != "hello" {
		t.Fatalf("body = %q, want hello", got)
	}
	if !body.isClosed() {
		t.Fatal("reader Close did not close the body")
	}
}

func TestReaderCloseStopsContextCallback(t *testing.T) {
	body := newTrackingBody("hello")
	resp := testResponse(nethttp.StatusOK, "http://example.test/object", nil, body, 5)
	u, err := NewUpstreamFromResponse(resp)
	if err != nil {
		t.Fatalf("NewUpstreamFromResponse: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	reader, err := u.Open(ctx, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if got := readAll(t, reader); got != "hello" {
		t.Fatalf("body = %q, want hello", got)
	}
	if got := body.closeCount(); got != 1 {
		t.Fatalf("close count = %d, want 1", got)
	}
	cancel()
	time.Sleep(50 * time.Millisecond)
	if got := body.closeCount(); got != 1 {
		t.Fatalf("context callback closed body again after reader Close: count %d", got)
	}
}

func TestCancellationUnblocksPendingRead(t *testing.T) {
	body := newBlockingBody()
	transport := roundTripFunc(func(req *nethttp.Request) (*nethttp.Response, error) {
		header := nethttp.Header{"Content-Range": {"bytes 0-9/10"}}
		return testResponseWithRequest(req, nethttp.StatusPartialContent, header, body, 10), nil
	})
	u, err := NewUpstreamFromURL("http://example.test/object", WithTransport(transport))
	if err != nil {
		t.Fatalf("NewUpstreamFromURL: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	reader, err := u.ReadSection(ctx, 0, 10, nil)
	if err != nil {
		t.Fatalf("ReadSection: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		_, readErr := reader.Read(make([]byte, 4))
		done <- readErr
	}()

	cancel()
	select {
	case readErr := <-done:
		if !errors.Is(readErr, context.Canceled) {
			t.Fatalf("read error = %v, want context.Canceled", readErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Read did not unblock after context cancellation")
	}
	if err := reader.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestNoExtentForUnknownContentLength(t *testing.T) {
	resp := testResponse(nethttp.StatusOK, "http://example.test/object", nil, newTrackingBody("hello"), -1)
	u, err := NewUpstreamFromResponse(resp)
	if err != nil {
		t.Fatalf("NewUpstreamFromResponse: %v", err)
	}
	extents := make(chan tiered.Extent, 1)
	reader, err := u.Open(context.Background(), extents)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	_ = readAll(t, reader)
	wantNoExtent(t, extents)
}

func TestPendingResponseReaderCloseForwards(t *testing.T) {
	closeErr := errors.New("close failure")
	body := &errorCloseBody{trackingBody: newTrackingBody("hello"), err: closeErr}
	resp := testResponse(nethttp.StatusOK, "http://example.test/object", nil, body, 5)
	u, err := NewUpstreamFromResponse(resp)
	if err != nil {
		t.Fatalf("NewUpstreamFromResponse: %v", err)
	}
	reader, err := u.Open(t.Context(), nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	requirePendingResponseMarker(t, reader, true)
	if err := reader.Close(); !errors.Is(err, closeErr) {
		t.Fatalf("Close error = %v, want %v", err, closeErr)
	}
	if !body.isClosed() {
		t.Fatal("reader Close did not close pending body")
	}
}

func requirePendingResponseMarker(t *testing.T, reader io.ReadCloser, want bool) {
	t.Helper()
	pending, ok := reader.(PendingResponseReader)
	if !want {
		if ok {
			t.Fatal("reader from a new HTTP request implements PendingResponseReader")
		}
		return
	}
	if !ok {
		t.Fatal("reader reusing a pending response does not implement PendingResponseReader")
	}
	if !pending.UsedPendingResponse() {
		t.Fatal("UsedPendingResponse = false, want true")
	}
}

type errorCloseBody struct {
	*trackingBody
	err error
}

func (b *errorCloseBody) Close() error {
	_ = b.trackingBody.Close()
	return b.err
}
