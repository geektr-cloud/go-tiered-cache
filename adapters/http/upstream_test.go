package http

import (
	"context"
	"errors"
	"io"
	"math"
	nethttp "net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	tiered "github.com/geektr-cloud/go-tiered-cache"
)

func TestOpenSequential(t *testing.T) {
	log := &requestLog{}
	server := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		log.add(r)
		w.Header().Set("Content-Length", "5")
		_, _ = io.WriteString(w, "hello")
	}))
	defer server.Close()

	u, err := NewUpstreamFromURL(server.URL)
	if err != nil {
		t.Fatalf("NewUpstreamFromURL: %v", err)
	}
	if got := u.RangeSupport(); got != RangeSupportUnknown {
		t.Fatalf("initial RangeSupport = %v, want unknown", got)
	}
	if u.SupportsRanges() {
		t.Fatal("SupportsRanges = true for unknown capability")
	}

	extents := make(chan tiered.Extent, 1)
	reader, err := u.Open(context.Background(), extents)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if got := readAll(t, reader); got != "hello" {
		t.Fatalf("Open body = %q, want hello", got)
	}
	if extent := wantExtent(t, extents); extent.End != 5 {
		t.Fatalf("extent = %+v, want end 5", extent)
	}

	req := log.request(t, 0)
	if req.method != nethttp.MethodGet {
		t.Fatalf("method = %q, want GET", req.method)
	}
	if got := req.header.Get("Range"); got != "" {
		t.Fatalf("Open sent Range %q", got)
	}
	if got := req.header.Get("Accept-Encoding"); got != "identity" {
		t.Fatalf("Accept-Encoding = %q, want identity", got)
	}
}

func TestReadSectionRange(t *testing.T) {
	log := &requestLog{}
	server := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		log.add(r)
		serveBytes(w, r, "0123456789")
	}))
	defer server.Close()

	u, err := NewUpstreamFromURL(server.URL)
	if err != nil {
		t.Fatalf("NewUpstreamFromURL: %v", err)
	}

	extents := make(chan tiered.Extent, 1)
	reader, err := u.ReadSection(context.Background(), 2, 3, extents)
	if err != nil {
		t.Fatalf("ReadSection: %v", err)
	}
	if got := readAll(t, reader); got != "234" {
		t.Fatalf("section = %q, want 234", got)
	}
	if extent := wantExtent(t, extents); extent.End != 10 {
		t.Fatalf("extent = %+v, want end 10", extent)
	}
	if !u.SupportsRanges() {
		t.Fatalf("RangeSupport = %v after 206, want supported", u.RangeSupport())
	}

	req := log.request(t, 0)
	if got := req.header.Get("Range"); got != "bytes=2-4" {
		t.Fatalf("Range = %q, want bytes=2-4", got)
	}
	if got := req.header.Get("Accept-Encoding"); got != "identity" {
		t.Fatalf("Accept-Encoding = %q, want identity", got)
	}
}

func TestReadSectionAcceptsShortFinalRange(t *testing.T) {
	server := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		w.Header().Set("Accept-Ranges", "bytes")
		serveBytes(w, r, "hello")
	}))
	defer server.Close()
	u, err := NewUpstreamFromURL(server.URL)
	if err != nil {
		t.Fatal(err)
	}

	extents := make(chan tiered.Extent, 1)
	reader, err := u.ReadSection(t.Context(), 0, 10, extents)
	if err != nil {
		t.Fatal(err)
	}
	if got := readAll(t, reader); got != "hello" {
		t.Fatalf("body = %q, want hello", got)
	}
	if extent := wantExtent(t, extents); extent.End != 5 {
		t.Fatalf("extent = %+v, want end 5", extent)
	}
}

func TestReadSectionContinuesShortRangeBeforeEOF(t *testing.T) {
	object := "0123456789ABCDEF"
	transport := &fragmentTransport{object: object, maxFragment: 3, totalKnown: true}
	u, err := NewUpstreamFromURL("http://example.test/object", WithTransport(transport))
	if err != nil {
		t.Fatal(err)
	}

	extents := make(chan tiered.Extent, 16)
	reader, err := u.ReadSection(t.Context(), 2, 10, extents)
	if err != nil {
		t.Fatal(err)
	}
	if got := readAll(t, reader); got != object[2:12] {
		t.Fatalf("body = %q, want %q", got, object[2:12])
	}
	if extent := wantExtent(t, extents); extent.End != int64(len(object)) {
		t.Fatalf("extent = %+v, want end %d", extent, len(object))
	}

	wantRanges := []string{"bytes=2-11", "bytes=5-11", "bytes=8-11", "bytes=11-11"}
	if got := transport.rangeHeaders(); !slices.Equal(got, wantRanges) {
		t.Fatalf("ranges = %v, want %v", got, wantRanges)
	}
}

func TestRangeSupportFromAcceptRanges(t *testing.T) {
	tests := []struct {
		name   string
		header string
		want   RangeSupport
	}{
		{name: "absent", want: RangeSupportUnknown},
		{name: "bytes", header: "bytes", want: RangeSupportSupported},
		{name: "bytes list", header: "none, bytes", want: RangeSupportSupported},
		{name: "case insensitive", header: "BYTES", want: RangeSupportSupported},
		{name: "none", header: "none", want: RangeSupportUnsupported},
		{name: "other unit", header: "items", want: RangeSupportUnsupported},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
				if test.header != "" {
					w.Header().Set("Accept-Ranges", test.header)
				}
				_, _ = io.WriteString(w, "hello")
			}))
			defer server.Close()

			u, err := NewUpstreamFromURL(server.URL)
			if err != nil {
				t.Fatalf("NewUpstreamFromURL: %v", err)
			}
			reader, err := u.Open(context.Background(), nil)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			_ = readAll(t, reader)
			if got := u.RangeSupport(); got != test.want {
				t.Fatalf("RangeSupport = %v, want %v", got, test.want)
			}
		})
	}
}

func TestResponse206SetsRangeSupportImmediately(t *testing.T) {
	header := nethttp.Header{"Content-Range": {"bytes 0-1/2"}}
	resp := testResponse(nethttp.StatusPartialContent, "http://example.test/object", header, newTrackingBody("hi"), 2)
	u, err := NewUpstreamFromResponse(resp)
	if err != nil {
		t.Fatalf("NewUpstreamFromResponse: %v", err)
	}
	if got := u.RangeSupport(); got != RangeSupportSupported {
		t.Fatalf("RangeSupport = %v, want supported", got)
	}
	if !u.SupportsRanges() {
		t.Fatal("SupportsRanges = false after 206")
	}
	if err := u.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestWithClientInjectsHeaders(t *testing.T) {
	log := &requestLog{}
	server := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		log.add(r)
		serveBytes(w, r, "hello")
	}))
	defer server.Close()

	header := nethttp.Header{"X-Test": {"original"}}
	option := WithHeader(header)
	header.Set("X-Test", "mutated after option")

	u, err := NewUpstreamFromURL(server.URL, WithClient(server.Client()), option)
	if err != nil {
		t.Fatalf("NewUpstreamFromURL: %v", err)
	}
	reader, err := u.ReadSection(context.Background(), 0, 2, nil)
	if err != nil {
		t.Fatalf("ReadSection: %v", err)
	}
	_ = readAll(t, reader)

	req := log.request(t, 0)
	if got := req.header.Get("X-Test"); got != "original" {
		t.Fatalf("X-Test = %q, want original (header not snapshotted)", got)
	}
}

type countingTransport struct {
	calls atomic.Int32
	body  string
	total int64
}

func (t *countingTransport) RoundTrip(req *nethttp.Request) (*nethttp.Response, error) {
	t.calls.Add(1)
	header := make(nethttp.Header)
	header.Set("Content-Range", "bytes 0-1/4")
	return &nethttp.Response{
		StatusCode:    nethttp.StatusPartialContent,
		Status:        "206 Partial Content",
		Header:        header,
		Body:          newTrackingBody(t.body),
		ContentLength: 2,
		Request:       req,
	}, nil
}

func TestWithTransportAndClientCopy(t *testing.T) {
	clientTransport := &countingTransport{body: "ab"}
	overrideTransport := &countingTransport{body: "ab"}
	client := &nethttp.Client{Transport: clientTransport}

	u, err := NewUpstreamFromURL("http://example.test/object", WithClient(client), WithTransport(overrideTransport))
	if err != nil {
		t.Fatalf("NewUpstreamFromURL: %v", err)
	}
	reader, err := u.ReadSection(context.Background(), 0, 2, nil)
	if err != nil {
		t.Fatalf("ReadSection: %v", err)
	}
	_ = readAll(t, reader)

	if got := overrideTransport.calls.Load(); got != 1 {
		t.Fatalf("override transport calls = %d, want 1", got)
	}
	if got := clientTransport.calls.Load(); got != 0 {
		t.Fatalf("original client transport calls = %d, want 0", got)
	}
	if client.Transport != clientTransport {
		t.Fatal("original client transport was mutated")
	}
}

func TestWithTransportOnly(t *testing.T) {
	transport := &countingTransport{body: "ab"}
	u, err := NewUpstreamFromURL("http://example.test/object", WithTransport(transport))
	if err != nil {
		t.Fatalf("NewUpstreamFromURL: %v", err)
	}
	reader, err := u.ReadSection(context.Background(), 0, 2, nil)
	if err != nil {
		t.Fatalf("ReadSection: %v", err)
	}
	_ = readAll(t, reader)
	if got := transport.calls.Load(); got != 1 {
		t.Fatalf("transport calls = %d, want 1", got)
	}
}

func TestOptionAndURLValidation(t *testing.T) {
	tests := []struct {
		name    string
		rawURL  string
		options []Option
	}{
		{name: "nil client", rawURL: "http://example.test/object", options: []Option{WithClient(nil)}},
		{name: "nil transport", rawURL: "http://example.test/object", options: []Option{WithTransport(nil)}},
		{name: "nil option", rawURL: "http://example.test/object", options: []Option{nil}},
		{name: "empty URL"},
		{name: "bad scheme", rawURL: "ftp://example.test/object"},
		{name: "missing host", rawURL: "http:///object"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if _, err := NewUpstreamFromURL(test.rawURL, test.options...); err == nil {
				t.Fatal("expected error")
			}
		})
	}
}

func TestReadSectionValidation(t *testing.T) {
	u, err := NewUpstreamFromURL("http://example.test/object")
	if err != nil {
		t.Fatalf("NewUpstreamFromURL: %v", err)
	}
	tests := []struct {
		name   string
		offset int64
		size   int64
	}{
		{name: "negative offset", offset: -1, size: 1},
		{name: "negative size", offset: 0, size: -1},
		{name: "overflow", offset: math.MaxInt64, size: 2},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := u.ReadSection(context.Background(), test.offset, test.size, nil)
			if !errors.Is(err, tiered.ErrInvalidRange) {
				t.Fatalf("error = %v, want tiered.ErrInvalidRange", err)
			}
		})
	}
}

func TestZeroSizeDoesNotRequest(t *testing.T) {
	transport := &countingTransport{body: "ab"}
	u, err := NewUpstreamFromURL("http://example.test/object", WithTransport(transport))
	if err != nil {
		t.Fatalf("NewUpstreamFromURL: %v", err)
	}
	reader, err := u.ReadSection(context.Background(), 123, 0, nil)
	if err != nil {
		t.Fatalf("ReadSection: %v", err)
	}
	if data, err := io.ReadAll(reader); err != nil || len(data) != 0 {
		t.Fatalf("empty reader returned data %q, err %v", data, err)
	}
	if err := reader.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := transport.calls.Load(); got != 0 {
		t.Fatalf("transport calls = %d, want 0", got)
	}
}

func TestIgnoredRangeIsUnsupported(t *testing.T) {
	body := newTrackingBody("hello")
	transport := roundTripFunc(func(req *nethttp.Request) (*nethttp.Response, error) {
		return testResponseWithRequest(req, nethttp.StatusOK, nil, body, 5), nil
	})
	u, err := NewUpstreamFromURL("http://example.test/object", WithTransport(transport))
	if err != nil {
		t.Fatalf("NewUpstreamFromURL: %v", err)
	}

	_, err = u.ReadSection(context.Background(), 0, 2, nil)
	if !errors.Is(err, ErrRangeUnsupported) {
		t.Fatalf("error = %v, want ErrRangeUnsupported", err)
	}
	if !errors.Is(err, ErrRangeUnsupported) {
		t.Fatal("errors.Is failed")
	}
	if got := u.RangeSupport(); got != RangeSupportUnsupported {
		t.Fatalf("RangeSupport = %v, want unsupported", got)
	}
	if !body.isClosed() {
		t.Fatal("response body was not closed")
	}
}

func TestRangeResponseErrors(t *testing.T) {
	tests := []struct {
		name          string
		status        int
		contentRange  string
		contentLength int64
		body          string
		wantStatus    int
		wantError     error
	}{
		{
			name:          "malformed content range",
			status:        nethttp.StatusPartialContent,
			contentRange:  "bytes 0-1",
			contentLength: 2,
			body:          "ab",
			wantError:     ErrInvalidContentRange,
		},
		{
			name:          "mismatched start",
			status:        nethttp.StatusPartialContent,
			contentRange:  "bytes 1-2/10",
			contentLength: 2,
			body:          "ab",
			wantError:     ErrInvalidContentRange,
		},
		{
			name:          "total excludes range",
			status:        nethttp.StatusPartialContent,
			contentRange:  "bytes 0-1/1",
			contentLength: 2,
			body:          "ab",
			wantError:     ErrInvalidContentRange,
		},
		{
			name:          "mismatched content length",
			status:        nethttp.StatusPartialContent,
			contentRange:  "bytes 0-1/10",
			contentLength: 3,
			body:          "abc",
			wantError:     ErrInvalidContentRange,
		},
		{
			name:          "server error",
			status:        nethttp.StatusInternalServerError,
			contentLength: 0,
			wantStatus:    nethttp.StatusInternalServerError,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			body := newTrackingBody(test.body)
			transport := roundTripFunc(func(req *nethttp.Request) (*nethttp.Response, error) {
				header := make(nethttp.Header)
				if test.contentRange != "" {
					header.Set("Content-Range", test.contentRange)
				}
				return testResponseWithRequest(req, test.status, header, body, test.contentLength), nil
			})
			u, err := NewUpstreamFromURL("http://example.test/object", WithTransport(transport))
			if err != nil {
				t.Fatalf("NewUpstreamFromURL: %v", err)
			}

			_, err = u.ReadSection(context.Background(), 0, 2, nil)
			if err == nil {
				t.Fatal("expected error")
			}
			if test.wantError != nil && !errors.Is(err, test.wantError) {
				t.Fatalf("error = %v, want %v", err, test.wantError)
			}
			if test.wantStatus != 0 {
				var statusErr *HTTPStatusError
				if !errors.As(err, &statusErr) {
					t.Fatalf("error = %v, want *HTTPStatusError", err)
				}
				if statusErr.StatusCode != test.wantStatus {
					t.Fatalf("StatusCode = %d, want %d", statusErr.StatusCode, test.wantStatus)
				}
			}
			if !body.isClosed() {
				t.Fatal("response body was not closed")
			}
		})
	}
}

func TestRangeNotSatisfiable(t *testing.T) {
	body := newTrackingBody("")
	transport := roundTripFunc(func(req *nethttp.Request) (*nethttp.Response, error) {
		header := make(nethttp.Header)
		header.Set("Content-Range", "bytes */10")
		return testResponseWithRequest(req, nethttp.StatusRequestedRangeNotSatisfiable, header, body, 0), nil
	})
	u, err := NewUpstreamFromURL("http://example.test/object", WithTransport(transport))
	if err != nil {
		t.Fatalf("NewUpstreamFromURL: %v", err)
	}

	extents := make(chan tiered.Extent, 1)
	_, err = u.ReadSection(context.Background(), 10, 1, extents)
	if !errors.Is(err, tiered.ErrOutOfRange) {
		t.Fatalf("error = %v, want tiered.ErrOutOfRange", err)
	}
	if extent := wantExtent(t, extents); extent.End != 10 {
		t.Fatalf("extent = %+v, want end 10", extent)
	}
	if !body.isClosed() {
		t.Fatal("response body was not closed")
	}
	if !u.SupportsRanges() {
		t.Fatalf("RangeSupport = %v after 416, want supported", u.RangeSupport())
	}
}

func TestOpenRejectsShortDeclaredBody(t *testing.T) {
	body := newTrackingBody("he")
	transport := roundTripFunc(func(req *nethttp.Request) (*nethttp.Response, error) {
		return testResponseWithRequest(req, nethttp.StatusOK, nil, body, 5), nil
	})
	u, err := NewUpstreamFromURL("http://example.test/object", WithTransport(transport))
	if err != nil {
		t.Fatal(err)
	}
	reader, err := u.Open(t.Context(), nil)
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
}

func TestOpenRejectsNon200(t *testing.T) {
	body := newTrackingBody("")
	transport := roundTripFunc(func(req *nethttp.Request) (*nethttp.Response, error) {
		return testResponseWithRequest(req, nethttp.StatusNotFound, nil, body, 0), nil
	})
	u, err := NewUpstreamFromURL("http://example.test/object", WithTransport(transport))
	if err != nil {
		t.Fatalf("NewUpstreamFromURL: %v", err)
	}
	_, err = u.Open(context.Background(), nil)
	var statusErr *HTTPStatusError
	if !errors.As(err, &statusErr) || statusErr.StatusCode != nethttp.StatusNotFound {
		t.Fatalf("error = %v, want 404 HTTPStatusError", err)
	}
	if !body.isClosed() {
		t.Fatal("response body was not closed")
	}
}

func TestHeaderInjectionOnNewRequests(t *testing.T) {
	body := newTrackingBody("hello")
	req, err := nethttp.NewRequest(nethttp.MethodGet, "http://example.test/object", nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Range", "bytes=0-1")
	req.Header.Set("X-Test", "request")
	req.Header.Set("Accept-Encoding", "gzip")
	resp := testResponseWithRequest(req, nethttp.StatusOK, nil, body, 5)

	var captured *nethttp.Request
	transport := roundTripFunc(func(req *nethttp.Request) (*nethttp.Response, error) {
		captured = req.Clone(req.Context())
		header := make(nethttp.Header)
		header.Set("Content-Range", "bytes 0-1/5")
		return testResponseWithRequest(req, nethttp.StatusPartialContent, header, newTrackingBody("he"), 2), nil
	})
	u, err := NewUpstreamFromResponse(resp, WithTransport(transport), WithHeader(nethttp.Header{"X-Test": {"option"}}))
	if err != nil {
		t.Fatalf("NewUpstreamFromResponse: %v", err)
	}

	reader, err := u.Open(context.Background(), nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if got := readAll(t, reader); got != "hello" {
		t.Fatalf("Open body = %q, want hello", got)
	}

	reader, err = u.ReadSection(context.Background(), 0, 2, nil)
	if err != nil {
		t.Fatalf("ReadSection: %v", err)
	}
	_ = readAll(t, reader)

	if got := req.Header.Get("Range"); got != "bytes=0-1" {
		t.Fatalf("original request Range = %q, want unchanged", got)
	}
	if got := req.Header.Get("Accept-Encoding"); got != "gzip" {
		t.Fatalf("original request Accept-Encoding = %q, want unchanged", got)
	}
	if captured == nil {
		t.Fatal("transport was not called")
	}
	if got := captured.Header.Get("X-Test"); got != "option" {
		t.Fatalf("inherited X-Test = %q, want option override", got)
	}
	if got := captured.Header.Get("Range"); got != "bytes=0-1" {
		t.Fatalf("new request Range = %q, want bytes=0-1", got)
	}
	if got := captured.Header.Get("Accept-Encoding"); got != "identity" {
		t.Fatalf("new request Accept-Encoding = %q, want identity", got)
	}
}

func TestClosedUpstream(t *testing.T) {
	u, err := NewUpstreamFromURL("http://example.test/object")
	if err != nil {
		t.Fatalf("NewUpstreamFromURL: %v", err)
	}
	if err := u.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := u.Open(context.Background(), nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("Open error = %v, want ErrClosed", err)
	}
	if _, err := u.ReadSection(context.Background(), 0, 1, nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("ReadSection error = %v, want ErrClosed", err)
	}
}

func TestErrorStringsContainAdapterContext(t *testing.T) {
	if got := ErrRangeUnsupported.Error(); !strings.Contains(got, "tiered/http") {
		t.Fatalf("error %q lacks adapter context", got)
	}
	statusErr := &HTTPStatusError{StatusCode: 500}
	if got := statusErr.Error(); !strings.Contains(got, "tiered/http") {
		t.Fatalf("status error %q lacks adapter context", got)
	}
}
