package http

import (
	"context"
	"errors"
	"io"
	nethttp "net/http"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	tiered "github.com/geektr-cloud/go-tiered-cache"
)

func TestReadSectionStopsAtKnownTotal(t *testing.T) {
	transport := &fragmentTransport{object: "hello", maxFragment: 2, totalKnown: true}
	u, err := NewUpstreamFromURL("http://example.test/object", WithTransport(transport))
	if err != nil {
		t.Fatal(err)
	}

	reader, err := u.ReadSection(t.Context(), 0, 10, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := readAll(t, reader); got != "hello" {
		t.Fatalf("body = %q, want hello", got)
	}

	wantRanges := []string{"bytes=0-9", "bytes=2-9", "bytes=4-9"}
	if got := transport.rangeHeaders(); !slices.Equal(got, wantRanges) {
		t.Fatalf("ranges = %v, want %v", got, wantRanges)
	}
}

func TestReadSectionUnknownTotalConfirmedBy416(t *testing.T) {
	for _, withContentRange := range []bool{false, true} {
		name := "without content range"
		if withContentRange {
			name = "with content range"
		}
		t.Run(name, func(t *testing.T) {
			transport := &fragmentTransport{
				object:                 "hello",
				maxFragment:            100,
				totalKnown:             false,
				eof416WithContentRange: withContentRange,
			}
			u, err := NewUpstreamFromURL("http://example.test/object", WithTransport(transport))
			if err != nil {
				t.Fatal(err)
			}

			extents := make(chan tiered.Extent, 4)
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

			wantRanges := []string{"bytes=0-9", "bytes=5-9"}
			if got := transport.rangeHeaders(); !slices.Equal(got, wantRanges) {
				t.Fatalf("ranges = %v, want %v", got, wantRanges)
			}
		})
	}
}

func TestReadSectionUnexpectedEOFWithinFragment(t *testing.T) {
	body := newTrackingBody("ab")
	transport := roundTripFunc(func(req *nethttp.Request) (*nethttp.Response, error) {
		header := nethttp.Header{"Content-Range": {"bytes 0-4/10"}}
		return testResponseWithRequest(req, nethttp.StatusPartialContent, header, body, 5), nil
	})
	u, err := NewUpstreamFromURL("http://example.test/object", WithTransport(transport))
	if err != nil {
		t.Fatal(err)
	}

	reader, err := u.ReadSection(t.Context(), 0, 5, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	data, readErr := io.ReadAll(reader)
	if string(data) != "ab" {
		t.Fatalf("data = %q, want ab", data)
	}
	if !errors.Is(readErr, io.ErrUnexpectedEOF) {
		t.Fatalf("error = %v, want io.ErrUnexpectedEOF", readErr)
	}
	if !body.isClosed() {
		t.Fatal("fragment body was not closed")
	}
}

func TestRangeReaderContinuationContextCancellation(t *testing.T) {
	entered := make(chan struct{})
	var calls atomic.Int32
	transport := roundTripFunc(func(req *nethttp.Request) (*nethttp.Response, error) {
		if calls.Add(1) == 1 {
			header := nethttp.Header{"Content-Range": {"bytes 0-2/10"}}
			return testResponseWithRequest(req, nethttp.StatusPartialContent, header, newTrackingBody("abc"), 3), nil
		}
		close(entered)
		<-req.Context().Done()
		return nil, req.Context().Err()
	})
	u, err := NewUpstreamFromURL("http://example.test/object", WithTransport(transport))
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	reader, err := u.ReadSection(ctx, 0, 10, nil)
	if err != nil {
		t.Fatal(err)
	}
	first := make([]byte, 3)
	if _, err := io.ReadFull(reader, first); err != nil {
		t.Fatalf("read first fragment: %v", err)
	}
	if string(first) != "abc" {
		t.Fatalf("first fragment = %q, want abc", first)
	}

	readDone := make(chan error, 1)
	go func() {
		_, readErr := reader.Read(make([]byte, 3))
		readDone <- readErr
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("continuation request did not start")
	}
	cancel()
	select {
	case readErr := <-readDone:
		if !errors.Is(readErr, context.Canceled) {
			t.Fatalf("read error = %v, want context.Canceled", readErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("continuation read did not unblock after cancellation")
	}
	if err := reader.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestRangeReaderContinuationClose(t *testing.T) {
	entered := make(chan struct{})
	var calls atomic.Int32
	transport := roundTripFunc(func(req *nethttp.Request) (*nethttp.Response, error) {
		if calls.Add(1) == 1 {
			header := nethttp.Header{"Content-Range": {"bytes 0-2/10"}}
			return testResponseWithRequest(req, nethttp.StatusPartialContent, header, newTrackingBody("abc"), 3), nil
		}
		close(entered)
		<-req.Context().Done()
		return nil, req.Context().Err()
	})
	u, err := NewUpstreamFromURL("http://example.test/object", WithTransport(transport))
	if err != nil {
		t.Fatal(err)
	}

	reader, err := u.ReadSection(context.Background(), 0, 10, nil)
	if err != nil {
		t.Fatal(err)
	}
	first := make([]byte, 3)
	if _, err := io.ReadFull(reader, first); err != nil {
		t.Fatalf("read first fragment: %v", err)
	}

	readDone := make(chan error, 1)
	go func() {
		_, readErr := reader.Read(make([]byte, 3))
		readDone <- readErr
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("continuation request did not start")
	}
	if err := reader.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	select {
	case readErr := <-readDone:
		if readErr == nil {
			t.Fatal("continuation read succeeded after Close")
		}
		if !errors.Is(readErr, context.Canceled) && !errors.Is(readErr, ErrClosed) {
			t.Fatalf("read error = %v, want context.Canceled or ErrClosed", readErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("continuation read did not unblock after Close")
	}
}

func TestInitial416WithoutContentRange(t *testing.T) {
	t.Run("offset zero is empty object", func(t *testing.T) {
		body := newTrackingBody("")
		transport := roundTripFunc(func(req *nethttp.Request) (*nethttp.Response, error) {
			return testResponseWithRequest(req, nethttp.StatusRequestedRangeNotSatisfiable, nil, body, 0), nil
		})
		u, err := NewUpstreamFromURL("http://example.test/object", WithTransport(transport))
		if err != nil {
			t.Fatal(err)
		}

		extents := make(chan tiered.Extent, 1)
		reader, err := u.ReadSection(t.Context(), 0, 5, extents)
		if err != nil {
			t.Fatal(err)
		}
		if got := readAll(t, reader); got != "" {
			t.Fatalf("body = %q, want empty", got)
		}
		if extent := wantExtent(t, extents); extent.End != 0 {
			t.Fatalf("extent = %+v, want end 0", extent)
		}
		if !body.isClosed() {
			t.Fatal("416 body was not closed")
		}
		if !u.SupportsRanges() {
			t.Fatalf("RangeSupport = %v, want supported", u.RangeSupport())
		}
	})

	t.Run("nonzero offset remains out of range", func(t *testing.T) {
		body := newTrackingBody("")
		transport := roundTripFunc(func(req *nethttp.Request) (*nethttp.Response, error) {
			return testResponseWithRequest(req, nethttp.StatusRequestedRangeNotSatisfiable, nil, body, 0), nil
		})
		u, err := NewUpstreamFromURL("http://example.test/object", WithTransport(transport))
		if err != nil {
			t.Fatal(err)
		}

		if _, err := u.ReadSection(t.Context(), 3, 5, nil); !errors.Is(err, tiered.ErrOutOfRange) {
			t.Fatalf("error = %v, want tiered.ErrOutOfRange", err)
		}
		if !body.isClosed() {
			t.Fatal("416 body was not closed")
		}
	})
}

func TestInitialInvalid416ContentRange(t *testing.T) {
	for _, test := range []struct {
		name         string
		contentRange string
	}{
		{name: "malformed", contentRange: "not-a-range"},
		{name: "not unsatisfied", contentRange: "bytes 0-1/10"},
	} {
		t.Run(test.name, func(t *testing.T) {
			body := newTrackingBody("")
			transport := roundTripFunc(func(req *nethttp.Request) (*nethttp.Response, error) {
				header := nethttp.Header{"Content-Range": {test.contentRange}}
				return testResponseWithRequest(req, nethttp.StatusRequestedRangeNotSatisfiable, header, body, 0), nil
			})
			u, err := NewUpstreamFromURL("http://example.test/object", WithTransport(transport))
			if err != nil {
				t.Fatal(err)
			}

			extents := make(chan tiered.Extent, 1)
			_, err = u.ReadSection(t.Context(), 0, 5, extents)
			if !errors.Is(err, ErrInvalidContentRange) {
				t.Fatalf("error = %v, want ErrInvalidContentRange", err)
			}
			if errors.Is(err, tiered.ErrOutOfRange) {
				t.Fatalf("error = %v, must not be ErrOutOfRange", err)
			}
			select {
			case extent := <-extents:
				t.Fatalf("unexpected extent %+v", extent)
			default:
			}
			if !body.isClosed() || body.closeCount() != 1 {
				t.Fatalf("body closed=%v closes=%d, want exactly one close", body.isClosed(), body.closeCount())
			}
		})
	}
}

func TestContinuation416TotalMismatch(t *testing.T) {
	var calls atomic.Int32
	transport := roundTripFunc(func(req *nethttp.Request) (*nethttp.Response, error) {
		if calls.Add(1) == 1 {
			header := nethttp.Header{"Content-Range": {"bytes 0-4/10"}}
			return testResponseWithRequest(req, nethttp.StatusPartialContent, header, newTrackingBody("hello"), 5), nil
		}
		header := nethttp.Header{"Content-Range": {"bytes */7"}}
		return testResponseWithRequest(req, nethttp.StatusRequestedRangeNotSatisfiable, header, newTrackingBody(""), 0), nil
	})
	u, err := NewUpstreamFromURL("http://example.test/object", WithTransport(transport))
	if err != nil {
		t.Fatal(err)
	}

	reader, err := u.ReadSection(t.Context(), 0, 10, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	data, readErr := io.ReadAll(reader)
	if string(data) != "hello" {
		t.Fatalf("data = %q, want hello", data)
	}
	if !errors.Is(readErr, ErrInvalidContentRange) {
		t.Fatalf("error = %v, want ErrInvalidContentRange", readErr)
	}
}

func TestContinuationResponseErrors(t *testing.T) {
	tests := []struct {
		name          string
		second        func(*nethttp.Request) (*nethttp.Response, error)
		wantError     error
		wantStatus    int
		wantUnsupport bool
		size          int64
	}{
		{
			name: "ignored range",
			second: func(req *nethttp.Request) (*nethttp.Response, error) {
				return testResponseWithRequest(req, nethttp.StatusOK, nil, newTrackingBody("abcd"), 4), nil
			},
			wantError:     ErrRangeUnsupported,
			wantUnsupport: true,
		},
		{
			name: "server error",
			second: func(req *nethttp.Request) (*nethttp.Response, error) {
				return testResponseWithRequest(req, nethttp.StatusInternalServerError, nil, newTrackingBody(""), 0), nil
			},
			wantStatus: nethttp.StatusInternalServerError,
		},
		{
			name: "start mismatch",
			second: func(req *nethttp.Request) (*nethttp.Response, error) {
				header := nethttp.Header{"Content-Range": {"bytes 3-4/10"}}
				return testResponseWithRequest(req, nethttp.StatusPartialContent, header, newTrackingBody("cd"), 2), nil
			},
			wantError: ErrInvalidContentRange,
		},
		{
			name: "end exceeds request",
			second: func(req *nethttp.Request) (*nethttp.Response, error) {
				header := nethttp.Header{"Content-Range": {"bytes 2-11/20"}}
				return testResponseWithRequest(req, nethttp.StatusPartialContent, header, newTrackingBody("0123456789"), 10), nil
			},
			wantError: ErrInvalidContentRange,
		},
		{
			name: "content length mismatch",
			second: func(req *nethttp.Request) (*nethttp.Response, error) {
				header := nethttp.Header{"Content-Range": {"bytes 2-3/10"}}
				return testResponseWithRequest(req, nethttp.StatusPartialContent, header, newTrackingBody("abc"), 3), nil
			},
			wantError: ErrInvalidContentRange,
		},
		{
			name: "total changed",
			second: func(req *nethttp.Request) (*nethttp.Response, error) {
				header := nethttp.Header{"Content-Range": {"bytes 2-3/12"}}
				return testResponseWithRequest(req, nethttp.StatusPartialContent, header, newTrackingBody("cd"), 2), nil
			},
			wantError: tiered.ErrExtentConflict,
		},
		{
			name: "fragment exceeds known total",
			second: func(req *nethttp.Request) (*nethttp.Response, error) {
				header := nethttp.Header{"Content-Range": {"bytes 2-10/*"}}
				return testResponseWithRequest(req, nethttp.StatusPartialContent, header, newTrackingBody("cdefghijk"), 9), nil
			},
			wantError: tiered.ErrExtentConflict,
			size:      20,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var calls atomic.Int32
			transport := roundTripFunc(func(req *nethttp.Request) (*nethttp.Response, error) {
				if calls.Add(1) == 1 {
					header := nethttp.Header{"Content-Range": {"bytes 0-1/10"}}
					return testResponseWithRequest(req, nethttp.StatusPartialContent, header, newTrackingBody("ab"), 2), nil
				}
				return test.second(req)
			})
			u, err := NewUpstreamFromURL("http://example.test/object", WithTransport(transport))
			if err != nil {
				t.Fatal(err)
			}

			size := test.size
			if size == 0 {
				size = 10
			}
			reader, err := u.ReadSection(t.Context(), 0, size, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer reader.Close()
			data, readErr := io.ReadAll(reader)
			if string(data) != "ab" {
				t.Fatalf("data = %q, want ab", data)
			}
			if test.wantError != nil && !errors.Is(readErr, test.wantError) {
				t.Fatalf("error = %v, want %v", readErr, test.wantError)
			}
			if test.wantStatus != 0 {
				var statusErr *HTTPStatusError
				if !errors.As(readErr, &statusErr) || statusErr.StatusCode != test.wantStatus {
					t.Fatalf("error = %v, want HTTPStatusError %d", readErr, test.wantStatus)
				}
			}
			if test.wantUnsupport && u.RangeSupport() != RangeSupportUnsupported {
				t.Fatalf("RangeSupport = %v, want unsupported", u.RangeSupport())
			}
		})
	}
}

func TestRequestHeadersAreSanitized(t *testing.T) {
	var captured nethttp.Header
	transport := roundTripFunc(func(req *nethttp.Request) (*nethttp.Response, error) {
		captured = req.Header.Clone()
		header := nethttp.Header{"Content-Range": {"bytes 0-1/5"}}
		return testResponseWithRequest(req, nethttp.StatusPartialContent, header, newTrackingBody("he"), 2), nil
	})
	header := nethttp.Header{
		"If-Modified-Since":   {"Wed, 21 Oct 2015 07:28:00 GMT"},
		"If-None-Match":       {`"etag"`},
		"If-Match":            {`"etag"`},
		"If-Unmodified-Since": {"Wed, 21 Oct 2015 07:28:00 GMT"},
		"If-Range":            {`"etag"`},
		"Connection":          {"keep-alive"},
		"Proxy-Connection":    {"keep-alive"},
		"Keep-Alive":          {"timeout=5"},
		"TE":                  {"trailers"},
		"Trailer":             {"X-Trailer"},
		"Transfer-Encoding":   {"chunked"},
		"Upgrade":             {"h2c"},
		"Accept-Encoding":     {"gzip"},
		"X-Keep":              {"yes"},
	}
	u, err := NewUpstreamFromURL("http://example.test/object", WithTransport(transport), WithHeader(header))
	if err != nil {
		t.Fatal(err)
	}
	reader, err := u.ReadSection(t.Context(), 0, 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = readAll(t, reader)

	if captured == nil {
		t.Fatal("transport was not called")
	}
	for _, name := range strippedRequestHeaders {
		if values := captured.Values(name); len(values) != 0 {
			t.Fatalf("stripped header %s was sent: %v", name, values)
		}
	}
	if got := captured.Get("X-Keep"); got != "yes" {
		t.Fatalf("X-Keep = %q, want yes", got)
	}
	if got := captured.Values("Accept-Encoding"); !slices.Equal(got, []string{"identity"}) {
		t.Fatalf("Accept-Encoding = %v, want [identity]", got)
	}
	if got := captured.Get("Range"); got != "bytes=0-1" {
		t.Fatalf("Range = %q, want bytes=0-1", got)
	}
}

func TestInheritedResponseHeadersAreSanitized(t *testing.T) {
	body := newTrackingBody("hello")
	req, err := nethttp.NewRequest(nethttp.MethodGet, "http://example.test/object", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("If-None-Match", `"etag"`)
	req.Header.Set("Connection", "keep-alive")
	req.Header.Set("Accept-Encoding", "gzip")
	req.Header.Set("Range", "bytes=0-1")
	resp := testResponseWithRequest(req, nethttp.StatusOK, nil, body, 5)

	var captured nethttp.Header
	transport := roundTripFunc(func(req *nethttp.Request) (*nethttp.Response, error) {
		captured = req.Header.Clone()
		header := nethttp.Header{"Content-Range": {"bytes 0-1/5"}}
		return testResponseWithRequest(req, nethttp.StatusPartialContent, header, newTrackingBody("he"), 2), nil
	})
	u, err := NewUpstreamFromResponse(resp, WithTransport(transport))
	if err != nil {
		t.Fatal(err)
	}

	reader, err := u.Open(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = readAll(t, reader)

	reader, err = u.ReadSection(t.Context(), 0, 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = readAll(t, reader)

	if captured == nil {
		t.Fatal("transport was not called")
	}
	if got := captured.Values("If-None-Match"); len(got) != 0 {
		t.Fatalf("If-None-Match was sent: %v", got)
	}
	if got := captured.Values("Connection"); len(got) != 0 {
		t.Fatalf("Connection was sent: %v", got)
	}
	if got := captured.Values("Accept-Encoding"); !slices.Equal(got, []string{"identity"}) {
		t.Fatalf("Accept-Encoding = %v, want [identity]", got)
	}
	if got := captured.Get("Range"); got != "bytes=0-1" {
		t.Fatalf("Range = %q, want bytes=0-1", got)
	}
	if got := req.Header.Get("If-None-Match"); got != `"etag"` {
		t.Fatalf("original request If-None-Match = %q, want unchanged", got)
	}
}
