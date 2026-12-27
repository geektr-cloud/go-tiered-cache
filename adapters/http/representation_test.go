package http

import (
	"errors"
	"io"
	nethttp "net/http"
	"sync/atomic"
	"testing"
)

func TestExpectedRepresentationRequiresInitialResponse(t *testing.T) {
	_, err := NewUpstreamFromURL(
		"http://example.test/object",
		WithExpectedRepresentation(10, `"v1"`),
	)
	if err == nil {
		t.Fatal("NewUpstreamFromURL accepted WithExpectedRepresentation")
	}
	if errors.Is(err, ErrRepresentationChanged) {
		t.Fatalf("configuration error = %v, must not report a changed representation", err)
	}
}

func TestExpectedRepresentationOptionValidation(t *testing.T) {
	tests := []struct {
		name       string
		size       int64
		strongETag string
	}{
		{name: "negative size", size: -1},
		{name: "weak etag", size: 1, strongETag: `W/"v1"`},
		{name: "unquoted etag", size: 1, strongETag: "v1"},
		{name: "unterminated etag", size: 1, strongETag: `"v1`},
		{name: "space inside etag", size: 1, strongETag: `"v 1"`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			body := newTrackingBody("")
			resp := testResponse(nethttp.StatusOK, "http://example.test/object", nil, body, 0)
			_, err := NewUpstreamFromResponse(resp, WithExpectedRepresentation(test.size, test.strongETag))
			if err == nil {
				t.Fatal("invalid option was accepted")
			}
			if !body.isClosed() || body.closeCount() != 1 {
				t.Fatalf("body closed=%v closes=%d, want exactly one close", body.isClosed(), body.closeCount())
			}
		})
	}
}

func TestExpectedRepresentationInitialValidation(t *testing.T) {
	tests := []struct {
		name    string
		size    int64
		etag    string
		mutate  func(*nethttp.Response)
		wantErr []error
	}{
		{name: "valid 200", size: 10, etag: `"v1"`},
		{
			name: "valid empty object and empty strong etag",
			size: 0,
			etag: `""`,
			mutate: func(resp *nethttp.Response) {
				resp.ContentLength = 0
				resp.Header.Set("Content-Length", "0")
				resp.Header.Set("ETag", `""`)
			},
		},
		{
			name: "200 size mismatch",
			size: 10,
			etag: `"v1"`,
			mutate: func(resp *nethttp.Response) {
				resp.ContentLength = 9
			},
			wantErr: []error{ErrRepresentationChanged},
		},
		{
			name: "200 unknown size",
			size: 10,
			etag: `"v1"`,
			mutate: func(resp *nethttp.Response) {
				resp.ContentLength = -1
			},
			wantErr: []error{ErrRepresentationChanged},
		},
		{
			name: "206 total mismatch",
			size: 10,
			etag: `"v1"`,
			mutate: func(resp *nethttp.Response) {
				resp.StatusCode = nethttp.StatusPartialContent
				resp.ContentLength = 2
				resp.Header.Set("Content-Range", "bytes 0-1/11")
			},
			wantErr: []error{ErrRepresentationChanged},
		},
		{
			name: "206 unknown total",
			size: 10,
			etag: `"v1"`,
			mutate: func(resp *nethttp.Response) {
				resp.StatusCode = nethttp.StatusPartialContent
				resp.ContentLength = 2
				resp.Header.Set("Content-Range", "bytes 0-1/*")
			},
			wantErr: []error{ErrRepresentationChanged},
		},
		{
			name: "initial etag missing",
			size: 10,
			etag: `"v1"`,
			mutate: func(resp *nethttp.Response) {
				resp.Header.Del("ETag")
			},
			wantErr: []error{ErrRepresentationChanged},
		},
		{
			name: "initial etag weak",
			size: 10,
			etag: `"v1"`,
			mutate: func(resp *nethttp.Response) {
				resp.Header.Set("ETag", `W/"v1"`)
			},
			wantErr: []error{ErrRepresentationChanged},
		},
		{
			name: "initial etag mismatch",
			size: 10,
			etag: `"v1"`,
			mutate: func(resp *nethttp.Response) {
				resp.Header.Set("ETag", `"v2"`)
			},
			wantErr: []error{ErrRepresentationChanged},
		},
		{
			name: "initial gzip",
			size: 10,
			etag: `"v1"`,
			mutate: func(resp *nethttp.Response) {
				resp.Header.Set("Content-Encoding", "gzip")
			},
			wantErr: []error{ErrRepresentationChanged, ErrUnsupportedContentEncoding},
		},
		{
			name: "initial multipart",
			size: 10,
			etag: `"v1"`,
			mutate: func(resp *nethttp.Response) {
				resp.Header.Set("Content-Type", "multipart/byteranges; boundary=edge")
			},
			wantErr: []error{ErrRepresentationChanged},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			header := nethttp.Header{"Etag": {`"v1"`}, "Vary": {"Accept, Origin"}}
			resp := testResponse(
				nethttp.StatusOK,
				"http://example.test/object",
				header,
				newTrackingBody("0123456789"),
				10,
			)
			if test.mutate != nil {
				test.mutate(resp)
			}
			u, err := NewUpstreamFromResponse(resp, WithExpectedRepresentation(test.size, test.etag))
			for _, wantErr := range test.wantErr {
				if !errors.Is(err, wantErr) {
					t.Fatalf("error = %v, want %v", err, wantErr)
				}
			}
			if len(test.wantErr) == 0 {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if closeErr := u.Close(); closeErr != nil {
					t.Fatal(closeErr)
				}
			}
			body, ok := resp.Body.(*trackingBody)
			if !ok {
				t.Fatal("test response body is not tracked")
			}
			if !body.isClosed() || body.closeCount() != 1 {
				t.Fatalf("body closed=%v closes=%d, want exactly one close", body.isClosed(), body.closeCount())
			}
		})
	}
}

func TestExpectedRepresentationAcceptsConsistentContinuation(t *testing.T) {
	var calls atomic.Int32
	transport := roundTripFunc(func(req *nethttp.Request) (*nethttp.Response, error) {
		call := calls.Add(1)
		header := nethttp.Header{
			"Etag": {`"v1"`},
			"Vary": {"origin, ACCEPT"},
		}
		switch call {
		case 1:
			header.Set("Content-Range", "bytes 2-3/10")
			return testResponseWithRequest(req, nethttp.StatusPartialContent, header, newTrackingBody("cd"), 2), nil
		case 2:
			header.Set("Content-Range", "bytes 4-5/10")
			return testResponseWithRequest(req, nethttp.StatusPartialContent, header, newTrackingBody("ef"), 2), nil
		default:
			t.Fatalf("unexpected request %d", call)
			return nil, nil
		}
	})
	u, err := NewUpstreamFromResponse(
		initialRepresentationResponse(),
		WithTransport(transport),
		WithExpectedRepresentation(10, `"v1"`),
	)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := u.ReadSection(t.Context(), 2, 4, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := readAll(t, reader); got != "cdef" {
		t.Fatalf("section = %q, want cdef", got)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("requests = %d, want 2", got)
	}
}

func TestExpectedRepresentationRejectsFirstRangeBeforeReader(t *testing.T) {
	body := newTrackingBody("cd")
	transport := roundTripFunc(func(req *nethttp.Request) (*nethttp.Response, error) {
		header := consistentRepresentationHeader("bytes 2-3/11")
		return testResponseWithRequest(req, nethttp.StatusPartialContent, header, body, 2), nil
	})
	u, err := NewUpstreamFromResponse(
		initialRepresentationResponse(),
		WithTransport(transport),
		WithExpectedRepresentation(10, `"v1"`),
	)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := u.ReadSection(t.Context(), 2, 2, nil)
	if reader != nil {
		t.Fatal("ReadSection returned a reader for a changed representation")
	}
	if !errors.Is(err, ErrRepresentationChanged) {
		t.Fatalf("ReadSection error = %v, want ErrRepresentationChanged", err)
	}
	if !body.isClosed() || body.closeCount() != 1 {
		t.Fatalf("body closed=%v closes=%d, want exactly one close", body.isClosed(), body.closeCount())
	}
}

func TestExpectedRepresentationRejectsChangedContinuation(t *testing.T) {
	tests := []struct {
		name        string
		mutate      func(*nethttp.Response)
		status      int
		rangeHeader string
		body        string
		length      int64
		wantErr     []error
	}{
		{
			name:        "total changed",
			rangeHeader: "bytes 4-5/11",
			body:        "ef",
			length:      2,
			wantErr:     []error{ErrRepresentationChanged},
		},
		{
			name:    "200 answers range",
			status:  nethttp.StatusOK,
			body:    "0123456789",
			length:  10,
			wantErr: []error{ErrRepresentationChanged, ErrRangeUnsupported},
		},
		{
			name:        "start mismatch",
			rangeHeader: "bytes 5-5/10",
			body:        "f",
			length:      1,
			wantErr:     []error{ErrInvalidContentRange},
		},
		{
			name:        "end exceeds request",
			rangeHeader: "bytes 4-6/10",
			body:        "efg",
			length:      3,
			wantErr:     []error{ErrInvalidContentRange},
		},
		{
			name:        "content length mismatch",
			rangeHeader: "bytes 4-5/10",
			body:        "ef",
			length:      3,
			wantErr:     []error{ErrInvalidContentRange},
		},
		{
			name:        "gzip",
			rangeHeader: "bytes 4-5/10",
			body:        "ef",
			length:      2,
			mutate: func(resp *nethttp.Response) {
				resp.Header.Set("Content-Encoding", "gzip")
			},
			wantErr: []error{ErrRepresentationChanged, ErrUnsupportedContentEncoding},
		},
		{
			name:        "multipart",
			rangeHeader: "bytes 4-5/10",
			body:        "ef",
			length:      2,
			mutate: func(resp *nethttp.Response) {
				resp.Header.Set("Content-Type", "Multipart/ByteRanges; boundary=edge")
			},
			wantErr: []error{ErrRepresentationChanged},
		},
		{
			name:        "etag missing",
			rangeHeader: "bytes 4-5/10",
			body:        "ef",
			length:      2,
			mutate: func(resp *nethttp.Response) {
				resp.Header.Del("ETag")
			},
			wantErr: []error{ErrRepresentationChanged},
		},
		{
			name:        "etag weak",
			rangeHeader: "bytes 4-5/10",
			body:        "ef",
			length:      2,
			mutate: func(resp *nethttp.Response) {
				resp.Header.Set("ETag", `W/"v1"`)
			},
			wantErr: []error{ErrRepresentationChanged},
		},
		{
			name:        "etag mismatch",
			rangeHeader: "bytes 4-5/10",
			body:        "ef",
			length:      2,
			mutate: func(resp *nethttp.Response) {
				resp.Header.Set("ETag", `"v2"`)
			},
			wantErr: []error{ErrRepresentationChanged},
		},
		{
			name:        "vary field added",
			rangeHeader: "bytes 4-5/10",
			body:        "ef",
			length:      2,
			mutate: func(resp *nethttp.Response) {
				resp.Header.Set("Vary", "Accept, Origin, User-Agent")
			},
			wantErr: []error{ErrRepresentationChanged},
		},
		{
			name:        "vary field removed",
			rangeHeader: "bytes 4-5/10",
			body:        "ef",
			length:      2,
			mutate: func(resp *nethttp.Response) {
				resp.Header.Set("Vary", "Accept")
			},
			wantErr: []error{ErrRepresentationChanged},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var secondBody *trackingBody
			var calls atomic.Int32
			transport := roundTripFunc(func(req *nethttp.Request) (*nethttp.Response, error) {
				if calls.Add(1) == 1 {
					header := consistentRepresentationHeader("bytes 2-3/10")
					return testResponseWithRequest(req, nethttp.StatusPartialContent, header, newTrackingBody("cd"), 2), nil
				}
				status := test.status
				if status == 0 {
					status = nethttp.StatusPartialContent
				}
				header := consistentRepresentationHeader(test.rangeHeader)
				secondBody = newTrackingBody(test.body)
				resp := testResponseWithRequest(req, status, header, secondBody, test.length)
				if test.mutate != nil {
					test.mutate(resp)
				}
				return resp, nil
			})
			u, err := NewUpstreamFromResponse(
				initialRepresentationResponse(),
				WithTransport(transport),
				WithExpectedRepresentation(10, `"v1"`),
			)
			if err != nil {
				t.Fatal(err)
			}
			reader, err := u.ReadSection(t.Context(), 2, 4, nil)
			if err != nil {
				t.Fatal(err)
			}
			data, readErr := io.ReadAll(reader)
			if closeErr := reader.Close(); closeErr != nil {
				t.Fatal(closeErr)
			}
			if string(data) != "cd" {
				t.Fatalf("data = %q, want only validated prefix cd", data)
			}
			for _, wantErr := range test.wantErr {
				if !errors.Is(readErr, wantErr) {
					t.Fatalf("read error = %v, want %v", readErr, wantErr)
				}
			}
			if secondBody == nil {
				t.Fatal("continuation response was not constructed")
			}
			if !secondBody.isClosed() || secondBody.closeCount() != 1 {
				t.Fatalf("second body closed=%v closes=%d, want exactly one close", secondBody.isClosed(), secondBody.closeCount())
			}
		})
	}
}

func TestExpectedRepresentationFullGET(t *testing.T) {
	t.Run("valid", func(t *testing.T) {
		transport := roundTripFunc(func(req *nethttp.Request) (*nethttp.Response, error) {
			header := consistentRepresentationHeader("")
			return testResponseWithRequest(req, nethttp.StatusOK, header, newTrackingBody("0123456789"), 10), nil
		})
		u, err := NewUpstreamFromResponse(
			initialRepresentationResponse(),
			WithTransport(transport),
			WithExpectedRepresentation(10, `"v1"`),
		)
		if err != nil {
			t.Fatal(err)
		}
		reader, err := u.Open(t.Context(), nil)
		if err != nil {
			t.Fatal(err)
		}
		if got := readAll(t, reader); got != "0123456789" {
			t.Fatalf("body = %q, want complete object", got)
		}
	})

	tests := []struct {
		name   string
		length int64
		mutate func(*nethttp.Response)
	}{
		{name: "size mismatch", length: 9},
		{name: "unknown size", length: -1},
		{name: "gzip", length: 10, mutate: func(resp *nethttp.Response) {
			resp.Header.Set("Content-Encoding", "gzip")
		}},
		{name: "multipart", length: 10, mutate: func(resp *nethttp.Response) {
			resp.Header.Set("Content-Type", "multipart/byteranges; boundary=edge")
		}},
		{name: "etag missing", length: 10, mutate: func(resp *nethttp.Response) {
			resp.Header.Del("ETag")
		}},
		{name: "etag weak", length: 10, mutate: func(resp *nethttp.Response) {
			resp.Header.Set("ETag", `W/"v1"`)
		}},
		{name: "etag mismatch", length: 10, mutate: func(resp *nethttp.Response) {
			resp.Header.Set("ETag", `"v2"`)
		}},
		{name: "vary changed", length: 10, mutate: func(resp *nethttp.Response) {
			resp.Header.Set("Vary", "Accept, Origin, User-Agent")
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			body := newTrackingBody("0123456789")
			transport := roundTripFunc(func(req *nethttp.Request) (*nethttp.Response, error) {
				resp := testResponseWithRequest(req, nethttp.StatusOK, consistentRepresentationHeader(""), body, test.length)
				if test.mutate != nil {
					test.mutate(resp)
				}
				return resp, nil
			})
			u, err := NewUpstreamFromResponse(
				initialRepresentationResponse(),
				WithTransport(transport),
				WithExpectedRepresentation(10, `"v1"`),
			)
			if err != nil {
				t.Fatal(err)
			}
			reader, err := u.Open(t.Context(), nil)
			if reader != nil {
				t.Fatal("Open returned a reader for a changed representation")
			}
			if !errors.Is(err, ErrRepresentationChanged) {
				t.Fatalf("Open error = %v, want ErrRepresentationChanged", err)
			}
			if !body.isClosed() || body.closeCount() != 1 {
				t.Fatalf("body closed=%v closes=%d, want exactly one close", body.isClosed(), body.closeCount())
			}
		})
	}
}

func TestExpectedRepresentationFragmentBodyLength(t *testing.T) {
	for _, test := range []struct {
		name        string
		body        string
		wantData    string
		wantReadErr error
	}{
		{name: "short body", body: "e", wantData: "cde", wantReadErr: io.ErrUnexpectedEOF},
		{name: "long body", body: "efg", wantData: "cdef"},
	} {
		t.Run(test.name, func(t *testing.T) {
			var fragmentBody *trackingBody
			var calls atomic.Int32
			transport := roundTripFunc(func(req *nethttp.Request) (*nethttp.Response, error) {
				if calls.Add(1) == 1 {
					header := consistentRepresentationHeader("bytes 2-3/10")
					return testResponseWithRequest(req, nethttp.StatusPartialContent, header, newTrackingBody("cd"), 2), nil
				}
				header := consistentRepresentationHeader("bytes 4-5/10")
				fragmentBody = newTrackingBody(test.body)
				return testResponseWithRequest(req, nethttp.StatusPartialContent, header, fragmentBody, 2), nil
			})
			u, err := NewUpstreamFromResponse(
				initialRepresentationResponse(),
				WithTransport(transport),
				WithExpectedRepresentation(10, `"v1"`),
			)
			if err != nil {
				t.Fatal(err)
			}
			reader, err := u.ReadSection(t.Context(), 2, 4, nil)
			if err != nil {
				t.Fatal(err)
			}
			data, readErr := io.ReadAll(reader)
			if closeErr := reader.Close(); closeErr != nil {
				t.Fatal(closeErr)
			}
			if string(data) != test.wantData {
				t.Fatalf("data = %q, want %q", data, test.wantData)
			}
			if test.wantReadErr == nil && readErr != nil {
				t.Fatalf("unexpected read error: %v", readErr)
			}
			if test.wantReadErr != nil && !errors.Is(readErr, test.wantReadErr) {
				t.Fatalf("read error = %v, want %v", readErr, test.wantReadErr)
			}
			if errors.Is(readErr, ErrRepresentationChanged) {
				t.Fatalf("body length error = %v, must retain existing reader semantics", readErr)
			}
			if fragmentBody == nil || !fragmentBody.isClosed() {
				t.Fatal("fragment body was not closed")
			}
		})
	}
}

func TestExpectedRepresentationWithoutETagProof(t *testing.T) {
	transport := roundTripFunc(func(req *nethttp.Request) (*nethttp.Response, error) {
		header := consistentRepresentationHeader("bytes 2-3/10")
		header.Set("ETag", `"another-version"`)
		return testResponseWithRequest(req, nethttp.StatusPartialContent, header, newTrackingBody("cd"), 2), nil
	})
	u, err := NewUpstreamFromResponse(
		initialRepresentationResponse(),
		WithTransport(transport),
		WithExpectedRepresentation(10, ""),
	)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := u.ReadSection(t.Context(), 2, 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := readAll(t, reader); got != "cd" {
		t.Fatalf("section = %q, want cd", got)
	}
}

func TestWithoutExpectedRepresentationMetadataCompatibility(t *testing.T) {
	transport := roundTripFunc(func(req *nethttp.Request) (*nethttp.Response, error) {
		header := nethttp.Header{
			"Content-Range": {"bytes 2-3/10"},
			"Etag":          {`"v2"`},
			"Vary":          {"User-Agent"},
		}
		return testResponseWithRequest(req, nethttp.StatusPartialContent, header, newTrackingBody("cd"), 2), nil
	})
	u, err := NewUpstreamFromResponse(initialRepresentationResponse(), WithTransport(transport))
	if err != nil {
		t.Fatal(err)
	}
	reader, err := u.ReadSection(t.Context(), 2, 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := readAll(t, reader); got != "cd" {
		t.Fatalf("section = %q, want cd", got)
	}
}

func initialRepresentationResponse() *nethttp.Response {
	return testResponse(
		nethttp.StatusPartialContent,
		"http://example.test/object",
		consistentRepresentationHeader("bytes 0-1/10"),
		newTrackingBody("ab"),
		2,
	)
}

func consistentRepresentationHeader(contentRange string) nethttp.Header {
	header := nethttp.Header{
		"Etag": {`"v1"`},
		"Vary": {"Accept, Origin"},
	}
	if contentRange != "" {
		header.Set("Content-Range", contentRange)
	}
	return header
}
