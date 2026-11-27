package http

import (
	"errors"
	"io"
	nethttp "net/http"
	"testing"

	tiered "github.com/geektr-cloud/go-tiered-cache"
)

func TestRangeResponseTransition(t *testing.T) {
	tests := []struct {
		name            string
		status          int
		contentRange    string
		contentLength   int64
		body            string
		wantFragment    bool
		wantUnsatisfied bool
		wantExtent      bool
		wantExtentEnd   int64
		wantError       error
		wantStatus      int
		wantSupport     RangeSupport
	}{
		{
			name:          "valid fragment",
			status:        nethttp.StatusPartialContent,
			contentRange:  "bytes 2-4/10",
			contentLength: 3,
			body:          "cde",
			wantFragment:  true,
			wantExtent:    true,
			wantExtentEnd: 10,
			wantSupport:   RangeSupportSupported,
		},
		{
			name:          "fragment with unknown total",
			status:        nethttp.StatusPartialContent,
			contentRange:  "bytes 2-4/*",
			contentLength: 3,
			body:          "cde",
			wantFragment:  true,
			wantSupport:   RangeSupportSupported,
		},
		{
			name:          "malformed fragment content range",
			status:        nethttp.StatusPartialContent,
			contentRange:  "bytes 2-4",
			contentLength: 3,
			body:          "cde",
			wantError:     ErrInvalidContentRange,
			wantSupport:   RangeSupportSupported,
		},
		{
			name:          "fragment start mismatch",
			status:        nethttp.StatusPartialContent,
			contentRange:  "bytes 3-4/10",
			contentLength: 2,
			body:          "de",
			wantError:     ErrInvalidContentRange,
			wantSupport:   RangeSupportSupported,
		},
		{
			name:          "fragment exceeds request",
			status:        nethttp.StatusPartialContent,
			contentRange:  "bytes 2-5/10",
			contentLength: 4,
			body:          "cdef",
			wantError:     ErrInvalidContentRange,
			wantSupport:   RangeSupportSupported,
		},
		{
			name:          "fragment content length mismatch",
			status:        nethttp.StatusPartialContent,
			contentRange:  "bytes 2-4/10",
			contentLength: 2,
			body:          "cd",
			wantError:     ErrInvalidContentRange,
			wantSupport:   RangeSupportSupported,
		},
		{
			name:          "ignored range",
			status:        nethttp.StatusOK,
			contentLength: 10,
			body:          "0123456789",
			wantError:     ErrRangeUnsupported,
			wantSupport:   RangeSupportUnsupported,
		},
		{
			name:            "unsatisfied with extent",
			status:          nethttp.StatusRequestedRangeNotSatisfiable,
			contentRange:    "bytes */10",
			wantUnsatisfied: true,
			wantExtent:      true,
			wantExtentEnd:   10,
			wantSupport:     RangeSupportSupported,
		},
		{
			name:            "unsatisfied without content range",
			status:          nethttp.StatusRequestedRangeNotSatisfiable,
			wantUnsatisfied: true,
			wantSupport:     RangeSupportSupported,
		},
		{
			name:         "malformed unsatisfied content range",
			status:       nethttp.StatusRequestedRangeNotSatisfiable,
			contentRange: "not-a-range",
			wantError:    ErrInvalidContentRange,
			wantSupport:  RangeSupportSupported,
		},
		{
			name:          "satisfied range on 416",
			status:        nethttp.StatusRequestedRangeNotSatisfiable,
			contentRange:  "bytes 2-4/10",
			contentLength: 3,
			body:          "cde",
			wantError:     ErrInvalidContentRange,
			wantSupport:   RangeSupportSupported,
		},
		{
			name:       "unexpected status",
			status:     nethttp.StatusInternalServerError,
			wantStatus: nethttp.StatusInternalServerError,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			body := newTrackingBody(test.body)
			header := make(nethttp.Header)
			if test.contentRange != "" {
				header.Set("Content-Range", test.contentRange)
			}
			resp := testResponse(test.status, "http://example.test/object", header, body, test.contentLength)
			u, err := NewUpstreamFromURL("http://example.test/object")
			if err != nil {
				t.Fatal(err)
			}

			transition, err := u.transitionRangeResponse(resp, 2, 4)
			if test.wantError != nil && !errors.Is(err, test.wantError) {
				t.Fatalf("error = %v, want %v", err, test.wantError)
			}
			if test.wantError == nil && test.wantStatus == 0 && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if test.wantStatus != 0 {
				var statusErr *HTTPStatusError
				if !errors.As(err, &statusErr) || statusErr.StatusCode != test.wantStatus {
					t.Fatalf("error = %v, want HTTPStatusError %d", err, test.wantStatus)
				}
			}
			if (transition.fragment != nil) != test.wantFragment || transition.unsatisfied != test.wantUnsatisfied {
				t.Fatalf("transition = %+v", transition)
			}
			if transition.extentKnown != test.wantExtent || transition.extentKnown && transition.extent != (tiered.Extent{End: test.wantExtentEnd}) {
				t.Fatalf("extent = %+v, known=%v; want end=%d known=%v", transition.extent, transition.extentKnown, test.wantExtentEnd, test.wantExtent)
			}
			if got := u.RangeSupport(); got != test.wantSupport {
				t.Fatalf("RangeSupport = %v, want %v", got, test.wantSupport)
			}

			if test.wantFragment {
				if body.isClosed() {
					t.Fatal("fragment body closed before ownership transfer")
				}
				data, readErr := io.ReadAll(transition.fragment.body)
				if readErr != nil || string(data) != test.body {
					t.Fatalf("fragment body = %q, %v; want %q", data, readErr, test.body)
				}
				if closeErr := transition.fragment.body.Close(); closeErr != nil {
					t.Fatal(closeErr)
				}
			}
			if !body.isClosed() || body.closeCount() != 1 {
				t.Fatalf("body closed=%v closes=%d, want exactly one close", body.isClosed(), body.closeCount())
			}
		})
	}
}
