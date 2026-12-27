package http

import (
	"fmt"
	"io"
	nethttp "net/http"
	"strings"

	tiered "github.com/geektr-cloud/go-tiered-cache"
)

// rangeFragment is a validated 206 response. Its body ownership transfers to
// the caller; every other transition outcome has already closed the body.
type rangeFragment struct {
	body         io.ReadCloser
	contentRange contentRange
}

// rangeTransition is the protocol-level result of a Range response. Callers
// decide how an unsatisfied response affects their section and publish extent
// only after any caller-specific conflict checks succeed.
type rangeTransition struct {
	fragment    *rangeFragment
	unsatisfied bool
	extent      tiered.Extent
	extentKnown bool
}

// transitionRangeResponse owns resp.Body and unifies response classification
// for initial and continuation Range requests.
func (u *Upstream) transitionRangeResponse(resp *nethttp.Response, start, requestedEnd int64) (rangeTransition, error) {
	body := resp.Body
	if body == nil {
		body = nethttp.NoBody
	}

	switch resp.StatusCode {
	case nethttp.StatusPartialContent:
		u.markSupported()
		parsed, err := u.validateRangeFragment(resp, start, requestedEnd)
		if err != nil {
			closeResponseBody(body)
			return rangeTransition{}, err
		}
		if u.representation != nil {
			if err := u.representation.validateRange(resp, parsed, targetString(u.target)); err != nil {
				closeResponseBody(body)
				return rangeTransition{}, err
			}
		}
		transition := rangeTransition{fragment: &rangeFragment{body: body, contentRange: parsed}}
		if parsed.totalKnown {
			transition.extent = tiered.Extent{End: parsed.total}
			transition.extentKnown = true
		}
		return transition, nil

	case nethttp.StatusOK:
		u.markUnsupported()
		closeResponseBody(body)
		if u.representation != nil {
			return rangeTransition{}, fmt.Errorf("tiered/http: range GET %s bytes=%d-%d: server ignored Range and returned 200: %w: %w", u.target, start, requestedEnd, ErrRepresentationChanged, ErrRangeUnsupported)
		}
		return rangeTransition{}, fmt.Errorf("tiered/http: range GET %s bytes=%d-%d: server ignored Range and returned 200: %w", u.target, start, requestedEnd, ErrRangeUnsupported)

	case nethttp.StatusRequestedRangeNotSatisfiable:
		u.markSupported()
		contentRangeHeader := strings.TrimSpace(resp.Header.Get("Content-Range"))
		if contentRangeHeader == "" {
			closeResponseBody(body)
			return rangeTransition{unsatisfied: true}, nil
		}
		parsed, err := parseContentRange(contentRangeHeader)
		if err != nil {
			closeResponseBody(body)
			return rangeTransition{}, fmt.Errorf("tiered/http: range GET %s bytes=%d-%d: %w", u.target, start, requestedEnd, err)
		}
		if !parsed.unsatisfied {
			closeResponseBody(body)
			return rangeTransition{}, fmt.Errorf("tiered/http: range GET %s bytes=%d-%d: 416 Content-Range %q is not unsatisfied: %w", u.target, start, requestedEnd, contentRangeHeader, ErrInvalidContentRange)
		}
		closeResponseBody(body)
		return rangeTransition{
			unsatisfied: true,
			extent:      tiered.Extent{End: parsed.total},
			extentKnown: true,
		}, nil

	default:
		closeResponseBody(body)
		return rangeTransition{}, &HTTPStatusError{
			StatusCode: resp.StatusCode,
			Status:     resp.Status,
			URL:        targetString(u.target),
		}
	}
}
