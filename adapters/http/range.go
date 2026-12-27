package http

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// RangeSupport describes whether an Upstream can rely on HTTP byte-range
// requests.
type RangeSupport int

const (
	// RangeSupportUnknown means no response has established range capability
	// yet.
	RangeSupportUnknown RangeSupport = iota
	// RangeSupportSupported means the server advertised the bytes range unit
	// or answered a range request with 206.
	RangeSupportSupported
	// RangeSupportUnsupported means the server advertised a different range
	// unit or ignored a Range request by returning 200.
	RangeSupportUnsupported
)

// String implements fmt.Stringer.
func (r RangeSupport) String() string {
	switch r {
	case RangeSupportUnknown:
		return "unknown"
	case RangeSupportSupported:
		return "supported"
	case RangeSupportUnsupported:
		return "unsupported"
	default:
		return fmt.Sprintf("RangeSupport(%d)", int(r))
	}
}

var (
	// ErrRangeUnsupported is returned when a server ignores a Range request
	// and responds with 200 instead of a partial response.
	ErrRangeUnsupported = errors.New("tiered/http: server does not support byte ranges")
	// ErrInvalidContentRange is returned when a Content-Range header is
	// missing or malformed, or does not match the requested range.
	ErrInvalidContentRange = errors.New("tiered/http: invalid Content-Range")
	// ErrUnsupportedContentEncoding is returned for an existing response whose
	// body is not the identity representation used by subsequent range requests.
	ErrUnsupportedContentEncoding = errors.New("tiered/http: unsupported Content-Encoding")
	// ErrRepresentationChanged is returned when WithExpectedRepresentation
	// detects that a response cannot belong to the initial representation.
	ErrRepresentationChanged = errors.New("tiered/http: representation changed")
	// ErrClosed is returned when an operation is attempted after Close.
	ErrClosed = errors.New("tiered/http: upstream closed")
)

// HTTPStatusError reports an unexpected HTTP status from an upstream request.
type HTTPStatusError struct {
	StatusCode int
	Status     string
	URL        string
}

// Error implements error.
func (e *HTTPStatusError) Error() string {
	status := e.Status
	if status == "" {
		status = strconv.Itoa(e.StatusCode)
	}
	if e.URL != "" {
		return fmt.Sprintf("tiered/http: GET %s: unexpected HTTP status %s", e.URL, status)
	}
	return fmt.Sprintf("tiered/http: unexpected HTTP status %s", status)
}

// contentRange is a parsed Content-Range header value. unsatisfied is true for
// the "bytes */total" form used by 416 responses.
type contentRange struct {
	start       int64
	end         int64
	total       int64
	totalKnown  bool
	unsatisfied bool
}

func (c contentRange) canServe(offset, size int64) bool {
	if c.unsatisfied || size <= 0 || offset < c.start {
		return false
	}
	if offset+size-1 <= c.end {
		return true
	}
	// A response ending at object EOF can serve an overlong request starting
	// within it (or exactly at EOF). The caller observes the resulting early EOF.
	return c.totalKnown && c.end+1 == c.total && offset <= c.total
}

func parseContentRange(value string) (contentRange, error) {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return contentRange{}, fmt.Errorf("%w: empty header", ErrInvalidContentRange)
	}

	unit, rest, ok := strings.Cut(trimmed, " ")
	if !ok || !strings.EqualFold(unit, "bytes") {
		return contentRange{}, fmt.Errorf("%w: unsupported range unit %q", ErrInvalidContentRange, value)
	}
	rangePart, totalPart, ok := strings.Cut(rest, "/")
	if !ok {
		return contentRange{}, fmt.Errorf("%w: missing total in %q", ErrInvalidContentRange, value)
	}
	rangePart = strings.TrimSpace(rangePart)
	totalPart = strings.TrimSpace(totalPart)
	if rangePart == "" || totalPart == "" || strings.Contains(totalPart, "/") {
		return contentRange{}, fmt.Errorf("%w: malformed %q", ErrInvalidContentRange, value)
	}

	var total int64
	totalKnown := false
	if totalPart != "*" {
		parsed, err := parseDecimal(totalPart)
		if err != nil {
			return contentRange{}, fmt.Errorf("%w: bad total in %q: %v", ErrInvalidContentRange, value, err)
		}
		total = parsed
		totalKnown = true
	}

	if rangePart == "*" {
		if !totalKnown {
			return contentRange{}, fmt.Errorf("%w: unknown total for unsatisfied range in %q", ErrInvalidContentRange, value)
		}
		return contentRange{total: total, totalKnown: true, unsatisfied: true}, nil
	}

	startPart, endPart, ok := strings.Cut(rangePart, "-")
	if !ok || strings.Contains(endPart, "-") {
		return contentRange{}, fmt.Errorf("%w: malformed range in %q", ErrInvalidContentRange, value)
	}
	start, err := parseDecimal(strings.TrimSpace(startPart))
	if err != nil {
		return contentRange{}, fmt.Errorf("%w: bad start in %q: %v", ErrInvalidContentRange, value, err)
	}
	end, err := parseDecimal(strings.TrimSpace(endPart))
	if err != nil {
		return contentRange{}, fmt.Errorf("%w: bad end in %q: %v", ErrInvalidContentRange, value, err)
	}
	if start > end {
		return contentRange{}, fmt.Errorf("%w: start %d exceeds end %d in %q", ErrInvalidContentRange, start, end, value)
	}
	if totalKnown {
		if total <= 0 || end >= total {
			return contentRange{}, fmt.Errorf("%w: range %d-%d outside total %d in %q", ErrInvalidContentRange, start, end, total, value)
		}
	}
	return contentRange{start: start, end: end, total: total, totalKnown: totalKnown}, nil
}

func parseDecimal(value string) (int64, error) {
	if value == "" {
		return 0, errors.New("empty number")
	}
	for _, r := range value {
		if r < '0' || r > '9' {
			return 0, fmt.Errorf("non-decimal %q", value)
		}
	}
	parsed, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0, err
	}
	return parsed, nil
}
