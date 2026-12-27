package http

import (
	"fmt"
	"maps"
	nethttp "net/http"
	"slices"
	"strings"
)

type representationConfig struct {
	size       int64
	strongETag string
}

// representationExpectation is immutable after construction. vary contains
// normalized field names from the initial response, not request header values.
type representationExpectation struct {
	size       int64
	strongETag string
	vary       map[string]struct{}
}

func newRepresentationExpectation(config representationConfig, initial nethttp.Header) *representationExpectation {
	return &representationExpectation{
		size:       config.size,
		strongETag: config.strongETag,
		vary:       varyFields(initial),
	}
}

// validateInitial checks the configured size and representation metadata
// before NewUpstreamFromResponse exposes the existing body. The constructor's
// existing Content-Range and fragment-length checks still run afterwards.
func (e *representationExpectation) validateInitial(resp *nethttp.Response, target string) error {
	switch resp.StatusCode {
	case nethttp.StatusOK:
		if length := responseContentLength(resp); length != e.size {
			return representationErrorf(target, "Content-Length %d does not match expected size %d", length, e.size)
		}
	case nethttp.StatusPartialContent:
		parsed, err := parseContentRange(resp.Header.Get("Content-Range"))
		if err != nil {
			return fmt.Errorf("tiered/http: response %s: %w", target, err)
		}
		if parsed.unsatisfied {
			return fmt.Errorf("tiered/http: response %s: unsatisfied Content-Range for 206: %w", target, ErrInvalidContentRange)
		}
		if !parsed.totalKnown || parsed.total != e.size {
			return representationErrorf(target, "Content-Range total %s does not match expected size %d", contentRangeTotal(parsed), e.size)
		}
	}
	return e.validateMetadata(resp, target)
}

func (e *representationExpectation) validateRange(resp *nethttp.Response, parsed contentRange, target string) error {
	if !parsed.totalKnown || parsed.total != e.size {
		return representationErrorf(target, "Content-Range total %s does not match expected size %d", contentRangeTotal(parsed), e.size)
	}
	return e.validateMetadata(resp, target)
}

func (e *representationExpectation) validateFull(resp *nethttp.Response, target string) error {
	if length := responseContentLength(resp); length != e.size {
		return representationErrorf(target, "Content-Length %d does not match expected size %d", length, e.size)
	}
	return e.validateMetadata(resp, target)
}

func (e *representationExpectation) validateMetadata(resp *nethttp.Response, target string) error {
	encoding := strings.TrimSpace(resp.Header.Get("Content-Encoding"))
	if encoding != "" && !strings.EqualFold(encoding, "identity") {
		return fmt.Errorf(
			"tiered/http: response %s uses Content-Encoding %q: %w: %w",
			target,
			encoding,
			ErrRepresentationChanged,
			ErrUnsupportedContentEncoding,
		)
	}
	if isMultipartByteRanges(resp.Header.Get("Content-Type")) {
		return representationErrorf(target, "multipart/byteranges is not a single representation")
	}
	if e.strongETag != "" {
		values := headerValues(resp.Header, "ETag")
		if len(values) != 1 || values[0] != e.strongETag {
			return representationErrorf(target, "ETag %q does not exactly match expected strong ETag %q", values, e.strongETag)
		}
	}
	if vary := varyFields(resp.Header); !maps.Equal(vary, e.vary) {
		return representationErrorf(target, "Vary fields %v differ from initial fields %v", sortedFieldNames(vary), sortedFieldNames(e.vary))
	}
	return nil
}

func representationErrorf(target, format string, args ...any) error {
	return fmt.Errorf("tiered/http: response %s: %s: %w", target, fmt.Sprintf(format, args...), ErrRepresentationChanged)
}

func contentRangeTotal(parsed contentRange) string {
	if !parsed.totalKnown {
		return "*"
	}
	return fmt.Sprintf("%d", parsed.total)
}

func isStrongETag(value string) bool {
	if len(value) < 2 || value[0] != '"' || value[len(value)-1] != '"' {
		return false
	}
	for index := 1; index < len(value)-1; index++ {
		char := value[index]
		if char < 0x21 || char == '"' || char == 0x7f {
			return false
		}
	}
	return true
}

func isMultipartByteRanges(contentType string) bool {
	mediaType, _, _ := strings.Cut(contentType, ";")
	return strings.EqualFold(strings.TrimSpace(mediaType), "multipart/byteranges")
}

func varyFields(header nethttp.Header) map[string]struct{} {
	fields := make(map[string]struct{})
	for _, value := range headerValues(header, "Vary") {
		for field := range strings.SplitSeq(value, ",") {
			field = strings.ToLower(strings.TrimSpace(field))
			if field != "" {
				fields[field] = struct{}{}
			}
		}
	}
	return fields
}

func headerValues(header nethttp.Header, name string) []string {
	var values []string
	for key, entries := range header {
		if strings.EqualFold(key, name) {
			values = append(values, entries...)
		}
	}
	return values
}

func sortedFieldNames(fields map[string]struct{}) []string {
	names := make([]string, 0, len(fields))
	for field := range fields {
		names = append(names, field)
	}
	slices.Sort(names)
	return names
}
