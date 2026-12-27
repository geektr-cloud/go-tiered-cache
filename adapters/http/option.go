package http

import (
	"errors"
	"fmt"
	nethttp "net/http"
	"net/textproto"
	"strings"
)

// Option configures an Upstream constructed by NewUpstreamFromURL or
// NewUpstreamFromResponse.
type Option func(*config) error

type config struct {
	client                 *nethttp.Client
	transport              nethttp.RoundTripper
	header                 nethttp.Header
	expectedRepresentation *representationConfig
}

// WithClient sets the HTTP client used for new requests. The client is shared,
// not copied, unless WithTransport is also used. A nil client is rejected.
func WithClient(client *nethttp.Client) Option {
	return func(c *config) error {
		if client == nil {
			return errors.New("tiered/http: nil HTTP client")
		}
		c.client = client
		return nil
	}
}

// WithTransport sets the transport used for new requests. When combined with
// WithClient, the client is copied before its transport is replaced, so the
// caller's client is not mutated. A nil transport is rejected.
func WithTransport(transport nethttp.RoundTripper) Option {
	return func(c *config) error {
		if transport == nil {
			return errors.New("tiered/http: nil HTTP transport")
		}
		c.transport = transport
		return nil
	}
}

// WithHeader adds default request headers. It deep-copies header at the time
// WithHeader is called. Later options override earlier values, and option headers
// override headers inherited from an existing response request. Nil is a no-op.
func WithHeader(header nethttp.Header) Option {
	snapshot := canonicalHeader(header)
	return func(c *config) error {
		c.header = mergeHeader(c.header, snapshot)
		return nil
	}
}

// WithExpectedRepresentation requires every response to belong to the
// representation established by the existing response passed to
// NewUpstreamFromResponse. Size must be non-negative. A non-empty strongETag
// must be a quoted strong HTTP ETag and is required verbatim on every response;
// an empty strongETag disables ETag validation. The initial response supplies
// the Vary field-name baseline. NewUpstreamFromURL rejects this option because
// it has no initial response from which to establish that baseline.
func WithExpectedRepresentation(size int64, strongETag string) Option {
	return func(c *config) error {
		if size < 0 {
			return errors.New("tiered/http: negative expected representation size")
		}
		if strongETag != "" && !isStrongETag(strongETag) {
			return fmt.Errorf("tiered/http: invalid strong ETag %q", strongETag)
		}
		c.expectedRepresentation = &representationConfig{size: size, strongETag: strongETag}
		return nil
	}
}

func applyOptions(opts []Option) (config, error) {
	var c config
	for _, opt := range opts {
		if opt == nil {
			return config{}, errors.New("tiered/http: nil option")
		}
		if err := opt(&c); err != nil {
			return config{}, err
		}
	}
	return c, nil
}

func (c config) buildClient() *nethttp.Client {
	if c.transport == nil {
		if c.client != nil {
			return c.client
		}
		return &nethttp.Client{}
	}
	var client nethttp.Client
	if c.client != nil {
		client = *c.client
	}
	client.Transport = c.transport
	return &client
}

func canonicalHeader(header nethttp.Header) nethttp.Header {
	if len(header) == 0 {
		return nil
	}
	out := make(nethttp.Header, len(header))
	for key, values := range header {
		canonicalKey := textproto.CanonicalMIMEHeaderKey(key)
		if canonicalKey == "" {
			canonicalKey = key
		}
		out[canonicalKey] = append(out[canonicalKey], values...)
	}
	return out
}

func cloneHeader(header nethttp.Header) nethttp.Header {
	if len(header) == 0 {
		return nil
	}
	out := make(nethttp.Header, len(header))
	for key, values := range header {
		out[key] = append([]string(nil), values...)
	}
	return out
}

// mergeHeader copies src into dst, replacing any existing values for each key.
// It returns the possibly newly allocated destination header.
func mergeHeader(dst, src nethttp.Header) nethttp.Header {
	if len(src) == 0 {
		return dst
	}
	if dst == nil {
		dst = make(nethttp.Header, len(src))
	}
	for key, values := range src {
		dst[key] = append([]string(nil), values...)
	}
	return dst
}

func removeHeader(header nethttp.Header, name string) {
	if len(header) == 0 {
		return
	}
	delete(header, textproto.CanonicalMIMEHeaderKey(name))
	for key := range header {
		if strings.EqualFold(key, name) {
			delete(header, key)
		}
	}
}

var strippedRequestHeaders = [...]string{
	"If-Modified-Since",
	"If-None-Match",
	"If-Match",
	"If-Unmodified-Since",
	"If-Range",
	"Connection",
	"Proxy-Connection",
	"Keep-Alive",
	"TE",
	"Trailer",
	"Transfer-Encoding",
	"Upgrade",
}

// stripUnsafeRequestHeaders removes conditional and hop-by-hop headers that
// would make a range request return something other than the requested bytes.
func stripUnsafeRequestHeaders(header nethttp.Header) {
	for _, name := range strippedRequestHeaders {
		removeHeader(header, name)
	}
}
