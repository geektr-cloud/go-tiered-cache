// Package http adapts an HTTP object to the tiered cache provider interfaces.
//
// An Upstream implements both tiered.UpstreamProvider and
// tiered.SequentialProvider. ReadSection issues GET requests with a byte Range
// header and requires 206 responses; Open issues a plain GET and accepts a 200
// response. Range capability is learned from Accept-Ranges response headers and
// from 206 responses, and is exposed through RangeSupport and SupportsRanges.
//
// A 206 may end before the requested range. The returned reader then closes
// that fragment and transparently issues follow-up Range requests until the
// requested section is complete, the Content-Range total proves object EOF, or
// a follow-up 416 confirms EOF. Fragment boundaries are never exposed to the
// tiered core as object EOF.
//
// Requests always use Accept-Encoding: identity. Conditional and hop-by-hop
// headers inherited from an existing response request or supplied through
// WithHeader are stripped so they cannot change the returned bytes.
//
// The adapter uses only the standard library. Callers that construct an
// Upstream from an existing *http.Response transfer ownership of that response
// body to the Upstream. Call Close to release a body that has not yet been
// handed to a reader; bodies returned from Open or ReadSection are owned and
// closed by the cache.
package http
