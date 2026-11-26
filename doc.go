// Package tiered provides shared, passive caching for byte-range readers of an
// immutable object. It coalesces upstream range requests, serves readers from a
// random-access cache, and can hand a complete cache off to sequential storage.
package tiered
