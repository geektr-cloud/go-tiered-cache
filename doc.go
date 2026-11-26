// Package tiered provides shared, passive caching for readers of an immutable
// object. PassiveCache coalesces upstream range requests, while SequentialCache
// shares a stream among readers that start at zero. Both use random-access
// caching and can hand a complete cache off to sequential storage.
package tiered
