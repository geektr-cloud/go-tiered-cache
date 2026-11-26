# Separate sequential caching from range caching

**Status:** accepted

A source without arbitrary-range access and readers that only consume from offset zero through EOF form a distinct caching model. `SequentialCache` exposes only whole-object sequential reads and maintains one continuous cached prefix with at most one active source stream. Late readers consume that prefix before waiting at the stream frontier. If all readers leave before EOF, the stream is canceled; a later reader may reopen it at zero and consume the cached prefix without rewriting it.

This public type is separate from `PassiveCache` rather than a configuration mode. The range cache's interval planning, upstream splitting, predictable windows, and strict requested-length EOF semantics do not apply to sequential reads, and the sequential API cannot express unsupported seek operations. Both implementations retain the same `Cache`, `Store`, `CacheHandoff`, Extent consistency, independent reader cancellation, and storage-failure contracts. Actual sequential EOF establishes the extent and is a normal reader completion.

Compatibility is one-way. `SequentialFromRanges` adapts an `UpstreamProvider` by opening a range at zero, and `PassiveCache.Read` provides the same whole-object reader API as `SequentialCache.Read`. The latter preserves strict `ReadSection` semantics and converts only the unexpected EOF produced by extent discovery into normal EOF. Neither adapter claims that a sequential-only source or cache supports arbitrary ranges.
