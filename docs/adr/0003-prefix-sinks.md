# Synchronous prefix sinks

**Status:** accepted

`PassiveCache` and `SequentialCache` accept a fixed `PrefixSinks []io.Writer` set at construction for computations such as SHA-1 and SHA-256. All sinks advance as one synchronous group over the accepted object prefix beginning at offset zero. They receive each accepted prefix byte at most once, including across source retries, overlapping fragments, and late downstream readers. A sink error or short write terminates the owning cache. Sinks remain caller-owned and are not closed by the cache.

A newly cached fragment is distributed before its coverage is published. When the group's next prefix offset matches a source fragment, the source buffer is passed directly to every sink. Out-of-order fragments contribute only interval metadata until preceding gaps arrive; contiguous backlog is then read from the Cache through a reusable bounded buffer. Once caught up, later source fragments are again distributed directly. This avoids both unbounded duplicate buffering and unconditional Cache replay.

Coverage publication and complete Store handoff cannot pass unfinished prefix work. Consequently, a successful whole-object EOF means every configured sink has consumed the complete object. Empty objects perform no sink writes. Partial reads, cancellation, and terminal errors do not establish a complete-result guarantee.

The `adapters/digest` package supplies lazy SHA-1 and SHA-256 implementations of `hash.Hash`. The underlying hash is constructed on the first non-empty write, or when an empty-object sum is requested. These synchronous consumers intentionally provide backpressure rather than introducing queues or background goroutines. Store is not used for this purpose because it represents a complete readable object and begins only at final handoff.
