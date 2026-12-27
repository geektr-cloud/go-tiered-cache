# Tiered Cache

A shared caching context for serving ordered byte-range readers from one immutable object while populating random-access and sequential storage tiers.

## Language

**Object**:
One immutable, versioned byte sequence identified by a cache instance. A changed source object is a different Object.
_Avoid_: File, resource

**Fragment**:
An immutable byte slice associated with an absolute half-open Object range. Ownership of the slice transfers to the cache when the Fragment is emitted.
_Avoid_: Chunk, packet

**Extent**:
The authoritative half-open boundary `[0, End)` of an Object. It may initially be unknown and later become known from source metadata or actual end-of-file discovery.
_Avoid_: Content length, requested range

**Source**:
A provider of byte streams for requested Object ranges.
_Avoid_: Origin, remote

**Sequential Source**:
A provider that opens an Object at its beginning and produces bytes through EOF without arbitrary-range access. It may reopen at the beginning after an incomplete attempt.
_Avoid_: Range Source, seekable Source

**Upstream**:
One active byte stream obtained from a Source for a specific Object range.
_Avoid_: Request, connection

**Downstream**:
One consumer's strictly ordered read over a specific half-open Object range.
_Avoid_: Client, subscriber

**Cache**:
The random-access storage containing authoritative cached Object bytes and the source for cache hits until a complete Store takes over. Its storage is reclaimable after that takeover.
_Avoid_: Buffer, store

**Cached Range**:
A half-open Object range whose bytes are valid and available in the Cache.
_Avoid_: Downloaded range, buffered range

**Cached Prefix**:
The continuous Cached Range beginning at Object offset zero in a Sequential Cache.
_Avoid_: Requested range, read window

**Sequential Cache**:
A shared caching context in which every reader consumes an Object from its beginning through EOF and readers reuse a Cached Prefix.
_Avoid_: Passive Cache, range cache

**Predictable Range**:
The near-term bytes an active Upstream is expected to produce without opening another Upstream. It describes scheduling proximity, not speculative read-ahead.
_Avoid_: Read-ahead, prefetch

**Store**:
An optional complete representation populated only after the Cache contains the entire known Extent, either through a sequential copy or a direct Cache Handoff. Once finalized, it is the sole source for subsequent reads; without a Store, the Cache is never reclaimed by a handoff.
_Avoid_: Cache, backend

**Cache Handoff**:
An optional Store capability that finalizes directly from a complete Cache, such as by publishing a hard link without copying Object bytes. Unsupported direct handoffs use sequential copying; failures retain a readable Cache.
_Avoid_: Cache reclamation, partial Store activation

**Stalled Time**:
The current continuous period in which an instance has no Downstream, Upstream, or Store finalization activity. It does not measure an individual reader's blocked time.
_Avoid_: Blocked time, read latency

**Representation Consistency**:
The property that separately obtained byte streams belong to the same Object version. A matching byte offset alone does not establish this property.
_Avoid_: Range validity, cache freshness
