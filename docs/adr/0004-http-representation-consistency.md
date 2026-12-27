# Validate representation consistency in the HTTP adapter

**Status:** accepted

Resuming an immutable object across HTTP responses requires more than valid offsets. Content-Range proves which offsets a 206 claims to carry; it does not prove that the response belongs to the same object version as an earlier response. Equal totals likewise allow different same-length versions. Joining those bytes would create an object that no upstream response contained.

`adapters/http.WithExpectedRepresentation` therefore pins an expected size, an optional exact strong ETag, and the initial response's Vary field-name set. Every initial, continuation-Range, and complete-GET response is checked before its body is exposed to a cache reader. Responses must describe the expected size, use identity encoding, avoid multipart byte-range bodies, and retain those representation metadata constraints. Existing Content-Range offset and fragment-length checks remain authoritative. A mismatch closes the body and returns an error wrapping `ErrRepresentationChanged`; retry and edge exclusion remain caller policy.

The option is restricted to `NewUpstreamFromResponse`. That constructor already owns a concrete initial response, so its metadata can establish an unambiguous baseline. `NewUpstreamFromURL` rejects the option rather than guessing whether a future first 200 or 206 should become the baseline. Omitting the option preserves the existing adapter behavior.

The tiered core is unchanged. It still consumes ordered fragments, detects extent conflicts, and owns returned readers, but it does not interpret HTTP representation metadata. Synchronous adapter rejection prevents an inconsistent fragment from reaching the core instead of relying on a later asynchronous extent conflict. `Open` and `ReadSection` readers that actually consume the initial body implement `PendingResponseReader`, allowing callers to attribute that body to its original transport; readers from new requests and empty readers do not implement it.
