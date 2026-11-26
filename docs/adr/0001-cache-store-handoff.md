# Complete-cache Store handoff

**Status:** accepted

An optional `Store` is populated only after the object extent is known and the `Cache` covers that entire extent. This ensures the sequential copy is complete before it can replace random-access reads. `Store.Finalize` must succeed before an atomic handoff makes Store the sole read source; only then does `Cache.Reclaim` release cache storage. Store write or finalization failures before handoff retain the Cache, while failures after handoff—including Reclaim or Store read failures—never fall back to the Cache. A nil Store disables both handoff and Reclaim. This ordering favors one unambiguous authoritative read source and safe cache release over incremental Store activation or post-handoff rollback.

A Store may implement the optional `CacheHandoff` capability to finalize directly from the complete Cache. Filesystem adapters can publish a hard link without copying object data while leaving the Cache readable until the same atomic takeover. `ErrHandoffUnsupported` selects the original copy path; any other direct-handoff error retains the Cache. Successful direct handoff replaces both Store writes and `Finalize`, then follows the normal takeover and Reclaim ordering.
