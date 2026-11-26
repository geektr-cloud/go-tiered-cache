// Package fs provides production filesystem adapters for tiered caches.
//
// Cache is a per-object random-access file implementing tiered.Cache. Store is
// a per-object sequential file implementing tiered.Store and tiered.CacheHandoff.
// A Store publishes its object with an atomic rename, or, when both files are on
// the same filesystem and hard links are available, by linking the Cache file
// without copying bytes.
//
// Both constructors require the parent directory to already exist; they never
// create directories. New files are created with mode 0600. Cache and Store must
// use different paths so reclaiming the Cache cannot remove the published Store.
package fs
