# Minimal Debian CD web cache

This command proxies versioned static objects from `https://cdimage.debian.org`. It uses the HTTP sequential provider, a filesystem Cache, and a filesystem Store. Readers of the same object share one origin stream; after the object is complete, the Store takes over through a hard link when the filesystem supports it.

Run:

```sh
go run ./example/webcache -listen :8080 -root /tmp/webcache-data
```

Then request an immutable, versioned image path, for example:

```sh
curl -o debian.iso http://localhost:8080/debian-cd/current/amd64/iso-cd/debian-13.2.0-amd64-netinst.iso
```

The example accepts GET requests only. It intentionally omits eviction, restart recovery, cache validation, and multi-node coordination. Do not use it for mutable URLs without adding those policies. Published object names are SHA-256 hashes of their origin URLs.
