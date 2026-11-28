package digest

import (
	"crypto/sha1"
	"crypto/sha256"
	"hash"
	"sync"
)

// NewSHA1 returns a lazy SHA-1 hash. SHA-1 is provided for compatibility
// checksums and must not be used for collision-resistant security decisions.
func NewSHA1() hash.Hash {
	return &lazyHash{newHash: sha1.New, size: sha1.Size, blockSize: sha1.BlockSize}
}

// NewSHA256 returns a lazy SHA-256 hash.
func NewSHA256() hash.Hash {
	return &lazyHash{newHash: sha256.New, size: sha256.Size, blockSize: sha256.BlockSize}
}

// lazyHash defers construction until the first non-empty Write or Sum. Its
// mutex also makes result inspection safe when a cache is finishing concurrently.
type lazyHash struct {
	newHash   func() hash.Hash
	size      int
	blockSize int

	mu   sync.Mutex
	hash hash.Hash
}

func (h *lazyHash) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.hashLocked().Write(p)
}

func (h *lazyHash) Sum(b []byte) []byte {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.hashLocked().Sum(b)
}

func (h *lazyHash) Reset() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.hash != nil {
		h.hash.Reset()
	}
}

func (h *lazyHash) Size() int { return h.size }

func (h *lazyHash) BlockSize() int { return h.blockSize }

func (h *lazyHash) hashLocked() hash.Hash {
	if h.hash == nil {
		h.hash = h.newHash()
	}
	return h.hash
}

var _ hash.Hash = (*lazyHash)(nil)
