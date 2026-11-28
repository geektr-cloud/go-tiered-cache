package digest

import (
	"bytes"
	"crypto/sha1"
	"crypto/sha256"
	"hash"
	"sync/atomic"
	"testing"
)

func TestSHAConstructors(t *testing.T) {
	for _, test := range []struct {
		name      string
		newHash   func() hash.Hash
		emptySum  []byte
		size      int
		blockSize int
	}{
		{name: "sha1", newHash: NewSHA1, emptySum: sha1.New().Sum(nil), size: sha1.Size, blockSize: sha1.BlockSize},
		{name: "sha256", newHash: NewSHA256, emptySum: sha256.New().Sum(nil), size: sha256.Size, blockSize: sha256.BlockSize},
	} {
		t.Run(test.name, func(t *testing.T) {
			digest := test.newHash()
			if digest.Size() != test.size || digest.BlockSize() != test.blockSize {
				t.Fatalf("Size/BlockSize = %d/%d", digest.Size(), digest.BlockSize())
			}
			if got := digest.Sum(nil); !bytes.Equal(got, test.emptySum[:]) {
				t.Fatalf("empty Sum = %x, want %x", got, test.emptySum)
			}
			if _, err := digest.Write([]byte("prefix ")); err != nil {
				t.Fatal(err)
			}
			if _, err := digest.Write([]byte("payload")); err != nil {
				t.Fatal(err)
			}
			var expected hash.Hash
			switch test.name {
			case "sha1":
				expected = sha1.New()
			case "sha256":
				expected = sha256.New()
			}
			_, _ = expected.Write([]byte("prefix payload"))
			if got := digest.Sum([]byte("result: ")); !bytes.Equal(got, append([]byte("result: "), expected.Sum(nil)...)) {
				t.Fatalf("Sum = %x, want %x", got, expected.Sum(nil))
			}
			digest.Reset()
			if got := digest.Sum(nil); !bytes.Equal(got, test.emptySum[:]) {
				t.Fatalf("Sum after Reset = %x, want empty hash", got)
			}
		})
	}
}

func TestLazyConstruction(t *testing.T) {
	var constructions atomic.Int64
	digest := &lazyHash{
		newHash: func() hash.Hash {
			constructions.Add(1)
			return sha256.New()
		},
		size:      sha256.Size,
		blockSize: sha256.BlockSize,
	}
	if _, err := digest.Write(nil); err != nil {
		t.Fatal(err)
	}
	digest.Reset()
	if got := constructions.Load(); got != 0 {
		t.Fatalf("constructions before data = %d, want 0", got)
	}
	if _, err := digest.Write([]byte("first")); err != nil {
		t.Fatal(err)
	}
	if _, err := digest.Write([]byte(" second")); err != nil {
		t.Fatal(err)
	}
	_ = digest.Sum(nil)
	if got := constructions.Load(); got != 1 {
		t.Fatalf("constructions after data and Sum = %d, want 1", got)
	}
	digest.Reset()
	if _, err := digest.Write([]byte("new")); err != nil {
		t.Fatal(err)
	}
	if got := constructions.Load(); got != 1 {
		t.Fatalf("Reset constructed a new hash, total = %d", got)
	}
}
