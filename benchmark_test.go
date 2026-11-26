package tiered

import (
	"bytes"
	"context"
	"io"
	"testing"
)

func BenchmarkPassiveCacheCachedRead(b *testing.B) {
	data := bytes.Repeat([]byte("benchmark-data-"), 64*1024)
	source := &staticSource{data: data}
	cache := newAferoCache(b)
	c, err := New(Config{Source: source, Cache: cache, BufferSize: 64 * 1024})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if err := c.Close(); err != nil {
			b.Errorf("close cache: %v", err)
		}
	})

	warmup, err := c.ReadSection(context.Background(), 0, int64(len(data)))
	if err != nil {
		b.Fatal(err)
	}
	if _, err := io.Copy(io.Discard, warmup); err != nil {
		b.Fatal(err)
	}
	if err := warmup.Close(); err != nil {
		b.Fatal(err)
	}

	buf := make([]byte, 64*1024)
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	for b.Loop() {
		reader, err := c.ReadSection(context.Background(), 0, int64(len(data)))
		if err != nil {
			b.Fatal(err)
		}
		for {
			_, err := reader.Read(buf)
			if err == io.EOF {
				break
			}
			if err != nil {
				b.Fatal(err)
			}
		}
		if err := reader.Close(); err != nil {
			b.Fatal(err)
		}
	}
}
