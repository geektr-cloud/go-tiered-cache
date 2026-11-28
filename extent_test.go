package tiered

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

func TestReadSectionUnknownExtentConcurrentEOF(t *testing.T) {
	const gapStart = 512
	const laterStart = 1024
	data := make([]byte, 4096)
	for i := range data {
		data[i] = byte(i*5 + 1)
	}
	source := newPermitSource(data)
	c, _ := newTestCache(t, Config{Source: source, BufferSize: 64})

	section, err := c.ReadSection(t.Context(), 0, int64(len(data))+1024)
	if err != nil {
		t.Fatal(err)
	}
	if offset := source.waitOpen(t); offset != 0 {
		t.Fatalf("first upstream offset = %d, want 0", offset)
	}
	source.permit(t, 0, gapStart/64)
	got := make([]byte, gapStart)
	if _, err := io.ReadFull(section, got); err != nil {
		t.Fatal(err)
	}

	slow, err := c.ReadSection(t.Context(), gapStart, int64(len(data)-gapStart))
	if err != nil {
		t.Fatal(err)
	}
	defer slow.Close()
	later, err := c.ReadSection(t.Context(), laterStart, int64(len(data)-laterStart))
	if err != nil {
		t.Fatal(err)
	}
	for seenLater := false; !seenLater; {
		seenLater = source.waitOpen(t) == laterStart
	}
	source.permit(t, laterStart, 1+(len(data)-laterStart)/64)
	if _, err := io.Copy(io.Discard, later); err != nil {
		t.Fatal(err)
	}
	if err := later.Close(); err != nil {
		t.Fatal(err)
	}

	source.permit(t, 0, (laterStart-gapStart)/64)
	rest, err := io.ReadAll(section)
	got = append(got, rest...)
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("overlong section error = %v, want UnexpectedEOF", err)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("overlong section returned %d bytes before error, want %d", len(got), len(data))
	}
	if err := section.Close(); err != nil {
		t.Fatal(err)
	}
}
