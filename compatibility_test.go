package tiered

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
)

type wholeObjectCache interface {
	Read(context.Context) (io.ReadCloser, error)
}

var (
	_ wholeObjectCache   = (*PassiveCache)(nil)
	_ wholeObjectCache   = (*SequentialCache)(nil)
	_ SequentialProvider = sequentialRangeProvider{}
)

func TestSequentialFromRanges(t *testing.T) {
	if SequentialFromRanges(nil) != nil {
		t.Fatal("nil range provider adapted to non-nil sequential provider")
	}

	data := bytes.Repeat([]byte("range-to-sequential-"), 100)
	for _, reportExtent := range []bool{false, true} {
		t.Run(fmt.Sprintf("extent metadata=%v", reportExtent), func(t *testing.T) {
			source := &staticSource{data: data, reportExtent: reportExtent}
			c, _ := newSequentialTestCache(t, SequentialConfig{
				Source:     SequentialFromRanges(source),
				BufferSize: 37,
			})

			for range 2 {
				reader, err := c.Read(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				got, err := readAll(t, reader)
				if err != nil || !bytes.Equal(got, data) {
					t.Fatalf("read: err=%v bytes=%d", err, len(got))
				}
			}
			if source.callCount() != 1 {
				t.Fatalf("source calls = %d, want 1", source.callCount())
			}
			source.mu.Lock()
			call := source.calls[0]
			source.mu.Unlock()
			if call.start != 0 || call.end != maxSequentialReadSize {
				t.Fatalf("adapted range = [%d,%d), want [0,%d)", call.start, call.end, maxSequentialReadSize)
			}
		})
	}
}

func TestSequentialFromRangesForwardsOpenError(t *testing.T) {
	openErr := errors.New("range open failed")
	source := sourceFunc(func(context.Context, int64, int64, chan<- Extent) (io.ReadCloser, error) {
		return nil, openErr
	})
	c, _ := newSequentialTestCache(t, SequentialConfig{Source: SequentialFromRanges(source)})
	reader, err := c.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readAll(t, reader); !errors.Is(err, openErr) {
		t.Fatalf("read error = %v, want %v", err, openErr)
	}
}

func TestPassiveCacheRead(t *testing.T) {
	for _, test := range []struct {
		name         string
		data         []byte
		reportExtent bool
	}{
		{name: "extent from EOF", data: bytes.Repeat([]byte("passive-sequential-"), 100)},
		{name: "extent metadata", data: []byte("reported extent"), reportExtent: true},
		{name: "empty object"},
	} {
		t.Run(test.name, func(t *testing.T) {
			source := &staticSource{data: test.data, reportExtent: test.reportExtent}
			c, _ := newTestCache(t, Config{Source: source, BufferSize: 29})

			// The first call discovers an initially unknown extent. The second
			// exercises the known-extent path, including the empty object.
			for range 2 {
				reader, err := c.Read(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				got, err := readAll(t, reader)
				if err != nil || !bytes.Equal(got, test.data) {
					t.Fatalf("read = %q, %v; want %q", got, err, test.data)
				}
			}
			if source.callCount() != 1 {
				t.Fatalf("source calls = %d, want 1", source.callCount())
			}
		})
	}
}

func TestPassiveCacheReadReturnsTerminalOutOfRange(t *testing.T) {
	cache := &terminalOutOfRangeCache{aferoCache: newAferoCache(t)}
	c, err := New(Config{Source: &staticSource{data: []byte("data")}, Cache: cache})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := c.Close(); !errors.Is(err, ErrOutOfRange) {
			t.Errorf("close error = %v, want ErrOutOfRange", err)
		}
	})

	reader, err := c.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readAll(t, reader); !errors.Is(err, ErrOutOfRange) {
		t.Fatalf("first read error = %v, want terminal ErrOutOfRange", err)
	}
	if _, err := c.Read(t.Context()); !errors.Is(err, ErrOutOfRange) {
		t.Fatalf("second read error = %v, want terminal ErrOutOfRange", err)
	}
}

type terminalOutOfRangeCache struct {
	*aferoCache
}

func (c *terminalOutOfRangeCache) WriteAt([]byte, int64) (int, error) {
	return 0, fmt.Errorf("terminal cache failure: %w", ErrOutOfRange)
}

func TestPassiveCacheReadSharesUpstream(t *testing.T) {
	data := bytes.Repeat([]byte("shared-passive-read-"), 100)
	source := newGatedSource(data)
	c, _ := newTestCache(t, Config{Source: source, BufferSize: 64})

	const readers = 8
	var wg sync.WaitGroup
	errCh := make(chan error, readers)
	for range readers {
		reader, err := c.Read(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			got, err := readAll(t, reader)
			if err == nil && !bytes.Equal(got, data) {
				err = fmt.Errorf("read %d bytes, want %d", len(got), len(data))
			}
			errCh <- err
		}()
	}
	close(source.gate)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatal(err)
		}
	}
	if source.callCount() != 1 {
		t.Fatalf("source calls = %d, want 1", source.callCount())
	}
}

func TestCompatibleSequentialReaderOnlyConvertsExtentEOF(t *testing.T) {
	wrapped := fmt.Errorf("storage failed: %w", io.ErrUnexpectedEOF)
	for _, test := range []struct {
		name string
		err  error
		want error
	}{
		{name: "extent EOF", err: io.ErrUnexpectedEOF, want: io.EOF},
		{name: "wrapped storage EOF", err: wrapped, want: wrapped},
		{name: "other error", err: io.ErrNoProgress, want: io.ErrNoProgress},
	} {
		t.Run(test.name, func(t *testing.T) {
			reader := &compatibleSequentialReader{ReadCloser: io.NopCloser(errorReader{err: test.err})}
			_, err := reader.Read(make([]byte, 1))
			if !errors.Is(err, test.want) {
				t.Fatalf("read error = %v, want %v", err, test.want)
			}
			if err == io.EOF && test.want != io.EOF {
				t.Fatal("non-extent error converted to EOF")
			}
			if test.want == wrapped && err != wrapped {
				t.Fatalf("wrapped error identity lost: %v", err)
			}
		})
	}
}
