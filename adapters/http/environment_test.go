package http

import (
	"bytes"
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	nethttp "net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	tiered "github.com/geektr-cloud/go-tiered-cache"
	"github.com/geektr-cloud/go-tiered-cache/adapters/digest"
	fsadapter "github.com/geektr-cloud/go-tiered-cache/adapters/fs"
	"golang.org/x/net/http2"
)

const (
	testFilesystemRootEnv = "TIERED_TEST_FS_ROOT"
	testH2CURLEnv         = "TIERED_TEST_H2C_URL"
)

// TestH2CFilesystemIntegration exercises a real external HTTP/2 cleartext
// server and filesystem. It is deliberately skipped during ordinary test runs.
func TestH2CFilesystemIntegration(t *testing.T) {
	root := os.Getenv(testFilesystemRootEnv)
	objectURL := os.Getenv(testH2CURLEnv)
	if root == "" || objectURL == "" {
		t.Skipf("set %s and %s to run the external h2c/filesystem test", testFilesystemRootEnv, testH2CURLEnv)
	}
	root, err := filepath.Abs(root)
	if err != nil {
		t.Fatal(err)
	}
	objectPath, err := environmentObjectPath(root, objectURL)
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(objectPath)
	if err != nil {
		t.Fatal(err)
	}
	if !info.Mode().IsRegular() || info.Size() <= 0 {
		t.Fatalf("test object %q is not a non-empty regular file", objectPath)
	}
	objectSize := info.Size()
	expectedHash, err := hashFile(objectPath)
	if err != nil {
		t.Fatal(err)
	}

	transport := newRecordingH2CTransport()
	t.Cleanup(transport.CloseIdleConnections)
	source, err := NewUpstreamFromURL(objectURL, WithTransport(transport))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := source.Close(); err != nil {
			t.Errorf("close source: %v", err)
		}
	})

	prefix := fmt.Sprintf(".tiered-h2c-%d", time.Now().UnixNano())
	cachePath := filepath.Join(root, prefix+".cache")
	storePath := filepath.Join(root, prefix+".store")
	cacheStorage, err := fsadapter.NewCache(cachePath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := cacheStorage.Close(); err != nil {
			t.Errorf("close cache storage: %v", err)
		}
	})
	store, err := fsadapter.NewStore(storePath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("close store: %v", err)
		}
		if err := os.Remove(storePath); err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Errorf("remove test store: %v", err)
		}
	})
	sha1Sink := digest.NewSHA1()
	sha256Sink := digest.NewSHA256()
	cache, err := tiered.New(tiered.Config{
		Source:         source,
		Cache:          cacheStorage,
		Store:          store,
		BufferSize:     256 * 1024,
		MaxDownstreams: 16,
		PrefixSinks:    []io.Writer{sha1Sink, sha256Sink},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := cache.Close(); err != nil {
			t.Errorf("close tiered cache: %v", err)
		}
	})

	const readers = 16
	type result struct {
		read int64
		hash [32]byte
		err  error
	}
	ctx := t.Context()
	start := make(chan struct{})
	results := make(chan result, readers)
	for range readers {
		go func() {
			<-start
			reader, err := cache.Read(ctx)
			if err != nil {
				results <- result{err: err}
				return
			}
			hash := sha256.New()
			read, readErr := io.Copy(hash, reader)
			closeErr := reader.Close()
			var sum [32]byte
			copy(sum[:], hash.Sum(nil))
			results <- result{read: read, hash: sum, err: errors.Join(readErr, closeErr)}
		}()
	}
	started := time.Now()
	close(start)
	for range readers {
		got := <-results
		if got.err != nil {
			t.Fatal(got.err)
		}
		if got.read != objectSize || got.hash != expectedHash {
			t.Fatalf("reader bytes/hash mismatch: read=%d want=%d hash=%x want=%x", got.read, objectSize, got.hash, expectedHash)
		}
	}
	elapsed := time.Since(started)
	totalMiB := float64(objectSize*readers) / (1 << 20)
	t.Logf("h2c shared read: %d readers, %.1f MiB in %s (%.1f MiB/s), %d origin responses", readers, totalMiB, elapsed, totalMiB/elapsed.Seconds(), transport.requests.Load())

	waitForEnvironment(t, func() bool {
		_, cacheErr := os.Stat(cachePath)
		_, storeErr := os.Stat(storePath)
		return errors.Is(cacheErr, os.ErrNotExist) && storeErr == nil
	})
	if transport.requests.Load() == 0 || !transport.sawHTTP2.Load() || transport.nonHTTP2.Load() {
		t.Fatalf("protocol verification failed: requests=%d sawHTTP2=%v nonHTTP2=%v", transport.requests.Load(), transport.sawHTTP2.Load(), transport.nonHTTP2.Load())
	}
	storeHash := sha256.New()
	storeSHA1 := sha1.New()
	if _, err := io.Copy(io.MultiWriter(storeHash, storeSHA1), io.NewSectionReader(store, 0, objectSize)); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(storeHash.Sum(nil), expectedHash[:]) {
		t.Fatal("published Store hash differs from the source object")
	}
	if !bytes.Equal(sha256Sink.Sum(nil), expectedHash[:]) || !bytes.Equal(sha1Sink.Sum(nil), storeSHA1.Sum(nil)) {
		t.Fatal("PrefixSink hashes differ from the published object")
	}

	verifyEnvironmentHardLink(t, root, prefix+".link-cache", prefix+".link-store")
}

func environmentObjectPath(root, rawURL string) (string, error) {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return "", fmt.Errorf("parse %s: %w", testH2CURLEnv, err)
	}
	if parsed.Scheme != "http" {
		return "", fmt.Errorf("%s must use plain http for h2c prior knowledge", testH2CURLEnv)
	}
	name := path.Base(parsed.Path)
	if name == "." || name == "/" || name == "" || parsed.Path != "/"+name {
		return "", fmt.Errorf("%s must identify a file directly under the filesystem root", testH2CURLEnv)
	}
	return filepath.Join(root, filepath.FromSlash(name)), nil
}

func hashFile(path string) ([32]byte, error) {
	file, err := os.Open(path)
	if err != nil {
		return [32]byte{}, err
	}
	hash := sha256.New()
	_, copyErr := io.Copy(hash, file)
	closeErr := file.Close()
	if err := errors.Join(copyErr, closeErr); err != nil {
		return [32]byte{}, err
	}
	var sum [32]byte
	copy(sum[:], hash.Sum(nil))
	return sum, nil
}

type recordingH2CTransport struct {
	transport *http2.Transport
	requests  atomic.Int64
	sawHTTP2  atomic.Bool
	nonHTTP2  atomic.Bool
}

func newRecordingH2CTransport() *recordingH2CTransport {
	dialer := &net.Dialer{}
	return &recordingH2CTransport{transport: &http2.Transport{
		AllowHTTP: true,
		DialTLSContext: func(ctx context.Context, network, address string, _ *tls.Config) (net.Conn, error) {
			return dialer.DialContext(ctx, network, address)
		},
	}}
}

func (t *recordingH2CTransport) RoundTrip(req *nethttp.Request) (*nethttp.Response, error) {
	resp, err := t.transport.RoundTrip(req)
	if resp != nil {
		t.requests.Add(1)
		if resp.ProtoMajor == 2 {
			t.sawHTTP2.Store(true)
		} else {
			t.nonHTTP2.Store(true)
		}
	}
	return resp, err
}

func (t *recordingH2CTransport) CloseIdleConnections() {
	t.transport.CloseIdleConnections()
}

func verifyEnvironmentHardLink(t *testing.T, root, cacheName, storeName string) {
	t.Helper()
	cachePath := filepath.Join(root, cacheName)
	storePath := filepath.Join(root, storeName)
	cache, err := fsadapter.NewCache(cachePath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := cache.Close(); err != nil {
			t.Errorf("close hard-link cache: %v", err)
		}
	})
	store, err := fsadapter.NewStore(storePath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("close hard-link store: %v", err)
		}
		if err := os.Remove(storePath); err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Errorf("remove hard-link store: %v", err)
		}
	})
	if !cache.HardLinkSupported() || !store.HardLinkSupported() {
		t.Fatal("the external filesystem did not pass the hard-link probe")
	}

	data := bytes.Repeat([]byte("hard-link-on-external-filesystem-"), 32*1024)
	if n, err := cache.WriteAt(data, 0); err != nil || n != len(data) {
		t.Fatalf("write hard-link cache = %d, %v", n, err)
	}
	if err := store.FinalizeFromCache(t.Context(), cache, int64(len(data))); err != nil {
		t.Fatalf("direct hard-link handoff: %v", err)
	}
	cacheInfo, err := os.Stat(cachePath)
	if err != nil {
		t.Fatal(err)
	}
	storeInfo, err := os.Stat(storePath)
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(cacheInfo, storeInfo) {
		t.Fatal("Cache and Store are not the same inode after direct handoff")
	}
	if err := cache.Reclaim(); err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(io.NewSectionReader(store, 0, int64(len(data))))
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("Store after Cache reclaim: bytes=%d err=%v", len(got), err)
	}
	t.Logf("hard-link handoff verified: %d bytes, same inode before reclaim, Store readable after reclaim", len(data))
}

func waitForEnvironment(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Minute)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatal("external Store handoff did not complete before timeout")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
