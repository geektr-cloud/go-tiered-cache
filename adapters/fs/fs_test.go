package fs_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/geektr-cloud/go-tiered-cache"
	fs "github.com/geektr-cloud/go-tiered-cache/adapters/fs"
)

func TestCacheReadWriteAndClose(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cache.bin")
	cache, err := fs.NewCache(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := cache.Close(); err != nil {
			t.Errorf("close cache: %v", err)
		}
	})

	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Fatalf("cache mode = %o, want 600", got)
	}
	if cache.Path() != path {
		t.Fatalf("cache path = %q, want %q", cache.Path(), path)
	}

	if _, err := cache.ReadAt(make([]byte, 1), -1); !errors.Is(err, tiered.ErrInvalidRange) {
		t.Fatalf("negative read error = %v, want ErrInvalidRange", err)
	}
	if _, err := cache.WriteAt([]byte("x"), -1); !errors.Is(err, tiered.ErrInvalidRange) {
		t.Fatalf("negative write error = %v, want ErrInvalidRange", err)
	}

	data := []byte("cache bytes")
	if n, err := cache.WriteAt(data, 0); err != nil || n != len(data) {
		t.Fatalf("WriteAt = %d, %v", n, err)
	}
	if got := readAtFull(t, cache, len(data), 0); !bytes.Equal(got, data) {
		t.Fatalf("ReadAt = %q, want %q", got, data)
	}

	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}
	if err := cache.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("Close removed cache file: %v", err)
	}
	if _, err := cache.ReadAt(make([]byte, 1), 0); !errors.Is(err, tiered.ErrClosed) {
		t.Fatalf("read after close error = %v, want ErrClosed", err)
	}
	if _, err := cache.WriteAt([]byte("x"), 0); !errors.Is(err, tiered.ErrClosed) {
		t.Fatalf("write after close error = %v, want ErrClosed", err)
	}
}

func TestCacheReclaim(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cache.bin")
	cache, err := fs.NewCache(path)
	if err != nil {
		t.Fatal(err)
	}

	data := []byte("reclaim me")
	if _, err := cache.WriteAt(data, 0); err != nil {
		t.Fatal(err)
	}
	if err := cache.Reclaim(); err != nil {
		t.Fatal(err)
	}
	if err := cache.Reclaim(); err != nil {
		t.Fatalf("second Reclaim: %v", err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("cache path still exists or stat failed: %v", err)
	}
	if _, err := cache.ReadAt(make([]byte, 1), 0); !errors.Is(err, tiered.ErrClosed) {
		t.Fatalf("read after reclaim error = %v, want ErrClosed", err)
	}
	if _, err := cache.WriteAt([]byte("x"), 0); !errors.Is(err, tiered.ErrClosed) {
		t.Fatalf("write after reclaim error = %v, want ErrClosed", err)
	}
	if err := cache.Close(); err != nil {
		t.Fatalf("Close after Reclaim: %v", err)
	}
}

func TestCacheReclaimCanRetryRemove(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cache.bin")
	cache, err := fs.NewCache(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatal(err)
	}
	child := filepath.Join(path, "child")
	if err := os.WriteFile(child, []byte("blocks removal"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := cache.Reclaim(); err == nil {
		t.Fatal("Reclaim succeeded while the path was a non-empty directory")
	}
	if err := os.Remove(child); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := cache.Reclaim(); err != nil {
		t.Fatalf("retry Reclaim: %v", err)
	}
}

func TestStoreWriteFinalizeRead(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "store.bin")
	store, err := fs.NewStore(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("close store: %v", err)
		}
	})

	if store.Path() != path {
		t.Fatalf("store path = %q, want %q", store.Path(), path)
	}
	if _, err := store.ReadAt(make([]byte, 1), 0); err == nil {
		t.Fatal("ReadAt before Finalize succeeded")
	}

	data := []byte("sequential store bytes")
	if n, err := store.Write(data[:5]); err != nil || n != 5 {
		t.Fatalf("first Write = %d, %v", n, err)
	}
	if n, err := store.Write(data[5:]); err != nil || n != len(data)-5 {
		t.Fatalf("second Write = %d, %v", n, err)
	}
	if err := store.Finalize(); err != nil {
		t.Fatal(err)
	}
	if err := store.Finalize(); err != nil {
		t.Fatalf("second Finalize: %v", err)
	}
	if _, err := store.Write([]byte("x")); err == nil {
		t.Fatal("Write after Finalize succeeded")
	}
	if _, err := store.ReadAt(make([]byte, 1), -1); !errors.Is(err, tiered.ErrInvalidRange) {
		t.Fatalf("negative read error = %v, want ErrInvalidRange", err)
	}
	if got := readAtFull(t, store, len(data), 0); !bytes.Equal(got, data) {
		t.Fatalf("ReadAt = %q, want %q", got, data)
	}

	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Fatalf("store mode = %o, want 600", got)
	}
	assertNoTempFiles(t, dir)

	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if _, err := store.ReadAt(make([]byte, 1), 0); !errors.Is(err, tiered.ErrClosed) {
		t.Fatalf("read after close error = %v, want ErrClosed", err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("Close removed published object: %v", err)
	}
}

func TestStoreFinalizeRenameFailureCanRetry(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "store.bin")
	store, err := fs.NewStore(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("close store: %v", err)
		}
	})
	data := []byte("retry after rename failure")
	if _, err := store.Write(data); err != nil {
		t.Fatal(err)
	}

	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(path, "child"), []byte("blocks rename"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := store.Finalize(); err == nil {
		t.Fatal("Finalize renamed over a non-empty directory")
	}
	if err := os.RemoveAll(path); err != nil {
		t.Fatal(err)
	}
	if err := store.Finalize(); err != nil {
		t.Fatalf("retry Finalize: %v", err)
	}
	if got := readAtFull(t, store, len(data), 0); !bytes.Equal(got, data) {
		t.Fatalf("ReadAt = %q, want %q", got, data)
	}
	assertNoTempFiles(t, dir)
}

func TestStoreCloseCleansUnpublishedTemp(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "store.bin")
	store, err := fs.NewStore(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Write([]byte("unpublished")); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unpublished store path exists or stat failed: %v", err)
	}
	assertNoTempFiles(t, dir)
	if err := store.Finalize(); err == nil {
		t.Fatal("Finalize after Close succeeded")
	}
}

func TestFinalizeFromCacheHardLink(t *testing.T) {
	dir := t.TempDir()
	cachePath := filepath.Join(dir, "cache.bin")
	storePath := filepath.Join(dir, "store.bin")

	cache, err := fs.NewCache(cachePath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := cache.Close(); err != nil {
			t.Errorf("close cache: %v", err)
		}
	})
	store, err := fs.NewStore(storePath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("close store: %v", err)
		}
	})
	if !cache.HardLinkSupported() || !store.HardLinkSupported() {
		t.Skip("hard links unsupported in temporary directory")
	}

	data := []byte("hard-linked object bytes")
	if _, err := cache.WriteAt(data, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Write([]byte("stale temp bytes")); err != nil {
		t.Fatal(err)
	}
	if err := store.FinalizeFromCache(t.Context(), cache, int64(len(data))); err != nil {
		t.Fatal(err)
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
		t.Fatal("cache and store are not the same file after hard-link handoff")
	}
	assertNoTempFiles(t, dir)
	if got := readAtFull(t, store, len(data), 0); !bytes.Equal(got, data) {
		t.Fatalf("handoff ReadAt = %q, want %q", got, data)
	}
	if err := store.Finalize(); err != nil {
		t.Fatalf("Finalize after handoff: %v", err)
	}
	if _, err := store.Write([]byte("x")); err == nil {
		t.Fatal("Write after handoff succeeded")
	}

	if err := cache.Reclaim(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(cachePath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("cache path still exists or stat failed: %v", err)
	}
	if got := readAtFull(t, store, len(data), 0); !bytes.Equal(got, data) {
		t.Fatalf("ReadAt after cache reclaim = %q, want %q", got, data)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(storePath); err != nil {
		t.Fatalf("Close removed published object: %v", err)
	}
}

func TestFinalizeFromCacheLinkFailureFallsBack(t *testing.T) {
	dir := t.TempDir()
	cachePath := filepath.Join(dir, "cache.bin")
	storePath := filepath.Join(dir, "store.bin")
	cache, err := fs.NewCache(cachePath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := cache.Close(); err != nil {
			t.Errorf("close cache: %v", err)
		}
	})
	store, err := fs.NewStore(storePath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("close store: %v", err)
		}
	})
	if !cache.HardLinkSupported() || !store.HardLinkSupported() {
		t.Skip("hard links unsupported in temporary directory")
	}

	data := []byte("copy after link failure")
	if _, err := cache.WriteAt(data, 0); err != nil {
		t.Fatal(err)
	}
	// An existing destination makes os.Link fail. The Store must recreate its
	// temporary write side so the core can still use the standard copy path.
	if err := os.WriteFile(storePath, []byte("old object"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := store.FinalizeFromCache(t.Context(), cache, int64(len(data))); !errors.Is(err, tiered.ErrHandoffUnsupported) {
		t.Fatalf("link error = %v, want ErrHandoffUnsupported", err)
	}
	if _, err := io.Copy(store, io.NewSectionReader(cache, 0, int64(len(data)))); err != nil {
		t.Fatal(err)
	}
	if err := store.Finalize(); err != nil {
		t.Fatal(err)
	}
	if got := readAtFull(t, store, len(data), 0); !bytes.Equal(got, data) {
		t.Fatalf("fallback ReadAt = %q, want %q", got, data)
	}
}

func TestFinalizeFromCacheMissingPathFallsBack(t *testing.T) {
	dir := t.TempDir()
	cachePath := filepath.Join(dir, "cache.bin")
	cache, err := fs.NewCache(cachePath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := cache.Close(); err != nil {
			t.Errorf("close cache: %v", err)
		}
	})
	store, err := fs.NewStore(filepath.Join(dir, "store.bin"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("close store: %v", err)
		}
	})
	if !cache.HardLinkSupported() || !store.HardLinkSupported() {
		t.Skip("hard links unsupported in temporary directory")
	}

	data := []byte("the open cache descriptor remains readable")
	if _, err := cache.WriteAt(data, 0); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(cachePath); err != nil {
		t.Fatal(err)
	}
	if err := store.FinalizeFromCache(t.Context(), cache, int64(len(data))); !errors.Is(err, tiered.ErrHandoffUnsupported) {
		t.Fatalf("missing path error = %v, want ErrHandoffUnsupported", err)
	}
	if _, err := io.Copy(store, io.NewSectionReader(cache, 0, int64(len(data)))); err != nil {
		t.Fatal(err)
	}
	if err := store.Finalize(); err != nil {
		t.Fatal(err)
	}
	if got := readAtFull(t, store, len(data), 0); !bytes.Equal(got, data) {
		t.Fatalf("fallback ReadAt = %q, want %q", got, data)
	}
}

func TestFinalizeFromCacheRejectsSamePath(t *testing.T) {
	path := filepath.Join(t.TempDir(), "object.bin")
	cache, err := fs.NewCache(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := cache.Close(); err != nil {
			t.Errorf("close cache: %v", err)
		}
	})
	store, err := fs.NewStore(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("close store: %v", err)
		}
	})
	data := []byte("must remain in cache")
	if _, err := cache.WriteAt(data, 0); err != nil {
		t.Fatal(err)
	}
	if err := store.FinalizeFromCache(t.Context(), cache, int64(len(data))); err == nil || errors.Is(err, tiered.ErrHandoffUnsupported) {
		t.Fatalf("same-path error = %v, want real configuration error", err)
	}
	if got := readAtFull(t, cache, len(data), 0); !bytes.Equal(got, data) {
		t.Fatalf("cache after rejected handoff = %q, want %q", got, data)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("cache path removed after rejected handoff: %v", err)
	}
}

func TestFinalizeFromCacheRejectsBadInput(t *testing.T) {
	dir := t.TempDir()
	cache, err := fs.NewCache(filepath.Join(dir, "cache.bin"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := cache.Close(); err != nil {
			t.Errorf("close cache: %v", err)
		}
	})
	store, err := fs.NewStore(filepath.Join(dir, "store.bin"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("close store: %v", err)
		}
	})

	if _, err := cache.WriteAt([]byte("abc"), 0); err != nil {
		t.Fatal(err)
	}
	if err := store.FinalizeFromCache(t.Context(), cache, 4); err == nil || errors.Is(err, tiered.ErrHandoffUnsupported) {
		t.Fatalf("size mismatch error = %v, want real error", err)
	}
	if err := store.FinalizeFromCache(t.Context(), cache, -1); err == nil || errors.Is(err, tiered.ErrHandoffUnsupported) {
		t.Fatalf("negative end error = %v, want real error", err)
	}
	if err := store.FinalizeFromCache(t.Context(), &genericCache{}, 0); !errors.Is(err, tiered.ErrHandoffUnsupported) {
		t.Fatalf("generic cache error = %v, want ErrHandoffUnsupported", err)
	}
}

func TestFinalizeFromCacheSync(t *testing.T) {
	dir := t.TempDir()
	cache, err := fs.NewCache(filepath.Join(dir, "cache.bin"), fs.WithSync(true))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := cache.Close(); err != nil {
			t.Errorf("close cache: %v", err)
		}
	})
	store, err := fs.NewStore(filepath.Join(dir, "store.bin"), fs.WithSync(true))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("close store: %v", err)
		}
	})
	if !cache.HardLinkSupported() || !store.HardLinkSupported() {
		t.Skip("hard links unsupported in temporary directory")
	}

	data := []byte("synchronized handoff")
	if _, err := cache.WriteAt(data, 0); err != nil {
		t.Fatal(err)
	}
	if err := store.FinalizeFromCache(t.Context(), cache, int64(len(data))); err != nil {
		t.Fatal(err)
	}
	if got := readAtFull(t, store, len(data), 0); !bytes.Equal(got, data) {
		t.Fatalf("ReadAt = %q, want %q", got, data)
	}
}

func TestStoreFinalizeWithSync(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "store.bin")
	store, err := fs.NewStore(path, fs.WithSync(true))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("close store: %v", err)
		}
	})

	data := []byte("synced store")
	if _, err := store.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := store.Finalize(); err != nil {
		t.Fatal(err)
	}
	if got := readAtFull(t, store, len(data), 0); !bytes.Equal(got, data) {
		t.Fatalf("ReadAt = %q, want %q", got, data)
	}
}

func TestFinalizeFromCacheRejectsSymlinkDirectoryAlias(t *testing.T) {
	root := t.TempDir()
	realDir := filepath.Join(root, "real")
	if err := os.Mkdir(realDir, 0o700); err != nil {
		t.Fatal(err)
	}
	aliasDir := filepath.Join(root, "alias")
	if err := os.Symlink(realDir, aliasDir); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	cache, err := fs.NewCache(filepath.Join(realDir, "object.bin"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := cache.Close(); err != nil {
			t.Errorf("close cache: %v", err)
		}
	})
	store, err := fs.NewStore(filepath.Join(aliasDir, "object.bin"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("close store: %v", err)
		}
	})
	if _, err := cache.WriteAt([]byte("data"), 0); err != nil {
		t.Fatal(err)
	}
	if err := store.FinalizeFromCache(t.Context(), cache, 4); err == nil || errors.Is(err, tiered.ErrHandoffUnsupported) {
		t.Fatalf("alias error = %v, want real configuration error", err)
	}
	if _, err := os.Stat(filepath.Join(realDir, "object.bin")); err != nil {
		t.Fatalf("cache path removed after rejected alias handoff: %v", err)
	}
}

func TestNewCacheRejectsSymlink(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "target.bin")
	if err := os.WriteFile(target, []byte("unchanged"), 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "cache.link")
	if err := os.Symlink(target, link); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if _, err := fs.NewCache(link); err == nil {
		t.Fatal("NewCache accepted a symbolic link")
	}
	data, err := os.ReadFile(target)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "unchanged" {
		t.Fatalf("symlink target was modified: %q", data)
	}
}

func TestConstructorsRequireExistingParent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing", "object")
	if _, err := fs.NewCache(path); err == nil {
		t.Fatal("NewCache created a missing parent directory")
	}
	if _, err := fs.NewStore(path); err == nil {
		t.Fatal("NewStore created a missing parent directory")
	}
}

func TestPassiveCacheHardLinkIntegration(t *testing.T) {
	dir := t.TempDir()
	data := bytes.Repeat([]byte("tiered-hard-link-"), 64)
	cachePath := filepath.Join(dir, "cache.bin")
	storePath := filepath.Join(dir, "store.bin")

	cache, err := fs.NewCache(cachePath)
	if err != nil {
		t.Fatal(err)
	}
	store, err := fs.NewStore(storePath)
	if err != nil {
		t.Fatal(err)
	}
	if !cache.HardLinkSupported() || !store.HardLinkSupported() {
		t.Skip("hard links unsupported in temporary directory")
	}

	passive, err := tiered.New(tiered.Config{
		Source: &staticRangeSource{data: data},
		Cache:  cache,
		Store:  store,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := passive.Close(); err != nil {
			t.Errorf("close passive cache: %v", err)
		}
		if err := store.Close(); err != nil {
			t.Errorf("close store: %v", err)
		}
		if err := cache.Close(); err != nil {
			t.Errorf("close cache: %v", err)
		}
	})

	if got := readWhole(t, passive); !bytes.Equal(got, data) {
		t.Fatalf("passive read = %d bytes, want %d", len(got), len(data))
	}
	waitFor(t, func() bool {
		_, err := os.Stat(storePath)
		return err == nil
	})
	waitFor(t, func() bool {
		_, err := os.Stat(cachePath)
		return errors.Is(err, os.ErrNotExist)
	})
	if got := readAtFull(t, store, len(data), 0); !bytes.Equal(got, data) {
		t.Fatalf("store after handoff = %d bytes, want %d", len(got), len(data))
	}
	assertNoTempFiles(t, dir)
}

func TestSequentialCacheHardLinkIntegration(t *testing.T) {
	dir := t.TempDir()
	data := bytes.Repeat([]byte("sequential-hard-link-"), 64)
	cachePath := filepath.Join(dir, "cache.bin")
	storePath := filepath.Join(dir, "store.bin")
	cache, err := fs.NewCache(cachePath)
	if err != nil {
		t.Fatal(err)
	}
	store, err := fs.NewStore(storePath)
	if err != nil {
		t.Fatal(err)
	}
	if !cache.HardLinkSupported() || !store.HardLinkSupported() {
		t.Skip("hard links unsupported in temporary directory")
	}

	sequential, err := tiered.NewSequential(tiered.SequentialConfig{
		Source: &staticSequentialSource{data: data},
		Cache:  cache,
		Store:  store,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := sequential.Close(); err != nil {
			t.Errorf("close sequential cache: %v", err)
		}
		if err := store.Close(); err != nil {
			t.Errorf("close store: %v", err)
		}
		if err := cache.Close(); err != nil {
			t.Errorf("close cache: %v", err)
		}
	})

	reader, err := sequential.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("sequential read = %d bytes, want %d", len(got), len(data))
	}
	waitFor(t, func() bool {
		_, err := os.Stat(cachePath)
		return errors.Is(err, os.ErrNotExist)
	})
	if got := readAtFull(t, store, len(data), 0); !bytes.Equal(got, data) {
		t.Fatalf("store after sequential handoff = %d bytes, want %d", len(got), len(data))
	}
	assertNoTempFiles(t, dir)
}

func TestPassiveCacheCopyFallbackIntegration(t *testing.T) {
	dir := t.TempDir()
	data := bytes.Repeat([]byte("tiered-copy-fallback-"), 48)
	cachePath := filepath.Join(dir, "cache.bin")
	storePath := filepath.Join(dir, "store.bin")

	cache, err := fs.NewCache(cachePath)
	if err != nil {
		t.Fatal(err)
	}
	store, err := fs.NewStore(storePath)
	if err != nil {
		t.Fatal(err)
	}

	// The opaque wrapper hides the concrete *fs.Cache type, forcing the core to
	// use its standard copy path instead of the direct handoff.
	opaque := &opaqueCache{Cache: cache}
	passive, err := tiered.New(tiered.Config{
		Source: &staticRangeSource{data: data},
		Cache:  opaque,
		Store:  store,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := passive.Close(); err != nil {
			t.Errorf("close passive cache: %v", err)
		}
		if err := store.Close(); err != nil {
			t.Errorf("close store: %v", err)
		}
		if err := cache.Close(); err != nil {
			t.Errorf("close cache: %v", err)
		}
	})

	if got := readWhole(t, passive); !bytes.Equal(got, data) {
		t.Fatalf("passive read = %d bytes, want %d", len(got), len(data))
	}
	waitFor(t, func() bool {
		_, err := os.Stat(storePath)
		return err == nil
	})
	waitFor(t, func() bool {
		_, err := os.Stat(cachePath)
		return errors.Is(err, os.ErrNotExist)
	})
	if got := readAtFull(t, store, len(data), 0); !bytes.Equal(got, data) {
		t.Fatalf("copied store = %d bytes, want %d", len(got), len(data))
	}
	assertNoTempFiles(t, dir)
}

type opaqueCache struct {
	*fs.Cache
}

type genericCache struct{}

func (genericCache) ReadAt([]byte, int64) (int, error) { return 0, io.EOF }
func (genericCache) WriteAt([]byte, int64) (int, error) {
	return 0, errors.New("generic cache write")
}
func (genericCache) Reclaim() error { return nil }

type staticSequentialSource struct {
	data []byte
}

func (s *staticSequentialSource) Open(ctx context.Context, extents chan<- tiered.Extent) (io.ReadCloser, error) {
	select {
	case extents <- tiered.Extent{End: int64(len(s.data))}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return io.NopCloser(bytes.NewReader(s.data)), nil
}

type staticRangeSource struct {
	data []byte
}

func (s *staticRangeSource) ReadSection(ctx context.Context, offset, size int64, extents chan<- tiered.Extent) (io.ReadCloser, error) {
	select {
	case extents <- tiered.Extent{End: int64(len(s.data))}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if offset >= int64(len(s.data)) {
		return io.NopCloser(bytes.NewReader(nil)), nil
	}
	end := min(offset+size, int64(len(s.data)))
	return io.NopCloser(bytes.NewReader(s.data[offset:end])), nil
}

func readWhole(t *testing.T, cache *tiered.PassiveCache) []byte {
	t.Helper()
	reader, err := cache.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := reader.Close(); err != nil {
			t.Errorf("close reader: %v", err)
		}
	}()
	data, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func readAtFull(t *testing.T, reader io.ReaderAt, size int, offset int64) []byte {
	t.Helper()
	buf := make([]byte, size)
	n, err := reader.ReadAt(buf, offset)
	if err != nil && !errors.Is(err, io.EOF) {
		t.Fatalf("ReadAt(%d): %v", offset, err)
	}
	if n != size {
		t.Fatalf("ReadAt(%d) = %d bytes, want %d", offset, n, size)
	}
	return buf
}

func assertNoTempFiles(t *testing.T, dir string) {
	t.Helper()
	matches, err := filepath.Glob(filepath.Join(dir, ".store-*.tmp"))
	if err != nil {
		t.Fatal(err)
	}
	if len(matches) != 0 {
		t.Fatalf("temporary store files remain: %v", matches)
	}
	matches, err = filepath.Glob(filepath.Join(dir, ".hardlink-probe-*"))
	if err != nil {
		t.Fatal(err)
	}
	if len(matches) != 0 {
		t.Fatalf("hard-link probe files remain: %v", matches)
	}
}

func waitFor(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatal("condition was not satisfied before timeout")
		}
		time.Sleep(time.Millisecond)
	}
}
