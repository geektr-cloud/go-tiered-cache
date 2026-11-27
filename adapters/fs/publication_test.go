package fs

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/geektr-cloud/go-tiered-cache"
)

func TestStorePublicationLifecycle(t *testing.T) {
	path := filepath.Join(t.TempDir(), "object.bin")
	var publication storePublication
	t.Cleanup(func() {
		if err := publication.close(path); err != nil {
			t.Errorf("close publication: %v", err)
		}
	})
	if err := publication.createTemp(path); err != nil {
		t.Fatal(err)
	}
	if publication.state != publicationWriting || publication.writeFile == nil || publication.tempPath == "" {
		t.Fatalf("initial publication = %+v", publication)
	}
	if _, err := publication.writeFile.Write([]byte("object")); err != nil {
		t.Fatal(err)
	}
	if err := publication.finalize(path, false); err != nil {
		t.Fatal(err)
	}
	if publication.state != publicationFinalized || publication.readFile == nil || publication.writeFile != nil || publication.tempPath != "" {
		t.Fatalf("finalized publication = %+v", publication)
	}
	data, err := io.ReadAll(io.NewSectionReader(publication.readFile, 0, 6))
	if err != nil || !bytes.Equal(data, []byte("object")) {
		t.Fatalf("published data = %q, %v", data, err)
	}
	if err := publication.finalize(path, false); err != nil {
		t.Fatalf("idempotent finalize: %v", err)
	}
	if err := publication.close(path); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("close removed published path: %v", err)
	}
}

func TestStorePublicationRetryableWriter(t *testing.T) {
	t.Run("recreate after create failure", func(t *testing.T) {
		root := t.TempDir()
		path := filepath.Join(root, "missing", "object.bin")
		publication := storePublication{state: publicationRetryable}
		if err := publication.ensureWritable(path); err == nil {
			t.Fatal("create in missing parent succeeded")
		}
		if publication.state != publicationRetryable {
			t.Fatalf("state = %v, want retryable", publication.state)
		}
		if err := publication.finalize(path, false); !errors.Is(err, tiered.ErrClosed) {
			t.Fatalf("Finalize after reset failure = %v, want ErrClosed", err)
		}
		if err := os.Mkdir(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := publication.ensureWritable(path); err != nil {
			t.Fatalf("retry create: %v", err)
		}
		if publication.state != publicationWriting || publication.writeFile == nil {
			t.Fatalf("restored publication = %+v", publication)
		}
		if err := publication.close(path); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("reopen existing temp", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "object.bin")
		var publication storePublication
		if err := publication.createTemp(path); err != nil {
			t.Fatal(err)
		}
		if _, err := publication.writeFile.Write([]byte("object")); err != nil {
			t.Fatal(err)
		}
		if err := publication.writeFile.Close(); err != nil {
			t.Fatal(err)
		}
		publication.writeFile = nil
		publication.state = publicationRetryable
		if err := publication.ensureWritable(path); err != nil {
			t.Fatal(err)
		}
		if publication.state != publicationWriting || publication.writeFile == nil {
			t.Fatalf("reopened publication = %+v", publication)
		}
		if err := publication.finalize(path, false); err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(path)
		if err != nil || string(data) != "object" {
			t.Fatalf("published data = %q, %v", data, err)
		}
		if err := publication.close(path); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("recreate externally removed temp for full copy", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "object.bin")
		var publication storePublication
		if err := publication.createTemp(path); err != nil {
			t.Fatal(err)
		}
		if err := publication.writeFile.Close(); err != nil {
			t.Fatal(err)
		}
		publication.writeFile = nil
		if err := os.Remove(publication.tempPath); err != nil {
			t.Fatal(err)
		}
		publication.state = publicationRetryable
		if err := publication.ensureWritable(path); err != nil {
			t.Fatalf("recreate missing temp: %v", err)
		}
		if _, err := publication.writeFile.Write([]byte("complete copy")); err != nil {
			t.Fatal(err)
		}
		if err := publication.finalize(path, false); err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(path)
		if err != nil || string(data) != "complete copy" {
			t.Fatalf("published data = %q, %v", data, err)
		}
		if err := publication.close(path); err != nil {
			t.Fatal(err)
		}
	})
}

func TestStorePublicationDoesNotRecreatePartialTemp(t *testing.T) {
	path := filepath.Join(t.TempDir(), "object.bin")
	var publication storePublication
	if err := publication.createTemp(path); err != nil {
		t.Fatal(err)
	}
	if _, err := publication.writeFile.Write([]byte("partial")); err != nil {
		t.Fatal(err)
	}
	publication.written = int64(len("partial"))
	if err := publication.writeFile.Close(); err != nil {
		t.Fatal(err)
	}
	publication.writeFile = nil
	if err := os.Remove(publication.tempPath); err != nil {
		t.Fatal(err)
	}
	publication.state = publicationRetryable

	if err := publication.ensureWritable(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("recreate partial temp = %v, want not-exist error", err)
	}
	if publication.state != publicationRetryable || publication.writeFile != nil {
		t.Fatalf("partial publication changed after failed reopen = %+v", publication)
	}
	if err := publication.close(path); err != nil {
		t.Fatal(err)
	}
}

func TestStorePublicationDiscardedTempStaysClosed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "object.bin")
	var publication storePublication
	if err := publication.createTemp(path); err != nil {
		t.Fatal(err)
	}
	if _, err := publication.writeFile.Write([]byte("stale partial data")); err != nil {
		t.Fatal(err)
	}
	if err := publication.writeFile.Close(); err != nil {
		t.Fatal(err)
	}
	publication.writeFile = nil
	if err := os.Remove(publication.tempPath); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(publication.tempPath, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(publication.tempPath, "child"), []byte("blocks remove"), 0o600); err != nil {
		t.Fatal(err)
	}

	if err := publication.discardTemp(path); err == nil {
		t.Fatal("discarding a non-empty directory succeeded")
	}
	if publication.state != publicationDiscarded {
		t.Fatalf("state = %v, want discarded", publication.state)
	}
	if err := publication.ensureWritable(path); !errors.Is(err, tiered.ErrClosed) {
		t.Fatalf("Write recovery = %v, want ErrClosed", err)
	}
	if err := publication.finalize(path, false); !errors.Is(err, tiered.ErrClosed) {
		t.Fatalf("Finalize after discarded handoff = %v, want ErrClosed", err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("discarded data was published or stat failed: %v", err)
	}
	if err := os.RemoveAll(publication.tempPath); err != nil {
		t.Fatal(err)
	}
	if err := publication.close(path); err != nil {
		t.Fatal(err)
	}
}

func TestStorePublicationDiscardedHandoffCanRetryDirectly(t *testing.T) {
	dir := t.TempDir()
	cache, err := NewCache(filepath.Join(dir, "cache.bin"))
	if err != nil {
		t.Fatal(err)
	}
	store, err := NewStore(filepath.Join(dir, "store.bin"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("close store: %v", err)
		}
		if err := cache.Close(); err != nil {
			t.Errorf("close cache: %v", err)
		}
	})
	if !cache.HardLinkSupported() || !store.HardLinkSupported() {
		t.Skip("hard links unsupported in temporary directory")
	}
	data := []byte("complete cache object")
	if _, err := cache.WriteAt(data, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Write([]byte("stale partial")); err != nil {
		t.Fatal(err)
	}
	if err := store.publication.writeFile.Close(); err != nil {
		t.Fatal(err)
	}
	store.publication.writeFile = nil
	if err := os.Remove(store.publication.tempPath); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(store.publication.tempPath, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(store.publication.tempPath, "child"), []byte("blocks remove"), 0o600); err != nil {
		t.Fatal(err)
	}

	err = store.FinalizeFromCache(t.Context(), cache, int64(len(data)))
	if err == nil || errors.Is(err, tiered.ErrHandoffUnsupported) {
		t.Fatalf("discard failure = %v, want non-unsupported error", err)
	}
	if store.publication.state != publicationDiscarded {
		t.Fatalf("state = %v, want discarded", store.publication.state)
	}
	if err := os.RemoveAll(store.publication.tempPath); err != nil {
		t.Fatal(err)
	}
	if err := store.FinalizeFromCache(t.Context(), cache, int64(len(data))); err != nil {
		t.Fatalf("retry direct handoff: %v", err)
	}
	got, err := io.ReadAll(io.NewSectionReader(store, 0, int64(len(data))))
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("Store data = %q, %v; want %q", got, err, data)
	}
}

func TestStorePublicationOpenRetry(t *testing.T) {
	path := filepath.Join(t.TempDir(), "object.bin")
	publication := storePublication{state: publicationPublished}
	if err := publication.finalize(path, false); err == nil {
		t.Fatal("opening a missing published object succeeded")
	}
	if publication.state != publicationPublished || publication.readFile != nil {
		t.Fatalf("failed open changed publication = %+v", publication)
	}
	if err := os.WriteFile(path, []byte("object"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := publication.finalize(path, false); err != nil {
		t.Fatalf("retry open: %v", err)
	}
	if publication.state != publicationFinalized || publication.readFile == nil {
		t.Fatalf("opened publication = %+v", publication)
	}
	if err := publication.close(path); err != nil {
		t.Fatal(err)
	}
}
