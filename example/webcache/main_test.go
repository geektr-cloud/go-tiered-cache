package main

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/geektr-cloud/go-tiered-cache"
	fsadapter "github.com/geektr-cloud/go-tiered-cache/adapters/fs"
	httpadapter "github.com/geektr-cloud/go-tiered-cache/adapters/http"
)

func TestServerObjectLifecycle(t *testing.T) {
	server, err := newServer(t.TempDir(), "https://example.test/base")
	if err != nil {
		t.Fatal(err)
	}
	object, err := server.object("/images/test.iso")
	if err != nil {
		t.Fatal(err)
	}
	again, err := server.object("/images/test.iso")
	if err != nil {
		t.Fatal(err)
	}
	if again != object {
		t.Fatal("server constructed the same request path twice")
	}

	if err := server.Close(); err != nil {
		t.Fatalf("Server Close: %v", err)
	}
	if _, err := object.cache.Read(t.Context()); !errors.Is(err, tiered.ErrClosed) {
		t.Fatalf("SequentialCache read after Close = %v, want ErrClosed", err)
	}
	if _, err := object.source.Open(t.Context(), nil); !errors.Is(err, httpadapter.ErrClosed) {
		t.Fatalf("Source Open after Close = %v, want ErrClosed", err)
	}
	if _, err := object.store.Write([]byte("x")); !errors.Is(err, tiered.ErrClosed) {
		t.Fatalf("Store Write after Close = %v, want ErrClosed", err)
	}
	if _, err := object.scratch.WriteAt([]byte("x"), 0); !errors.Is(err, tiered.ErrClosed) {
		t.Fatalf("Scratch WriteAt after Close = %v, want ErrClosed", err)
	}
	if err := object.Close(); err != nil {
		t.Fatalf("Object Close after Server Close: %v", err)
	}
	if err := object.Close(); err != nil {
		t.Fatalf("second Object Close: %v", err)
	}
	if err := server.Close(); err != nil {
		t.Fatalf("second Server Close: %v", err)
	}
}

func TestObjectClosePartialConstruction(t *testing.T) {
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "scratch"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(root, "objects"), 0o755); err != nil {
		t.Fatal(err)
	}
	source, err := httpadapter.NewUpstreamFromURL("https://example.test/object")
	if err != nil {
		t.Fatal(err)
	}
	scratch, err := fsadapter.NewCache(filepath.Join(root, "scratch", "object"))
	if err != nil {
		t.Fatal(err)
	}
	store, err := fsadapter.NewStore(filepath.Join(root, "objects", "object"))
	if err != nil {
		t.Fatal(err)
	}
	partial := &object{source: source, scratch: scratch, store: store}
	if err := partial.Close(); err != nil {
		t.Fatal(err)
	}
	if err := partial.Close(); err != nil {
		t.Fatalf("second partial Close: %v", err)
	}
	if _, err := source.Open(t.Context(), nil); !errors.Is(err, httpadapter.ErrClosed) {
		t.Fatalf("Source Open after partial Close = %v, want ErrClosed", err)
	}
	if _, err := scratch.WriteAt([]byte("x"), 0); !errors.Is(err, tiered.ErrClosed) {
		t.Fatalf("Scratch WriteAt after partial Close = %v, want ErrClosed", err)
	}
	if _, err := store.Write([]byte("x")); !errors.Is(err, tiered.ErrClosed) {
		t.Fatalf("Store Write after partial Close = %v, want ErrClosed", err)
	}
	var nilObject *object
	if err := nilObject.Close(); err != nil {
		t.Fatalf("nil Object Close: %v", err)
	}
}

func TestNewObjectFilesystemFailure(t *testing.T) {
	for _, test := range []struct {
		name     string
		makeFail func(root, name string) error
	}{
		{
			name: "scratch construction",
			makeFail: func(root, name string) error {
				return os.Mkdir(filepath.Join(root, "scratch", name), 0o700)
			},
		},
		{
			name: "store construction",
			makeFail: func(root, _ string) error {
				path := filepath.Join(root, "objects")
				if err := os.Remove(path); err != nil {
					return err
				}
				return os.WriteFile(path, []byte("not a directory"), 0o600)
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			server, err := newServer(t.TempDir(), "https://example.test")
			if err != nil {
				t.Fatal(err)
			}
			target := *server.origin
			target.Path = "/object"
			name := fmt.Sprintf("%x", sha256.Sum256([]byte(target.String())))
			if err := test.makeFail(server.root, name); err != nil {
				t.Fatal(err)
			}
			object, err := newObject(target, server.root, server.client)
			if err == nil || object != nil {
				t.Fatalf("newObject = %+v, %v; want nil and error", object, err)
			}
		})
	}
}
