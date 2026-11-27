//go:build linux

package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestNewObjectRollbackClosesScratch(t *testing.T) {
	server, err := newServer(t.TempDir(), "https://example.test")
	if err != nil {
		t.Fatal(err)
	}
	objectsPath := filepath.Join(server.root, "objects")
	if err := os.Remove(objectsPath); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(objectsPath, []byte("not a directory"), 0o600); err != nil {
		t.Fatal(err)
	}
	target := *server.origin
	target.Path = "/object"
	object, err := newObject(target, server.root, server.client)
	if err == nil || object != nil {
		t.Fatalf("newObject = %+v, %v; want nil and Store construction error", object, err)
	}

	entries, err := os.ReadDir(filepath.Join(server.root, "scratch"))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("scratch entries = %d, want the constructed Cache file", len(entries))
	}
	scratchPath := filepath.Join(server.root, "scratch", entries[0].Name())
	scratchInfo, err := os.Stat(scratchPath)
	if err != nil {
		t.Fatal(err)
	}
	descriptors, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Skipf("file descriptor inspection unavailable: %v", err)
	}
	for _, descriptor := range descriptors {
		info, err := os.Stat(filepath.Join("/proc/self/fd", descriptor.Name()))
		if err != nil {
			continue
		}
		if os.SameFile(info, scratchInfo) {
			t.Fatalf("scratch descriptor %s remains open after construction rollback", descriptor.Name())
		}
	}
}
