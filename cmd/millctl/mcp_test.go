package main

import (
	"archive/zip"
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func packed(t *testing.T, root *os.Root, entries ...string) {
	t.Helper()
	var b bytes.Buffer
	w := zip.NewWriter(&b)
	for _, name := range entries {
		f, err := w.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write([]byte("holds " + name)); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := root.WriteFile("result.zip", b.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestUnpackStaysInItsFolder(t *testing.T) {
	outside := t.TempDir()
	dir := filepath.Join(outside, "root")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()

	packed(t, root, "todo.md", "data/a.csv", "output.txt")
	paths, left, err := unpack(root, ".", "result.zip", "output.txt", false)
	if err != nil || len(left) != 0 || !slices.Equal(paths, []string{"todo.md", filepath.Join("data", "a.csv")}) {
		t.Fatal(paths, left, err)
	}
	if said := texts(root, append(paths, "result.zip")); len(said) != 2 || said["todo.md"] != "holds todo.md" {
		t.Fatal(said)
	}

	for _, name := range []string{"../escaped", "/escaped"} {
		packed(t, root, name)
		if _, _, err := unpack(root, ".", "result.zip", "", true); err == nil {
			t.Error(name, "was unpacked")
		}
	}
	// What the folder has is kept unless the call says otherwise.
	if err := root.WriteFile("todo.md", []byte("mine"), 0o644); err != nil {
		t.Fatal(err)
	}
	packed(t, root, "todo.md")
	paths, left, err = unpack(root, ".", "result.zip", "", false)
	if b, _ := root.ReadFile("todo.md"); err != nil || len(paths) != 0 || len(left) != 1 || string(b) != "mine" {
		t.Fatal(paths, left, err, string(b))
	}
	if _, _, err := unpack(root, ".", "result.zip", "", true); err != nil {
		t.Fatal(err)
	}
	if b, _ := root.ReadFile("todo.md"); string(b) != "holds todo.md" {
		t.Fatal(string(b))
	}

	// Nothing hidden, and nothing through a link, even one that stays inside.
	if err := errors.Join(root.MkdirAll(".git/hooks", 0o755), root.Symlink(".git", "git"),
		root.Symlink(outside, "way-out")); err != nil {
		t.Fatal(err)
	}
	hidden := []string{".git/hooks/pre-commit", ".bashrc", "a/.env", "git/hooks/pre-commit", "way-out/escaped"}
	packed(t, root, hidden...)
	paths, left, err = unpack(root, ".", "result.zip", "", true)
	if err != nil || len(paths) != 0 || len(left) != len(hidden) {
		t.Fatal(paths, left, err)
	}
	for _, path := range []string{filepath.Join(dir, ".git", "hooks", "pre-commit"), filepath.Join(dir, ".bashrc"),
		filepath.Join(outside, "escaped")} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Error(path, "was written")
		}
	}
}
