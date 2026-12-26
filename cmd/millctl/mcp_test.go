package main

import (
	"archive/zip"
	"bytes"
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
	paths, err := unpack(root, ".", "result.zip", "output.txt")
	if err != nil || !slices.Equal(paths, []string{"todo.md", filepath.Join("data", "a.csv")}) {
		t.Fatal(paths, err)
	}
	if said := texts(root, append(paths, "result.zip")); len(said) != 2 || said["todo.md"] != "holds todo.md" {
		t.Fatal(said)
	}

	for _, name := range []string{"../escaped", "/escaped"} {
		packed(t, root, name)
		if _, err := unpack(root, ".", "result.zip", ""); err == nil {
			t.Error(name, "was unpacked")
		}
	}
	if err := root.Symlink(outside, "way-out"); err != nil {
		t.Fatal(err)
	}
	packed(t, root, "way-out/escaped")
	if _, err := unpack(root, ".", "result.zip", ""); err == nil {
		t.Error("a link led out")
	}
	if _, err := os.Stat(filepath.Join(outside, "escaped")); !os.IsNotExist(err) {
		t.Fatal("something was written outside the folder")
	}
}
