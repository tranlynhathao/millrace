package workspace

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func write(t *testing.T, dir, name, content string, mode os.FileMode) {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), mode); err != nil {
		t.Fatal(err)
	}
}

func TestWhatWasKeptComesBack(t *testing.T) {
	from, to := t.TempDir(), t.TempDir()
	write(t, from, "notes.txt", "three readings", 0o600)
	write(t, from, "deep/er/run.sh", "#!/bin/sh\n", 0o700)
	write(t, from, "locked.txt", "read me", 0o000)
	if err := os.MkdirAll(filepath.Join(from, "empty"), 0o700); err != nil {
		t.Fatal(err)
	}
	when := time.Date(2026, 1, 2, 3, 4, 5, 123456789, time.UTC)
	if err := os.Chtimes(filepath.Join(from, "notes.txt"), when, when); err != nil {
		t.Fatal(err)
	}
	var packed bytes.Buffer
	files, total, err := Pack(from, &packed)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 3 || files[0].Name != "deep/er/run.sh" || total != int64(len("three readings")+len("#!/bin/sh\n")+len("read me")) {
		t.Fatalf("packed %+v, %d bytes", files, total)
	}
	got, err := Unpack(&packed, to)
	if err != nil || got != total {
		t.Fatal(got, err)
	}
	for name, want := range map[string]string{"notes.txt": "three readings", "deep/er/run.sh": "#!/bin/sh\n", "locked.txt": "read me"} {
		if b, err := os.ReadFile(filepath.Join(to, name)); err != nil || string(b) != want {
			t.Errorf("%s: %q, %v", name, b, err)
		}
	}
	info, err := os.Stat(filepath.Join(to, "notes.txt"))
	if err != nil || !info.ModTime().Equal(when) {
		t.Error("the time of a file is not kept:", info.ModTime(), err)
	}
	if info, err := os.Stat(filepath.Join(to, "deep/er/run.sh")); err != nil || info.Mode().Perm()&0o100 == 0 {
		t.Error("a program can no longer be run:", err)
	}
	if info, err := os.Stat(filepath.Join(to, "empty")); err != nil || !info.IsDir() {
		t.Error("an empty folder is lost:", err)
	}
}

// The folder was written by a program that may want the worker to read its own
// files into the archive.
func TestLinksAreLeftOut(t *testing.T) {
	from, outside := t.TempDir(), t.TempDir()
	write(t, outside, "secret", "the worker's key", 0o600)
	write(t, from, "kept", "mine", 0o600)
	for name, to := range map[string]string{"a": filepath.Join(outside, "secret"), "b": outside, "c": "../../" + filepath.Base(outside)} {
		if err := os.Symlink(to, filepath.Join(from, name)); err != nil {
			t.Fatal(err)
		}
	}
	var packed bytes.Buffer
	files, _, err := Pack(from, &packed)
	if err != nil || len(files) != 1 || files[0].Name != "kept" {
		t.Fatalf("packed %+v, %v", files, err)
	}
}

func TestTooLargeIsRefused(t *testing.T) {
	from := t.TempDir()
	write(t, from, "big", "", 0o600)
	if err := os.Truncate(filepath.Join(from, "big"), MaxBytes+1); err != nil {
		t.Fatal(err)
	}
	if _, _, err := Pack(from, &bytes.Buffer{}); err == nil {
		t.Fatal("packed more than a workspace holds")
	}
}

func TestAClosedFolderIsPackedAndRemoved(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "job")
	write(t, dir, "in/kept", "x", 0o600)
	for _, closed := range []string{filepath.Join(dir, "in"), dir} {
		if err := os.Chmod(closed, 0o000); err != nil {
			t.Fatal(err)
		}
	}
	files, _, err := Pack(dir, &bytes.Buffer{})
	if err != nil || len(files) != 1 {
		t.Fatal(files, err)
	}
	if err := os.Chmod(filepath.Join(dir, "in"), 0o000); err != nil {
		t.Fatal(err)
	}
	if err := Remove(dir); err != nil {
		t.Fatal(err)
	}
}

// An archive that says it wants to write elsewhere is refused, whoever made it.
func TestUnpackStaysInside(t *testing.T) {
	for _, h := range []tar.Header{
		{Typeflag: tar.TypeReg, Name: "../out"},
		{Typeflag: tar.TypeReg, Name: "/etc/out"},
		{Typeflag: tar.TypeSymlink, Name: "link", Linkname: "/etc"},
	} {
		var packed bytes.Buffer
		gz := gzip.NewWriter(&packed)
		tw := tar.NewWriter(gz)
		if err := tw.WriteHeader(&h); err != nil {
			t.Fatal(err)
		}
		tw.Close()
		gz.Close()
		if _, err := Unpack(&packed, t.TempDir()); err == nil {
			t.Errorf("unpacked %q", h.Name)
		}
	}
}
