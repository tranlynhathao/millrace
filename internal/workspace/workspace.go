// Package workspace packs the folder a tool keeps between jobs into one archive
// and unpacks it again, on whichever worker runs the next job.
//
// The folder was written by a program that is not trusted, so only plain files
// and folders are kept: a link could make the worker read a file of its own, and
// a device or a pipe could hold it forever.
package workspace

import (
	"archive/tar"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

// The most one workspace holds. A job may write as much again besides.
const (
	MaxBytes = 64 << 20
	MaxFiles = 4096
)

// Name is what a workspace can be called.
var Name = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)

// ErrTooLarge means the folder holds more than a workspace may.
var ErrTooLarge = fmt.Errorf("a workspace holds at most %d MiB in %d files", MaxBytes>>20, MaxFiles)

// File is one file of a workspace.
type File struct {
	Name  string `json:"name"`
	Bytes int64  `json:"bytes"`
}

// Pack writes the folder to w and returns what it holds.
func Pack(dir string, w io.Writer) (files []File, total int64, err error) {
	// The program may have taken its own folder's permissions away.
	if err := os.Chmod(dir, 0o700); err != nil {
		return nil, 0, err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, 0, err
	}
	defer root.Close()
	gz, _ := gzip.NewWriterLevel(w, gzip.BestSpeed) // the level is a valid one
	tw := tar.NewWriter(gz)
	folders := 0
	err = fs.WalkDir(root.FS(), ".", func(name string, d fs.DirEntry, err error) error {
		if d != nil && d.IsDir() {
			_ = root.Chmod(name, 0o700) // a folder inside may be closed too
			if err != nil {
				// WalkDir asks a second time about a folder it could not read;
				// now that it can be read, what it holds is lost to this walk.
				return fmt.Errorf("read %s: %w", name, err)
			}
		}
		if err != nil || name == "." {
			return err
		}
		switch {
		case d.IsDir():
			if folders++; folders > MaxFiles {
				return ErrTooLarge
			}
			return tw.WriteHeader(&tar.Header{Typeflag: tar.TypeDir, Name: name + "/", Mode: 0o700})
		case !d.Type().IsRegular():
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		total += info.Size()
		if len(files) >= MaxFiles || total > MaxBytes {
			return ErrTooLarge
		}
		_ = root.Chmod(name, info.Mode().Perm()|0o600)
		f, err := root.Open(name)
		if err != nil {
			return err
		}
		defer f.Close()
		mode := int64(0o600)
		if info.Mode().Perm()&0o100 != 0 {
			mode = 0o700
		}
		if err := tw.WriteHeader(&tar.Header{Typeflag: tar.TypeReg, Name: name, Size: info.Size(), Mode: mode,
			ModTime: info.ModTime(), Format: tar.FormatPAX}); err != nil {
			return err
		}
		files = append(files, File{Name: name, Bytes: info.Size()})
		_, err = io.CopyN(tw, f, info.Size())
		return err
	})
	if err = errors.Join(err, tw.Close(), gz.Close()); err != nil {
		return nil, 0, err
	}
	slices.SortFunc(files, func(a, b File) int { return strings.Compare(a.Name, b.Name) })
	return files, total, nil
}

// Remove deletes a job's folder, whatever its program did to the permissions of
// the folders in it.
func Remove(dir string) error {
	_ = filepath.WalkDir(dir, func(path string, d fs.DirEntry, _ error) error {
		if d != nil && d.IsDir() { // a link is not a folder here: nothing outside is touched
			_ = os.Chmod(path, 0o700)
		}
		return nil
	})
	return os.RemoveAll(dir)
}

// Unpack writes what Pack made into the folder, which must exist, and returns
// how many bytes its files hold.
func Unpack(r io.Reader, dir string) (total int64, err error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return 0, err
	}
	defer root.Close()
	gz, err := gzip.NewReader(r)
	if err != nil {
		return 0, err
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	for count := 0; ; count++ {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return total, nil
		}
		if err != nil {
			return total, err
		}
		if count > 2*MaxFiles {
			return total, ErrTooLarge
		}
		name := filepath.Clean(filepath.FromSlash(h.Name))
		if !filepath.IsLocal(name) {
			return total, fmt.Errorf("%q is not a file of the workspace", h.Name)
		}
		switch h.Typeflag {
		case tar.TypeDir:
			err = root.MkdirAll(name, 0o700)
		case tar.TypeReg:
			if total += h.Size; total > MaxBytes {
				return total, ErrTooLarge
			}
			if err = root.MkdirAll(filepath.Dir(name), 0o700); err != nil {
				break
			}
			var f *os.File
			f, err = root.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, fs.FileMode(h.Mode)&0o700)
			if err != nil {
				break
			}
			_, err = io.CopyN(f, tr, h.Size)
			err = errors.Join(err, f.Close())
			if err == nil {
				err = root.Chtimes(name, h.ModTime, h.ModTime)
			}
		default:
			err = fmt.Errorf("%q is not a plain file or folder", h.Name)
		}
		if err != nil {
			return total, err
		}
	}
}
