// Command workspace times the two ways a workspace could be kept between jobs:
// one tar.gz of the folder in the object store, which is what the worker does,
// and carryon (https://github.com/tranlynhathao/carryon), which sends only the
// chunks that changed to a service of its own. Both use the same object store.
// The worker keeps the tar.gz: a workspace is at most 64 MiB, up to 16 MiB it
// was the faster of the two, and it needs no second service, database or key.
//
//	go run ./test/load/workspace -carryon path/to/carryon -out results.json
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/tranlynhathao/millrace/internal/blob"
	"github.com/tranlynhathao/millrace/internal/workspace"
)

type result struct {
	Files int    `json:"files"`
	MiB   int    `json:"mib"`
	How   string `json:"how"`
	// Median milliseconds over the runs: a first save, a save after one file of
	// 4 KiB changed, and a restore into an empty folder.
	FirstSave int64 `json:"first_save_ms"`
	NextSave  int64 `json:"save_after_one_change_ms"`
	Restore   int64 `json:"restore_ms"`
	// What one save after a change stores, in bytes, where it can be told.
	Stored int64  `json:"bytes_stored_by_a_save,omitempty"`
	Said   string `json:"carryon_said,omitempty"`
}

// fill makes a folder like a working one: half of each file text, half noise.
func fill(dir string, files, bytes int, seed uint64) error {
	r := rand.NewChaCha8([32]byte{byte(seed), byte(seed >> 8)})
	for i := range files {
		content := make([]byte, bytes/files)
		_, _ = r.Read(content[len(content)/2:])
		for j := range len(content) / 2 {
			content[j] = "the river at the mill ran high today\n"[j%37]
		}
		path := filepath.Join(dir, fmt.Sprintf("part-%02d", i%40), fmt.Sprintf("file-%04d", i))
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			return err
		}
		if err := os.WriteFile(path, content, 0o600); err != nil {
			return err
		}
	}
	return nil
}

// change rewrites one file with 4 KiB that no store has seen.
var turns = rand.NewChaCha8([32]byte{'t', 'u', 'r', 'n'})

func change(dir string) error {
	line := make([]byte, 4096)
	_, _ = turns.Read(line)
	return os.WriteFile(filepath.Join(dir, "part-00", "file-0000"), line, 0o600)
}

func median(d []time.Duration) int64 {
	slices.Sort(d)
	return d[len(d)/2].Milliseconds()
}

func timed(into *[]time.Duration, do func() error) error {
	start := time.Now()
	err := do()
	*into = append(*into, time.Since(start))
	return err
}

// archive is the worker's way: pack and upload; download and unpack.
func archive(ctx context.Context, store *blob.Store, work, dir string, runs int) (result, error) {
	var out result
	var first, next, restore []time.Duration
	packed := filepath.Join(work, "packed.tar.gz")
	save := func(object string) error {
		f, err := os.Create(packed)
		if err != nil {
			return err
		}
		if _, _, err := workspace.Pack(dir, f); err != nil {
			return err
		}
		if err := f.Close(); err != nil {
			return err
		}
		return store.Upload(ctx, object, packed, "application/gzip")
	}
	for range runs {
		object := "workspaces/" + uuid.NewString()
		if err := timed(&first, func() error { return save(object) }); err != nil {
			return out, err
		}
		if err := change(dir); err != nil {
			return out, err
		}
		if err := timed(&next, func() error { return save(object + "-next") }); err != nil {
			return out, err
		}
		size, err := store.Size(ctx, object+"-next")
		if err != nil {
			return out, err
		}
		out.Stored = size
		if err := timed(&restore, func() error {
			to, err := os.MkdirTemp(work, "restored-")
			if err != nil {
				return err
			}
			if err := store.Download(ctx, object+"-next", packed); err != nil {
				return err
			}
			f, err := os.Open(packed)
			if err != nil {
				return err
			}
			defer f.Close()
			_, err = workspace.Unpack(f, to)
			return err
		}); err != nil {
			return out, err
		}
	}
	out.How, out.FirstSave, out.NextSave, out.Restore = "tar.gz", median(first), median(next), median(restore)
	return out, nil
}

// chunks is carryon's way, through its command and its service.
func chunks(carryon, work, dir string, runs int) (result, error) {
	var out result
	var first, next, restore []time.Duration
	run := func(name string, args ...string) (string, error) {
		cmd := exec.Command(carryon, args...)
		cmd.Env = append(os.Environ(), "CARRYON_WORKSPACE="+name)
		said, err := cmd.CombinedOutput()
		if err != nil {
			err = fmt.Errorf("carryon %v: %w: %s", args, err, said)
		}
		return strings.TrimSpace(string(said)), err
	}
	for range runs {
		name := "measure-" + uuid.NewString()[:13]
		// A folder that carryon has not seen, as on a new worker.
		fresh := filepath.Join(work, "fresh-"+name)
		if err := os.CopyFS(fresh, os.DirFS(dir)); err != nil {
			return out, err
		}
		if err := timed(&first, func() error { _, err := run(name, "save", fresh); return err }); err != nil {
			return out, err
		}
		if err := change(fresh); err != nil {
			return out, err
		}
		if err := timed(&next, func() (err error) { out.Said, err = run(name, "save", fresh); return err }); err != nil {
			return out, err
		}
		out.Said, _, _ = strings.Cut(out.Said, "\n")
		if err := timed(&restore, func() error {
			_, err := run(name, "restore", "@-1", filepath.Join(work, "back-"+name))
			return err
		}); err != nil {
			return out, err
		}
	}
	out.How, out.FirstSave, out.NextSave, out.Restore = "carryon", median(first), median(next), median(restore)
	return out, nil
}

func main() {
	carryon := flag.String("carryon", "", "the carryon command; its variables are taken from the environment")
	out := flag.String("out", "workspace.json", "where to write the results")
	runs := flag.Int("runs", 5, "runs of each, for the median")
	flag.Parse()
	ctx := context.Background()
	store, err := blob.New(blob.Config{Endpoint: os.Getenv("S3_ENDPOINT_HOST"), AccessKey: os.Getenv("S3_ACCESS_KEY"),
		SecretKey: os.Getenv("S3_SECRET_KEY"), Bucket: "millrace"})
	if err == nil {
		err = store.EnsureBucket(ctx)
	}
	if err != nil {
		log.Fatal(err)
	}
	var results []result
	for _, size := range []struct{ files, mib int }{{50, 1}, {500, 16}, {2000, 60}} {
		work, err := os.MkdirTemp("", "workspace-")
		if err != nil {
			log.Fatal(err)
		}
		dir := filepath.Join(work, "folder")
		if err := fill(dir, size.files, size.mib<<20, uint64(size.files)); err != nil {
			log.Fatal(err)
		}
		ours, err := archive(ctx, store, work, dir, *runs)
		if err != nil {
			log.Fatal(err)
		}
		theirs, err := chunks(*carryon, work, dir, *runs)
		if err != nil {
			log.Fatal(err)
		}
		for _, r := range []result{ours, theirs} {
			r.Files, r.MiB = size.files, size.mib
			log.Printf("%+v", r)
			results = append(results, r)
		}
		if err := os.RemoveAll(work); err != nil {
			log.Fatal(err)
		}
	}
	text, _ := json.MarshalIndent(map[string]any{"machine": fmt.Sprintf("%d CPU cores, %s/%s", runtime.NumCPU(), runtime.GOOS,
		runtime.GOARCH), "runs": *runs, "measured": time.Now().UTC().Format(time.RFC3339), "results": results}, "", " ")
	if err := os.WriteFile(*out, append(text, '\n'), 0o644); err != nil {
		log.Fatal(err)
	}
}
