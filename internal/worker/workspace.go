package worker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/tranlynhathao/millrace/internal/blob"
	"github.com/tranlynhathao/millrace/internal/store"
	"github.com/tranlynhathao/millrace/internal/tool"
	"github.com/tranlynhathao/millrace/internal/workspace"
)

// A job's workspace is brought down and put back by the worker, outside the
// sandbox: the program sees a folder, and no key to where it is kept.

// restore fills a folder with the newest version of the job's workspace.
func (w *Worker) restore(ctx context.Context, a *attempt) error {
	if !w.Tool.Workspace {
		return &tool.Error{Final: true, Kind: "invalid_job", Message: w.Tool.Name + " keeps no workspace"}
	}
	kept, err := w.Store.GetWorkspace(ctx, a.job.Project, a.job.Workspace)
	if err != nil {
		return fmt.Errorf("workspace: %w", err)
	}
	folder := filepath.Join(a.dir, "workspace")
	if err := os.MkdirAll(folder, 0o700); err != nil {
		return err
	}
	a.saved = &store.SavedWorkspace{Name: kept.Name, Version: kept.Version}
	a.previous, a.request.Workspace = kept.Object, folder
	if kept.Object == "" {
		return nil
	}
	packed := filepath.Join(a.dir, "workspace.tar.gz")
	defer os.Remove(packed)
	if err := w.Blob.Download(ctx, kept.Object, packed); errors.Is(err, blob.ErrNotFound) {
		return &tool.Error{Final: true, Kind: "workspace_lost", Message: "the files of the workspace no longer exist"}
	} else if err != nil {
		return fmt.Errorf("workspace: %w", err)
	}
	f, err := os.Open(packed)
	if err != nil {
		return err
	}
	defer f.Close()
	if a.request.Held, err = workspace.Unpack(f, folder); err != nil {
		return fmt.Errorf("workspace: %w", err)
	}
	return nil
}

// keep uploads what the job left in its workspace, as a new object that counts
// for nothing until the job's success is recorded.
func (w *Worker) keep(ctx context.Context, a *attempt) error {
	packed := filepath.Join(a.dir, "next.tar.gz")
	f, err := os.OpenFile(packed, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer os.Remove(packed)
	files, total, err := workspace.Pack(a.request.Workspace, f)
	if err := errors.Join(err, f.Close()); errors.Is(err, workspace.ErrTooLarge) {
		return &tool.Error{Final: true, Kind: "workspace_too_large", Message: workspace.ErrTooLarge.Error()}
	} else if err != nil {
		return fmt.Errorf("workspace: %w", err)
	}
	object := fmt.Sprintf("workspaces/%s/%s/%s-%d.tar.gz", a.job.Project, a.saved.Name, a.job.ID, a.job.Epoch)
	if err := w.Blob.Upload(ctx, object, packed, "application/gzip"); err != nil {
		return fmt.Errorf("workspace: %w", err)
	}
	a.saved.Object, a.saved.Bytes, a.saved.Files = object, total, files
	return nil
}

// useless says which object of a finished job nothing points to any more, given
// whether its success was recorded just now and, if not, the workspace as it is.
// "Not now" does not mean never: the answer to a commit can be lost, and the
// second try then finds the job done already, by the first.
func useless(recorded bool, now store.Workspace, err error, previous, saved string) string {
	switch {
	case recorded || (err == nil && now.Object == saved):
		return previous
	case err == nil || errors.Is(err, store.ErrNotFound):
		return saved
	}
	return "" // not known: a file too many is better than one missing
}

// discard removes an object that no record will point to.
func (w *Worker) discard(ctx context.Context, object string) {
	if object == "" {
		return
	}
	if err := w.Blob.Delete(ctx, object); err != nil {
		w.Log.Warn("remove a workspace object", "object", object, "err", err)
	}
}
