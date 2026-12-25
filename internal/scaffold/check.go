package scaffold

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/tranlynhathao/millrace/internal/tool"
)

// Trial is a job to try a tool with, without the service.
type Trial struct {
	Folder string // holds tool.yaml
	Params json.RawMessage
	Files  []string // the tool's sample.txt when none are given
	Out    string   // where the results are left
}

// Check runs a tool as a worker would and reports each part of the contract to
// w. A program that stays running is given the job twice.
func Check(ctx context.Context, w io.Writer, trial Trial) error {
	t, err := tool.Load(filepath.Join(trial.Folder, "tool.yaml"))
	if err != nil {
		return err
	}
	ok := func(format string, a ...any) { fmt.Fprintf(w, "ok    "+format+"\n", a...) }
	ok("tool.yaml: %s revision %d", t.Name, t.Revision)
	params, err := t.CheckParams(trial.Params)
	if err != nil {
		return fmt.Errorf("parameters: %w", err)
	}
	ok("parameters: %s", params)
	if len(trial.Files) == 0 && t.Inputs.Min > 0 {
		sample := filepath.Join(trial.Folder, "sample.txt")
		if _, err := os.Stat(sample); err != nil {
			return errors.New("give the files to try the tool on")
		}
		trial.Files = []string{sample}
	}
	if err := t.CheckInputs(len(trial.Files)); err != nil {
		return err
	}
	// A program written in Go is built first, as its image does.
	if argv := t.Run.Command; len(argv) > 0 && strings.HasPrefix(argv[0], "./") {
		if _, err := os.Stat(filepath.Join(trial.Folder, "go.mod")); err == nil {
			build := exec.CommandContext(ctx, "go", "build", "-o", argv[0], ".")
			build.Dir = trial.Folder
			if out, err := build.CombinedOutput(); err != nil {
				return fmt.Errorf("go build: %w: %s", err, out)
			}
			ok("go build")
		}
	}
	work, err := os.MkdirTemp("", "millrace-tool-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(work)
	request := tool.Request{Params: params, Inputs: make([]string, len(trial.Files)),
		Say: func(line string) { fmt.Fprintf(w, "log   %s\n", line) }}
	for i, name := range trial.Files {
		// A worker gives the files names of its own, ending by their kind.
		ending, err := t.Kind(name)
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		b, err := os.ReadFile(name)
		if err != nil {
			return err
		}
		if t.Inputs.MaxBytes > 0 && int64(len(b)) > t.Inputs.MaxBytes {
			return fmt.Errorf("%s is larger than inputs.max_bytes", name)
		}
		request.Inputs[i] = filepath.Join(work, fmt.Sprintf("in-%d%s", i, ending))
		if err := os.WriteFile(request.Inputs[i], b, 0o600); err != nil {
			return err
		}
	}
	if len(trial.Files) > 0 {
		ok("inputs: %d of an accepted kind", len(trial.Files))
	}
	out, err := filepath.Abs(trial.Out)
	if err != nil {
		return err
	}
	runner := t.Runner()
	defer runner.Close()
	if err := runner.Ready(ctx); err != nil {
		return fmt.Errorf("start: %w", err)
	}
	runs := 1
	if len(t.Run.Serve) > 0 {
		ok("the program said it is ready")
		runs = 2
	}
	for run := range runs {
		request.Out = out
		if run > 0 {
			request.Out = filepath.Join(work, "again")
		}
		if err := os.MkdirAll(request.Out, 0o755); err != nil {
			return err
		}
		for _, o := range t.Outputs { // a file left from before must not pass the check
			if err := os.Remove(filepath.Join(request.Out, o.Name)); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
		start := time.Now()
		result, err := runner.Run(ctx, request)
		var failed *tool.Error
		if errors.As(err, &failed) && failed.Final {
			return fmt.Errorf("the tool refused the job (final, a worker would not retry): %w", err)
		}
		if err != nil {
			return fmt.Errorf("run (a worker would retry): %w", err)
		}
		said := string(result)
		if said == "" {
			said = "no result"
		}
		ok("run %d: %s in %s", run+1, said, time.Since(start).Round(time.Millisecond))
		for _, o := range t.Outputs {
			info, err := os.Lstat(filepath.Join(request.Out, o.Name))
			if err != nil || !info.Mode().IsRegular() {
				return fmt.Errorf("the tool did not write %s", o.Name)
			}
			ok("output %s, %d bytes", o.Name, info.Size())
		}
	}
	return nil
}
