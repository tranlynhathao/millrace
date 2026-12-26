package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	"sigs.k8s.io/yaml"

	"github.com/tranlynhathao/millrace/client"
)

const pipelineUsage = "use `millctl pipeline apply <file>`, `list`, `run <name> [-param name=value] file ...`, " +
	"`status <run>`, `cancel <run>` or `retry <run>`"

func pipelines(ctx context.Context, c *client.Client, args []string) error {
	if len(args) == 0 {
		return errors.New(pipelineUsage)
	}
	switch {
	case args[0] == "list":
		found, err := c.Pipelines(ctx)
		if err != nil {
			return err
		}
		w := table(os.Stdout)
		for _, p := range found {
			fmt.Fprintf(w, "%s\t%d\t%s\n", p.Name, p.Revision, p.Description)
		}
		return w.Flush()
	case args[0] == "apply" && len(args) == 2:
		b, err := os.ReadFile(args[1])
		if err != nil {
			return err
		}
		manifest, err := yaml.YAMLToJSONStrict(b)
		if err != nil {
			return fmt.Errorf("%s: %w", args[1], err)
		}
		p, err := c.ApplyPipeline(ctx, manifest)
		if err == nil {
			fmt.Printf("%s revision %d\n", p.Name, p.Revision)
		}
		return err
	case args[0] == "status" && len(args) == 2:
		run, err := c.GetRun(ctx, args[1])
		if err != nil {
			return err
		}
		return printRun(run)
	case args[0] == "cancel" && len(args) == 2:
		run, err := c.CancelRun(ctx, args[1])
		if err != nil {
			return err
		}
		return printRun(run)
	case args[0] == "retry" && len(args) == 2:
		run, err := c.RetryRun(ctx, args[1])
		if err != nil {
			return err
		}
		return printRun(run)
	case args[0] == "run" && len(args) > 1:
		return runPipeline(ctx, c, args[1], args[2:])
	}
	return errors.New(pipelineUsage)
}

func printRun(run client.Run) error {
	fmt.Printf("run %s of %s: %s\n", run.ID, run.Pipeline, run.State)
	w := table(os.Stdout)
	for _, s := range run.Steps {
		note := s.Error
		switch {
		case s.Approval != nil:
			note = s.Approval.State
			if s.Approval.DecidedBy != "" {
				note += " by " + s.Approval.DecidedBy
			}
		case s.CachedFrom != "":
			note = "cache hit: the result of job " + s.CachedFrom
		case s.StartedAt != nil && s.FinishedAt != nil:
			note = strings.TrimSpace(s.FinishedAt.Sub(*s.StartedAt).Round(time.Millisecond).String() + " " + s.Error)
		}
		tool := s.Tool
		if tool == "" {
			tool = "approval"
		}
		if len(s.Parts) > 0 {
			done := 0
			for _, p := range s.Parts {
				if p.State == "succeeded" {
					done++
				}
			}
			note = strings.TrimSpace(fmt.Sprintf("%d of %d parts %s", done, len(s.Parts), s.Error))
		}
		fmt.Fprintf(w, "  %s\t%s\t%s\t%s\n", s.ID, tool, s.State, note)
	}
	return w.Flush()
}

func runPipeline(ctx context.Context, c *client.Client, name string, args []string) error {
	flags := flag.NewFlagSet("pipeline run", flag.ContinueOnError)
	to := flags.String("to", ".", "folder to write the results to")
	timeout := flags.Duration("timeout", 30*time.Minute, "how long to wait")
	params := map[string]any{}
	flags.Func("param", "a parameter, name=value; repeat for more", param(params))
	if err := flags.Parse(args); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	keys, err := c.Upload(ctx, flags.Args()...)
	if err != nil {
		return err
	}
	run, err := c.SubmitRun(ctx, uuid.NewString(), name, params, keys)
	if err != nil {
		return err
	}
	fmt.Fprintln(os.Stderr, "run", run.ID)
	told := map[string]bool{}
	run, err = c.FollowRun(ctx, run.ID, 500*time.Millisecond, func(run client.Run) {
		for _, s := range run.Steps {
			if a := s.Approval; a != nil && a.State == "waiting" && !told[s.ID] {
				told[s.ID] = true
				fmt.Fprintf(os.Stderr, "step %s waits for approval: %s\n  millctl approve %s %s\n", s.ID, a.Message, run.ID, s.ID)
			}
		}
	})
	if err != nil {
		return err
	}
	if err := printRun(run); err != nil {
		return err
	}
	if run.State != "succeeded" {
		return fmt.Errorf("the run failed; `millctl pipeline retry %s` runs its failed steps again", run.ID)
	}
	if err := os.MkdirAll(*to, 0o755); err != nil {
		return err
	}
	root, err := os.OpenRoot(*to)
	if err != nil {
		return err
	}
	defer root.Close()
	for _, o := range run.Outputs {
		// step/file, kept apart so that two steps' files of one name both stay.
		path := filepath.FromSlash(o.Name)
		if err := root.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return err
		}
		f, err := root.Create(path)
		if err != nil {
			return err
		}
		if err := errors.Join(c.Download(ctx, o, f), f.Close()); err != nil {
			return fmt.Errorf("%s: %w", o.Name, err)
		}
		fmt.Fprintln(os.Stderr, filepath.Join(*to, path))
	}
	return nil
}
