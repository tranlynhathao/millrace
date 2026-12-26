// Command millctl uses the tools of a millrace server:
//
//	millctl tools
//	millctl run panorama -mode crop left.jpg right.jpg
//	millctl mcp            # the same tools, for an AI agent
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"maps"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/google/uuid"

	"github.com/tranlynhathao/millrace/client"
	"github.com/tranlynhathao/millrace/internal/version"
)

const usage = `usage: millctl tools
       millctl run <tool> [-<parameter> value ...] [-to folder] file ...
       millctl run <tool> -h      show a tool's parameters
       millctl logs <job>         what a job's program wrote
       millctl pipeline apply <file> | list | run <name> file ... | status <run> | cancel <run> | retry <run>
       millctl schedule create <name> -cron "0 6 * * *" -tool <t> file ... | list | show | pause | resume | delete
       millctl workspace list | show <name> | download <name> | delete <name>
       millctl approvals | approve <run> <step> [comment] | reject <run> <step> [comment]
       millctl tool new <name> [-lang python|go|shell] | test <folder> [file ...]
       millctl mcp [-root folder] serve the tools to an AI agent on standard input and output
       millctl project list | create <name> | limits <name> [-rate n] [-running n] [-daily n]
       millctl key list | create <name> [-scopes submit,read,admin] [-expires 720h] | revoke <id>
       millctl webhook list | create <url> | deliveries <id> | delete <id>
       millctl audit [-n 50]      the project's audit log

MILLRACE_SERVER is the server's address, http://localhost:58080 when unset. MILLRACE_KEY is your API key.
Keys are managed with a key that has the scope admin. Projects, and the first key of each, are
managed with the server's OPERATOR_KEY in MILLRACE_KEY.
`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "millctl:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 || strings.HasSuffix(args[0], "-h") || args[0] == "--help" {
		fmt.Fprint(os.Stderr, usage)
		return flag.ErrHelp
	}
	if args[0] == "version" {
		fmt.Println(version.Version)
		return nil
	}
	if args[0] == "tool" {
		return toolCommand(ctx, args[1:])
	}
	// A key on the command line would show in the process list.
	c := &client.Client{Server: os.Getenv("MILLRACE_SERVER"), Key: os.Getenv("MILLRACE_KEY")}
	if c.Server == "" {
		c.Server = "http://localhost:58080"
	}
	if c.Key == "" {
		return errors.New("MILLRACE_KEY is not set")
	}
	switch args[0] {
	case "tools":
		return list(ctx, c)
	case "run":
		return runTool(ctx, c, args[1:])
	case "pipeline":
		return pipelines(ctx, c, args[1:])
	case "schedule":
		return schedules(ctx, c, args[1:])
	case "workspace":
		return workspaces(ctx, c, args[1:])
	case "approvals", "approve", "reject":
		return approvals(ctx, c, args)
	case "mcp":
		return serveMCP(ctx, c, args[1:])
	case "project":
		return project(ctx, c, args[1:])
	case "key":
		return key(ctx, c, args[1:])
	case "webhook":
		return webhook(ctx, c, args[1:])
	case "logs":
		if len(args) != 2 {
			return errors.New("use `millctl logs <job>`")
		}
		lines, _, err := c.Log(ctx, args[1], 0)
		for _, l := range lines {
			fmt.Println(l.Text)
		}
		return err
	case "audit":
		return auditLog(ctx, c, args[1:])
	}
	fmt.Fprint(os.Stderr, usage)
	return fmt.Errorf("no command %q", args[0])
}

func list(ctx context.Context, c *client.Client) error {
	tools, err := c.Tools(ctx)
	if err != nil {
		return err
	}
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	for _, t := range tools {
		fmt.Fprintf(w, "%s\t%s\n", t.Name, t.Description)
	}
	return w.Flush()
}

func runTool(ctx context.Context, c *client.Client, args []string) error {
	if len(args) == 0 {
		return errors.New("name a tool; `millctl tools` lists them")
	}
	tools, err := c.Tools(ctx)
	if err != nil {
		return err
	}
	i := slices.IndexFunc(tools, func(t client.Tool) bool { return t.Name == args[0] })
	if i < 0 {
		return fmt.Errorf("the server has no tool %q; `millctl tools` lists those it has", args[0])
	}
	t := tools[i]
	flags := flag.NewFlagSet(t.Name, flag.ContinueOnError)
	to := flags.String("to", ".", "folder to write the results to")
	folder := new(string)
	if t.Workspace {
		folder = flags.String("workspace", "", "name a folder to keep between calls")
	}
	timeout := flags.Duration("timeout", 10*time.Minute, "how long to wait")
	params := map[string]any{}
	for _, name := range slices.Sorted(maps.Keys(t.Params.Properties)) {
		p := t.Params.Properties[name]
		flags.Func(name, about(p), func(value string) error {
			var err error
			params[name], err = parse(p, value)
			return err
		})
	}
	flags.Usage = func() {
		fmt.Fprintf(flags.Output(), "%s\n\nusage: millctl run %s [flags] file ...\n%s Give %d to %d.\n\n",
			t.Description, t.Name, t.Inputs.Description, t.Inputs.Min, t.Inputs.Max)
		flags.PrintDefaults()
	}
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()

	keys, err := c.Upload(ctx, flags.Args()...)
	if err != nil {
		return err
	}
	job, err := c.Submit(ctx, uuid.NewString(), client.Request{Tool: t.Name, Params: params, Inputs: keys, Workspace: *folder})
	if err != nil {
		return err
	}
	fmt.Fprintln(os.Stderr, "job", job.ID)
	if job, err = c.Wait(ctx, job.ID, 300*time.Millisecond); err != nil {
		return err
	}
	if job.State != "succeeded" {
		return fmt.Errorf("%s: %s: %s", job.State, job.ErrorKind, job.Error)
	}
	if err := os.MkdirAll(*to, 0o755); err != nil {
		return err
	}
	root, err := os.OpenRoot(*to)
	if err != nil {
		return err
	}
	defer root.Close()
	if _, err := save(ctx, c, job, root, "."); err != nil {
		return err
	}
	for _, o := range job.Outputs {
		fmt.Fprintln(os.Stderr, filepath.Join(*to, o.Name))
	}
	if len(job.Result) > 0 {
		fmt.Println(string(job.Result))
	}
	return nil
}

// about describes a parameter in one line of help.
func about(p *jsonschema.Schema) string {
	text := p.Description
	if len(p.Enum) > 0 {
		var choices []string
		for _, v := range p.Enum {
			choices = append(choices, fmt.Sprint(v))
		}
		text += " One of " + strings.Join(choices, ", ") + "."
	}
	if p.Default != nil {
		text += " (default " + strings.Trim(string(p.Default), `"`) + ")"
	}
	return text
}

// parse reads a flag as what the parameter's schema wants: text as it is,
// anything else as JSON.
func parse(p *jsonschema.Schema, value string) (any, error) {
	_, choices := first(p.Enum).(string)
	if p.Type == "string" || choices {
		return value, nil
	}
	var v any
	if err := json.Unmarshal([]byte(value), &v); err != nil {
		return nil, fmt.Errorf("needs a value of type %s", p.Type)
	}
	return v, nil
}

func first(values []any) any {
	if len(values) == 0 {
		return nil
	}
	return values[0]
}

// save writes a job's files into folder, which lies inside root whatever the
// server calls them, and returns their paths there.
func save(ctx context.Context, c *client.Client, job client.Job, root *os.Root, folder string) ([]string, error) {
	var paths []string
	for _, o := range job.Outputs {
		path := filepath.Join(folder, o.Name)
		f, err := root.Create(path)
		if err != nil {
			return nil, err
		}
		if err := errors.Join(c.Download(ctx, o, f), f.Close()); err != nil {
			return nil, fmt.Errorf("%s: %w", o.Name, err)
		}
		paths = append(paths, path)
	}
	return paths, nil
}
