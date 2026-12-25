package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/tranlynhathao/millrace/internal/scaffold"
)

const toolUsage = "use `millctl tool new <name> [-lang python|go|shell]` or `millctl tool test <folder> [-param name=value] [file ...]`"

// toolCommand makes and tries tools. It needs no server and no key.
func toolCommand(ctx context.Context, args []string) error {
	if len(args) < 2 || strings.HasPrefix(args[1], "-") {
		return errors.New(toolUsage)
	}
	flags := flag.NewFlagSet("tool "+args[0], flag.ContinueOnError)
	switch args[0] {
	case "new":
		language := flags.String("lang", "python", "python, go or shell")
		if err := flags.Parse(args[2:]); err != nil {
			return err
		}
		if err := scaffold.New(args[1], filepath.Base(args[1]), *language); err != nil {
			return err
		}
		fmt.Printf("%s is ready. Try it: millctl tool test %s\n", args[1], args[1])
		return nil
	case "test":
		to := flags.String("to", "", "folder to leave the results in; a temporary one when empty")
		params := map[string]any{}
		flags.Func("param", "a parameter, name=value; repeat for more", param(params))
		if err := flags.Parse(args[2:]); err != nil {
			return err
		}
		out := *to
		if out == "" {
			dir, err := os.MkdirTemp("", "millrace-out-")
			if err != nil {
				return err
			}
			defer os.RemoveAll(dir)
			out = dir
		}
		b, err := json.Marshal(params)
		if err != nil {
			return err
		}
		return scaffold.Check(ctx, os.Stdout, scaffold.Trial{Folder: args[1], Params: b, Files: flags.Args(), Out: out})
	}
	return errors.New(toolUsage)
}

// param reads name=value flags into params: a value that is JSON is that value,
// anything else is text.
func param(params map[string]any) func(string) error {
	return func(v string) error {
		key, value, ok := strings.Cut(v, "=")
		if !ok {
			return errors.New("write name=value")
		}
		var parsed any
		if json.Unmarshal([]byte(value), &parsed) != nil {
			parsed = value
		}
		params[key] = parsed
		return nil
	}
}
