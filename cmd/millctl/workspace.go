package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"text/tabwriter"
	"time"

	"github.com/tranlynhathao/millrace/client"
)

const workspaceUsage = "use `millctl workspace list`, `show <name>`, `download [-o file] <name>` or `delete <name>`"

func workspaces(ctx context.Context, c *client.Client, args []string) error {
	if len(args) == 0 {
		return errors.New(workspaceUsage)
	}
	flags := flag.NewFlagSet("workspace "+args[0], flag.ContinueOnError)
	out := flags.String("o", "", "file to write the download to (default <name>.tar.gz)")
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	name := flags.Arg(0)
	if args[0] == "list" {
		found, err := c.Workspaces(ctx)
		if err != nil {
			return err
		}
		w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
		fmt.Fprintln(w, "NAME\tVERSION\tBYTES\tWAITING\tEXPIRES")
		for _, f := range found {
			fmt.Fprintf(w, "%s\t%d\t%d\t%d\t%s\n", f.Name, f.Version, f.Bytes, f.Waiting, f.ExpiresAt.Local().Format(time.DateTime))
		}
		return w.Flush()
	}
	if flags.NArg() != 1 {
		return errors.New(workspaceUsage)
	}
	switch args[0] {
	case "show":
		found, err := c.Workspace(ctx, name)
		if err != nil {
			return err
		}
		fmt.Printf("%s, version %d, %d bytes\n", found.Name, found.Version, found.Bytes)
		for _, f := range found.Files {
			fmt.Printf("%9d  %s\n", f.Bytes, f.Name)
		}
		return nil
	case "download":
		found, err := c.Workspace(ctx, name)
		if err != nil {
			return err
		}
		if found.URL == "" {
			return errors.New("no job has saved this workspace yet")
		}
		if *out == "" {
			*out = found.Name + ".tar.gz"
		}
		f, err := os.OpenFile(*out, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err != nil {
			return err
		}
		if err := errors.Join(c.DownloadWorkspace(ctx, found, f), f.Close()); err != nil {
			return err
		}
		fmt.Println(*out)
		return nil
	case "delete":
		return c.DeleteWorkspace(ctx, name)
	}
	return errors.New(workspaceUsage)
}
