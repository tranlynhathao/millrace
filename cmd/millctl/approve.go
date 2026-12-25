package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/tranlynhathao/millrace/client"
)

// approvals lists the steps that wait for a person, or decides one.
func approvals(ctx context.Context, c *client.Client, args []string) error {
	if args[0] == "approvals" {
		waiting, err := c.Approvals(ctx)
		if err != nil {
			return err
		}
		w := table(os.Stdout)
		fmt.Fprintln(w, "RUN\tSTEP\tPIPELINE\tBEFORE\tASKED")
		for _, a := range waiting {
			fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\n", a.Run, a.Step, a.Pipeline, a.Deadline.Local().Format(time.DateTime), a.Message)
		}
		return w.Flush()
	}
	if len(args) < 3 {
		return errors.New("use `millctl " + args[0] + " <run> <step> [comment]`")
	}
	run, err := c.Decide(ctx, args[1], args[2], args[0] == "approve", strings.Join(args[3:], " "))
	if err != nil {
		return err
	}
	fmt.Printf("%s: run %s is %s\n", args[0], run.ID, run.State)
	return nil
}
