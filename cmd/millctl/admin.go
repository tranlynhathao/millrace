package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/tranlynhathao/millrace/client"
)

func limitFlags(flags *flag.FlagSet) *client.Limits {
	l := &client.Limits{}
	flags.Float64Var(&l.RequestsPerSecond, "rate", 0, "requests a second; 0 is the server's own limit")
	flags.IntVar(&l.RunningJobs, "running", 0, "jobs running at once; 0 is no limit")
	flags.IntVar(&l.JobsPerDay, "daily", 0, "jobs in 24 hours; 0 is no limit")
	return l
}

func table(out io.Writer) *tabwriter.Writer { return tabwriter.NewWriter(out, 0, 0, 2, ' ', 0) }

func limits(l client.Limits) string {
	return fmt.Sprintf("%g\t%d\t%d", l.RequestsPerSecond, l.RunningJobs, l.JobsPerDay)
}

// project manages projects with the operator's key.
func project(ctx context.Context, c *client.Client, args []string) error {
	if len(args) == 0 {
		return errors.New("use `millctl project list`, `create <name>` or `limits <name>`")
	}
	flags := flag.NewFlagSet("project "+args[0], flag.ContinueOnError)
	l := limitFlags(flags)
	switch args[0] {
	case "list":
		projects, err := c.Projects(ctx)
		if err != nil {
			return err
		}
		w := table(os.Stdout)
		fmt.Fprintln(w, "NAME\tRATE\tRUNNING\tDAILY")
		for _, p := range projects {
			fmt.Fprintf(w, "%s\t%s\n", p.Name, limits(p.Limits))
		}
		return w.Flush()
	case "create", "limits":
		if len(args) < 2 || strings.HasPrefix(args[1], "-") {
			return fmt.Errorf("name the project: millctl project %s <name>", args[0])
		}
		if err := flags.Parse(args[2:]); err != nil {
			return err
		}
		var err error
		if args[0] == "create" {
			_, err = c.CreateProject(ctx, args[1], *l)
		} else {
			_, err = c.SetLimits(ctx, args[1], *l) // the limits not given are lifted
		}
		return err
	}
	return fmt.Errorf("no command project %q", args[0])
}

// key manages the keys of a project: one's own with an admin key, or any
// project's new ones with the operator's.
func key(ctx context.Context, c *client.Client, args []string) error {
	if len(args) == 0 {
		return errors.New("use `millctl key list`, `create <name>` or `revoke <id>`")
	}
	switch args[0] {
	case "list":
		keys, err := c.Keys(ctx)
		if err != nil {
			return err
		}
		w := table(os.Stdout)
		fmt.Fprintln(w, "ID\tNAME\tSTARTS WITH\tSCOPES\tRATE\tRUNNING\tDAILY\tSTATE")
		for _, k := range keys {
			state := "active"
			switch {
			case k.RevokedAt != nil:
				state = "revoked"
			case k.ExpiresAt != nil && k.ExpiresAt.Before(time.Now()):
				state = "expired"
			case k.ExpiresAt != nil:
				state = "until " + k.ExpiresAt.Format(time.RFC3339)
			}
			fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\n", k.ID, k.Name, k.Prefix, strings.Join(k.Scopes, ","), limits(k.Limits), state)
		}
		return w.Flush()
	case "create":
		if len(args) < 2 || strings.HasPrefix(args[1], "-") {
			return errors.New("name the key: millctl key create <name>")
		}
		flags := flag.NewFlagSet("key create", flag.ContinueOnError)
		l := limitFlags(flags)
		in := flags.String("project", "", "make the key in this project; needs the operator's key")
		scopes := flags.String("scopes", "submit,read", "of submit, read, admin and approve")
		expires := flags.Duration("expires", 0, "how long the key works, such as 720h; 0 is until revoked")
		if err := flags.Parse(args[2:]); err != nil {
			return err
		}
		k := client.NewKey{Name: args[1], Scopes: strings.Split(*scopes, ","), Limits: *l}
		if *expires != 0 {
			k.ExpiresIn = expires.String()
		}
		made, err := c.CreateKey(ctx, *in, k)
		if err != nil {
			return err
		}
		fmt.Fprintln(os.Stderr, "Keep this key now: it is not shown again.")
		fmt.Println(made.Secret)
		return nil
	case "revoke":
		if len(args) != 2 {
			return errors.New("name the key's id: millctl key revoke <id>")
		}
		return c.RevokeKey(ctx, args[1])
	}
	return fmt.Errorf("no command key %q", args[0])
}

// webhook manages the project's webhooks, with an admin key.
func webhook(ctx context.Context, c *client.Client, args []string) error {
	switch {
	case len(args) == 1 && args[0] == "list":
		hooks, err := c.Webhooks(ctx)
		if err != nil {
			return err
		}
		w := table(os.Stdout)
		for _, h := range hooks {
			fmt.Fprintf(w, "%s\t%s\t%s\n", h.ID, h.URL, strings.Join(h.Events, ","))
		}
		return w.Flush()
	case len(args) >= 2 && args[0] == "create":
		flags := flag.NewFlagSet("webhook create", flag.ContinueOnError)
		events := flags.String("events", "job.succeeded,job.failed,run.succeeded,run.failed", "what to be told about")
		if err := flags.Parse(args[2:]); err != nil {
			return err
		}
		_, secret, err := c.CreateWebhook(ctx, args[1], strings.Split(*events, ","))
		if err != nil {
			return err
		}
		fmt.Fprintln(os.Stderr, "Requests are signed with this secret, which is not shown again.")
		fmt.Println(secret)
		return nil
	case len(args) == 2 && args[0] == "delete":
		return c.DeleteWebhook(ctx, args[1])
	case len(args) == 2 && args[0] == "deliveries":
		found, err := c.Deliveries(ctx, args[1])
		if err != nil {
			return err
		}
		w := table(os.Stdout)
		for _, d := range found {
			fmt.Fprintf(w, "%s\t%s\t%s\t%d attempts\t%s\n", d.CreatedAt.Format(time.RFC3339), d.Event, d.State, d.Attempts, d.LastError)
		}
		return w.Flush()
	}
	return errors.New("use `millctl webhook list`, `create <url> [-events a,b]`, `deliveries <id>` or `delete <id>`")
}

func auditLog(ctx context.Context, c *client.Client, args []string) error {
	flags := flag.NewFlagSet("audit", flag.ContinueOnError)
	n := flags.Int("n", 50, "how many lines, at most 200")
	if err := flags.Parse(args); err != nil {
		return err
	}
	events, err := c.Audit(ctx, 0, *n)
	if err != nil {
		return err
	}
	w := table(os.Stdout)
	for _, e := range events {
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\n", e.At.Format(time.RFC3339), e.Actor, e.Action, e.Target)
	}
	return w.Flush()
}
