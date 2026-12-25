package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/tranlynhathao/millrace/client"
)

const scheduleUsage = `use one of
  millctl schedule create <name> -cron "0 6 * * *" [-tz Europe/London] (-tool t | -pipeline p)
          [-param name=value] [-skip-if-running] file ...
  millctl schedule list
  millctl schedule show <name>      what it did and when it runs next
  millctl schedule pause | resume | delete <name>`

// schedules manages what runs by the clock.
func schedules(ctx context.Context, c *client.Client, args []string) error {
	switch {
	case len(args) == 1 && args[0] == "list":
		found, err := c.Schedules(ctx)
		if err != nil {
			return err
		}
		w := table(os.Stdout)
		fmt.Fprintln(w, "NAME\tCRON\tTIME ZONE\tSTARTS\tNEXT\tLAST")
		for _, s := range found {
			fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\n", s.Name, s.Cron, s.Timezone, starts(s), next(s), outcome(s.Last))
		}
		return w.Flush()
	case len(args) == 2 && args[0] == "show":
		s, err := c.Schedule(ctx, args[1])
		if err != nil {
			return err
		}
		fmt.Printf("%s: %q in %s, starts %s\n", s.Name, s.Cron, s.Timezone, starts(s))
		if s.Paused {
			fmt.Println("paused")
		}
		zone, err := time.LoadLocation(s.Timezone)
		if err != nil {
			zone = time.UTC
		}
		for _, at := range s.Upcoming {
			fmt.Println("next ", at.In(zone).Format("Mon 2006-01-02 15:04 MST"))
		}
		w := table(os.Stdout)
		for _, f := range s.Firings {
			missed := ""
			if f.Missed > 0 {
				missed = fmt.Sprintf("stands for %d missed", f.Missed)
			}
			fmt.Fprintf(w, "%s\t%s\t%s%s\t%s\n", f.DueAt.In(zone).Format("2006-01-02 15:04 MST"), outcome(&f),
				f.Job, f.Run, strings.TrimSpace(missed+" "+f.Message))
		}
		return w.Flush()
	case len(args) == 2 && args[0] == "pause":
		return c.PauseSchedule(ctx, args[1])
	case len(args) == 2 && args[0] == "resume":
		return c.ResumeSchedule(ctx, args[1])
	case len(args) == 2 && args[0] == "delete":
		return c.DeleteSchedule(ctx, args[1])
	case len(args) >= 2 && args[0] == "create" && !strings.HasPrefix(args[1], "-"):
		return createSchedule(ctx, c, args[1], args[2:])
	}
	return errors.New(scheduleUsage)
}

func createSchedule(ctx context.Context, c *client.Client, name string, args []string) error {
	n := client.NewSchedule{Name: name, Params: map[string]any{}}
	flags := flag.NewFlagSet("schedule create", flag.ContinueOnError)
	flags.StringVar(&n.Cron, "cron", "", "minute hour day month weekday, or @hourly, @daily, @weekly, @monthly")
	flags.StringVar(&n.Timezone, "tz", "UTC", "time zone the cron is read in")
	flags.StringVar(&n.Tool, "tool", "", "the tool to start")
	flags.StringVar(&n.Pipeline, "pipeline", "", "the pipeline to run")
	flags.BoolVar(&n.SkipIfRunning, "skip-if-running", false, "leave a moment out while the start before it runs")
	flags.Func("param", "a parameter, name=value; repeat for more", param(n.Params))
	if err := flags.Parse(args); err != nil {
		return err
	}
	if n.Cron == "" || (n.Tool == "") == (n.Pipeline == "") {
		return errors.New(scheduleUsage)
	}
	var err error
	if flags.NArg() > 0 {
		if n.Inputs, err = c.Upload(ctx, flags.Args()...); err != nil {
			return err
		}
	}
	made, err := c.CreateSchedule(ctx, n)
	if err != nil {
		return err
	}
	fmt.Printf("%s runs next at %s\n", made.Name, next(made))
	return nil
}

func starts(s client.Schedule) string {
	if s.Pipeline != "" {
		return "pipeline " + s.Pipeline
	}
	return s.Tool
}

func next(s client.Schedule) string {
	if s.NextAt == nil {
		return "paused"
	}
	zone, err := time.LoadLocation(s.Timezone)
	if err != nil {
		zone = time.UTC
	}
	return s.NextAt.In(zone).Format("2006-01-02 15:04 MST")
}

// outcome is what became of a moment: what was started and how it stands.
func outcome(f *client.Firing) string {
	switch {
	case f == nil:
		return "-"
	case slices.Contains([]string{"skipped", "failed"}, f.Outcome):
		return f.Outcome
	}
	return f.State
}
