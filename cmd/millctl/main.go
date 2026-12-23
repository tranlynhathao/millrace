// Command millctl stitches photos through a millrace server:
//
//	millctl -out pano.jpg left.jpg right.jpg
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"time"

	"github.com/google/uuid"

	"github.com/tranlynhathao/millrace/client"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "millctl:", err)
		os.Exit(1)
	}
}

func env(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

func run() error {
	server := flag.String("server", env("MILLRACE_SERVER", "http://localhost:58080"), "API address (MILLRACE_SERVER)")
	out := flag.String("out", "panorama.jpg", "where to write the panorama")
	version := flag.Int("version", 0, "engine version: 0 on the CPU, 1 to 5 on a GPU")
	mode := flag.String("mode", "whole", "whole, crop or fill")
	timeout := flag.Duration("timeout", 5*time.Minute, "how long to wait")
	flag.Usage = func() {
		fmt.Fprintf(flag.CommandLine.Output(), "usage: millctl [flags] left.jpg right.jpg [more.jpg ...]\n\nThe API key is read from MILLRACE_KEY.\n\n")
		flag.PrintDefaults()
	}
	flag.Parse()
	if flag.NArg() < 2 {
		flag.Usage()
		return fmt.Errorf("need at least two photos")
	}
	// A key on the command line would show in the process list.
	key := os.Getenv("MILLRACE_KEY")
	if key == "" {
		return fmt.Errorf("MILLRACE_KEY is not set")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	c := &client.Client{Server: *server, Key: key}
	keys, err := c.Upload(ctx, flag.Args()...)
	if err != nil {
		return err
	}
	job, err := c.Submit(ctx, uuid.NewString(), client.Request{Inputs: keys, Version: *version, Mode: *mode})
	if err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "job %s\n", job.ID)
	if job, err = c.Wait(ctx, job.ID, 500*time.Millisecond); err != nil {
		return err
	}
	if job.State != "succeeded" {
		return fmt.Errorf("%s: %s: %s", job.State, job.ErrorKind, job.Error)
	}
	f, err := os.Create(*out)
	if err != nil {
		return err
	}
	if err := c.Download(ctx, job, f); err != nil {
		f.Close()
		return err
	}
	fmt.Fprintf(os.Stderr, "%s after %s\n", *out, job.FinishedAt.Sub(job.CreatedAt).Round(time.Millisecond))
	return f.Close()
}
