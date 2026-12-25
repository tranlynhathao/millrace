//go:build upgrade

// Package upgrade replaces the released service with this tree's while clients
// use it, puts the release back and upgrades again. No request may fail and
// every accepted job has to succeed. Run it with `make kind-upgrade`.
package upgrade

import (
	"context"
	"fmt"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/tranlynhathao/millrace/client"
)

func command(t *testing.T, name string, args ...string) string {
	t.Helper()
	out, err := exec.CommandContext(t.Context(), name, args...).CombinedOutput()
	if err != nil {
		t.Fatalf("%s %s: %v: %s", name, strings.Join(args, " "), err, out)
	}
	return strings.TrimSpace(string(out))
}

func images(t *testing.T) string {
	t.Helper()
	return command(t, "kubectl", "--context", "kind-millrace", "get", "deployment", "millrace-api", "millrace-pdf-text",
		"-o", "jsonpath={.items[*].spec.template.spec.containers[0].image}")
}

func TestUpgradeAndBackUnderLoad(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Minute)
	defer cancel()
	api := &client.Client{Server: "http://localhost:58180", Key: "millrace-dev-key"}

	var mu sync.Mutex
	var accepted, failed []string
	requests := 0
	said := func(what string, err error) {
		mu.Lock()
		defer mu.Unlock()
		requests++
		if err != nil && ctx.Err() == nil {
			failed = append(failed, fmt.Sprintf("%s %s: %v", time.Now().Format(time.TimeOnly), what, err))
		}
	}
	load, stop := context.WithCancel(ctx)
	defer stop()
	var clients sync.WaitGroup
	for range 2 {
		clients.Go(func() {
			for load.Err() == nil {
				keys, err := api.Upload(ctx, "../data/mill.pdf")
				said("upload", err)
				if err == nil {
					job, err := api.Submit(ctx, uuid.NewString(), client.Request{Tool: "pdf-text", Inputs: keys})
					said("submit", err)
					if err == nil {
						mu.Lock()
						accepted = append(accepted, job.ID)
						mu.Unlock()
						_, err = api.Get(ctx, job.ID)
						said("get", err)
					}
				}
				_, err = api.Tools(ctx)
				said("tools", err)
				time.Sleep(700 * time.Millisecond)
			}
		})
	}

	step := func(what string, args ...string) {
		time.Sleep(20 * time.Second)
		start := time.Now()
		command(t, "helm", append(args, "--kube-context", "kind-millrace", "--wait", "--timeout", "6m")...)
		mu.Lock()
		t.Logf("%s in %s; %d requests so far, %d failed; now %s", what, time.Since(start).Round(time.Second), requests, len(failed), images(t))
		mu.Unlock()
	}
	upgrade := []string{"upgrade", "millrace", "../../deploy/chart", "-f", "released.yaml", "-f", "built.yaml"}
	step("upgraded", upgrade...)
	if now := images(t); !strings.Contains(now, "millrace/api:dev") {
		t.Fatalf("not upgraded: %s", now)
	}
	step("rolled back", "rollback", "millrace", "1")
	if now := images(t); strings.Contains(now, ":dev") {
		t.Fatalf("not rolled back: %s", now)
	}
	step("upgraded again", upgrade...)
	time.Sleep(20 * time.Second)
	stop()
	clients.Wait()

	for _, id := range accepted {
		job, err := api.Wait(ctx, id, 200*time.Millisecond)
		if err != nil || job.State != "succeeded" {
			t.Errorf("job %s: %s %s %v", id, job.State, job.Error, err)
		}
	}
	t.Logf("%d requests, %d failed; %d jobs accepted", requests, len(failed), len(accepted))
	for _, f := range failed {
		t.Error(f)
	}
}
