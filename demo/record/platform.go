package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"slices"
	"strings"
	"time"
)

// A platform is where the service runs, asked for what the service cannot
// know itself: when its programs started and stopped.
type platform interface {
	// workers lists every worker of the recording and what happened around it.
	workers(ctx context.Context, r *recorder) ([]worker, []mark, error)
	logs(ctx context.Context, worker string, since time.Time) ([]line, error)
	// published tells when each job's message reached the queue.
	published(ctx context.Context) (map[string]time.Time, error)
}

// line is what the recording needs of a log line.
type line struct {
	Time  time.Time        `json:"time"`
	Msg   string           `json:"msg"`
	JobID string           `json:"job_id"`
	MS    map[string]int64 `json:"ms"`
}

const outbox = "SELECT job_id, to_char(published_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') FROM outbox WHERE published_at IS NOT NULL"

func command(ctx context.Context, name string, args ...string) ([]byte, error) {
	var stderr bytes.Buffer
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("%s %s: %w: %s", name, strings.Join(args, " "), err, stderr.String())
	}
	return out, nil
}

func parseLogs(out []byte, since time.Time) []line {
	var lines []line
	for scan := bufio.NewScanner(bytes.NewReader(out)); scan.Scan(); {
		var l line
		if json.Unmarshal(scan.Bytes(), &l) == nil && l.Time.After(since) {
			lines = append(lines, l)
		}
	}
	return lines
}

func parsePublished(out []byte) (map[string]time.Time, error) {
	times := map[string]time.Time{}
	for row := range strings.Lines(string(out)) {
		id, at, _ := strings.Cut(strings.TrimSpace(row), "|")
		t, err := time.Parse(time.RFC3339Nano, at)
		if err != nil {
			return nil, err
		}
		times[id] = t
	}
	return times, nil
}

// compose is the service as `make up` runs it.
type compose struct{}

type container struct {
	Name  string
	State struct {
		StartedAt, FinishedAt time.Time
		Running               bool
	}
}

func inspect(ctx context.Context, names ...string) ([]container, error) {
	out, err := command(ctx, "docker", append([]string{"inspect"}, names...)...)
	if err != nil {
		return nil, err
	}
	var found []container
	return found, json.Unmarshal(out, &found)
}

func (compose) workers(ctx context.Context, r *recorder) ([]worker, []mark, error) {
	out, err := command(ctx, "docker", "ps", "--all", "--quiet", "--filter", "label=com.docker.compose.project=millrace",
		"--filter", "label=com.docker.compose.service=worker")
	if err != nil {
		return nil, nil, err
	}
	found, err := inspect(ctx, append(strings.Fields(string(out)), "millrace-nats-1")...)
	if err != nil {
		return nil, nil, err
	}
	slices.SortFunc(found, func(a, b container) int { return strings.Compare(a.Name, b.Name) })
	var workers []worker
	var marks []mark
	for _, c := range found {
		down := c.State.FinishedAt.After(r.start) // and up again, or the recording would not have ended
		what := "worker"
		if c.Name == "/millrace-nats-1" {
			what = "queue"
		} else {
			w := worker{Name: strings.TrimPrefix(c.Name, "/"), Up: []span{{}}}
			if down {
				w.Up = []span{{To: r.at(c.State.FinishedAt)}, {From: r.at(c.State.StartedAt)}}
			}
			workers = append(workers, w)
		}
		if down {
			marks = append(marks, mark{r.at(c.State.FinishedAt), what + " down"}, mark{r.at(c.State.StartedAt), what + " up"})
		}
	}
	return workers, marks, nil
}

func (compose) logs(ctx context.Context, worker string, since time.Time) ([]line, error) {
	out, err := command(ctx, "docker", "logs", "--since", since.UTC().Format(time.RFC3339), worker)
	return parseLogs(out, since), err
}

func (compose) published(ctx context.Context) (map[string]time.Time, error) {
	out, err := command(ctx, "docker", "exec", "millrace-postgres-1", "psql", "-U", "millrace", "-Atc", outbox)
	if err != nil {
		return nil, err
	}
	return parsePublished(out)
}

// kind is the service as `make kind` runs it.
type kind struct{}

func kubectl(ctx context.Context, args ...string) ([]byte, error) {
	return command(ctx, "kubectl", append([]string{"--context", "kind-millrace"}, args...)...)
}

func (kind) workers(ctx context.Context, r *recorder) ([]worker, []mark, error) {
	out, err := kubectl(ctx, "get", "pods", "-l", "app.kubernetes.io/component=worker-cpu", "-o", "json")
	if err != nil {
		return nil, nil, err
	}
	var pods struct {
		Items []struct {
			Metadata struct{ Name string }
			Status   struct {
				ContainerStatuses []struct {
					State struct{ Running struct{ StartedAt time.Time } }
				}
			}
		}
	}
	if err := json.Unmarshal(out, &pods); err != nil {
		return nil, nil, err
	}
	var workers []worker
	var marks []mark
	for _, p := range pods.Items {
		if len(p.Status.ContainerStatuses) == 0 {
			continue
		}
		up := max(0, r.at(p.Status.ContainerStatuses[0].State.Running.StartedAt))
		workers = append(workers, worker{Name: p.Metadata.Name, Up: []span{{From: up}}})
		if up > 0 {
			marks = append(marks, mark{up, "worker added"})
		}
	}
	slices.SortFunc(workers, func(a, b worker) int { return int(a.Up[0].From - b.Up[0].From) })
	slices.SortFunc(marks, func(a, b mark) int { return int(a.At - b.At) })
	return workers, marks, nil
}

func (kind) logs(ctx context.Context, worker string, since time.Time) ([]line, error) {
	out, err := kubectl(ctx, "logs", worker, "--since-time", since.UTC().Format(time.RFC3339))
	return parseLogs(out, since), err
}

func (kind) published(ctx context.Context) (map[string]time.Time, error) {
	out, err := kubectl(ctx, "exec", "deployment/postgres", "--", "psql", "-U", "millrace", "-Atc", outbox)
	if err != nil {
		return nil, err
	}
	return parsePublished(out)
}
