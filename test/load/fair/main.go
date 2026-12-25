// Command fair measures how long one team's job waits behind another team's
// queue: project A submits many stitching jobs at once, then project B submits
// one. It writes down when every job was created, started and finished.
//
//	make up && go run ./test/load/fair -out fair.json
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/tranlynhathao/millrace/client"
)

// Span is one job, in milliseconds from the moment B's job was submitted.
type Span struct {
	Project  string `json:"p"`
	Created  int64  `json:"c"`
	Started  int64  `json:"s"`
	Finished int64  `json:"f"`
}

// Result is one measurement.
type Result struct {
	Recorded time.Time `json:"recorded"`
	// Cores of the machine that ran the service and this program.
	Cores int    `json:"cores"`
	Tool  string `json:"tool"`
	Bulk  int    `json:"bulk"`
	// BSeconds is B's job from submission to success, AheadOfB how many of A's
	// jobs finished in that time, AllSeconds A's whole queue.
	BSeconds   float64 `json:"b_seconds"`
	AheadOfB   int     `json:"a_finished_while_b_waited"`
	AllSeconds float64 `json:"all_seconds"`
	Jobs       []Span  `json:"jobs"`
}

func main() {
	server := flag.String("server", "http://localhost:58080", "the service")
	bulk := flag.Int("bulk", 200, "A's jobs")
	out := flag.String("out", "fair.json", "where to write the result")
	photos := flag.String("photos", "tools/panorama/seam/test-images/small", "two overlapping photos")
	flag.Parse()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	result, err := measure(ctx, *server, *bulk, *photos)
	if err != nil {
		log.Fatal(err)
	}
	b, err := json.Marshal(result)
	if err != nil {
		log.Fatal(err)
	}
	if err := os.WriteFile(*out, b, 0o644); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("B's job took %.2f s; %d of A's %d jobs finished while it waited; A's queue took %.1f s\n",
		result.BSeconds, result.AheadOfB, result.Bulk, result.AllSeconds)
}

// team makes a project with a key of its own.
func team(ctx context.Context, server, name string) (*client.Client, error) {
	key := os.Getenv("MILLRACE_OPERATOR_KEY")
	if key == "" {
		key = "millrace-dev-operator-key" // of `make up`
	}
	operator := &client.Client{Server: server, Key: key}
	name += "-" + uuid.NewString()[:8]
	if _, err := operator.CreateProject(ctx, name, client.Limits{}); err != nil {
		return nil, err
	}
	made, err := operator.CreateKey(ctx, name, client.NewKey{Name: "fair", Scopes: []string{"submit", "read"}})
	return &client.Client{Server: server, Key: made.Secret}, err
}

func measure(ctx context.Context, server string, bulk int, photos string) (Result, error) {
	result := Result{Recorded: time.Now().UTC().Truncate(time.Second), Cores: runtime.NumCPU(), Tool: "panorama", Bulk: bulk}
	clients, requests := [2]*client.Client{}, [2]client.Request{}
	for i, name := range []string{"team-a", "team-b"} {
		c, err := team(ctx, server, name)
		if err != nil {
			return result, err
		}
		keys, err := c.Upload(ctx, filepath.Join(photos, "img1.jpg"), filepath.Join(photos, "img2.jpg"))
		if err != nil {
			return result, err
		}
		clients[i], requests[i] = c, client.Request{Tool: "panorama", Params: map[string]any{"mode": "whole"}, Inputs: keys}
	}
	a, b := clients[0], clients[1]

	var wg sync.WaitGroup
	errs := make(chan error, bulk)
	slots := make(chan struct{}, 16)
	for range bulk {
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			if _, err := a.Submit(ctx, uuid.NewString(), requests[0]); err != nil {
				errs <- err
			}
		})
	}
	wg.Wait()
	if len(errs) > 0 {
		return result, <-errs
	}
	one, err := b.Submit(ctx, uuid.NewString(), requests[1])
	if err != nil {
		return result, err
	}
	one, err = b.Wait(ctx, one.ID, 50*time.Millisecond)
	if err != nil {
		return result, err
	}
	var all []client.Job
	for {
		if all, err = a.Jobs(ctx, "", "", bulk); err != nil {
			return result, err
		}
		if len(all) == bulk && !slices.ContainsFunc(all, func(j client.Job) bool { return !j.Done() }) {
			break
		}
		select {
		case <-ctx.Done():
			return result, ctx.Err()
		case <-time.After(time.Second):
		}
	}

	zero := one.CreatedAt
	for i, j := range append(all, one) {
		if j.State != "succeeded" || j.StartedAt == nil || j.FinishedAt == nil {
			return result, fmt.Errorf("job %s ended %s: %s", j.ID, j.State, j.Error)
		}
		span := Span{"a", j.CreatedAt.Sub(zero).Milliseconds(), j.StartedAt.Sub(zero).Milliseconds(),
			j.FinishedAt.Sub(zero).Milliseconds()}
		if i == len(all) {
			span.Project = "b"
		} else if j.FinishedAt.After(zero) && j.FinishedAt.Before(*one.FinishedAt) {
			result.AheadOfB++
		}
		result.Jobs = append(result.Jobs, span)
		result.AllSeconds = max(result.AllSeconds, float64(span.Finished)/1000)
	}
	result.BSeconds = one.FinishedAt.Sub(zero).Seconds()
	slices.SortFunc(result.Jobs, func(x, y Span) int { return int(x.Created - y.Created) })
	return result, nil
}
