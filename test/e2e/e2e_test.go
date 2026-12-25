//go:build e2e

// Package e2e checks a running deployment from the outside: `make up e2e`.
package e2e

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"image/jpeg"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/tranlynhathao/millrace/client"
)

func env(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

var api = &client.Client{
	Server: env("MILLRACE_SERVER", "http://localhost:58080"),
	Key:    env("MILLRACE_KEY", "millrace-dev-key"),
}

func photo(size, name string) string {
	return filepath.Join("..", "..", "tools", "panorama", "seam", "test-images", size, name)
}

func within(t *testing.T, d time.Duration) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), d)
	t.Cleanup(cancel)
	return ctx
}

func submitTo(ctx context.Context, t *testing.T, tool string, params map[string]any, files ...string) client.Job {
	t.Helper()
	keys, err := api.Upload(ctx, files...)
	if err != nil {
		t.Fatal(err)
	}
	job, err := api.Submit(ctx, uuid.NewString(), client.Request{Tool: tool, Params: params, Inputs: keys})
	if err != nil {
		t.Fatal(err)
	}
	return job
}

func submit(ctx context.Context, t *testing.T, mode string, photos ...string) client.Job {
	t.Helper()
	return submitTo(ctx, t, "panorama", map[string]any{"mode": mode}, photos...)
}

// download returns the only file a job made.
func download(ctx context.Context, t *testing.T, job client.Job, name string) []byte {
	t.Helper()
	if len(job.Outputs) != 1 || job.Outputs[0].Name != name {
		t.Fatalf("the job made %+v, want only %s", job.Outputs, name)
	}
	var buf bytes.Buffer
	if err := api.Download(ctx, job.Outputs[0], &buf); err != nil {
		t.Fatal(err)
	}
	if int64(buf.Len()) != job.Outputs[0].Bytes {
		t.Fatalf("got %d bytes of %d", buf.Len(), job.Outputs[0].Bytes)
	}
	return buf.Bytes()
}

func wait(ctx context.Context, t *testing.T, id string) client.Job {
	t.Helper()
	job, err := api.Wait(ctx, id, 200*time.Millisecond)
	if err != nil {
		t.Fatalf("job %s in state %q: %v", id, job.State, err)
	}
	return job
}

func status(t *testing.T, err error, want int) {
	t.Helper()
	var e *client.Error
	if !errors.As(err, &e) || e.Status != want {
		t.Fatalf("want status %d, got %v", want, err)
	}
}

func TestStitch(t *testing.T) {
	for _, c := range []struct {
		name, mode string
		photos     []string
	}{
		{"pair", "whole", []string{"img1.jpg", "img2.jpg"}},
		{"three photos cropped", "crop", []string{"img7.jpg", "img8.jpg", "img9.jpg"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			ctx := within(t, 2*time.Minute)
			var paths []string
			for _, p := range c.photos {
				paths = append(paths, photo("small", p))
			}
			job := wait(ctx, t, submit(ctx, t, c.mode, paths...).ID)
			if job.State != "succeeded" || job.Attempts != 1 {
				t.Fatalf("job ended %s after %d attempts: %s", job.State, job.Attempts, job.Error)
			}
			img, err := jpeg.Decode(bytes.NewReader(download(ctx, t, job, "panorama.jpg")))
			if err != nil {
				t.Fatal(err)
			}
			if b := img.Bounds(); b.Dx() <= b.Dy() {
				t.Fatalf("a panorama of %dx%d is not wide", b.Dx(), b.Dy())
			}
		})
	}
}

func TestPermanentFailuresAreNotRetried(t *testing.T) {
	notes := filepath.Join(t.TempDir(), "notes.txt")
	if err := os.WriteFile(notes, []byte("not a photo"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name, kind string
		photos     []string
	}{
		{"photos that do not overlap", "no_panorama", []string{photo("small", "img1.jpg"), photo("small", "img4.jpg")}},
		{"a file that is not a photo", "wrong_type", []string{photo("small", "img1.jpg"), notes}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			ctx := within(t, 2*time.Minute)
			job := wait(ctx, t, submit(ctx, t, "whole", c.photos...).ID)
			if job.State != "failed" || job.ErrorKind != c.kind || job.Attempts != 1 {
				t.Fatalf("got %s/%s after %d attempts, want failed/%s after 1", job.State, job.ErrorKind, job.Attempts, c.kind)
			}
			if strings.Contains(job.Error, "/work") || strings.Contains(job.Error, "/tmp") {
				t.Fatalf("the error shows a path on the worker: %s", job.Error)
			}
		})
	}
}

func TestIdempotency(t *testing.T) {
	ctx := within(t, time.Minute)
	keys, err := api.Upload(ctx, photo("small", "img1.jpg"), photo("small", "img2.jpg"))
	if err != nil {
		t.Fatal(err)
	}
	key := uuid.NewString()
	req := client.Request{Tool: "panorama", Inputs: keys}
	first, err := api.Submit(ctx, key, req)
	if err != nil {
		t.Fatal(err)
	}
	again, err := api.Submit(ctx, key, req)
	if err != nil || again.ID != first.ID {
		t.Fatalf("repeated request gave job %s, %v; want %s", again.ID, err, first.ID)
	}
	req.Params = map[string]any{"mode": "crop"}
	_, err = api.Submit(ctx, key, req)
	status(t, err, http.StatusUnprocessableEntity)
}

func TestRefusals(t *testing.T) {
	ctx := within(t, time.Minute)
	stranger := &client.Client{Server: api.Server, Key: "wrong"}
	_, err := stranger.Get(ctx, uuid.NewString())
	status(t, err, http.StatusUnauthorized)

	_, err = api.Get(ctx, uuid.NewString())
	status(t, err, http.StatusNotFound)

	keys, err := api.Upload(ctx, photo("small", "img1.jpg"), photo("small", "img2.jpg"))
	if err != nil {
		t.Fatal(err)
	}
	other := "uploads/" + uuid.NewString() + "/"
	for name, r := range map[string]client.Request{
		"someone else's files": {Tool: "panorama", Inputs: []string{other + "a", other + "b"}},
		"no such tool":         {Tool: "toaster", Inputs: keys},
		"no tool":              {Inputs: keys},
		"too few files":        {Tool: "panorama", Inputs: keys[:1]},
		"a wrong value":        {Tool: "panorama", Inputs: keys, Params: map[string]any{"mode": "zoom"}},
		"an unknown parameter": {Tool: "panorama", Inputs: keys, Params: map[string]any{"size": 3}},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := api.Submit(ctx, "", r)
			status(t, err, http.StatusUnprocessableEntity)
		})
	}
}

// The scene tool keeps its model in memory: only its first job may wait for it.
func TestScene(t *testing.T) {
	ctx := within(t, 4*time.Minute)
	job := submitTo(ctx, t, "scene", map[string]any{"points": 5000},
		photo("small", "img7.jpg"), photo("small", "img8.jpg"), photo("small", "img9.jpg"))
	if job = wait(ctx, t, job.ID); job.State != "succeeded" {
		t.Fatalf("job ended %s: %s", job.State, job.Error)
	}
	var result struct {
		Points  int
		Cameras []struct {
			LooksAlong [3]float64 `json:"looks_along"`
		}
	}
	if err := json.Unmarshal(job.Result, &result); err != nil {
		t.Fatal(err)
	}
	if result.Points != 5000 || len(result.Cameras) != 3 {
		t.Fatalf("got %s", job.Result)
	}
	// These photos were taken turning to the right.
	if c := result.Cameras; !(c[0].LooksAlong[0] < c[1].LooksAlong[0] && c[1].LooksAlong[0] < c[2].LooksAlong[0]) {
		t.Errorf("the cameras do not turn right: %+v", c)
	}
	glb := download(ctx, t, job, "scene.glb")
	if len(glb) < 5000*20 || string(glb[:4]) != "glTF" || int(binary.LittleEndian.Uint32(glb[8:])) != len(glb) {
		t.Fatalf("%d bytes starting with %q are not a glTF file", len(glb), glb[:4])
	}
}

// An agent finds the tools by itself, uses one, and cannot leave its folder.
func TestAgent(t *testing.T) {
	ctx := within(t, 4*time.Minute)
	bin := filepath.Join(t.TempDir(), "millctl")
	if out, err := exec.CommandContext(ctx, "go", "build", "-o", bin, "../../cmd/millctl").CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	folder := t.TempDir()
	for _, name := range []string{"img1.jpg", "img2.jpg"} {
		b, err := os.ReadFile(photo("small", name))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(folder, name), b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.Command(bin, "mcp", "-root", folder)
	cmd.Env = append(os.Environ(), "MILLRACE_SERVER="+api.Server, "MILLRACE_KEY="+api.Key)
	agent, err := mcp.NewClient(&mcp.Implementation{Name: "test"}, nil).Connect(ctx, &mcp.CommandTransport{Command: cmd}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer agent.Close()
	tools, err := agent.ListTools(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, tool := range tools.Tools {
		names = append(names, tool.Name)
	}
	if !slices.Contains(names, "panorama") || !slices.Contains(names, "scene") {
		t.Fatalf("the agent sees %v", names)
	}
	ask := func(files ...string) (string, bool) {
		t.Helper()
		got, err := agent.CallTool(ctx, &mcp.CallToolParams{Name: "panorama",
			Arguments: map[string]any{"files": files, "folder": "made/here", "mode": "crop"}})
		if err != nil {
			t.Fatal(err)
		}
		return got.Content[0].(*mcp.TextContent).Text, got.IsError
	}
	if text, failed := ask("img1.jpg", filepath.Join(folder, "img2.jpg")); failed {
		t.Fatal(text)
	}
	if _, err := os.Stat(filepath.Join(folder, "made/here/panorama.jpg")); err != nil {
		t.Fatal(err)
	}
	outside, err := filepath.Abs(photo("small", "img1.jpg"))
	if err != nil {
		t.Fatal(err)
	}
	if text, failed := ask(outside, "img2.jpg"); !failed {
		t.Fatalf("read a file outside its folder: %s", text)
	}
}

// Whatever a tool's program does, it must not get the keys its worker holds.
func TestToolsCannotReadTheWorkersKeys(t *testing.T) {
	if os.Getenv("E2E_COMPOSE") == "" {
		t.Skip("E2E_COMPOSE is not set")
	}
	out, err := exec.CommandContext(t.Context(), "docker", "exec", "millrace-scene-1", "python", "-u", "-c",
		"import os; print(os.getuid()); open('/proc/1/environ').read()").CombinedOutput()
	if err == nil || !strings.HasPrefix(string(out), "65532\n") || !strings.Contains(string(out), "PermissionError") {
		t.Fatalf("a program with the worker's user got %v: %s", err, out)
	}
}

// TestWorkerKilled kills a worker with SIGKILL in the middle of a job. The
// job must still finish, on another attempt. It needs compose.
func TestWorkerKilled(t *testing.T) {
	if os.Getenv("E2E_COMPOSE") == "" {
		t.Skip("E2E_COMPOSE is not set")
	}
	ctx := within(t, 4*time.Minute)
	job := submit(ctx, t, "whole", photo("large", "img1.jpg"), photo("large", "img2.jpg"))
	for job.State != "running" {
		if job.Done() {
			t.Fatalf("job ended %s before its worker could be killed", job.State)
		}
		time.Sleep(50 * time.Millisecond)
		var err error
		if job, err = api.Get(ctx, job.ID); err != nil {
			t.Fatal(err)
		}
	}
	// A worker's id starts with its container's hostname.
	container, _, _ := strings.Cut(job.Worker, "-")
	if out, err := exec.CommandContext(ctx, "docker", "kill", "-s", "KILL", container).CombinedOutput(); err != nil {
		t.Fatalf("docker kill: %v: %s", err, out)
	}
	t.Cleanup(func() { _ = exec.Command("docker", "start", container).Run() })
	killed := time.Now()
	done := wait(ctx, t, job.ID)
	if done.State != "succeeded" || done.Attempts != 2 || done.Worker == job.Worker {
		t.Fatalf("got %s after %d attempts on %s, want succeeded after 2 on another worker", done.State, done.Attempts, done.Worker)
	}
	// The lease of 30 s and the job itself; waiting for a second lease would take 60 s.
	recovered := time.Since(killed).Round(100 * time.Millisecond)
	if recovered > 50*time.Second {
		t.Fatalf("recovered only %s after the kill", recovered)
	}
	t.Logf("recovered %s after the kill", recovered)
}

func TestQueueOutage(t *testing.T) {
	if os.Getenv("E2E_COMPOSE") == "" {
		t.Skip("E2E_COMPOSE is not set")
	}
	ctx := within(t, 2*time.Minute)
	docker := func(args ...string) {
		t.Helper()
		if out, err := exec.Command("docker", args...).CombinedOutput(); err != nil {
			t.Fatalf("docker %v: %v: %s", args, err, out)
		}
	}
	const queue = "millrace-nats-1"
	docker("stop", queue)
	t.Cleanup(func() { docker("start", queue) })

	resp, err := http.Get(api.Server + "/readyz")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var ready map[string]string
	if err := json.NewDecoder(resp.Body).Decode(&ready); err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK || ready["queue"] != "unavailable" || ready["database"] != "ok" {
		t.Fatalf("got %d %v, want 200 with only the queue unavailable and no reason given", resp.StatusCode, ready)
	}

	job := submit(ctx, t, "whole", photo("small", "img1.jpg"), photo("small", "img2.jpg"))
	time.Sleep(2 * time.Second)
	if job, err = api.Get(ctx, job.ID); err != nil || job.State != "queued" {
		t.Fatalf("got %s, %v without a queue, want queued", job.State, err)
	}
	docker("start", queue)
	back := time.Now()
	if done := wait(ctx, t, job.ID); done.State != "succeeded" {
		t.Fatalf("got %s (%s), want succeeded", done.State, done.Error)
	}
	t.Logf("finished %s after the queue came back", time.Since(back).Round(100*time.Millisecond))
}

// A job's trace is one chain, from the request through the queue to each step of the worker.
func TestTrace(t *testing.T) {
	jaeger := os.Getenv("E2E_TRACES")
	if jaeger == "" {
		t.Skip("E2E_TRACES is not set")
	}
	ctx := within(t, 2*time.Minute)
	started := time.Now()
	job := submit(ctx, t, "whole", photo("small", "img1.jpg"), photo("small", "img2.jpg"))
	wait(ctx, t, job.ID)
	want := map[string]string{"POST /v1/jobs": "", "publish": "POST /v1/jobs", "attempt": "publish",
		"download": "attempt", "run": "attempt", "upload": "attempt"}
	var got map[string]string
	for !maps.Equal(got, want) { // spans are sent in batches, a few seconds after they end
		select {
		case <-ctx.Done():
			t.Fatalf("got spans and parents %v, want %v", got, want)
		case <-time.After(500 * time.Millisecond):
		}
		got = spans(t, jaeger, started, job.ID)
	}
}

// spans maps the name of each span in a job's trace to the name of its parent.
func spans(t *testing.T, jaeger string, since time.Time, jobID string) map[string]string {
	t.Helper()
	query := url.Values{
		"query.service_name":   {"millrace-worker"},
		"query.num_traces":     {"50"},
		"query.start_time_min": {since.Add(-time.Second).UTC().Format(time.RFC3339)},
		"query.start_time_max": {time.Now().Add(time.Minute).UTC().Format(time.RFC3339)},
	}
	resp, err := http.Get(jaeger + "/api/v3/traces?" + query.Encode())
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	type span struct {
		TraceID, SpanID, ParentSpanID, Name string
		Attributes                          []struct {
			Key   string
			Value struct{ StringValue string }
		}
	}
	names, traces, trace := map[string]string{}, map[string][]span{}, ""
	for dec := json.NewDecoder(resp.Body); ; {
		var chunk struct {
			Result struct {
				ResourceSpans []struct{ ScopeSpans []struct{ Spans []span } }
			}
		}
		if err := dec.Decode(&chunk); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatalf("jaeger answered %d: %v", resp.StatusCode, err)
		}
		for _, resource := range chunk.Result.ResourceSpans {
			for _, scope := range resource.ScopeSpans {
				for _, s := range scope.Spans {
					names[s.SpanID] = s.Name
					traces[s.TraceID] = append(traces[s.TraceID], s)
					for _, a := range s.Attributes {
						if a.Key == "job.id" && a.Value.StringValue == jobID {
							trace = s.TraceID
						}
					}
				}
			}
		}
	}
	parents := map[string]string{}
	for _, s := range traces[trace] {
		parents[s.Name] = names[s.ParentSpanID]
	}
	return parents
}

func TestWorkersScale(t *testing.T) {
	if os.Getenv("E2E_KUBE") == "" {
		t.Skip("E2E_KUBE is not set")
	}
	ctx := within(t, 8*time.Minute)
	workers := func() int {
		t.Helper()
		out, err := exec.CommandContext(ctx, "kubectl", "--context", "kind-millrace", "get", "deployment",
			"millrace-panorama", "-o", "jsonpath={.status.readyReplicas}").Output()
		if err != nil {
			t.Fatalf("kubectl: %v", err)
		}
		n, _ := strconv.Atoi(string(out)) // empty means none
		return n
	}
	before := workers()
	submitted := time.Now()
	var queued []client.Job
	// A job takes some seconds and the autoscaler looks every 15: the queue has to
	// outlast several looks, or one worker empties it before there is a second.
	for range 18 {
		queued = append(queued, submit(ctx, t, "whole", photo("large", "img1.jpg"), photo("large", "img2.jpg")))
	}
	for workers() <= before {
		if ctx.Err() != nil {
			t.Fatalf("still %d workers with %d jobs submitted", before, len(queued))
		}
		time.Sleep(time.Second)
	}
	t.Logf("from %d to %d workers after %s", before, workers(), time.Since(submitted).Round(time.Second))
	for _, job := range queued {
		if done := wait(ctx, t, job.ID); done.State != "succeeded" {
			t.Fatalf("got %s (%s), want succeeded", done.State, done.Error)
		}
	}
}

type bearer struct{}

func (bearer) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+api.Key)
	return http.DefaultTransport.RoundTrip(r)
}

// An agent that reaches the API over HTTP sends its files in the call and gets
// links to what was made.
func TestAgentOverHTTP(t *testing.T) {
	ctx := within(t, 3*time.Minute)
	session, err := mcp.NewClient(&mcp.Implementation{Name: "test"}, nil).Connect(ctx, &mcp.StreamableClientTransport{
		Endpoint: api.Server + "/mcp", HTTPClient: &http.Client{Transport: bearer{}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	var files []any
	for _, name := range []string{"img1.jpg", "img2.jpg"} {
		b, err := os.ReadFile(photo("small", name))
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, map[string]any{"base64": base64.StdEncoding.EncodeToString(b)})
	}
	got, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "panorama",
		Arguments: map[string]any{"files": files, "mode": "crop", "wait_seconds": 150}})
	if err != nil {
		t.Fatal(err)
	}
	text := got.Content[0].(*mcp.TextContent).Text
	var made struct {
		State   string
		Outputs []client.Output
	}
	if err := json.Unmarshal([]byte(text), &made); err != nil || got.IsError || made.State != "succeeded" || len(made.Outputs) != 1 {
		t.Fatalf("the agent got %s (%v)", text, err)
	}
	var picture bytes.Buffer
	if err := api.Download(ctx, made.Outputs[0], &picture); err != nil {
		t.Fatal(err)
	}
	if _, err := jpeg.Decode(&picture); err != nil {
		t.Fatal(err)
	}
}
