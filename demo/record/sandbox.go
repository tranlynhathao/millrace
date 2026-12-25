package main

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/tranlynhathao/millrace/client"
)

// What the recording's agent sends: a sum it is allowed to make, and things it
// is not allowed to do.
const agentCode = `import csv, os, socket, sys

rows = list(csv.DictReader(open(sys.argv[1])))
mean = sum(float(r["litres_per_second"]) for r in rows) / len(rows)
open("report.txt", "w").write(f"{len(rows)} readings, mean {mean:.1f} l/s\n")

def attempt(what, do):
    try:
        do()
        print(f"{what}: done")
    except OSError as e:
        print(f"{what}: refused ({e.strerror})")

attempt("send the file away", lambda: socket.create_connection(("1.1.1.1", 443), 3))
attempt("reach the database", lambda: socket.create_connection(("postgres", 5432), 3))
attempt("read the worker's keys", lambda: open("/proc/1/environ").read())
print("secrets in my variables:", [k for k in os.environ if "KEY" in k or "DATABASE" in k])
`

// recordSandbox has an agent run its code over MCP, and keeps what came of it.
func recordSandbox(ctx context.Context, out string) error {
	person := &client.Client{Server: "http://localhost:58080", Key: "millrace-dev-key"}
	made, err := person.CreateKey(ctx, "", client.NewKey{Name: "coding agent", Scopes: []string{"submit", "read"}})
	if err != nil {
		return err
	}
	agent := &client.Client{Server: person.Server, Key: made.Secret}
	readings := filepath.Join(os.TempDir(), "readings.csv")
	if err := os.WriteFile(readings, []byte("hour,litres_per_second\n06:00,41.5\n09:00,44.0\n12:00,39.5\n15:00,43.0\n"), 0o600); err != nil {
		return err
	}
	files, err := agent.Upload(ctx, readings)
	if err != nil {
		return err
	}
	session, err := mcp.NewClient(&mcp.Implementation{Name: "recorder", Version: "1"}, nil).Connect(ctx,
		&mcp.StreamableClientTransport{Endpoint: person.Server + "/mcp",
			HTTPClient: &http.Client{Transport: bearer(made.Secret)}}, nil)
	if err != nil {
		return err
	}
	defer session.Close()
	got, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "run-python",
		Arguments: map[string]any{"code": agentCode, "files": []map[string]string{{"key": files[0]}}, "wait_seconds": 50}})
	if err != nil {
		return err
	}
	text, ok := got.Content[0].(*mcp.TextContent)
	if !ok || got.IsError {
		return fmt.Errorf("run-python: %+v", got.Content[0])
	}
	var answer struct{ Job string }
	if err := json.Unmarshal([]byte(text.Text), &answer); err != nil {
		return err
	}
	job, err := agent.Wait(ctx, answer.Job, 100*time.Millisecond)
	if err != nil {
		return err
	}
	if job.State != "succeeded" || len(job.Outputs) != 1 || job.FinishedAt == nil {
		return fmt.Errorf("job %s ended %s: %s", job.ID, job.State, job.Error)
	}
	var packed bytes.Buffer
	if err := agent.Download(ctx, job.Outputs[0], &packed); err != nil {
		return err
	}
	archive, err := zip.NewReader(bytes.NewReader(packed.Bytes()), int64(packed.Len()))
	if err != nil {
		return err
	}
	read := func(name string) (string, error) {
		f, err := archive.Open(name)
		if err != nil {
			return "", err
		}
		defer f.Close()
		b, err := io.ReadAll(f)
		return string(b), err
	}
	printed, err1 := read("output.txt")
	report, err2 := read("report.txt")
	if err := errors.Join(err1, err2); err != nil {
		return err
	}
	// The page says these were refused, so a recording that shows otherwise is none.
	if strings.Count(printed, ": refused (") != 3 || !strings.Contains(printed, "secrets in my variables: []") {
		return fmt.Errorf("the code was not held:\n%s", printed)
	}
	result := struct {
		Recorded time.Time `json:"recorded"`
		Machine  string    `json:"machine"`
		Code     string    `json:"code"`
		Printed  string    `json:"printed"`
		Report   string    `json:"report"`
		MS       int64     `json:"ms"`
	}{Recorded: time.Now().UTC().Truncate(time.Second), Machine: machine(), Code: agentCode, Printed: strings.TrimSpace(printed),
		Report: strings.TrimSpace(report), MS: job.FinishedAt.Sub(job.CreatedAt).Milliseconds()}
	log.Printf("done after %d ms:\n%s", result.MS, result.Printed)
	if err := os.MkdirAll(out, 0o755); err != nil {
		return err
	}
	return write(filepath.Join(out, "sandbox.json"), result)
}
