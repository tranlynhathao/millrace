package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"sigs.k8s.io/yaml"

	"github.com/tranlynhathao/millrace/client"
)

// How long the recording lets the run wait before it says yes.
const readingTime = 4 * time.Second

type approvalStep struct {
	ID   string `json:"id"`
	Tool string `json:"tool,omitempty"` // none for the step a person decides
	From int64  `json:"from"`
	To   int64  `json:"to"`
}

type bearer string

func (b bearer) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+string(b))
	return http.DefaultTransport.RoundTrip(r)
}

// recordApproval has an agent run examples/index.yaml over MCP with a key that
// cannot approve, then approves with one that can.
func recordApproval(ctx context.Context, out string) error {
	person := &client.Client{Server: "http://localhost:58080", Key: "millrace-dev-key"}
	source, err := os.ReadFile("examples/index.yaml")
	if err != nil {
		return err
	}
	manifest, err := yaml.YAMLToJSONStrict(source)
	if err != nil {
		return err
	}
	if _, err := person.ApplyPipeline(ctx, manifest); err != nil {
		return err
	}
	made, err := person.CreateKey(ctx, "", client.NewKey{Name: "agent", Scopes: []string{"submit", "read"}})
	if err != nil {
		return err
	}
	agent := &client.Client{Server: person.Server, Key: made.Secret}
	files, err := agent.Upload(ctx, filepath.Join("test", "data", "mill.pdf"))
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

	var answer struct {
		Run        string   `json:"run"`
		State      string   `json:"state"`
		WaitingFor []string `json:"waiting_for"`
	}
	call := func(tool string, args map[string]any) error {
		got, err := session.CallTool(ctx, &mcp.CallToolParams{Name: tool, Arguments: args})
		if err != nil {
			return err
		}
		text, ok := got.Content[0].(*mcp.TextContent)
		if !ok || got.IsError {
			return fmt.Errorf("%s: %+v", tool, got.Content[0])
		}
		return json.Unmarshal([]byte(text.Text), &answer)
	}
	if err := call("pipeline_run", map[string]any{"pipeline": "index", "files": files}); err != nil {
		return err
	}
	for len(answer.WaitingFor) == 0 {
		if answer.State != "running" || ctx.Err() != nil {
			return fmt.Errorf("run %s is %s and waits for nobody", answer.Run, answer.State)
		}
		time.Sleep(100 * time.Millisecond)
		if err := call("pipeline_status", map[string]any{"id": answer.Run}); err != nil {
			return err
		}
	}
	waits := answer.WaitingFor[0]

	// The agent's own key cannot say yes.
	_, err = agent.Decide(ctx, answer.Run, "check", true, "")
	var refused *client.Error
	if !errors.As(err, &refused) || refused.Status != http.StatusForbidden {
		return fmt.Errorf("the agent's key was not refused: %v", err)
	}

	waiting, err := person.GetRun(ctx, answer.Run)
	if err != nil {
		return err
	}
	var text bytes.Buffer
	for _, s := range waiting.Steps {
		if s.ID != "text" {
			continue
		}
		job, err := person.Get(ctx, s.Job)
		if err != nil {
			return err
		}
		if err := person.Download(ctx, job.Outputs[0], &text); err != nil {
			return err
		}
	}
	time.Sleep(readingTime)
	if _, err := person.Decide(ctx, answer.Run, "check", true, "The text reads well."); err != nil {
		return err
	}
	done, err := person.WaitRun(ctx, answer.Run, 100*time.Millisecond)
	if err != nil {
		return err
	}
	if done.State != "succeeded" || done.FinishedAt == nil || len(done.Outputs) != 2 {
		return fmt.Errorf("run %s ended %s with %d files", done.ID, done.State, len(done.Outputs))
	}

	since := func(t *time.Time) int64 {
		if t == nil {
			return 0
		}
		return max(0, t.Sub(done.CreatedAt).Milliseconds())
	}
	result := struct {
		Recorded time.Time      `json:"recorded"`
		Machine  string         `json:"machine"`
		Message  string         `json:"message"`
		Told     string         `json:"told"`    // what the agent read
		Refused  string         `json:"refused"` // what its yes got
		Comment  string         `json:"comment"`
		Text     string         `json:"text"`
		MS       int64          `json:"ms"`
		Steps    []approvalStep `json:"steps"`
	}{Recorded: time.Now().UTC().Truncate(time.Second), Machine: machine(), Told: waits,
		Refused: refused.Error(), Text: strings.TrimSpace(text.String()), MS: since(done.FinishedAt)}
	for _, s := range done.Steps {
		if a := s.Approval; a != nil {
			result.Message, result.Comment = a.Message, a.Comment
		}
		result.Steps = append(result.Steps, approvalStep{s.ID, s.Tool, since(s.StartedAt), since(s.FinishedAt)})
	}
	log.Printf("approved after %d ms, done after %d ms", result.Steps[1].To-result.Steps[1].From, result.MS)
	if err := os.MkdirAll(out, 0o755); err != nil {
		return err
	}
	return write(filepath.Join(out, "approval.json"), result)
}
