package api_test

import (
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/tranlynhathao/millrace/internal/jobs"
	"github.com/tranlynhathao/millrace/internal/store"
)

type withKey string

func (k withKey) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+string(k))
	return http.DefaultTransport.RoundTrip(r)
}

// agent connects the SDK's own client to /mcp with a key.
func (s *server) agent(key string, progress chan<- string) (*mcp.ClientSession, error) {
	client := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1"}, &mcp.ClientOptions{
		ProgressNotificationHandler: func(_ context.Context, r *mcp.ProgressNotificationClientRequest) {
			select {
			case progress <- r.Params.Message:
			default:
			}
		}})
	session, err := client.Connect(s.t.Context(), &mcp.StreamableClientTransport{
		Endpoint: s.url + "/mcp", HTTPClient: &http.Client{Transport: withKey(key)}}, nil)
	if err == nil {
		s.t.Cleanup(func() { _ = session.Close() })
	}
	return session, err
}

func (s *server) mustAgent(key string, progress chan<- string) *mcp.ClientSession {
	s.t.Helper()
	session, err := s.agent(key, progress)
	if err != nil {
		s.t.Fatal(err)
	}
	return session
}

func offered(t *testing.T, session *mcp.ClientSession) []string {
	t.Helper()
	got, err := session.ListTools(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	names := []string{}
	for _, tool := range got.Tools {
		names = append(names, tool.Name)
	}
	slices.Sort(names)
	return names
}

type state struct {
	Job     uuid.UUID
	State   jobs.State
	Outputs []struct{ Name, Text string }
	Jobs    []struct{ Job uuid.UUID }
}

func ask(t *testing.T, session *mcp.ClientSession, name string, args map[string]any) (state, string, bool) {
	t.Helper()
	params := &mcp.CallToolParams{Name: name, Arguments: args}
	params.SetProgressToken("p")
	got, err := session.CallTool(t.Context(), params)
	if err != nil {
		t.Fatal(err)
	}
	text := got.Content[0].(*mcp.TextContent).Text
	var out state
	if !got.IsError {
		if err := json.Unmarshal([]byte(text), &out); err != nil {
			t.Fatal(err)
		}
	}
	return out, text, got.IsError
}

// finish plays the worker: it runs the job and writes what the tool would.
func (s *server) finish(id uuid.UUID, text string) {
	s.t.Helper()
	job, claimed, err := s.store.Claim(s.t.Context(), id, "w", 1, time.Minute)
	if err != nil || !claimed {
		s.t.Fatalf("claim %v: %v %v", id, claimed, err)
	}
	key := "results/" + id.String() + "/1/out.txt"
	_ = s.files.Put(s.t.Context(), key, []byte(text))
	if _, err := s.store.Succeed(s.t.Context(), id, job.Epoch, store.Done{
		Outputs: []jobs.Output{{Name: "out.txt", Type: "text/plain", Bytes: int64(len(text)), Key: key}}}); err != nil {
		s.t.Fatal(err)
	}
}

func TestAgentsSeeWhatTheirKeyAllows(t *testing.T) {
	s := start(t)
	owner := s.project("alpha", `{}`)
	s.register("name: secret\nrevision: 1\ndescription: For beta.\nprojects: [beta]\ninputs: {description: A file., min: 1, max: 1, types: []}\nrun: {command: [cp]}\n")
	for scopes, want := range map[string][]string{
		`["submit","read","admin"]`: {"copy", "job", "jobs", "upload"},
		`["read"]`:                  {"job", "jobs"},
		`["submit"]`:                {"copy", "upload"},
		`["admin"]`:                 {},
	} {
		k := s.key("alpha", `{"name":"k","scopes":`+scopes+`}`)
		if got := offered(t, s.mustAgent(k.Secret, nil)); !slices.Equal(got, want) {
			t.Errorf("a key with %s sees %v, want %v", scopes, got, want)
		}
	}
	if _, err := s.agent("not-a-key", nil); err == nil {
		t.Error("an unknown key connected")
	}
	reader := s.mustAgent(s.key("alpha", `{"name":"r","scopes":["read"]}`).Secret, nil)
	if _, err := reader.CallTool(t.Context(), &mcp.CallToolParams{Name: "copy",
		Arguments: map[string]any{"files": []any{map[string]any{"text": "x"}}}}); err == nil {
		t.Error("a key that may only read ran a tool")
	}
	// Another project's job is as unknown as any.
	other := s.project("gamma", `{}`)
	theirs, _, _ := ask(t, s.mustAgent(other.Secret, nil), "copy",
		map[string]any{"files": []any{map[string]any{"text": "x"}}, "wait_seconds": 0})
	_, hidden, _ := ask(t, s.mustAgent(owner.Secret, nil), "job", map[string]any{"id": theirs.Job.String()})
	_, missing, failed := ask(t, s.mustAgent(owner.Secret, nil), "job", map[string]any{"id": uuid.NewString()})
	if !failed || hidden != missing {
		t.Errorf("another project's job answers %q, a missing one %q", hidden, missing)
	}
}

func TestAgentFollowsAJobAndPicksItUpAgain(t *testing.T) {
	s := start(t)
	k := s.project("alpha", `{}`)
	progress := make(chan string, 16)
	session := s.mustAgent(k.Secret, progress)
	args := map[string]any{"files": []any{map[string]any{"text": "hello"}}, "idempotency_key": "one"}

	// While the call waits, the agent hears where its job is, and gets the result.
	type reply struct {
		state state
		bad   bool
	}
	done := make(chan reply, 1)
	go func() {
		out, _, bad := ask(t, session, "copy", args)
		done <- reply{out, bad}
	}()
	var said string
	select {
	case said = <-progress:
	case <-time.After(10 * time.Second):
		t.Fatal("no progress")
	}
	id, err := uuid.Parse(strings.Fields(said)[1])
	if err != nil || !strings.HasSuffix(said, "is queued") {
		t.Fatalf("progress said %q", said)
	}
	s.finish(id, "HELLO")
	got := <-done
	if got.bad || got.state.State != jobs.Succeeded || len(got.state.Outputs) != 1 || got.state.Outputs[0].Text != "HELLO" {
		t.Fatalf("got %+v", got)
	}
	// Asking again is the same job, not another one.
	if again, _, _ := ask(t, session, "copy", args); again.Job != id {
		t.Errorf("the same request made job %s, then %s", id, again.Job)
	}

	// A client that goes away in the middle loses nothing.
	leave, cancel := context.WithCancel(t.Context())
	gone := make(chan error, 1)
	for len(progress) > 0 {
		<-progress
	}
	go func() {
		params := &mcp.CallToolParams{Name: "copy", Arguments: map[string]any{"files": []any{map[string]any{"text": "later"}}}}
		params.SetProgressToken("q")
		_, err := session.CallTool(leave, params)
		gone <- err
	}()
	select {
	case said = <-progress:
	case <-time.After(10 * time.Second):
		t.Fatal("no progress")
	}
	cancel()
	if err := <-gone; err == nil {
		t.Fatal("the cancelled call returned a result")
	}
	_ = session.Close()

	next := s.mustAgent(k.Secret, nil)
	found, _, _ := ask(t, next, "jobs", map[string]any{"state": "queued"})
	if len(found.Jobs) != 1 || !strings.Contains(said, found.Jobs[0].Job.String()) {
		t.Fatalf("jobs gave %+v after %q", found.Jobs, said)
	}
	s.finish(found.Jobs[0].Job, "LATER")
	back, _, _ := ask(t, next, "job", map[string]any{"id": found.Jobs[0].Job.String()})
	if back.State != jobs.Succeeded || back.Outputs[0].Text != "LATER" {
		t.Errorf("picked up %+v", back)
	}

	// A call does not wait past what it asked for, or past the server's stop.
	slow, _, _ := ask(t, next, "copy", map[string]any{"files": []any{map[string]any{"text": "slow"}}, "wait_seconds": 1})
	if slow.State != jobs.Queued {
		t.Errorf("after one second the job is %s", slow.State)
	}
	s.api.Stop()
	if out, _, _ := ask(t, next, "job", map[string]any{"id": slow.Job.String(), "wait_seconds": 600}); out.State != jobs.Queued {
		t.Errorf("a stopping server answered %+v", out)
	}
}
