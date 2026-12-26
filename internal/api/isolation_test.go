package api_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/tranlynhathao/millrace/internal/access"
	"github.com/tranlynhathao/millrace/internal/api"
	"github.com/tranlynhathao/millrace/internal/store"
	"github.com/tranlynhathao/millrace/internal/store/storetest"
	"github.com/tranlynhathao/millrace/internal/tool"
)

// files stands in for the object store: every object asked about exists, and
// those put through the API are kept.
type files struct{ kept sync.Map }

func (*files) link(key string) (*url.URL, error) {
	return url.Parse("http://objects.invalid/" + key)
}
func (f *files) PresignPut(_ context.Context, key string, _ time.Duration) (*url.URL, error) {
	return f.link(key)
}
func (f *files) PresignGet(_ context.Context, key string, _ time.Duration) (*url.URL, error) {
	return f.link(key)
}
func (*files) Size(context.Context, string) (int64, error) { return 100, nil }
func (*files) Ready(context.Context) error                 { return nil }
func (f *files) Delete(_ context.Context, key string) error {
	f.kept.Delete(key)
	return nil
}
func (f *files) Put(_ context.Context, key string, b []byte) error {
	f.kept.Store(key, b)
	return nil
}
func (f *files) Read(_ context.Context, key string, _ int64) ([]byte, error) {
	if b, ok := f.kept.Load(key); ok {
		return b.([]byte), nil
	}
	return nil, errors.New("no such object")
}

type up struct{}

func (up) Ready() error { return nil }

const operator = "operator-key-for-tests"

type server struct {
	t     *testing.T
	store *store.Store
	url   string
	files *files
	api   *api.Server
}

func start(t *testing.T) *server {
	st := storetest.Open(t)
	kept := &files{}
	srv := &api.Server{Store: st, Blob: kept, Queue: up{}, Log: slog.New(slog.DiscardHandler),
		MaxAttempts: 3, MaxInputBytes: 1 << 20, UploadTTL: time.Minute, ResultTTL: time.Minute,
		RatePerSecond: 1000, Burst: 1000, OperatorKey: operator}
	h := httptest.NewServer(srv.Handler())
	t.Cleanup(h.Close)
	s := &server{t: t, store: st, url: h.URL, files: kept, api: srv}
	s.register("name: copy\nrevision: 1\ndescription: Copies a file.\ninputs: {description: A file., min: 1, max: 1, types: []}\nrun: {command: [cp]}\n")
	return s
}

func (s *server) register(manifest string) {
	s.t.Helper()
	parsed, err := tool.Parse([]byte(manifest))
	if err != nil {
		s.t.Fatal(err)
	}
	if err := s.store.RegisterTool(s.t.Context(), parsed); err != nil {
		s.t.Fatal(err)
	}
}

// do sends a request and returns the status and the answer's body.
func (s *server) do(key, method, path, body string, headers ...string) (int, string) {
	s.t.Helper()
	req, err := http.NewRequestWithContext(s.t.Context(), method, s.url+path, strings.NewReader(body))
	if err != nil {
		s.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+key)
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		s.t.Error(err)
		return 0, ""
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		s.t.Error(err)
	}
	return resp.StatusCode, string(b)
}

// want sends a request that must get the status, and reads the answer into out.
func (s *server) want(status int, out any, key, method, path, body string, headers ...string) string {
	s.t.Helper()
	got, answer := s.do(key, method, path, body, headers...)
	if got != status {
		s.t.Fatalf("%s %s: %d %s, want %d", method, path, got, answer, status)
	}
	if out != nil {
		if err := json.Unmarshal([]byte(answer), out); err != nil {
			s.t.Fatal(err)
		}
	}
	return answer
}

type made struct {
	Secret string
	Key    access.Key
}

func (s *server) key(project, request string) made {
	s.t.Helper()
	var k made
	s.want(http.StatusCreated, &k, operator, "POST", "/v1/projects/"+project+"/keys", request)
	return k
}

const full = `{"name":"all","scopes":["submit","read","admin"]}`

func (s *server) project(name, limits string) made {
	s.t.Helper()
	s.want(http.StatusCreated, nil, operator, "POST", "/v1/projects", `{"name":"`+name+`","limits":`+limits+`}`)
	return s.key(name, full)
}

// upload asks for a place for one file and returns its key.
func (s *server) upload(k made) string {
	s.t.Helper()
	var got struct{ Uploads []struct{ Key string } }
	s.want(http.StatusCreated, &got, k.Secret, "POST", "/v1/uploads", `{"count":1}`)
	return got.Uploads[0].Key
}

func job(tool, input string) string { return `{"tool":"` + tool + `","inputs":["` + input + `"]}` }

func TestNothingCrossesProjects(t *testing.T) {
	s := start(t)
	a, b := s.project("alpha", `{}`), s.project("beta", `{}`)
	s.register("name: secret\nrevision: 1\ndescription: For alpha.\nprojects: [alpha]\ninputs: {description: A file., min: 1, max: 1, types: []}\nrun: {command: [cp]}\n")

	file := s.upload(a)
	var created struct{ ID string }
	s.want(http.StatusAccepted, &created, a.Secret, "POST", "/v1/jobs", job("secret", file), "Idempotency-Key", "once")

	// Another project's job answers as one that does not exist.
	real := s.want(http.StatusNotFound, nil, b.Secret, "GET", "/v1/jobs/"+created.ID, "")
	none := s.want(http.StatusNotFound, nil, b.Secret, "GET", "/v1/jobs/"+uuid.NewString(), "")
	if real != none {
		t.Errorf("a job of another project answers %s, a missing one %s", real, none)
	}
	for _, path := range []string{"/v1/jobs", "/v1/keys", "/v1/audit", "/v1/tools"} {
		answer := s.want(http.StatusOK, nil, b.Secret, "GET", path, "")
		for _, hidden := range []string{created.ID, a.Key.ID.String(), file, "secret"} {
			if strings.Contains(answer, hidden) {
				t.Errorf("GET %s of beta shows %q of alpha: %s", path, hidden, answer)
			}
		}
	}

	// Its files cannot be used, its tool is as unknown as any, its key stays.
	mine := s.upload(b)
	s.want(http.StatusUnprocessableEntity, nil, b.Secret, "POST", "/v1/jobs", job("copy", file))
	hidden := s.want(http.StatusUnprocessableEntity, nil, b.Secret, "POST", "/v1/jobs", job("secret", mine))
	missing := s.want(http.StatusUnprocessableEntity, nil, b.Secret, "POST", "/v1/jobs", job("toaster", mine))
	if hidden != missing {
		t.Errorf("a tool of another project answers %s, a missing one %s", hidden, missing)
	}
	s.want(http.StatusNotFound, nil, b.Secret, "GET", "/v1/tools/secret", "")
	s.want(http.StatusNotFound, nil, b.Secret, "DELETE", "/v1/keys/"+a.Key.ID.String(), "")
	s.want(http.StatusOK, nil, a.Secret, "GET", "/v1/jobs/"+created.ID, "")

	// The same idempotency key is another one in another project.
	var other struct{ ID string }
	s.want(http.StatusAccepted, &other, b.Secret, "POST", "/v1/jobs", job("copy", mine), "Idempotency-Key", "once")
	if other.ID == created.ID {
		t.Error("an idempotency key reached into another project")
	}

	// The operator manages projects and reads nothing in them.
	for _, path := range []string{"/v1/jobs", "/v1/jobs/" + created.ID, "/v1/keys", "/v1/audit", "/v1/tools"} {
		s.want(http.StatusUnauthorized, nil, operator, "GET", path, "")
	}
	s.want(http.StatusUnauthorized, nil, a.Secret, "GET", "/v1/projects", "")
	s.want(http.StatusUnauthorized, nil, a.Secret, "POST", "/v1/projects/beta/keys", full)
}

func TestScopesExpiryAndRevocation(t *testing.T) {
	s := start(t)
	owner := s.project("alpha", `{}`)
	submitter := s.key("alpha", `{"name":"in","scopes":["submit"]}`)
	reader := s.key("alpha", `{"name":"out","scopes":["read"]}`)
	file := s.upload(submitter)
	var created struct{ ID string }
	s.want(http.StatusAccepted, &created, submitter.Secret, "POST", "/v1/jobs", job("copy", file))
	s.want(http.StatusOK, nil, reader.Secret, "GET", "/v1/jobs/"+created.ID, "")

	s.want(http.StatusForbidden, nil, submitter.Secret, "GET", "/v1/jobs/"+created.ID, "")
	s.want(http.StatusForbidden, nil, reader.Secret, "POST", "/v1/uploads", `{"count":1}`)
	s.want(http.StatusForbidden, nil, reader.Secret, "POST", "/v1/jobs", job("copy", file))
	s.want(http.StatusForbidden, nil, reader.Secret, "GET", "/v1/keys", "")
	s.want(http.StatusForbidden, nil, submitter.Secret, "POST", "/v1/keys", full)

	short := s.key("alpha", `{"name":"brief","scopes":["read"],"expires_in":"1h"}`)
	s.want(http.StatusOK, nil, short.Secret, "GET", "/v1/jobs", "")
	// Its hour passes: moved in the database, so that a slow machine changes nothing.
	s.exec("UPDATE api_keys SET expires_at = now() - interval '1 second' WHERE id = $1", short.Key.ID)
	s.want(http.StatusUnauthorized, nil, short.Secret, "GET", "/v1/jobs", "")

	s.want(http.StatusNoContent, nil, owner.Secret, "DELETE", "/v1/keys/"+reader.Key.ID.String(), "")
	s.want(http.StatusUnauthorized, nil, reader.Secret, "GET", "/v1/jobs", "")

	// What was done is in the log, and the secrets are not.
	log := s.want(http.StatusOK, nil, owner.Secret, "GET", "/v1/audit?limit=200", "")
	for _, action := range []string{"project.create", "key.create", "key.revoke", "job.submit", "access.denied"} {
		if !strings.Contains(log, action) {
			t.Errorf("the log has no %s: %s", action, log)
		}
	}
	keys := s.want(http.StatusOK, nil, owner.Secret, "GET", "/v1/keys", "")
	for _, secret := range []string{owner.Secret, reader.Secret} {
		if strings.Contains(log, secret) || strings.Contains(keys, secret) {
			t.Error("a secret can be read back")
		}
	}
}

func TestTheAuditLogIsOnlyAppendedTo(t *testing.T) {
	s := start(t)
	s.project("alpha", `{}`)
	for _, sql := range []string{"UPDATE audit_log SET action = 'x'", "DELETE FROM audit_log", "TRUNCATE audit_log"} {
		if _, err := s.store.Pool().Exec(t.Context(), sql); err == nil || !strings.Contains(err.Error(), "only appended") {
			t.Errorf("%s: %v", sql, err)
		}
	}
}

func TestLimits(t *testing.T) {
	s := start(t)

	// Jobs a day, counted right when requests arrive together.
	a := s.project("alpha", `{"jobs_per_day":3}`)
	file := s.upload(a)
	codes := make(chan int, 8)
	var wg sync.WaitGroup
	for range cap(codes) {
		wg.Go(func() {
			code, _ := s.do(a.Secret, "POST", "/v1/jobs", job("copy", file))
			codes <- code
		})
	}
	wg.Wait()
	close(codes)
	count := map[int]int{}
	for code := range codes {
		count[code]++
	}
	if count[http.StatusAccepted] != 3 || count[http.StatusTooManyRequests] != 5 {
		t.Errorf("of 8 jobs at once under a limit of 3: %v", count)
	}
	// Another key of the project does not get round its limit.
	s.want(http.StatusTooManyRequests, nil, s.key("alpha", full).Secret, "POST", "/v1/jobs", job("copy", file))

	// Jobs running at once: the third waits until one of two ends.
	b := s.project("beta", `{"running_jobs":2}`)
	mine := s.upload(b)
	var ids []uuid.UUID
	for range 3 {
		var created struct{ ID uuid.UUID }
		s.want(http.StatusAccepted, &created, b.Secret, "POST", "/v1/jobs", job("copy", mine))
		ids = append(ids, created.ID)
	}
	claim := func(i int) (int64, bool) {
		t.Helper()
		j, ok, err := s.store.Claim(t.Context(), ids[i], "w", 1, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		return j.Epoch, ok
	}
	first, ok1 := claim(0)
	_, ok2 := claim(1)
	_, ok3 := claim(2)
	if !ok1 || !ok2 || ok3 {
		t.Fatalf("claims under a limit of 2 went %v %v %v", ok1, ok2, ok3)
	}
	if _, err := s.store.Succeed(t.Context(), ids[0], first, store.Done{}); err != nil {
		t.Fatal(err)
	}
	if _, ok := claim(2); !ok {
		t.Error("the waiting job is not let in when a place is free")
	}

	// Requests a second, of one key.
	slow := s.key("beta", `{"name":"slow","scopes":["read"],"limits":{"requests_per_second":0.01}}`)
	s.want(http.StatusOK, nil, slow.Secret, "GET", "/v1/jobs", "")
	s.want(http.StatusTooManyRequests, nil, slow.Secret, "GET", "/v1/jobs", "")
}

// A project's workspaces are its own, and only a tool that keeps them takes one.
func TestWorkspacesStayInTheirProject(t *testing.T) {
	s := start(t)
	s.register("name: keep\nrevision: 1\ndescription: Keeps.\nworkspace: true\ninputs: {description: None., min: 0, max: 1, types: []}\nrun: {command: [true]}\n")
	a, b := s.project("alpha", `{}`), s.project("beta", `{}`)
	s.want(http.StatusAccepted, nil, a.Secret, "POST", "/v1/jobs", `{"tool":"keep","inputs":[],"workspace":"data"}`)
	s.want(http.StatusUnprocessableEntity, nil, a.Secret, "POST", "/v1/jobs", `{"tool":"keep","inputs":[],"workspace":"../up"}`)
	s.want(http.StatusUnprocessableEntity, nil, a.Secret, "POST", "/v1/jobs",
		`{"tool":"copy","inputs":["`+s.upload(a)+`"],"workspace":"data"}`)

	s.want(http.StatusOK, nil, a.Secret, "GET", "/v1/workspaces/data", "")
	s.want(http.StatusNotFound, nil, b.Secret, "GET", "/v1/workspaces/data", "")
	s.want(http.StatusNotFound, nil, b.Secret, "DELETE", "/v1/workspaces/data", "")
	if list := s.want(http.StatusOK, nil, b.Secret, "GET", "/v1/workspaces", ""); strings.Contains(list, "data") {
		t.Error("beta sees alpha's workspace:", list)
	}
	s.want(http.StatusConflict, nil, a.Secret, "DELETE", "/v1/workspaces/data", "")
}
