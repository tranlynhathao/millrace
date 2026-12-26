//go:build chaos

// Package chaos runs the service under load while its parts are killed, paused
// and cut from each other at random, and then holds it to its promises. It
// needs Linux, Docker and, to cut the network, sudo. See .github/workflows/chaos.yml.
package chaos

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tranlynhathao/millrace/client"
)

// The database keeps its own account of what happened to every job, which no
// part of the service can forget when it is killed.
const watch = `
CREATE TABLE chaos_ends (job uuid NOT NULL, state text NOT NULL);
CREATE TABLE chaos_broken (what text NOT NULL, job uuid NOT NULL);
CREATE FUNCTION chaos_watch() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF OLD.state IN ('succeeded', 'failed', 'dead') THEN
    IF (OLD.state, OLD.result, OLD.outputs, OLD.finished_at) IS DISTINCT FROM (NEW.state, NEW.result, NEW.outputs, NEW.finished_at) THEN
      INSERT INTO chaos_broken VALUES ('an ended job changed', OLD.id);
    END IF;
  ELSIF NEW.state IN ('succeeded', 'failed', 'dead') THEN
    INSERT INTO chaos_ends VALUES (NEW.id, NEW.state);
  END IF;
  IF NEW.state = 'running' AND EXISTS (SELECT 1 FROM projects p WHERE p.id = NEW.project_id AND p.running_jobs > 0
      AND p.running_jobs < (SELECT count(*) FROM jobs r WHERE r.project_id = p.id AND r.state = 'running' AND r.lease_until >= now())) THEN
    INSERT INTO chaos_broken VALUES ('more jobs running than the project may have', NEW.id);
  END IF;
  RETURN NULL;
END $$;
CREATE TRIGGER chaos AFTER UPDATE ON jobs FOR EACH ROW EXECUTE FUNCTION chaos_watch();`

func docker(args ...string) (string, error) {
	out, err := exec.Command("docker", args...).CombinedOutput()
	return strings.TrimSpace(string(out)), err
}

func query(t *testing.T, sql string) string {
	t.Helper()
	out, err := docker("exec", "millrace-postgres-1", "psql", "-U", "millrace", "-d", "millrace", "-v", "ON_ERROR_STOP=1", "-Atc", sql)
	if err != nil {
		t.Fatalf("%s: %v: %s", sql, err, out)
	}
	return out
}

func name(service string) string { return "millrace-" + service + "-1" }

var workers = []string{"millrace-run-python-1", "millrace-run-python-2", "millrace-run-python-3"}

// fault breaks one thing and returns how to mend it.
func fault(r *rand.Rand) (kind, what string, mend func()) {
	apis := []string{name("api"), name("api2")}
	pick := func(s []string) string { return s[r.IntN(len(s))] }
	kill := func(kind, c string) (string, string, func()) {
		_, _ = docker("kill", c)
		return kind, c, func() { _, _ = docker("start", c) }
	}
	switch r.IntN(10) {
	case 0, 1:
		return kill("kill worker", pick(workers))
	case 2:
		return kill("kill api", pick(apis))
	case 3:
		return kill("kill nats", name("nats"))
	case 4:
		return kill("kill postgres", name("postgres"))
	case 5:
		c := pick(workers)
		_, _ = docker("pause", c)
		return "pause worker", c, func() { _, _ = docker("unpause", c) }
	default:
		from, to := pick(workers), pick([]string{name("postgres"), name("nats"), name("s3")})
		if r.IntN(3) == 0 {
			from, to = pick(apis), pick([]string{name("postgres"), name("nats")})
		}
		return cut(from, to)
	}
}

// cut drops what passes between two containers, both ways.
func cut(from, to string) (kind, what string, mend func()) {
	what = from + " from " + to
	pid, _ := docker("inspect", "-f", "{{.State.Pid}}", from)
	address, _ := docker("inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", to)
	// One of the two may be down from an earlier fault: nothing passes between them.
	if pid == "0" || net.ParseIP(address) == nil {
		return "cut skipped", what, func() {}
	}
	rules := func(change string) error {
		for _, rule := range [][]string{{"OUTPUT", "-d"}, {"INPUT", "-s"}} {
			out, err := exec.Command("sudo", "nsenter", "-t", pid, "-n", "iptables", change, rule[0], rule[1], address, "-j", "DROP").CombinedOutput()
			if err != nil {
				return fmt.Errorf("%w: %s", err, out)
			}
		}
		return nil
	}
	if err := rules("-I"); err != nil {
		return "cut failed", what + ": " + err.Error(), func() {}
	}
	return "cut", what, func() { _ = rules("-D") }
}

func up(service string) {
	_, _ = docker("unpause", service)
	_, _ = docker("start", service)
}

type ledger struct {
	mu     sync.Mutex
	jobs   map[string]string          // accepted job → the mark its result must hold
	whose  map[string]*client.Client  // accepted job or run → whose it is
	runs   map[string]bool            // accepted runs
	fanned map[string]bool            // accepted runs with a step of parts
	heard  map[string]map[string]bool // event → the jobs or runs it was heard for
}

// until calls do until it succeeds or the service refuses for good.
func until(ctx context.Context, do func() error) error {
	for {
		err := do()
		var refused *client.Error
		if err == nil || (errors.As(err, &refused) && refused.Status < 500 && refused.Status != 429) || ctx.Err() != nil {
			return err
		}
		time.Sleep(300 * time.Millisecond)
	}
}

func code(seconds float64, mark string) string {
	return fmt.Sprintf("import time\ntime.sleep(%.2f)\nprint(%q)", seconds, mark)
}

func setting(name string, otherwise int) int {
	if n, err := strconv.Atoi(os.Getenv(name)); err == nil {
		return n
	}
	return otherwise
}

func TestPromisesHoldUnderFaults(t *testing.T) {
	minutes, seed := setting("CHAOS_MINUTES", 30), setting("CHAOS_SEED", int(time.Now().Unix()))
	t.Logf("%d minutes, seed %d", minutes, seed)
	duration := time.Duration(minutes) * time.Minute
	ctx, cancel := context.WithTimeout(t.Context(), duration+25*time.Minute)
	defer cancel()
	query(t, watch)

	book := &ledger{jobs: map[string]string{}, runs: map[string]bool{}, whose: map[string]*client.Client{},
		heard: map[string]map[string]bool{}, fanned: map[string]bool{}}
	listener, err := net.Listen("tcp", "0.0.0.0:0")
	if err != nil {
		t.Fatal(err)
	}
	receiver := &http.Server{ReadHeaderTimeout: 5 * time.Second, Handler: http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		var event struct {
			Event string
			Data  struct{ Job, Run, Step string }
		}
		if json.NewDecoder(r.Body).Decode(&event) != nil {
			return
		}
		about := event.Data.Job
		if event.Data.Run != "" {
			about = event.Data.Run
		}
		book.mu.Lock()
		defer book.mu.Unlock()
		if book.heard[event.Event] == nil {
			book.heard[event.Event] = map[string]bool{}
		}
		book.heard[event.Event][about] = true
	})}
	go func() { _ = receiver.Serve(listener) }()
	defer receiver.Close()
	hook := "http://host.docker.internal:" + strconv.Itoa(listener.Addr().(*net.TCPAddr).Port) + "/hook"

	const first, second = "http://localhost:58080", "http://localhost:58081"
	operator := &client.Client{Server: first, Key: "millrace-dev-operator-key"}
	plain := &client.Client{Server: first, Key: "millrace-dev-key"}
	project, err := operator.CreateProject(ctx, "limited", client.Limits{RunningJobs: 3})
	if err != nil {
		t.Fatal(err)
	}
	key, err := operator.CreateKey(ctx, project.Name, client.NewKey{Name: "chaos", Scopes: []string{"submit", "read", "admin", "approve"}})
	if err != nil {
		t.Fatal(err)
	}
	limited := &client.Client{Server: first, Key: key.Secret}
	manifest, _ := json.Marshal(map[string]any{
		"name": "checked", "revision": 1, "description": "Runs, waits for a yes, runs again.",
		"inputs": map[string]any{"min": 0, "max": 0, "types": []string{}},
		"steps": []map[string]any{
			{"id": "before", "tool": "run-python", "params": map[string]any{"code": code(0.2, "before")}},
			{"id": "check", "approve": map[string]any{"message": "Go on?"}, "after": []string{"before"}},
			{"id": "after", "tool": "run-python", "params": map[string]any{"code": code(0.2, "after")}, "after": []string{"check"}},
		},
	})
	for _, c := range []*client.Client{plain, limited} {
		if _, err := c.ApplyPipeline(ctx, manifest); err != nil {
			t.Fatal(err)
		}
		if _, err := c.ApplyPipeline(ctx, fanned()); err != nil {
			t.Fatal(err)
		}
		if _, _, err := c.CreateWebhook(ctx, hook, []string{"job.succeeded", "job.failed", "run.succeeded", "run.failed", "approval.waiting"}); err != nil {
			t.Fatal(err)
		}
	}

	load, stopLoad := context.WithTimeout(ctx, duration)
	defer stopLoad()
	var working sync.WaitGroup
	// Jobs, mostly short, one in ten longer than a lease.
	working.Go(func() {
		r := rand.New(rand.NewPCG(uint64(seed), 1))
		for n := 0; load.Err() == nil; n++ {
			c, mark := plain, fmt.Sprintf("mark-%d", n)
			if n%3 == 0 {
				c = limited
			}
			seconds := 2 * r.Float64()
			if r.IntN(10) == 0 {
				seconds = 7 + 6*r.Float64()
			}
			var job client.Job
			err := until(ctx, func() (err error) {
				job, err = c.Submit(ctx, mark, client.Request{Tool: "run-python", Params: map[string]any{"code": code(seconds, mark)}})
				return err
			})
			if err != nil {
				t.Errorf("submit %s: %v", mark, err)
				return
			}
			book.mu.Lock()
			book.jobs[job.ID], book.whose[job.ID] = mark, c
			book.mu.Unlock()
			time.Sleep(time.Duration(300+r.IntN(400)) * time.Millisecond)
		}
	})
	working.Go(func() {
		for n := 0; load.Err() == nil; n++ {
			c := plain
			if n%3 == 0 {
				c = limited
			}
			var run client.Run
			if err := until(ctx, func() (err error) {
				run, err = c.SubmitRun(ctx, fmt.Sprintf("run-%d", n), "checked", nil, nil)
				return err
			}); err != nil {
				t.Errorf("submit a run: %v", err)
				return
			}
			book.mu.Lock()
			book.runs[run.ID], book.whose[run.ID] = true, c
			book.mu.Unlock()
			time.Sleep(6 * time.Second)
		}
	})

	folders := []folder{{"log-one", plain}, {"log-two", plain}, {"log-held", limited}}
	write(ctx, load, t, uint64(seed), folders, book, &working)

	gathering(ctx, load, t, []*client.Client{plain, limited}, book, &working)

	// Each step that waits is approved through both copies of the API at once.
	deciding, stopDeciding := context.WithCancel(ctx)
	var approvals sync.WaitGroup
	approvals.Go(func() {
		asked := map[string]bool{}
		var each sync.WaitGroup
		defer each.Wait()
		for deciding.Err() == nil {
			for _, c := range []*client.Client{plain, limited} {
				waiting, err := c.Approvals(deciding)
				if err != nil {
					continue
				}
				for _, a := range waiting {
					if a.State != "waiting" || asked[a.Run] {
						continue
					}
					asked[a.Run] = true
					for _, server := range []string{first, second} {
						through := &client.Client{Server: server, Key: c.Key}
						each.Go(func() {
							err := until(deciding, func() error {
								_, err := through.Decide(deciding, a.Run, a.Step, true, "")
								return err
							})
							var refused *client.Error
							if err != nil && !(errors.As(err, &refused) && refused.Status == http.StatusConflict) && deciding.Err() == nil {
								t.Errorf("approve %s: %v", a.Run, err)
							}
						})
					}
				}
			}
			time.Sleep(time.Second)
		}
	})

	faults := map[string]int{}
	r := rand.New(rand.NewPCG(uint64(seed), 2))
	var mending sync.WaitGroup
	for load.Err() == nil {
		time.Sleep(time.Duration(2+r.IntN(10)) * time.Second)
		kind, what, mend := fault(r)
		faults[kind]++
		lasts := time.Duration(3+r.IntN(25)) * time.Second
		t.Logf("%s %s: %s for %s", time.Now().Format(time.TimeOnly), kind, what, lasts)
		mending.Go(func() {
			select {
			case <-time.After(lasts):
			case <-load.Done():
			}
			mend()
		})
	}
	mending.Wait()
	for _, c := range append([]string{name("postgres"), name("nats"), name("s3"), name("api"), name("api2")}, workers...) {
		up(c)
	}
	working.Wait()

	// Nothing more breaks: everything accepted must now come to an end.
	drained := `SELECT (SELECT count(*) FROM jobs WHERE state IN ('queued', 'running')) + (SELECT count(*) FROM runs WHERE state = 'running')
		+ (SELECT count(*) FROM deliveries WHERE state = 'pending') + (SELECT count(*) FROM outbox WHERE published_at IS NULL)`
	for deadline := time.Now().Add(15 * time.Minute); ; time.Sleep(5 * time.Second) {
		left := query(t, drained)
		if left == "0" {
			break
		}
		if time.Now().After(deadline) {
			t.Errorf("%s still open:\n%s", left, query(t, `SELECT 'job', state::text, count(*) FROM jobs GROUP BY state
				UNION ALL SELECT 'run', state::text, count(*) FROM runs GROUP BY state
				UNION ALL SELECT 'delivery', state::text, count(*) FROM deliveries GROUP BY state`))
			break
		}
	}
	stopDeciding()
	approvals.Wait()

	t.Logf("faults: %v", faults)
	t.Logf("accepted: %d jobs and %d runs", len(book.jobs), len(book.runs))
	t.Logf("jobs by end and attempts:\n%s", query(t, "SELECT state, attempts, count(*) FROM jobs GROUP BY 1, 2 ORDER BY 1, 2"))
	for what, sql := range map[string]string{
		"promises the database saw broken": "SELECT what, job FROM chaos_broken",
		"jobs that did not end exactly once": `SELECT j.id, j.state, count(e.job) FROM jobs j LEFT JOIN chaos_ends e ON e.job = j.id
			GROUP BY j.id HAVING count(e.job) <> 1`,
		"deliveries given up": "SELECT event, last_error FROM deliveries WHERE state <> 'delivered'",
		"steps not approved exactly once": `SELECT a.run_id, a.step, a.state, (SELECT count(*) FROM audit_log l WHERE l.action = 'approval.approve'
				AND l.target = a.run_id::text AND l.detail->>'step' = a.step) AS times FROM approvals a
			WHERE a.state <> 'approved' OR (SELECT count(*) FROM audit_log l WHERE l.action = 'approval.approve'
				AND l.target = a.run_id::text AND l.detail->>'step' = a.step) <> 1`,
	} {
		if found := query(t, sql); found != "" {
			t.Errorf("%s:\n%s", what, found)
		}
	}

	heard := func(id string, events ...string) bool {
		book.mu.Lock()
		defer book.mu.Unlock()
		for _, e := range events {
			if book.heard[e][id] {
				return true
			}
		}
		return false
	}
	succeeded := 0
	for id, mark := range book.jobs {
		var job client.Job
		c := book.whose[id]
		if err := until(ctx, func() (err error) { job, err = c.Get(ctx, id); return err }); err != nil {
			t.Fatalf("accepted job %s is gone: %v", id, err)
		}
		if !job.Done() {
			t.Errorf("accepted job %s is still %s", id, job.State)
		}
		if !heard(id, "job.succeeded", "job.failed") {
			t.Errorf("no webhook told of job %s", id)
		}
		if job.State != "succeeded" {
			continue
		}
		succeeded++
		if said := printed(ctx, t, c, job); said != mark+"\n" {
			t.Errorf("job %s holds %q, want %q", id, said, mark)
		}
	}
	for id := range book.runs {
		if !heard(id, "run.succeeded", "run.failed") || !heard(id, "approval.waiting") {
			t.Errorf("no webhook told of the end of run %s, or of its waiting", id)
		}
	}
	written(ctx, t, folders, book)
	gatheredOnce(ctx, t, book)
	t.Logf("%d of %d accepted jobs succeeded", succeeded, len(book.jobs))
	if succeeded < len(book.jobs)*9/10 {
		t.Errorf("fewer than nine jobs in ten succeeded")
	}
}

// printed is what a job's code printed, from its result file.
func printed(ctx context.Context, t *testing.T, c *client.Client, job client.Job) string {
	t.Helper()
	var packed bytes.Buffer
	if len(job.Outputs) != 1 {
		return fmt.Sprintf("%d files", len(job.Outputs))
	}
	if err := until(ctx, func() error { packed.Reset(); return c.Download(ctx, job.Outputs[0], &packed) }); err != nil {
		return err.Error()
	}
	archive, err := zip.NewReader(bytes.NewReader(packed.Bytes()), int64(packed.Len()))
	if err != nil {
		return err.Error()
	}
	f, err := archive.Open("output.txt")
	if err != nil {
		return err.Error()
	}
	defer f.Close()
	b, _ := io.ReadAll(f)
	return string(b)
}
