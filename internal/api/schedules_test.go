package api_test

import (
	"context"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/tranlynhathao/millrace/internal/api"
	"github.com/tranlynhathao/millrace/internal/store"
)

type scheduleState struct {
	ID       uuid.UUID
	Name     string
	Paused   bool
	NextAt   *time.Time `json:"next_at"`
	Upcoming []time.Time
	Firings  []store.Firing
	Last     *store.Firing
}

func (s *server) exec(sql string, args ...any) {
	s.t.Helper()
	if _, err := s.store.Pool().Exec(s.t.Context(), sql, args...); err != nil {
		s.t.Fatal(err)
	}
}

func (s *server) count(sql string, args ...any) (n int) {
	s.t.Helper()
	if err := s.store.Pool().QueryRow(s.t.Context(), sql, args...).Scan(&n); err != nil {
		s.t.Fatal(err)
	}
	return n
}

// comeDue moves a schedule's next moment into the past, as time passing while
// nothing ran would.
func (s *server) comeDue(name string, ago time.Duration) {
	s.exec("UPDATE schedules SET next_at = date_trunc('minute', now() - $2 * interval '1 second') WHERE name = $1",
		name, ago.Seconds())
}

// earlier moves what has fired an hour back, so that the same minute can come
// again within one test.
func (s *server) earlier() { s.exec("UPDATE firings SET due_at = due_at - interval '1 hour'") }

// tick fires everything that is due, as one replica would.
func tick(t *testing.T, st *store.Store) {
	t.Helper()
	for {
		_, fired, err := st.FireDue(t.Context(), 3, nil, nil)
		if err != nil {
			t.Error(err)
		}
		if fired == nil {
			return
		}
	}
}

func (s *server) schedule(key, ref string) (n scheduleState) {
	s.t.Helper()
	s.want(http.StatusOK, &n, key, "GET", "/v1/schedules/"+ref, "")
	return n
}

// every is a request for a schedule of the copy tool, each minute.
func every(prefix, name, more string) string {
	return `{"name":"` + name + `","cron":"* * * * *","timezone":"Asia/Ho_Chi_Minh","tool":"copy","inputs":["` +
		prefix + uuid.NewString() + `"]` + more + `}`
}

// uploadPrefix is where the files of the key's project are.
func (s *server) uploadPrefix(key string) string {
	s.t.Helper()
	got := s.upload(made{Secret: key})
	return got[:len(got)-36]
}

func (s *server) admin(project string) string { return s.key(project, full).Secret }

// replica is a second connection to the same database, as another copy of the
// API has.
func (s *server) replica() *store.Store {
	s.t.Helper()
	st, err := store.Open(s.t.Context(), s.store.Pool().Config().ConnString())
	if err != nil {
		s.t.Fatal(err)
	}
	s.t.Cleanup(st.Close)
	return st
}

func TestSchedules(t *testing.T) {
	s := start(t)
	k := s.project("alpha", `{}`)
	other := s.project("beta", `{}`)
	prefix := s.uploadPrefix(k.Secret)

	var made scheduleState
	s.want(http.StatusCreated, &made, k.Secret, "POST", "/v1/schedules", every(prefix, "nightly", ""))
	if made.NextAt == nil || time.Until(*made.NextAt) > time.Minute || made.Last != nil {
		t.Fatalf("made %+v", made)
	}
	s.want(http.StatusConflict, nil, k.Secret, "POST", "/v1/schedules", every(prefix, "nightly", ""))
	for _, bad := range []string{
		every(prefix, "Bad Name", ""),
		every("uploads/"+uuid.NewString()+"/", "stolen", ""), // another project's files
		strings.Replace(every(prefix, "x", ""), "* * * * *", "61 * * * *", 1),
		strings.Replace(every(prefix, "x", ""), "Asia/Ho_Chi_Minh", "Nowhere", 1),
		strings.Replace(every(prefix, "x", ""), `"tool":"copy"`, `"tool":"copy","pipeline":"p"`, 1),
		strings.Replace(every(prefix, "x", ""), `"tool":"copy"`, `"tool":"none"`, 1),
		every(prefix, "x", `,"params":{"nope":1}`),
	} {
		s.want(http.StatusUnprocessableEntity, nil, k.Secret, "POST", "/v1/schedules", bad)
	}
	// Another project sees and touches none of it.
	s.want(http.StatusNotFound, nil, other.Secret, "GET", "/v1/schedules/nightly", "")
	s.want(http.StatusNotFound, nil, other.Secret, "POST", "/v1/schedules/"+made.ID.String()+"/pause", "")
	s.want(http.StatusNotFound, nil, other.Secret, "DELETE", "/v1/schedules/"+made.ID.String(), "")

	got := s.schedule(k.Secret, "nightly")
	if len(got.Upcoming) != 5 || !got.Upcoming[0].Equal(*got.NextAt) || got.Upcoming[1].Sub(got.Upcoming[0]) != time.Minute {
		t.Errorf("upcoming %v, next %v", got.Upcoming, got.NextAt)
	}

	// Nothing is due yet.
	tick(t, s.store)
	if n := s.count("SELECT count(*) FROM jobs"); n != 0 {
		t.Fatalf("%d jobs before the moment", n)
	}
	// Three hours with nothing running make one start, not a hundred and eighty.
	s.comeDue("nightly", 3*time.Hour)
	tick(t, s.store)
	tick(t, s.store)
	got = s.schedule(k.Secret, made.ID.String())
	if len(got.Firings) != 1 || got.Firings[0].Outcome != "started" || got.Firings[0].Job == nil ||
		got.Firings[0].State != "queued" || got.Firings[0].Missed < 179 || got.Firings[0].Missed > 181 {
		t.Fatalf("after the outage: %+v", got.Firings)
	}
	if got.NextAt == nil || !got.NextAt.After(time.Now()) {
		t.Errorf("next is %v", got.NextAt)
	}
	if n := s.count("SELECT count(*) FROM jobs"); n != 1 {
		t.Fatalf("%d jobs after the outage", n)
	}

	// Paused, nothing starts, and resuming does not make up for it.
	s.want(http.StatusOK, &got, k.Secret, "POST", "/v1/schedules/nightly/pause", "")
	if !got.Paused || got.NextAt != nil {
		t.Errorf("paused: %+v", got)
	}
	s.comeDue("nightly", time.Hour)
	tick(t, s.store)
	s.want(http.StatusOK, &got, k.Secret, "POST", "/v1/schedules/nightly/resume", "")
	tick(t, s.store)
	if got.Paused || got.NextAt == nil || !got.NextAt.After(time.Now()) || s.count("SELECT count(*) FROM jobs") != 1 {
		t.Errorf("resumed: %+v", got)
	}

	var audit struct {
		Events []struct{ Action, Actor, Target string }
	}
	s.want(http.StatusOK, &audit, s.admin("alpha"), "GET", "/v1/audit", "")
	var actions []string
	for _, e := range audit.Events {
		if e.Action == "job.submit" && e.Actor != "schedule "+made.ID.String()+" nightly" {
			t.Errorf("the job was submitted by %q", e.Actor)
		}
		actions = append(actions, e.Action)
	}
	for _, want := range []string{"schedule.create", "job.submit", "schedule.pause", "schedule.resume"} {
		if !slices.Contains(actions, want) {
			t.Errorf("the audit log lacks %s: %v", want, actions)
		}
	}

	s.want(http.StatusNoContent, nil, k.Secret, "DELETE", "/v1/schedules/nightly", "")
	s.want(http.StatusNotFound, nil, k.Secret, "GET", "/v1/schedules/nightly", "")
	s.comeDue("nightly", time.Hour)
	tick(t, s.store)
	if n := s.count("SELECT count(*) FROM jobs"); n != 1 {
		t.Errorf("a deleted schedule started a job")
	}
	// The name is free again.
	s.want(http.StatusCreated, nil, k.Secret, "POST", "/v1/schedules", every(prefix, "nightly", ""))
}

func TestASkippedStartAndARefusedOne(t *testing.T) {
	s := start(t)
	k := s.project("alpha", `{"jobs_per_day": 2}`)
	prefix := s.uploadPrefix(k.Secret)
	s.want(http.StatusCreated, nil, k.Secret, "POST", "/v1/schedules", every(prefix, "careful", `,"skip_if_running":true`))

	s.comeDue("careful", 2*time.Minute)
	tick(t, s.store)
	s.earlier()
	s.comeDue("careful", time.Minute)
	tick(t, s.store)
	got := s.schedule(k.Secret, "careful")
	if len(got.Firings) != 2 || got.Firings[0].Outcome != "skipped" || got.Firings[0].Job != nil {
		t.Fatalf("while the first runs: %+v", got.Firings)
	}
	// Once the job ended, the next moment starts another; a third is over the
	// day's limit and says so.
	s.exec("UPDATE jobs SET state = 'succeeded', finished_at = now()")
	s.earlier()
	s.comeDue("careful", 2*time.Minute)
	tick(t, s.store)
	s.exec("UPDATE jobs SET state = 'succeeded', finished_at = now()")
	s.earlier()
	s.comeDue("careful", time.Minute)
	tick(t, s.store)
	got = s.schedule(k.Secret, "careful")
	if got.Firings[0].Outcome != "failed" || !strings.Contains(got.Firings[0].Message, "used up") ||
		got.Firings[1].Outcome != "started" || s.count("SELECT count(*) FROM jobs") != 2 {
		t.Fatalf("over the limit: %+v", got.Firings)
	}

	// The key's end is the schedule's: it stops and says why.
	s.exec("UPDATE api_keys SET revoked_at = now() WHERE id = $1", k.Key.ID)
	s.earlier()
	s.comeDue("careful", time.Minute)
	tick(t, s.store)
	// A moment already written down starts nothing, even if it is asked for again.
	s.exec("UPDATE schedules SET paused = false, next_at = (SELECT max(due_at) FROM firings)")
	tick(t, s.store)
	if n := s.count("SELECT count(*) FROM jobs"); n != 2 {
		t.Fatalf("%d jobs", n)
	}
	s.exec("UPDATE schedules SET paused = true")
	admin := s.admin("alpha")
	got = s.schedule(admin, "careful")
	if !got.Paused || got.Firings[0].Outcome != "failed" || !strings.Contains(got.Firings[0].Message, "no longer works") {
		t.Fatalf("after revoking: paused %v, %+v", got.Paused, got.Firings[0])
	}
}

// Two replicas of the API with their own connections go for the same due
// schedules at once, again and again: each moment is started exactly once.
func TestTwoReplicasStartEachMomentOnce(t *testing.T) {
	s := start(t)
	k := s.project("alpha", `{}`)
	prefix := s.uploadPrefix(k.Secret)
	const schedules, rounds = 12, 5
	for i := range schedules {
		// Yearly, so that no moment of their own comes while the test runs.
		s.want(http.StatusCreated, nil, k.Secret, "POST", "/v1/schedules",
			strings.Replace(every(prefix, "s-"+string(rune('a'+i)), ""), "* * * * *", "@yearly", 1))
	}
	second := s.replica()
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	for _, st := range []*store.Store{s.store, second} {
		replica := &api.Server{Store: st, MaxAttempts: 3, Log: slog.New(slog.DiscardHandler)}
		wg.Go(func() { replica.RunSchedules(ctx, time.Millisecond) })
	}
	for round := range rounds {
		// Each round's moments are of their own, a minute apart.
		s.exec("UPDATE schedules SET next_at = now() - $1 * interval '1 minute'", rounds-round)
		for deadline := time.Now().Add(20 * time.Second); s.count("SELECT count(*) FROM schedules WHERE next_at <= now()") > 0; {
			if time.Now().After(deadline) {
				t.Fatal("moments stayed unfired")
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	cancel()
	wg.Wait()
	for what, sql := range map[string]string{
		"firings": "SELECT count(*) FROM firings",
		"jobs":    "SELECT count(*) FROM jobs",
		"queued":  "SELECT count(*) FROM outbox",
	} {
		if n := s.count(sql); n != schedules*rounds {
			t.Errorf("%d %s for %d moments", n, what, schedules*rounds)
		}
	}
	if n := s.count("SELECT count(*) FROM (SELECT schedule_id, due_at FROM firings GROUP BY 1, 2 HAVING count(*) > 1) d"); n != 0 {
		t.Errorf("%d moments started twice", n)
	}
}

func TestAScheduledPipeline(t *testing.T) {
	s := start(t)
	k := s.project("alpha", `{}`)
	prefix := s.uploadPrefix(k.Secret)
	s.want(http.StatusCreated, nil, k.Secret, "POST", "/v1/pipelines", `{"name":"two","revision":1,"description":"d",
		"inputs":{"description":"f","min":1,"max":1,"types":[]},
		"steps":[{"id":"only","tool":"copy","inputs":["$inputs"]}]}`)
	s.want(http.StatusCreated, nil, k.Secret, "POST", "/v1/schedules",
		`{"name":"chain","cron":"@daily","pipeline":"two","inputs":["`+prefix+uuid.NewString()+`"]}`)
	s.comeDue("chain", 48*time.Hour)
	tick(t, s.store)
	got := s.schedule(k.Secret, "chain")
	if len(got.Firings) != 1 || got.Firings[0].Run == nil || got.Firings[0].State != "running" {
		t.Fatalf("%+v", got.Firings)
	}
	if n := s.count("SELECT count(*) FROM jobs WHERE run_id = $1 AND step = 'only'", *got.Firings[0].Run); n != 1 {
		t.Errorf("%d jobs for the run", n)
	}
}
