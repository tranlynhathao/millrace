// Command overhead measures what the service itself costs a job, with the tool
// noop, which does nothing. Times are the database's own, from a job's creation
// to its end, so that asking about them does not load the service.
//
//	go run ./test/load/overhead -rates 20,100,200 -for 30s -out overhead.json
//	go run ./test/load/overhead -rates "" -burst 4000 -pause "..." -resume "..."
//	go run ./test/load/overhead -rates "" -traces http://localhost:53001
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
)

// What is measured: the tool, and the file each job brings, if it takes one.
var tool, body string

var (
	server = env("MILLRACE_SERVER", "http://localhost:58080")
	key    = env("MILLRACE_KEY", "millrace-dev-key")
	dsn    = env("DATABASE_URL", "postgres://millrace:millrace-dev@127.0.0.1:55432/millrace")
	client = &http.Client{Timeout: 30 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 512}}
)

// Rate is what came of jobs offered at a steady rate.
type Rate struct {
	Offered float64 `json:"offered_per_second"`
	Jobs    int     `json:"jobs"`
	P50     float64 `json:"p50_ms"`
	P99     float64 `json:"p99_ms"`
	Max     float64 `json:"max_ms"`
	// Transactions is what the database committed for each job, everything the
	// service did meanwhile included.
	Transactions float64 `json:"transactions_per_job"`
}

// Burst is how fast the workers emptied a queue that was full before they began.
type Burst struct {
	Jobs      int     `json:"jobs"`
	Seconds   float64 `json:"seconds"`
	PerSecond float64 `json:"per_second"`
}

// Result is one measurement.
type Result struct {
	Cores int     `json:"cores"`
	Rates []Rate  `json:"rates,omitempty"`
	Burst []Burst `json:"burst,omitempty"`
	// Stages are the median milliseconds between and inside the spans of a job's
	// trace, in the order they happen.
	Stages []Stage `json:"stages,omitempty"`
}

// Stage is one part of a job's time.
type Stage struct {
	Name string  `json:"name"`
	P50  float64 `json:"p50_ms"`
}

func main() {
	rates := flag.String("rates", "20,100,200", "jobs a second, one measurement each")
	span := flag.Duration("for", 30*time.Second, "how long to offer each rate")
	burst := flag.Int("burst", 0, "jobs to queue and then drain")
	pause := flag.String("pause", "", "command that stops the workers, before the burst is submitted")
	resume := flag.String("resume", "", "command that starts them again")
	traces := flag.String("traces", "", "address of Jaeger, to say where the time goes")
	out := flag.String("out", "", "file to write the result to")
	flag.StringVar(&tool, "tool", "noop", "the tool to measure")
	input := flag.String("input", "", "a file every job brings")
	flag.Parse()
	ctx := context.Background()
	db, err := pgx.Connect(ctx, dsn)
	if err != nil {
		log.Fatal(err)
	}
	inputs := []string{}
	if *input != "" {
		inputs = append(inputs, upload(*input))
	}
	b, err := json.Marshal(map[string]any{"tool": tool, "inputs": inputs})
	must(err)
	body = string(b)
	result := Result{Cores: runtime.NumCPU()}
	for _, field := range strings.Split(*rates, ",") {
		if field == "" {
			continue
		}
		rate, err := strconv.ParseFloat(field, 64)
		if err != nil {
			log.Fatal(err)
		}
		result.Rates = append(result.Rates, steady(ctx, db, rate, *span))
		log.Printf("%+v", result.Rates[len(result.Rates)-1])
	}
	if *burst > 0 {
		shell(*pause)
		since := now(ctx, db)
		var next atomic.Int64
		var wg sync.WaitGroup
		for range 64 {
			wg.Go(func() {
				for next.Add(1) <= int64(*burst) {
					submit()
				}
			})
		}
		wg.Wait()
		shell(*resume)
		finished(ctx, db, since)
		b := Burst{Jobs: *burst}
		must(db.QueryRow(ctx, `SELECT extract(epoch FROM max(finished_at) - min(started_at))::float8
			FROM jobs WHERE tool = $2 AND created_at >= $1`, since, tool).Scan(&b.Seconds))
		b.PerSecond = float64(b.Jobs) / b.Seconds
		result.Burst = append(result.Burst, b)
		log.Printf("%+v", b)
	}
	if *traces != "" {
		result.Stages = stages(ctx, db, *traces)
		for _, s := range result.Stages {
			log.Printf("%-28s %7.2f ms", s.Name, s.P50)
		}
	}
	if *out != "" {
		b, err := json.MarshalIndent(result, "", "  ")
		must(err)
		must(os.WriteFile(*out, append(b, '\n'), 0o644))
	}
}

// steady offers jobs at a rate, whether or not the service keeps up.
func steady(ctx context.Context, db *pgx.Conn, rate float64, span time.Duration) Rate {
	since, commits := now(ctx, db), committed(ctx, db)
	n := int(rate * span.Seconds())
	var wg sync.WaitGroup
	start := time.Now()
	for i := range n {
		time.Sleep(time.Until(start.Add(time.Duration(float64(i) / rate * float64(time.Second)))))
		wg.Go(submit)
	}
	wg.Wait()
	finished(ctx, db, since)
	r := Rate{Offered: rate}
	must(db.QueryRow(ctx, `SELECT count(*), percentile_cont(0.5) WITHIN GROUP (ORDER BY ms),
			percentile_cont(0.99) WITHIN GROUP (ORDER BY ms), max(ms)
		FROM (SELECT extract(epoch FROM finished_at - created_at)::float8 * 1000 AS ms
			FROM jobs WHERE tool = $2 AND created_at >= $1) t`, since, tool).Scan(&r.Jobs, &r.P50, &r.P99, &r.Max))
	r.Transactions = float64(committed(ctx, db)-commits) / float64(r.Jobs)
	return r
}

func submit() {
	request, err := http.NewRequest(http.MethodPost, server+"/v1/jobs", strings.NewReader(body))
	must(err)
	request.Header.Set("Authorization", "Bearer "+key)
	request.Header.Set("Content-Type", "application/json")
	response, err := client.Do(request)
	must(err)
	defer response.Body.Close()
	body, _ := io.ReadAll(response.Body)
	if response.StatusCode != http.StatusAccepted {
		log.Fatalf("submit: %d %s", response.StatusCode, body)
	}
}

// upload stores a file and returns the key jobs name it by.
func upload(path string) string {
	data, err := os.ReadFile(path)
	must(err)
	request, err := http.NewRequest(http.MethodPost, server+"/v1/uploads", strings.NewReader(`{"count":1}`))
	must(err)
	request.Header.Set("Authorization", "Bearer "+key)
	request.Header.Set("Content-Type", "application/json")
	response, err := client.Do(request)
	must(err)
	defer response.Body.Close()
	var made struct {
		Uploads []struct{ Key, Method, URL string }
	}
	must(json.NewDecoder(response.Body).Decode(&made))
	if len(made.Uploads) != 1 {
		log.Fatalf("uploads: %d", response.StatusCode)
	}
	put, err := http.NewRequest(made.Uploads[0].Method, made.Uploads[0].URL, strings.NewReader(string(data)))
	must(err)
	stored, err := client.Do(put)
	must(err)
	stored.Body.Close()
	if stored.StatusCode != http.StatusOK {
		log.Fatalf("upload: %d", stored.StatusCode)
	}
	return made.Uploads[0].Key
}

// finished waits until no job made since then is waiting or running, and fails
// if one of them did not succeed.
func finished(ctx context.Context, db *pgx.Conn, since time.Time) {
	deadline := time.Now().Add(10 * time.Minute)
	for {
		var open, other int
		must(db.QueryRow(ctx, `SELECT count(*) FILTER (WHERE state IN ('queued', 'running')),
				count(*) FILTER (WHERE state NOT IN ('queued', 'running', 'succeeded'))
			FROM jobs WHERE tool = $2 AND created_at >= $1`, since, tool).Scan(&open, &other))
		if other > 0 {
			log.Fatalf("%d jobs did not succeed", other)
		}
		if open == 0 {
			return
		}
		if time.Now().After(deadline) {
			log.Fatalf("%d jobs still open after 10 minutes", open)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func now(ctx context.Context, db *pgx.Conn) (t time.Time) {
	must(db.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&t))
	return t
}

// committed reads the database's count of commits, after it had time to be told.
func committed(ctx context.Context, db *pgx.Conn) (n int64) {
	time.Sleep(2 * time.Second)
	must(db.QueryRow(ctx, "SELECT xact_commit FROM pg_stat_database WHERE datname = current_database()").Scan(&n))
	return n
}

// stages runs jobs one after another, slowly, and reads their traces.
func stages(ctx context.Context, db *pgx.Conn, jaeger string) []Stage {
	since := time.Now()
	for range 200 {
		submit()
		time.Sleep(50 * time.Millisecond)
	}
	var created time.Time
	must(db.QueryRow(ctx, "SELECT clock_timestamp() - interval '1 minute'").Scan(&created))
	finished(ctx, db, created)
	time.Sleep(10 * time.Second) // spans are sent in batches
	query := url.Values{
		"query.service_name":   {"millrace-worker"},
		"query.num_traces":     {"200"},
		"query.start_time_min": {since.UTC().Format(time.RFC3339Nano)},
		"query.start_time_max": {time.Now().UTC().Format(time.RFC3339Nano)},
	}
	response, err := client.Get(jaeger + "/api/v3/traces?" + query.Encode())
	must(err)
	defer response.Body.Close()
	type span struct {
		TraceID, Name     string
		StartTimeUnixNano json.Number
		EndTimeUnixNano   json.Number
	}
	type times struct{ start, end int64 }
	traces := map[string]map[string]times{}
	for dec := json.NewDecoder(response.Body); ; {
		var chunk struct {
			Result struct {
				ResourceSpans []struct{ ScopeSpans []struct{ Spans []span } }
			}
		}
		if err := dec.Decode(&chunk); errors.Is(err, io.EOF) {
			break
		} else {
			must(err)
		}
		for _, resource := range chunk.Result.ResourceSpans {
			for _, scope := range resource.ScopeSpans {
				for _, s := range scope.Spans {
					start, _ := s.StartTimeUnixNano.Int64()
					end, _ := s.EndTimeUnixNano.Int64()
					if traces[s.TraceID] == nil {
						traces[s.TraceID] = map[string]times{}
					}
					traces[s.TraceID][s.Name] = times{start, end}
				}
			}
		}
	}
	names := []string{"request", "until the relay takes it", "publish", "queue and claim",
		"log and download", "until the tool starts", "tool", "upload", "record the result", "all"}
	samples := make([][]float64, len(names))
	for _, t := range traces {
		request, a := t["POST /v1/jobs"]
		publish, b := t["publish"]
		attempt, c := t["attempt"]
		download, d := t["download"]
		run, e := t["run"]
		upload, f := t["upload"]
		if !(a && b && c && d && e && f) {
			continue
		}
		for i, ns := range []int64{request.end - request.start, publish.start - request.end, publish.end - publish.start,
			attempt.start - publish.end, download.end - attempt.start, run.start - download.end, run.end - run.start,
			upload.end - upload.start, attempt.end - upload.end, attempt.end - request.start} {
			samples[i] = append(samples[i], float64(ns)/1e6)
		}
	}
	if len(samples[0]) < 100 {
		log.Fatalf("only %d whole traces of %d", len(samples[0]), len(traces))
	}
	result := make([]Stage, len(names))
	for i, name := range names {
		slices.Sort(samples[i])
		result[i] = Stage{name, samples[i][len(samples[i])/2]}
	}
	return result
}

func shell(command string) {
	if command == "" {
		return
	}
	c := exec.Command("sh", "-c", command)
	c.Stdout, c.Stderr = os.Stdout, os.Stderr
	must(c.Run())
}

func must(err error) {
	if err != nil {
		log.Fatal(fmt.Errorf("overhead: %w", err))
	}
}

func env(name, otherwise string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return otherwise
}
