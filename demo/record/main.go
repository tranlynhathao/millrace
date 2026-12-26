// Command record takes the running service through a failure and writes down
// what happened, for the replay page:
//
//	go run ./demo/record -out demo/runs worker   # kill a worker in the middle of a job
//	go run ./demo/record -out demo/runs queue    # stop the queue for ten seconds
//	go run ./demo/record -out demo/runs burst    # in the kind cluster: many jobs at once
//	go run ./demo/record -out demo/runs scene    # start the tool that rebuilds a room in 3D, and use it
//	go run ./demo/record -out demo/runs pipeline # run examples/skyline.yaml, on a fresh stack
//	go run ./demo/record -out demo/runs approval # an agent's run that waits for a person
//	go run ./demo/record -out demo/runs cosmos   # examples/cosmos, beside the stack
//
// Nothing in a recording is made up: times come from the service's own logs
// and database, and from Docker or Kubernetes.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"image"
	"image/color"
	"image/jpeg"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/tranlynhathao/millrace/client"
)

// Groups of overlapping photos, as Seam's test images are numbered.
var groups = [][]int{{1, 2}, {3, 4}, {5, 6}, {7, 8, 9}, {10, 11, 12}, {13, 14, 15}}

type scenario struct {
	jobs  int
	every time.Duration
	size  string
	lease time.Duration
	// act breaks something while jobs come in.
	act func(ctx context.Context, r *recorder) error
	// check refuses a recording that does not show what it is for.
	check func(run) error
}

var scenarios = map[string]scenario{
	"worker": {jobs: 28, every: 600 * time.Millisecond, size: "small", lease: 10 * time.Second, act: killWorker, check: func(r run) error {
		i := slices.IndexFunc(r.Jobs, func(j job) bool { return len(j.Attempts) == 2 && j.Attempts[0].Outcome == "killed" })
		if i < 0 {
			return errors.New("the kill hit no job")
		}
		if r.Jobs[i].Attempts[0].To-r.Jobs[i].Attempts[0].From < 100 {
			return errors.New("the kill came before the work had begun")
		}
		if waited := r.Jobs[i].Attempts[1].From - r.Jobs[i].Attempts[0].To; waited > r.Lease+3000 {
			return fmt.Errorf("the job waited %d ms for a new worker", waited)
		}
		return nil
	}},
	"queue": {jobs: 28, every: 600 * time.Millisecond, size: "small", lease: 10 * time.Second, act: stopQueue, check: func(r run) error {
		late := 0
		for _, j := range r.Jobs {
			if j.Published-j.Created > 1000 {
				late++
			}
		}
		if late < 5 {
			return fmt.Errorf("only %d jobs waited in the outbox", late)
		}
		return nil
	}},
	"burst": {jobs: 24, size: "medium", lease: 30 * time.Second, act: nil, check: func(r run) error {
		if len(r.Workers) < 3 {
			return fmt.Errorf("only %d workers took part", len(r.Workers))
		}
		return nil
	}},
}

// A run is one recording. Times are milliseconds since its start.
type run struct {
	Scenario string    `json:"scenario"`
	Recorded time.Time `json:"recorded"`
	Machine  string    `json:"machine"`
	Lease    int64     `json:"lease"`
	End      int64     `json:"end"`
	Workers  []worker  `json:"workers"`
	Marks    []mark    `json:"marks"`
	Jobs     []job     `json:"jobs"`
}

type worker struct {
	Name string `json:"name"`
	Up   []span `json:"up"`
}

// A span whose To is 0 lasts to the end of the recording.
type span struct {
	From int64 `json:"from"`
	To   int64 `json:"to,omitempty"`
}

type mark struct {
	At   int64  `json:"at"`
	What string `json:"what"`
}

type job struct {
	ID        string    `json:"id"`
	Group     int       `json:"group"`
	Created   int64     `json:"created"`
	Published int64     `json:"published"`
	Attempts  []attempt `json:"attempts"`
	Finished  int64     `json:"finished"`
}

type attempt struct {
	Worker  int              `json:"worker"`
	From    int64            `json:"from"`
	To      int64            `json:"to"`
	Outcome string           `json:"outcome"`
	MS      map[string]int64 `json:"ms,omitempty"` // how long each step took
}

type recorder struct {
	api   *client.Client
	in    platform
	start time.Time
	jobs  []client.Job
}

func (r *recorder) at(t time.Time) int64 { return t.Sub(r.start).Milliseconds() }

func main() {
	log.SetFlags(log.Ltime)
	out := flag.String("out", "demo/runs", "folder to write to")
	photos := flag.String("photos", "tools/panorama/seam/test-images", "folder of test images")
	flag.Parse()
	name := flag.Arg(0)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()
	if name == "scene" {
		if err := recordScene(ctx, *photos, *out); err != nil {
			log.Fatal(err)
		}
		return
	}
	if name == "pipeline" {
		if err := recordPipeline(ctx, *photos, *out); err != nil {
			log.Fatal(err)
		}
		return
	}
	if name == "approval" {
		if err := recordApproval(ctx, *out); err != nil {
			log.Fatal(err)
		}
		return
	}
	if name == "cosmos" {
		if err := recordCosmos(ctx, *out); err != nil {
			log.Fatal(err)
		}
		return
	}
	if name == "sandbox" {
		if err := recordSandbox(ctx, *out); err != nil {
			log.Fatal(err)
		}
		return
	}
	s, ok := scenarios[name]
	if !ok {
		log.Fatalf("name a scenario: worker, queue, burst, scene, pipeline, approval, sandbox or cosmos")
	}
	if err := record(ctx, name, s, *photos, *out); err != nil {
		log.Fatal(err)
	}
}

func record(ctx context.Context, name string, s scenario, photos, out string) error {
	r := &recorder{in: compose{}, api: &client.Client{Server: "http://localhost:58080", Key: "millrace-dev-key"}}
	if s.act == nil {
		r.in, r.api.Server = kind{}, "http://localhost:58180"
	}
	keys := make([][]string, len(groups))
	for i, g := range groups {
		var paths []string
		for _, n := range g {
			paths = append(paths, filepath.Join(photos, s.size, fmt.Sprintf("img%d.jpg", n)))
		}
		var err error
		if keys[i], err = r.api.Upload(ctx, paths...); err != nil {
			return err
		}
	}

	acted := make(chan error, 1)
	for i := range s.jobs {
		created, err := r.api.Submit(ctx, uuid.NewString(), client.Request{Tool: "panorama", Inputs: keys[i%len(groups)]})
		if err != nil {
			return fmt.Errorf("job %d: %w", i, err)
		}
		if i == 0 {
			r.start = created.CreatedAt.Add(-time.Second)
		}
		r.jobs = append(r.jobs, created)
		if i == 5 && s.act != nil {
			ids := slices.Clone(r.jobs)
			go func() { acted <- s.act(ctx, &recorder{api: r.api, in: r.in, start: r.start, jobs: ids}) }()
		}
		time.Sleep(s.every)
	}
	log.Printf("%d jobs accepted", len(r.jobs))
	if s.act != nil {
		if err := <-acted; err != nil {
			return err
		}
	}
	for i := range r.jobs {
		done, err := r.api.Wait(ctx, r.jobs[i].ID, 250*time.Millisecond)
		if err != nil {
			return err
		}
		if done.State != "succeeded" {
			return fmt.Errorf("job %s ended %s: %s", done.ID, done.State, done.Error)
		}
		r.jobs[i] = done
	}
	log.Printf("all finished")

	result, err := r.collect(ctx, name, s)
	if err != nil {
		return err
	}
	if err := s.check(result); err != nil {
		return err
	}
	if err := os.MkdirAll(out, 0o755); err != nil {
		return err
	}
	if err := write(filepath.Join(out, name+".json"), result); err != nil {
		return err
	}
	return r.pictures(ctx, s, photos, out)
}

func write(path string, v any) error {
	text, err := json.MarshalIndent(v, "", " ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(text, '\n'), 0o644)
}

func machine() string {
	where := "a machine"
	if os.Getenv("GITHUB_ACTIONS") != "" {
		where = "a GitHub Actions machine"
	}
	return fmt.Sprintf("%s with %d CPU cores (%s)", where, runtime.NumCPU(), runtime.GOARCH)
}

// collect puts the recording together from what the service logged.
func (r *recorder) collect(ctx context.Context, name string, s scenario) (run, error) {
	result := run{Scenario: name, Recorded: r.start.UTC().Truncate(time.Second), Lease: s.lease.Milliseconds(), Machine: machine()}
	published, err := r.in.published(ctx)
	if err != nil {
		return result, err
	}
	workers, marks, err := r.in.workers(ctx, r)
	if err != nil {
		return result, err
	}
	index := map[string]int{}
	for i, j := range r.jobs {
		index[j.ID] = i
		at, ok := published[j.ID]
		if !ok {
			return result, fmt.Errorf("job %s has no outbox row", j.ID)
		}
		result.Jobs = append(result.Jobs, job{ID: j.ID[:8], Group: i % len(groups), Created: r.at(j.CreatedAt),
			Published: r.at(at), Finished: r.at(*j.FinishedAt)})
	}
	for w, one := range workers {
		lines, err := r.in.logs(ctx, one.Name, r.start)
		if err != nil {
			return result, err
		}
		took := map[string]map[string]int64{}
		for _, l := range lines {
			i, known := index[l.JobID]
			if !known {
				continue
			}
			j := &result.Jobs[i]
			at := r.at(l.Time)
			switch l.Msg {
			case "claimed":
				a := attempt{Worker: w, From: at}
				for _, up := range one.Up { // a worker that went down takes its job with it
					if up.To > at && (a.To == 0 || up.To < a.To) {
						a.To, a.Outcome = up.To, "killed"
					}
				}
				j.Attempts = append(j.Attempts, a)
			case "executed":
				took[l.JobID] = l.MS
			case "succeeded", "handed back unfinished", "will retry":
				for k := range j.Attempts {
					if a := &j.Attempts[k]; a.Worker == w && a.From <= at && (a.To == 0 || at <= a.To) {
						a.To, a.Outcome, a.MS = min(at, j.Finished), l.Msg, took[l.JobID] // logged after it was recorded
					}
				}
			}
		}
	}
	for i := range result.Jobs {
		j := &result.Jobs[i]
		slices.SortFunc(j.Attempts, func(a, b attempt) int { return int(a.From - b.From) })
		if len(j.Attempts) == 0 || j.Attempts[len(j.Attempts)-1].Outcome != "succeeded" {
			return result, fmt.Errorf("the logs do not explain job %s: %+v", j.ID, j.Attempts)
		}
		j.Published = min(j.Published, j.Attempts[0].From) // a worker can be quicker than the queue's answer to the relay
		result.End = max(result.End, j.Finished)
	}
	result.End += 1500
	result.Workers, result.Marks = workers, marks
	return result, nil
}

// pictures saves small versions of the photos and of each group's panorama,
// after checking that every job of a group made the same panorama.
func (r *recorder) pictures(ctx context.Context, s scenario, photos, out string) error {
	for g, numbers := range groups {
		var first []byte
		for i := g; i < len(r.jobs); i += len(groups) {
			var got bytes.Buffer
			if err := r.api.Download(ctx, r.jobs[i].Outputs[0], &got); err != nil {
				return err
			}
			if first == nil {
				first = got.Bytes()
			} else if !bytes.Equal(first, got.Bytes()) {
				return fmt.Errorf("two jobs of group %d made different panoramas", g)
			}
		}
		if err := shrink(first, 720, filepath.Join(out, fmt.Sprintf("panorama-%d.jpg", g))); err != nil {
			return err
		}
		for _, n := range numbers {
			photo, err := os.ReadFile(filepath.Join(photos, "small", fmt.Sprintf("img%d.jpg", n)))
			if err != nil {
				return err
			}
			if err := shrink(photo, 240, filepath.Join(out, fmt.Sprintf("photo-%d.jpg", n))); err != nil {
				return err
			}
		}
	}
	log.Printf("every job of a group made the same bytes")
	return nil
}

// shrink averages the pixels each new pixel covers.
func shrink(data []byte, width int, path string) error {
	src, err := jpeg.Decode(bytes.NewReader(data))
	if err != nil {
		return err
	}
	b := src.Bounds()
	width = min(width, b.Dx())
	dst := image.NewRGBA(image.Rect(0, 0, width, max(1, b.Dy()*width/b.Dx())))
	for y := range dst.Rect.Dy() {
		for x := range width {
			var sum [3]uint64
			var n uint64
			for sy := b.Min.Y + y*b.Dy()/dst.Rect.Dy(); sy < b.Min.Y+(y+1)*b.Dy()/dst.Rect.Dy(); sy++ {
				for sx := b.Min.X + x*b.Dx()/width; sx < b.Min.X+(x+1)*b.Dx()/width; sx++ {
					red, green, blue, _ := src.At(sx, sy).RGBA()
					sum[0], sum[1], sum[2], n = sum[0]+uint64(red), sum[1]+uint64(green), sum[2]+uint64(blue), n+1
				}
			}
			dst.Set(x, y, color.RGBA64{uint16(sum[0] / n), uint16(sum[1] / n), uint16(sum[2] / n), 0xffff})
		}
	}
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, dst, &jpeg.Options{Quality: 82}); err != nil {
		return err
	}
	return os.WriteFile(path, buf.Bytes(), 0o644)
}

// killWorker kills a worker that is in the middle of a job, and starts it
// again after its job went to another one.
func killWorker(ctx context.Context, r *recorder) error {
	for i := len(r.jobs) - 1; ; time.Sleep(20 * time.Millisecond) {
		j, err := r.api.Get(ctx, r.jobs[i].ID)
		if err != nil {
			return err
		}
		if j.Done() {
			return errors.New("the job was over before the kill")
		}
		if j.State != "running" {
			continue
		}
		time.Sleep(150 * time.Millisecond)           // well into the stitching
		container := strings.Split(j.Worker, "-")[0] // the host name, which Docker takes from the id
		if _, err := command(ctx, "docker", "kill", "--signal", "KILL", container); err != nil {
			return err
		}
		log.Printf("killed %s", container)
		time.Sleep(13 * time.Second)
		_, err = command(ctx, "docker", "start", container)
		return err
	}
}

func stopQueue(ctx context.Context, _ *recorder) error {
	if _, err := command(ctx, "docker", "stop", "millrace-nats-1"); err != nil {
		return err
	}
	log.Printf("stopped the queue")
	time.Sleep(10 * time.Second)
	_, err := command(ctx, "docker", "start", "millrace-nats-1")
	return err
}
