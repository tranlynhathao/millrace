// Package worker takes the jobs of one tool off its queue and runs them.
//
// Delivery is at least once, so every step is written to be repeated: a job
// is claimed with a conditional update, results go to a key unique to the
// claim, and every outcome is fenced by the claim's epoch. A worker that
// dies mid-job stops renewing its lease; the queue redelivers the message
// once AckWait passes, and the next worker takes the job over.
package worker

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/tranlynhathao/millrace/internal/blob"
	"github.com/tranlynhathao/millrace/internal/jobs"
	"github.com/tranlynhathao/millrace/internal/obs"
	"github.com/tranlynhathao/millrace/internal/queue"
	"github.com/tranlynhathao/millrace/internal/store"
	"github.com/tranlynhathao/millrace/internal/tool"
	"github.com/tranlynhathao/millrace/internal/workspace"
)

// Worker is one worker process.
type Worker struct {
	Store *store.Store
	Blob  *blob.Store
	Queue *queue.Queue
	Tool  *tool.Tool
	Log   *slog.Logger

	ID      string        // unique per process; recorded on the jobs it runs
	Slots   int           // jobs run at once, each in a process of its own
	Lease   time.Duration // equal to the queue's AckWait
	WorkDir string
	// Isolate runs the tool in a sandbox; see sandbox.Check and sandbox.Main.
	Isolate bool
	// Grace is how long a stopping worker lets running jobs finish before it
	// cancels them and hands them back.
	Grace time.Duration
}

// Run works until ctx ends, then drains. It returns early only when the tool
// keeps failing to start.
func (w *Worker) Run(ctx context.Context) error {
	cons, err := w.Queue.Consumer(ctx, w.Tool.Name)
	if err != nil {
		return fmt.Errorf("consumer: %w", err)
	}
	obs.WorkerSlots.WithLabelValues(w.Tool.Name).Set(float64(w.Slots))
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	// Jobs outlive ctx by up to Grace: stopping must not cut a job short
	// that would finish in time.
	jobCtx, cancelJobs := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelJobs()
	failures := make(chan error, w.Slots)
	var wg sync.WaitGroup
	for range w.Slots {
		wg.Go(func() {
			if err := w.slot(ctx, jobCtx, cons); err != nil {
				failures <- err
				stop()
			}
		})
	}
	<-ctx.Done()
	w.Log.Info("stopping: no new jobs", "grace", w.Grace)
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(w.Grace):
		w.Log.Warn("grace period over: handing running jobs back")
		cancelJobs()
		<-done
	}
	close(failures)
	return <-failures // nil when there was none
}

// slot runs one job at a time, or one batch of a tool that takes several. It
// fetches no more messages than it can run at once: others would start their
// AckWait clocks while they sit in memory.
func (w *Worker) slot(stop, jobCtx context.Context, cons jetstream.Consumer) error {
	runner, err := w.runner()
	if err != nil {
		return err
	}
	defer runner.Close()
	for failures := 0; stop.Err() == nil; {
		// The tool gets ready before a job is taken, so a machine that cannot
		// run it leaves the jobs to the others.
		if err := w.ready(stop, runner); err != nil && stop.Err() == nil {
			if failures++; failures == 3 {
				return err
			}
			w.Log.Error("the tool does not start", "err", err)
			sleep(stop, time.Duration(failures)*2*time.Second)
			continue
		}
		failures = 0
		batch, err := cons.Fetch(1, jetstream.FetchMaxWait(2*time.Second))
		if err != nil {
			w.Log.Warn("fetch", "err", err)
			sleep(stop, time.Second)
			continue
		}
		for msg := range batch.Messages() {
			w.handle(stop, jobCtx, cons, runner, msg)
		}
		if err := batch.Error(); err != nil && !errors.Is(err, jetstream.ErrNoMessages) && stop.Err() == nil {
			w.Log.Warn("fetch batch", "err", err)
			sleep(stop, time.Second)
		}
	}
	return nil
}

// runner makes the runner of one slot, isolated when the worker isolates.
func (w *Worker) runner() (tool.Runner, error) {
	if !w.Isolate {
		return w.Tool.Runner(), nil
	}
	// A folder of the slot's own, so that no program can read another's jobs.
	folder, err := os.MkdirTemp(w.WorkDir, "slot-")
	if err != nil {
		return nil, err
	}
	return w.Tool.Isolated(folder), nil
}

// ready logs and measures the start of a tool that has to load something.
func (w *Worker) ready(ctx context.Context, runner tool.Runner) error {
	start := time.Now()
	if err := runner.Ready(ctx); err != nil {
		return err
	}
	if took := time.Since(start); took > time.Millisecond { // it was not running yet
		obs.JobStage.WithLabelValues(w.Tool.Name, "start").Observe(took.Seconds())
		w.Log.Info("tool ready", "ms", took.Milliseconds())
	}
	return nil
}

// attempt is one job this worker holds the claim of.
type attempt struct {
	job  jobs.Job
	msg  jetstream.Msg
	log  *slog.Logger
	span trace.Span
	out  *jobLog

	ctx     context.Context // the job's trace; ends when the worker gives up
	run     context.Context // ends also when the lease is lost
	cancel  context.CancelFunc
	lost    atomic.Bool
	alive   sync.WaitGroup // the heartbeat and the log's writer
	outcome string

	dir     string // of the job's inputs
	results string // of what the tool makes
	took    map[string]int64
	request tool.Request
	done    store.Done
	ready   bool // the result is there without a run
	err     error

	saved    *store.SavedWorkspace // of a job that names a workspace
	previous string                // the object its workspace was restored from
}

// handle claims a job for a message and runs it. A tool that takes batches
// first gets what else is waiting, up to its size. A job that was tried before
// runs on its own, so that one that brings its program down does not take its
// neighbours with it again.
func (w *Worker) handle(stop, ctx context.Context, cons jetstream.Consumer, runner tool.Runner, msg jetstream.Msg) {
	first := w.claim(ctx, msg)
	if first == nil {
		return
	}
	together, alone := []*attempt{first}, []*attempt(nil)
	if b := w.Tool.Run.Batch; b != nil && first.job.Attempts == 1 && stop.Err() == nil {
		wait := time.Duration(b.Wait)
		if wait == 0 {
			wait = 10 * time.Millisecond
		}
		more, err := cons.Fetch(b.Max-1, jetstream.FetchMaxWait(wait))
		if err != nil {
			w.Log.Warn("fetch more", "err", err)
		} else {
			for msg := range more.Messages() {
				switch a := w.claim(ctx, msg); {
				case a == nil:
				case a.job.Attempts > 1:
					alone = append(alone, a)
				default:
					together = append(together, a)
				}
			}
		}
	}
	w.work(ctx, runner, together)
	for _, a := range alone {
		w.work(ctx, runner, []*attempt{a})
	}
}

// claim takes the job whose turn it is, and keeps its lease until finish.
func (w *Worker) claim(ctx context.Context, msg jetstream.Msg) *attempt {
	var m jobs.Message
	if err := json.Unmarshal(msg.Data(), &m); err != nil {
		w.Log.Error("unreadable message: dropping it", "err", err)
		_ = msg.Term()
		return nil
	}
	// The message stands for a job that waits, not for the one that will run:
	// the projects take turns.
	job, claimed, wait, err := w.Store.Next(ctx, w.Tool.Name, w.ID, w.Tool.Revision, w.Lease)
	switch {
	case err != nil:
		w.Log.Warn("claim", "err", err)
		_ = msg.NakWithDelay(5 * time.Second)
		return nil
	case !claimed && wait == 0:
		_ = msg.Ack() // no job of the tool is left: one message too many
		return nil
	case !claimed:
		_ = msg.NakWithDelay(wait) // held back by a lease, a pause or a limit
		return nil
	}
	// The trace goes on from the message when it is the job's own.
	parent := obs.ExtractMessage(ctx, msg.Headers())
	if m.JobID != job.ID {
		parent = obs.Extract(ctx, job.Trace)
	}
	ctx, span := obs.Tracer.Start(parent, "attempt", trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(attribute.String("job.id", job.ID.String()), attribute.String("worker.id", w.ID),
			attribute.Int("job.attempt", job.Attempts), attribute.Int64("job.epoch", job.Epoch)))
	log := w.Log.With("job_id", job.ID)
	if id := span.SpanContext().TraceID(); id.IsValid() {
		log = log.With("trace_id", id.String())
	}
	log = log.With("attempt", job.Attempts)
	log.Info("claimed", "epoch", job.Epoch)
	a := &attempt{job: job, msg: msg, log: log, span: span, ctx: ctx, outcome: "not claimed",
		dir: w.dir(job), took: map[string]int64{}}
	if job.Attempts > job.MaxAttempts {
		// Earlier attempts never reported: each one killed its worker.
		if w.bury(ctx, log, msg, job) {
			w.count(a, "dead")
		}
		w.close(a)
		return nil
	}
	if job.Attempts == 1 && job.StartedAt != nil {
		obs.JobStage.WithLabelValues(w.Tool.Name, "queue").Observe(job.StartedAt.Sub(job.CreatedAt).Seconds())
	}

	obs.WorkerBusy.WithLabelValues(w.Tool.Name).Inc()
	a.run, a.cancel = context.WithCancel(ctx)
	a.alive.Go(func() { w.heartbeat(a.run, a.cancel, &a.lost, msg, job) })
	a.out = w.jobLog(log, job.ID, job.Epoch, a.dir)
	// Written with whatever follows: within half a second, or with the outcome of
	// a job that is done sooner.
	a.out.note("attempt %d on %s", job.Attempts, w.ID)
	a.alive.Go(func() { a.out.follow(a.run) })
	return a
}

func (w *Worker) count(a *attempt, result string) {
	a.outcome = result
	obs.JobsFinished.WithLabelValues(w.Tool.Name, result).Inc()
}

func (w *Worker) close(a *attempt) {
	a.span.SetAttributes(attribute.String("job.outcome", a.outcome))
	a.span.End()
}

// work brings claimed jobs to their ends: their files down, the tool over all
// of them at once, their results up, and each outcome recorded on its own.
func (w *Worker) work(ctx context.Context, runner tool.Runner, attempts []*attempt) {
	defer func() {
		for _, a := range attempts {
			_ = workspace.Remove(a.dir)
			_ = workspace.Remove(a.results)
			obs.WorkerBusy.WithLabelValues(w.Tool.Name).Dec()
		}
	}()
	_ = each(len(attempts), func(i int) error {
		a := attempts[i]
		a.dir, a.results = w.dir(a.job), filepath.Join(w.dir(a.job), "out")
		if p, ok := runner.(tool.Placer); ok {
			a.dir, a.results = p.Place(filepath.Base(a.dir))
			a.out.hide = w.hiding(a.dir, a.results) // before anything is said
		}
		a.err = w.prepare(a)
		return nil
	})
	var due []*attempt
	for _, a := range attempts {
		if a.err == nil && !a.ready && !a.lost.Load() {
			due = append(due, a)
		}
	}
	if len(due) > 0 {
		w.execute(ctx, runner, due)
	}
	_ = each(len(attempts), func(i int) error {
		w.finish(ctx, attempts[i])
		return nil
	})
}

// finish records what came of an attempt and answers its message.
func (w *Worker) finish(ctx context.Context, a *attempt) {
	defer w.close(a)
	a.cancel()
	a.alive.Wait()
	job, msg, log, out, done, runErr := a.job, a.msg, a.log, a.out, a.done, a.err
	count := func(result string) { w.count(a, result) }

	// Outcomes are written even when the worker is stopping.
	finish, cancel := context.WithTimeout(context.WithoutCancel(a.ctx), 10*time.Second)
	defer cancel()
	var failure *tool.Error
	switch {
	case a.lost.Load():
	case ctx.Err() != nil:
		out.note("handed back unfinished: the worker is stopping")
	case runErr == nil && done.CachedFrom != nil:
		out.note("done before: the result of job %s", done.CachedFrom)
		out.advance(100)
	case runErr == nil:
		out.note("succeeded in %s", time.Since(*job.StartedAt).Round(time.Millisecond))
		out.advance(100)
	case errors.As(runErr, &failure) && failure.Final:
		out.note("failed: %s: %s", failure.Kind, short(failure.Message))
	default:
		kind := "transient"
		if errors.As(runErr, &failure) {
			kind = failure.Kind
		}
		out.note("attempt failed: %s: %s", kind, publicMessage(kind))
	}
	// The last lines go with the outcome, so that a finished job's log is whole;
	// without an outcome to record, on their own.
	var last *store.Tail
	if a.lost.Load() || ctx.Err() != nil {
		out.end(finish)
	} else {
		last = out.take()
	}
	failure = nil
	if a.saved != nil && (a.lost.Load() || ctx.Err() != nil || runErr != nil) {
		w.discard(finish, a.saved.Object)
	}
	switch {
	case a.lost.Load():
		log.Warn("lease lost: the job is no longer this worker's")
		count("lost")
	case ctx.Err() != nil:
		if ok, err := w.Store.Release(finish, job.ID, job.Epoch); err != nil || !ok {
			log.Warn("release", "err", err, "released", ok)
		}
		_ = msg.Nak()
		log.Info("handed back unfinished")
		count("released")
	case runErr == nil:
		done.Last, done.Workspace = last, a.saved
		ok, err := w.Store.Succeed(finish, job.ID, job.Epoch, done)
		if err != nil && !errors.Is(err, store.ErrWorkspaceMoved) && !errors.Is(err, store.ErrWorkspaceFull) {
			// A log that cannot be written does not fail its job.
			log.Warn("record success with its log", "err", err)
			done.Last = nil
			ok, err = w.Store.Succeed(finish, job.ID, job.Epoch, done)
		}
		switch {
		case errors.Is(err, store.ErrWorkspaceMoved):
			// What it made is from files that are not the newest: run it again.
			w.discard(finish, a.saved.Object)
			if ok, err := w.Store.Release(finish, job.ID, job.Epoch); err != nil || !ok {
				log.Warn("release", "err", err, "released", ok)
			}
			log.Warn("the workspace changed meanwhile: handed back")
			_ = msg.NakWithDelay(time.Second)
			count("released")
			return
		case errors.Is(err, store.ErrWorkspaceFull):
			w.discard(finish, a.saved.Object)
			if _, ok, err := w.Store.Fail(finish, job.ID, job.Epoch, true, "workspace_full", store.ErrWorkspaceFull.Error(), 0); err != nil || !ok {
				log.Error("record failure", "err", err, "recorded", ok)
				_ = msg.NakWithDelay(5 * time.Second)
				return
			}
			_ = msg.Ack()
			count("failed")
			return
		}
		if err == nil && a.saved != nil {
			var now store.Workspace
			var look error
			if !ok {
				now, look = w.Store.GetWorkspace(finish, job.Project, a.saved.Name)
			}
			w.discard(finish, useless(ok, now, look, a.previous, a.saved.Object))
		}
		if err != nil {
			log.Error("record success", "err", err)
			_ = msg.NakWithDelay(5 * time.Second)
			return
		} else if !ok {
			// The message still stands for a job: whoever took this one over
			// holds another message.
			log.Warn("success not recorded: the attempt was taken over")
			_ = msg.NakWithDelay(time.Second)
			return
		}
		_ = msg.Ack()
		count("succeeded")
		obs.JobLatency.WithLabelValues(w.Tool.Name).Observe(time.Since(job.CreatedAt).Seconds())
		log.Info("succeeded")
	case errors.As(runErr, &failure) && failure.Final:
		_, ok, err := w.Store.Fail(finish, job.ID, job.Epoch, true, failure.Kind, short(failure.Message), 0, last)
		if err != nil {
			_, ok, err = w.Store.Fail(finish, job.ID, job.Epoch, true, failure.Kind, short(failure.Message), 0)
		}
		if err != nil || !ok {
			log.Error("record failure", "err", err, "recorded", ok)
			_ = msg.NakWithDelay(5 * time.Second)
			return
		}
		_ = msg.Ack()
		count("failed")
		log.Info("failed", "kind", failure.Kind, "err", short(failure.Message))
	default:
		kind := "transient"
		if failure != nil {
			kind = failure.Kind
		}
		delay := backoff(job.Attempts)
		state, _, err := w.Store.Fail(finish, job.ID, job.Epoch, false, kind, publicMessage(kind), delay, last)
		if err != nil {
			state, _, err = w.Store.Fail(finish, job.ID, job.Epoch, false, kind, publicMessage(kind), delay)
		}
		if err != nil {
			log.Error("record failure", "err", err)
			_ = msg.NakWithDelay(5 * time.Second)
			return
		}
		if state == jobs.Dead {
			w.deadLetter(finish, log, job, kind, runErr.Error())
			_ = msg.Term()
			count("dead")
			return
		}
		_ = msg.NakWithDelay(delay)
		count("retried")
		log.Warn("will retry", "kind", kind, "err", runErr, "in", delay)
	}
}

// publicMessage is what a client reads about a failure that was not the
// job's fault. The real error can hold addresses and a program's output, so it
// goes to the log and the dead-letter subject only.
func publicMessage(kind string) string {
	if kind == "timeout" {
		return "the tool took too long"
	}
	return "a temporary problem on the server"
}

// heartbeat keeps the message and the lease alive while the job runs, and
// cancels the run if the lease turns out to be someone else's.
func (w *Worker) heartbeat(ctx context.Context, cancel context.CancelFunc, lost *atomic.Bool, msg jetstream.Msg, job jobs.Job) {
	ticker := time.NewTicker(w.Lease / 3)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		_ = msg.InProgress()
		ok, err := w.Store.Extend(ctx, job.ID, job.Epoch, w.Lease)
		if err == nil && !ok {
			lost.Store(true)
			cancel()
			return
		}
	}
}

// dir is where an attempt at a job keeps its files.
func (w *Worker) dir(job jobs.Job) string {
	return filepath.Join(w.WorkDir, fmt.Sprintf("%s-%d", job.ID, job.Epoch))
}

// prepare downloads an attempt's inputs, and takes an earlier result when the
// same work was done before and the job may use that.
func (w *Worker) prepare(a *attempt) error {
	job := a.job
	// The job may have been accepted for another revision of the tool.
	params, err := w.Tool.CheckParams(job.Params)
	if err == nil {
		err = w.Tool.CheckInputs(len(job.Inputs))
	}
	if err != nil {
		return &tool.Error{Final: true, Kind: "invalid_job", Message: err.Error()}
	}
	a.request = tool.Request{Params: params, Inputs: make([]string, len(job.Inputs)), Out: a.results,
		Say: a.out.say, Progress: a.out.advance}
	if err := os.MkdirAll(a.request.Out, 0o700); err != nil {
		return err
	}
	downloadCtx, done := w.stage(a.run, "download", a.took)
	err = each(len(job.Inputs), func(i int) error {
		path := filepath.Join(a.dir, fmt.Sprintf("in-%d", i))
		if err := w.Blob.Download(downloadCtx, job.Inputs[i], path); errors.Is(err, blob.ErrNotFound) {
			return &tool.Error{Final: true, Kind: "input_missing", Message: fmt.Sprintf("file %d no longer exists", i+1)}
		} else if err != nil {
			return fmt.Errorf("download: %w", err)
		}
		ending, err := w.Tool.Kind(path)
		var refused *tool.Error
		if errors.As(err, &refused) {
			refused.Message = fmt.Sprintf("file %d %s", i+1, refused.Message)
		}
		if err != nil {
			return err
		}
		a.request.Inputs[i] = path + ending
		return os.Rename(path, a.request.Inputs[i])
	})
	done(err)
	if err != nil {
		return err
	}
	if job.Workspace != "" {
		// What the job makes depends on what the workspace holds: it is run.
		restoreCtx, done := w.stage(a.run, "restore", a.took)
		err := w.restore(restoreCtx, a)
		done(err)
		return err
	}

	key, err := w.cacheKey(params, a.request.Inputs)
	if err != nil {
		return err
	}
	a.done.CacheKey = key
	if job.Cache && key != nil {
		if hit, ok := w.cached(a.run, a.log, job.Project, key); ok {
			a.done, a.ready = store.Done{Result: hit.Result, Outputs: hit.Outputs, CacheKey: key, CachedFrom: &hit.Job}, true
		}
	}

	return nil
}

// batcher is a runner that can take several jobs at once.
type batcher interface {
	RunBatch(ctx context.Context, batch []tool.Request) []tool.Outcome
}

// execute runs the tool over the attempts and uploads what it made. One that
// loses its lease on the way does not stop the others; the run is cut short
// only when nobody is left to want it.
func (w *Worker) execute(ctx context.Context, runner tool.Runner, due []*attempt) {
	run, cancel := context.WithCancel(ctx)
	defer cancel()
	var wanted atomic.Int32
	wanted.Store(int32(len(due)))
	var timeout time.Duration
	requests := make([]tool.Request, len(due))
	ran := make([]func(error), len(due))
	for i, a := range due {
		defer context.AfterFunc(a.run, func() {
			if wanted.Add(-1) == 0 {
				cancel()
			}
		})()
		requests[i] = a.request
		_, ran[i] = w.stage(a.run, "run", a.took)
		if a.job.Timeout > 0 && (timeout == 0 || a.job.Timeout < timeout) {
			timeout = a.job.Timeout
		}
	}
	if timeout > 0 {
		var stop context.CancelFunc
		run, stop = context.WithTimeout(run, timeout)
		defer stop()
	}
	var outcomes []tool.Outcome
	if b, ok := runner.(batcher); ok && w.Tool.Run.Batch != nil {
		obs.BatchSize.WithLabelValues(w.Tool.Name).Observe(float64(len(due)))
		outcomes = b.RunBatch(run, requests)
	} else {
		result, err := runner.Run(run, requests[0])
		outcomes = []tool.Outcome{{Result: result, Err: err}}
	}
	// The step's own time ran out, not the worker's: that is a timeout.
	late := ctx.Err() == nil && errors.Is(run.Err(), context.DeadlineExceeded)
	for i, a := range due {
		a.done.Result, a.err = outcomes[i].Result, outcomes[i].Err
		if a.err != nil && late {
			a.err = &tool.Error{Kind: "timeout", Message: fmt.Sprintf("ran longer than %s", timeout)}
		}
		ran[i](a.err)
	}
	_ = each(len(due), func(i int) error {
		if a := due[i]; a.err == nil && !a.lost.Load() {
			a.err = w.upload(a)
		}
		return nil
	})
}

// upload stores what the tool made for an attempt.
func (w *Worker) upload(a *attempt) error {
	uploadCtx, done := w.stage(a.run, "upload", a.took)
	outputs := make([]jobs.Output, len(w.Tool.Outputs))
	err := each(len(outputs), func(i int) error {
		o := w.Tool.Outputs[i]
		path := filepath.Join(a.request.Out, o.Name)
		info, err := os.Lstat(path) // a link could lead to a file that is not the job's
		if err != nil || !info.Mode().IsRegular() {
			return &tool.Error{Kind: "tool_error", Message: "the tool did not write " + o.Name}
		}
		outputs[i] = jobs.Output{Name: o.Name, Type: o.Type, Bytes: info.Size(),
			Key: fmt.Sprintf("results/%s/%d/%s", a.job.ID, a.job.Epoch, o.Name)}
		if err := w.Blob.Upload(uploadCtx, outputs[i].Key, path, o.Type); err != nil {
			return fmt.Errorf("upload: %w", err)
		}
		return nil
	})
	if err == nil && a.saved != nil {
		err = w.keep(uploadCtx, a)
	}
	done(err)
	if err != nil {
		return err
	}
	a.log.Info("executed", "ms", a.took)
	a.done.Outputs = outputs
	return nil
}

// cacheKey says what a result is of: the tool and its revision, the parameters
// and the content of the files. It is nil for a tool that is not repeatable.
func (w *Worker) cacheKey(params json.RawMessage, files []string) ([]byte, error) {
	if w.Tool.Cache != nil && !*w.Tool.Cache {
		return nil, nil
	}
	sums := make([][]byte, len(files))
	err := each(len(files), func(i int) error {
		f, err := os.Open(files[i])
		if err != nil {
			return err
		}
		defer f.Close()
		h := sha256.New()
		if _, err := io.Copy(h, f); err != nil {
			return err
		}
		sums[i] = h.Sum(nil)
		return nil
	})
	if err != nil {
		return nil, err
	}
	b, err := json.Marshal([]any{w.Tool.Name, w.Tool.Revision, params, sums})
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(b)
	return sum[:], nil
}

// cached finds an earlier job of the project that did this work and whose files
// are still there.
func (w *Worker) cached(ctx context.Context, log *slog.Logger, project uuid.UUID, key []byte) (store.CacheHit, bool) {
	hit, err := w.Store.Cached(ctx, project, key)
	if err != nil {
		if !errors.Is(err, store.ErrNotFound) {
			log.Warn("cache", "err", err) // the work is done again, which is always right
		}
		return hit, false
	}
	for _, o := range hit.Outputs {
		if _, err := w.Blob.Size(ctx, o.Key); err != nil {
			return hit, false
		}
	}
	log.Info("cache hit", "from", hit.Job)
	return hit, true
}

// each calls do for 0 to n-1 at once and returns the first error by number.
func each(n int, do func(i int) error) error {
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() { errs[i] = do(i) })
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

// short keeps a tool's message to a length fit for a database row.
func short(message string) string {
	const most = 500
	if len(message) <= most {
		return message
	}
	return strings.ToValidUTF8(message[:most], "") + "..."
}

// stage starts a step of an attempt, as a span and a metric; done ends it
// and notes its milliseconds in took.
func (w *Worker) stage(ctx context.Context, name string, took map[string]int64) (_ context.Context, done func(error)) {
	start := time.Now()
	ctx, span := obs.Tracer.Start(ctx, name)
	return ctx, func(err error) {
		elapsed := time.Since(start)
		took[name] = elapsed.Milliseconds()
		obs.JobStage.WithLabelValues(w.Tool.Name, name).Observe(elapsed.Seconds())
		obs.End(span, err)
	}
}

func (w *Worker) bury(ctx context.Context, log *slog.Logger, msg jetstream.Msg, job jobs.Job) bool {
	message := fmt.Sprintf("%d attempts ended without a report; the job may crash its worker", job.Attempts-1)
	if _, err := w.Store.Bury(ctx, job.ID, job.Epoch, message); err != nil {
		log.Error("bury", "err", err)
		_ = msg.NakWithDelay(5 * time.Second)
		return false
	}
	w.deadLetter(ctx, log, job, "too_many_attempts", message)
	_ = msg.Term()
	return true
}

// deadLetter records a dead job on the dead stream for operators.
func (w *Worker) deadLetter(ctx context.Context, log *slog.Logger, job jobs.Job, kind, message string) {
	payload, _ := json.Marshal(map[string]any{"job_id": job.ID, "attempts": job.Attempts, "kind": kind, "error": message})
	if err := w.Queue.Publish(ctx, "dead."+w.Tool.Name, job.ID.String()+"-dead", payload, nil); err != nil {
		log.Error("dead letter", "err", err)
	}
	log.Error("dead", "kind", kind, "err", message)
}

// backoff is exponential with full jitter, capped at a minute.
func backoff(attempt int) time.Duration {
	ceiling := min(time.Second<<min(attempt, 6), time.Minute)
	return time.Duration(rand.Int64N(int64(ceiling))) + 500*time.Millisecond
}

func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
