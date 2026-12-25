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

// slot runs one job at a time. It fetches one message at a time too: more
// than it can run would start their AckWait clocks while they sit in memory.
func (w *Worker) slot(stop, jobCtx context.Context, cons jetstream.Consumer) error {
	runner := w.Tool.Runner()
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
			w.handle(jobCtx, runner, msg)
		}
		if err := batch.Error(); err != nil && !errors.Is(err, jetstream.ErrNoMessages) && stop.Err() == nil {
			w.Log.Warn("fetch batch", "err", err)
			sleep(stop, time.Second)
		}
	}
	return nil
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

func (w *Worker) handle(ctx context.Context, runner tool.Runner, msg jetstream.Msg) {
	var m jobs.Message
	if err := json.Unmarshal(msg.Data(), &m); err != nil {
		w.Log.Error("unreadable message: dropping it", "err", err)
		_ = msg.Term()
		return
	}
	// The message stands for a job that waits, not for the one that will run:
	// the projects take turns.
	job, claimed, wait, err := w.Store.Next(ctx, w.Tool.Name, w.ID, w.Tool.Revision, w.Lease)
	switch {
	case err != nil:
		w.Log.Warn("claim", "err", err)
		_ = msg.NakWithDelay(5 * time.Second)
		return
	case !claimed && wait == 0:
		_ = msg.Ack() // no job of the tool is left: one message too many
		return
	case !claimed:
		_ = msg.NakWithDelay(wait) // held back by a lease, a pause or a limit
		return
	}
	// The trace goes on from the message when it is the job's own.
	parent := obs.ExtractMessage(ctx, msg.Headers())
	if m.JobID != job.ID {
		parent = obs.Extract(ctx, job.Trace)
	}
	ctx, span := obs.Tracer.Start(parent, "attempt", trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(attribute.String("job.id", job.ID.String()), attribute.String("worker.id", w.ID)))
	outcome := "not claimed"
	defer func() {
		span.SetAttributes(attribute.String("job.outcome", outcome))
		span.End()
	}()
	log := w.Log.With("job_id", job.ID)
	if id := span.SpanContext().TraceID(); id.IsValid() {
		log = log.With("trace_id", id.String())
	}
	log = log.With("attempt", job.Attempts)
	span.SetAttributes(attribute.Int("job.attempt", job.Attempts), attribute.Int64("job.epoch", job.Epoch))
	log.Info("claimed", "epoch", job.Epoch)
	count := func(result string) {
		outcome = result
		obs.JobsFinished.WithLabelValues(w.Tool.Name, result).Inc()
	}
	if job.Attempts > job.MaxAttempts {
		// Earlier attempts never reported: each one killed its worker.
		if w.bury(ctx, log, msg, job) {
			count("dead")
		}
		return
	}
	if job.Attempts == 1 && job.StartedAt != nil {
		obs.JobStage.WithLabelValues(w.Tool.Name, "queue").Observe(job.StartedAt.Sub(job.CreatedAt).Seconds())
	}

	obs.WorkerBusy.WithLabelValues(w.Tool.Name).Inc()
	defer obs.WorkerBusy.WithLabelValues(w.Tool.Name).Dec()
	runCtx, cancelRun := context.WithCancel(ctx)
	var lost atomic.Bool
	heartbeatDone := make(chan struct{})
	go func() {
		defer close(heartbeatDone)
		w.heartbeat(runCtx, cancelRun, &lost, msg, job)
	}()
	out := w.jobLog(log, job.ID, job.Epoch, w.dir(job))
	// Written with whatever follows: within half a second, or with the outcome of
	// a job that is done sooner.
	out.note("attempt %d on %s", job.Attempts, w.ID)
	followDone := make(chan struct{})
	go func() {
		defer close(followDone)
		out.follow(runCtx)
	}()
	done, runErr := w.execute(runCtx, log, runner, job, out)
	cancelRun()
	<-heartbeatDone
	<-followDone

	// Outcomes are written even when the worker is stopping.
	finish, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	var failure *tool.Error
	switch {
	case lost.Load():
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
	if lost.Load() || ctx.Err() != nil {
		out.end(finish)
	} else {
		last = out.take()
	}
	failure = nil
	switch {
	case lost.Load():
		log.Warn("lease lost: another worker took the job over")
		count("lost")
	case ctx.Err() != nil:
		if ok, err := w.Store.Release(finish, job.ID, job.Epoch); err != nil || !ok {
			log.Warn("release", "err", err, "released", ok)
		}
		_ = msg.Nak()
		log.Info("handed back unfinished")
		count("released")
	case runErr == nil:
		done.Last = last
		ok, err := w.Store.Succeed(finish, job.ID, job.Epoch, done)
		if err != nil { // a log that cannot be written does not fail its job
			log.Warn("record success with its log", "err", err)
			done.Last = nil
			ok, err = w.Store.Succeed(finish, job.ID, job.Epoch, done)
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

// execute downloads the inputs, runs the tool and uploads what it made, unless
// the same work was done before and the job may use that.
func (w *Worker) execute(ctx context.Context, log *slog.Logger, runner tool.Runner, job jobs.Job,
	out *jobLog) (store.Done, error) {
	var none store.Done
	// The job may have been accepted for another revision of the tool.
	params, err := w.Tool.CheckParams(job.Params)
	if err == nil {
		err = w.Tool.CheckInputs(len(job.Inputs))
	}
	if err != nil {
		return none, &tool.Error{Final: true, Kind: "invalid_job", Message: err.Error()}
	}
	dir := w.dir(job)
	request := tool.Request{Params: params, Inputs: make([]string, len(job.Inputs)), Out: filepath.Join(dir, "out"),
		Say: out.say, Progress: out.advance}
	if err := os.MkdirAll(request.Out, 0o700); err != nil {
		return none, err
	}
	defer os.RemoveAll(dir)

	took := map[string]int64{}
	downloadCtx, done := w.stage(ctx, "download", took)
	err = each(len(job.Inputs), func(i int) error {
		path := filepath.Join(dir, fmt.Sprintf("in-%d", i))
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
		request.Inputs[i] = path + ending
		return os.Rename(path, request.Inputs[i])
	})
	done(err)
	if err != nil {
		return none, err
	}

	key, err := w.cacheKey(params, request.Inputs)
	if err != nil {
		return none, err
	}
	if job.Cache && key != nil {
		if hit, ok := w.cached(ctx, log, job.Project, key); ok {
			return store.Done{Result: hit.Result, Outputs: hit.Outputs, CacheKey: key, CachedFrom: &hit.Job}, nil
		}
	}

	runCtx, done := w.stage(ctx, "run", took)
	if job.Timeout > 0 {
		var cancel context.CancelFunc
		runCtx, cancel = context.WithTimeout(runCtx, job.Timeout)
		defer cancel()
	}
	result, err := runner.Run(runCtx, request)
	// The step's own time ran out, not the worker's: that is a timeout.
	if err != nil && ctx.Err() == nil && errors.Is(runCtx.Err(), context.DeadlineExceeded) {
		err = &tool.Error{Kind: "timeout", Message: fmt.Sprintf("ran longer than %s", job.Timeout)}
	}
	done(err)
	if err != nil {
		return none, err
	}

	uploadCtx, done := w.stage(ctx, "upload", took)
	outputs := make([]jobs.Output, len(w.Tool.Outputs))
	err = each(len(outputs), func(i int) error {
		o := w.Tool.Outputs[i]
		path := filepath.Join(request.Out, o.Name)
		info, err := os.Lstat(path) // a link could lead to a file that is not the job's
		if err != nil || !info.Mode().IsRegular() {
			return &tool.Error{Kind: "tool_error", Message: "the tool did not write " + o.Name}
		}
		outputs[i] = jobs.Output{Name: o.Name, Type: o.Type, Bytes: info.Size(),
			Key: fmt.Sprintf("results/%s/%d/%s", job.ID, job.Epoch, o.Name)}
		if err := w.Blob.Upload(uploadCtx, outputs[i].Key, path, o.Type); err != nil {
			return fmt.Errorf("upload: %w", err)
		}
		return nil
	})
	done(err)
	if err != nil {
		return none, err
	}
	log.Info("executed", "ms", took)
	return store.Done{Result: result, Outputs: outputs, CacheKey: key}, nil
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
