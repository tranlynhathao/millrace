// Package worker takes jobs off the queue and runs them.
//
// Delivery is at least once, so every step is written to be repeated: a job
// is claimed with a conditional update, results go to a key unique to the
// claim, and every outcome is fenced by the claim's epoch. A worker that
// dies mid-job stops renewing its lease; the queue redelivers the message
// once AckWait passes, and the next worker takes the job over.
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/tranlynhathao/millrace/internal/blob"
	"github.com/tranlynhathao/millrace/internal/engine"
	"github.com/tranlynhathao/millrace/internal/jobs"
	"github.com/tranlynhathao/millrace/internal/obs"
	"github.com/tranlynhathao/millrace/internal/queue"
	"github.com/tranlynhathao/millrace/internal/store"
)

// Worker is one worker process.
type Worker struct {
	Store  *store.Store
	Blob   *blob.Store
	Queue  *queue.Queue
	Engine engine.Runner
	Log    *slog.Logger

	ID      string        // unique per process; recorded on the jobs it runs
	Class   string        // cpu or gpu
	Slots   int           // jobs run at once
	Lease   time.Duration // equal to the queue's AckWait
	WorkDir string
	// Grace is how long a stopping worker lets running jobs finish before it
	// cancels them and hands them back.
	Grace time.Duration
}

// Run works until ctx ends, then drains.
func (w *Worker) Run(ctx context.Context) error {
	cons, err := w.Queue.Consumer(ctx, w.Class)
	if err != nil {
		return fmt.Errorf("consumer: %w", err)
	}
	obs.WorkerSlots.WithLabelValues(w.Class).Set(float64(w.Slots))
	// Jobs outlive ctx by up to Grace: stopping must not cut a job short
	// that would finish in time.
	jobCtx, cancelJobs := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelJobs()
	var wg sync.WaitGroup
	for range w.Slots {
		wg.Go(func() { w.slot(ctx, jobCtx, cons) })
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
	return nil
}

// slot fetches one message at a time. Fetching more than a slot can run
// would start their AckWait clocks while they sit in memory.
func (w *Worker) slot(stop, jobCtx context.Context, cons jetstream.Consumer) {
	for stop.Err() == nil {
		batch, err := cons.Fetch(1, jetstream.FetchMaxWait(2*time.Second))
		if err != nil {
			w.Log.Warn("fetch", "err", err)
			sleep(stop, time.Second)
			continue
		}
		for msg := range batch.Messages() {
			w.handle(jobCtx, msg)
		}
		if err := batch.Error(); err != nil && !errors.Is(err, jetstream.ErrNoMessages) && stop.Err() == nil {
			w.Log.Warn("fetch batch", "err", err)
			sleep(stop, time.Second)
		}
	}
}

func (w *Worker) handle(ctx context.Context, msg jetstream.Msg) {
	var m jobs.Message
	if err := json.Unmarshal(msg.Data(), &m); err != nil {
		w.Log.Error("unreadable message: dropping it", "err", err)
		_ = msg.Term()
		return
	}
	ctx, span := obs.Tracer.Start(obs.ExtractMessage(ctx, msg.Headers()), "attempt",
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(attribute.String("job.id", m.JobID.String()), attribute.String("worker.id", w.ID)))
	outcome := "not claimed"
	defer func() {
		span.SetAttributes(attribute.String("job.outcome", outcome))
		span.End()
	}()
	log := w.Log.With("job_id", m.JobID)
	if id := span.SpanContext().TraceID(); id.IsValid() {
		log = log.With("trace_id", id.String())
	}
	job, claimed, err := w.Store.Claim(ctx, m.JobID, w.ID, w.Lease)
	if err != nil {
		log.Warn("claim", "err", err)
		_ = msg.NakWithDelay(5 * time.Second)
		return
	}
	if !claimed {
		switch {
		case job.State.Terminal():
			_ = msg.Ack() // a duplicate delivery of a finished job
		case job.State == jobs.Running:
			// Another worker holds the lease, or held it and died: the queue
			// redelivers at about the moment the lease ends, often just before.
			_ = msg.NakWithDelay(job.LeaseLeft + 50*time.Millisecond)
		default:
			_ = msg.NakWithDelay(time.Second)
		}
		return
	}
	log = log.With("attempt", job.Attempts)
	span.SetAttributes(attribute.Int("job.attempt", job.Attempts), attribute.Int64("job.epoch", job.Epoch))
	log.Info("claimed", "epoch", job.Epoch)
	count := func(result string) {
		outcome = result
		obs.JobsFinished.WithLabelValues(w.Class, result).Inc()
	}
	if job.Attempts > job.MaxAttempts {
		// Earlier attempts never reported: each one killed its worker.
		if w.bury(ctx, log, msg, job) {
			count("dead")
		}
		return
	}
	if job.Attempts == 1 && job.StartedAt != nil {
		obs.JobStage.WithLabelValues(w.Class, "queue").Observe(job.StartedAt.Sub(job.CreatedAt).Seconds())
	}

	obs.WorkerBusy.WithLabelValues(w.Class).Inc()
	defer obs.WorkerBusy.WithLabelValues(w.Class).Dec()
	runCtx, cancelRun := context.WithCancel(ctx)
	var lost atomic.Bool
	heartbeatDone := make(chan struct{})
	go func() {
		defer close(heartbeatDone)
		w.heartbeat(runCtx, cancelRun, &lost, msg, job)
	}()
	resultKey, report, runErr := w.execute(runCtx, log, job)
	cancelRun()
	<-heartbeatDone

	// Outcomes are written even when the worker is stopping.
	finish, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	var engErr *engine.Error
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
		result, _ := json.Marshal(report) // a Report always marshals
		if ok, err := w.Store.Succeed(finish, job.ID, job.Epoch, resultKey, result); err != nil {
			log.Error("record success", "err", err)
			_ = msg.NakWithDelay(5 * time.Second)
			return
		} else if !ok {
			log.Warn("success not recorded: the attempt was taken over")
		}
		_ = msg.Ack()
		count("succeeded")
		obs.JobLatency.WithLabelValues(w.Class).Observe(time.Since(job.CreatedAt).Seconds())
		log.Info("succeeded", "size", report.Size, "stitch_ms", report.TimingsMS["stitch"])
	case errors.As(runErr, &engErr) && engErr.Permanent:
		if _, _, err := w.Store.Fail(finish, job.ID, job.Epoch, true, engErr.Kind, engErr.Message); err != nil {
			log.Error("record failure", "err", err)
			_ = msg.NakWithDelay(5 * time.Second)
			return
		}
		_ = msg.Ack()
		count("failed")
		log.Info("failed", "kind", engErr.Kind, "err", engErr.Message)
	default:
		kind := "transient"
		if engErr != nil {
			kind = engErr.Kind
		}
		state, _, err := w.Store.Fail(finish, job.ID, job.Epoch, false, kind, publicMessage(kind))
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
		delay := backoff(job.Attempts)
		_ = msg.NakWithDelay(delay)
		count("retried")
		log.Warn("will retry", "kind", kind, "err", runErr, "in", delay)
	}
}

// publicMessage is what a client reads about a failure that was not the
// photos' fault. The real error can hold addresses and engine output, so it
// goes to the log and the dead-letter subject only.
func publicMessage(kind string) string {
	if kind == "timeout" {
		return "stitching took too long"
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

// execute downloads the inputs, runs the engine and uploads the panorama.
func (w *Worker) execute(ctx context.Context, log *slog.Logger, job jobs.Job) (string, engine.Report, error) {
	dir := filepath.Join(w.WorkDir, fmt.Sprintf("%s-%d", job.ID, job.Epoch))
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", engine.Report{}, err
	}
	defer os.RemoveAll(dir)

	took := map[string]int64{}
	_, done := w.stage(ctx, "download", took)
	paths := make([]string, len(job.Spec.Inputs))
	errs := make([]error, len(job.Spec.Inputs))
	var wg sync.WaitGroup
	for i, key := range job.Spec.Inputs {
		paths[i] = filepath.Join(dir, fmt.Sprintf("in-%d", i))
		wg.Go(func() { errs[i] = w.Blob.Download(ctx, key, paths[i]) })
	}
	wg.Wait()
	done(errors.Join(errs...))
	for _, err := range errs {
		if errors.Is(err, blob.ErrNotFound) {
			return "", engine.Report{}, &engine.Error{Permanent: true, Kind: "input_missing", Message: "an input photo no longer exists"}
		}
		if err != nil {
			return "", engine.Report{}, fmt.Errorf("download: %w", err)
		}
	}

	engineCtx, done := w.stage(ctx, "engine", took)
	out := filepath.Join(dir, "panorama.jpg")
	report, err := w.Engine.Run(engineCtx, engine.Request{Version: job.Spec.Version, Mode: string(job.Spec.Mode), Inputs: paths, Output: out})
	done(err)
	if err != nil {
		return "", report, err
	}

	uploadCtx, done := w.stage(ctx, "upload", took)
	key := fmt.Sprintf("results/%s/%d.jpg", job.ID, job.Epoch)
	err = w.Blob.Upload(uploadCtx, key, out, "image/jpeg")
	done(err)
	if err != nil {
		return "", report, fmt.Errorf("upload: %w", err)
	}
	log.Info("executed", "ms", took)
	return key, report, nil
}

// stage starts a step of an attempt, as a span and a metric; done ends it
// and notes its milliseconds in took.
func (w *Worker) stage(ctx context.Context, name string, took map[string]int64) (_ context.Context, done func(error)) {
	start := time.Now()
	ctx, span := obs.Tracer.Start(ctx, name)
	return ctx, func(err error) {
		elapsed := time.Since(start)
		took[name] = elapsed.Milliseconds()
		obs.JobStage.WithLabelValues(w.Class, name).Observe(elapsed.Seconds())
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
	if err := w.Queue.Publish(ctx, "dead."+w.Class, job.ID.String()+"-dead", payload, nil); err != nil {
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
