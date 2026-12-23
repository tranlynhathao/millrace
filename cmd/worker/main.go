// Command worker takes jobs of one class off the queue and runs the engine.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/google/uuid"

	"github.com/tranlynhathao/millrace/internal/blob"
	"github.com/tranlynhathao/millrace/internal/config"
	"github.com/tranlynhathao/millrace/internal/engine"
	"github.com/tranlynhathao/millrace/internal/obs"
	"github.com/tranlynhathao/millrace/internal/queue"
	"github.com/tranlynhathao/millrace/internal/store"
	"github.com/tranlynhathao/millrace/internal/worker"
)

func main() {
	log := obs.Logger("worker")
	if err := run(log); err != nil {
		log.Error("exit", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	r := &config.Reader{}
	deps := config.ReadDeps(r, "worker")
	host, _ := os.Hostname()
	w := &worker.Worker{
		ID:      r.String("WORKER_ID", fmt.Sprintf("%s-%s", host, uuid.NewString()[:8])),
		Class:   r.String("WORKER_CLASS", "cpu"),
		Slots:   r.Int("SLOTS", 1),
		Lease:   deps.Queue.AckWait,
		WorkDir: r.String("WORK_DIR", os.TempDir()),
		Grace:   r.Duration("GRACE", 25*time.Second),
		Engine: engine.Runner{
			Binary:    r.String("ENGINE", "seamd"),
			Timeout:   r.Duration("ENGINE_TIMEOUT", 2*time.Minute),
			MaxPixels: int64(r.Int("MAX_PIXELS", 50_000_000)),
		},
	}
	if err := r.Err(); err != nil {
		return err
	}
	if w.Slots < 1 || w.Lease < 3*time.Second {
		return fmt.Errorf("need SLOTS >= 1 and LEASE >= 3s")
	}
	log = log.With("worker_id", w.ID, "class", w.Class)
	w.Log = log

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	startup, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	stopTracing, err := obs.StartTracing(startup, "worker", log)
	if err != nil {
		return err
	}
	defer func() {
		flush, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		stopTracing(flush)
	}()
	st, err := store.Open(startup, deps.DatabaseURL)
	if err != nil {
		return err
	}
	defer st.Close()
	bs, err := blob.New(deps.Blob)
	if err != nil {
		return err
	}
	q, err := queue.Connect(startup, deps.Queue)
	if err != nil {
		return err
	}
	defer q.Close()
	w.Store, w.Blob, w.Queue = st, bs, q

	go obs.ServeMetrics(ctx, deps.MetricsAddr, log)
	log.Info("started", "slots", w.Slots, "lease", w.Lease)
	err = w.Run(ctx)
	log.Info("stopped")
	return err
}
