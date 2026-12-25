// Command worker runs one tool: it takes the tool's jobs off their queue and
// does them. It is a static binary, to be copied into the tool's image next to
// the manifest that TOOL names. With -register it only makes the tool known.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/google/uuid"

	"github.com/tranlynhathao/millrace/internal/blob"
	"github.com/tranlynhathao/millrace/internal/config"
	"github.com/tranlynhathao/millrace/internal/obs"
	"github.com/tranlynhathao/millrace/internal/queue"
	"github.com/tranlynhathao/millrace/internal/sandbox"
	"github.com/tranlynhathao/millrace/internal/store"
	"github.com/tranlynhathao/millrace/internal/tool"
	"github.com/tranlynhathao/millrace/internal/worker"
)

func main() {
	sandbox.Main() // when started as the helper of a sandbox, this does not return
	register := flag.Bool("register", false, "register the tool and exit")
	check := flag.Bool("check-sandbox", false, "say whether tools can be isolated here, and exit")
	flag.Parse()
	log := obs.Logger("worker")
	if *check {
		if err := sandbox.Check(); err != nil {
			log.Error("cannot isolate tools here", "err", err)
			os.Exit(1)
		}
		log.Info("tools can be isolated here")
		return
	}
	if err := run(log, *register); err != nil {
		log.Error("exit", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger, registerOnly bool) error {
	if err := hideMemory(); err != nil {
		return err
	}
	r := &config.Reader{}
	deps := config.ReadDeps(r, "worker")
	host, _ := os.Hostname()
	w := &worker.Worker{
		ID:      r.String("WORKER_ID", fmt.Sprintf("%s-%s", host, uuid.NewString()[:8])),
		Slots:   r.Int("SLOTS", 1),
		Lease:   deps.Queue.AckWait,
		WorkDir: r.String("WORK_DIR", os.TempDir()),
		Grace:   r.Duration("GRACE", 25*time.Second),
	}
	manifest := r.String("TOOL", "tool.yaml")
	isolation := r.String("SANDBOX", "on")
	if err := r.Err(); err != nil {
		return err
	}
	switch isolation {
	case "off":
		log.Warn("SANDBOX=off: tools run with the worker's own reach, network and limits")
	case "on":
		if !registerOnly {
			if err := sandbox.Check(); err != nil {
				return fmt.Errorf("cannot isolate tools here: %w; SANDBOX=off runs them without", err)
			}
			w.Isolate = true
		}
	default:
		return fmt.Errorf("SANDBOX is on or off, not %q", isolation)
	}
	if w.Slots < 1 || w.Lease < 3*time.Second {
		return fmt.Errorf("need SLOTS >= 1 and LEASE >= 3s")
	}
	t, err := tool.Load(manifest)
	if err != nil {
		return err
	}
	log = log.With("worker_id", w.ID, "tool", t.Name)
	w.Tool, w.Log = t, log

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
	if err := st.RegisterTool(startup, t); err != nil {
		return err
	}
	bs, err := blob.New(deps.Blob)
	if err != nil {
		return err
	}
	q, err := queue.Connect(startup, deps.Queue)
	if err != nil {
		return err
	}
	defer q.Close()
	if registerOnly {
		// The autoscaler watches the consumer, so it must be there before any worker is.
		_, err := q.Consumer(startup, t.Name)
		log.Info("registered", "revision", t.Revision)
		return err
	}
	w.Store, w.Blob, w.Queue = st, bs, q

	go obs.ServeMetrics(ctx, deps.MetricsAddr, log)
	log.Info("started", "revision", t.Revision, "slots", w.Slots, "lease", w.Lease)
	err = w.Run(ctx)
	log.Info("stopped")
	return err
}
