// Command api serves the HTTP API and, unless RELAY=false, runs an outbox
// relay beside it.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
	_ "time/tzdata" // schedules name time zones, and the image may have none

	"github.com/tranlynhathao/millrace/internal/api"
	"github.com/tranlynhathao/millrace/internal/blob"
	"github.com/tranlynhathao/millrace/internal/config"
	"github.com/tranlynhathao/millrace/internal/hooks"
	"github.com/tranlynhathao/millrace/internal/obs"
	"github.com/tranlynhathao/millrace/internal/queue"
	"github.com/tranlynhathao/millrace/internal/relay"
	"github.com/tranlynhathao/millrace/internal/store"
)

func main() {
	log := obs.Logger("api")
	if err := run(log); err != nil {
		log.Error("exit", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	r := &config.Reader{}
	deps := config.ReadDeps(r, "api")
	addr := r.String("HTTP_ADDR", ":8080")
	runRelay := r.Bool("RELAY", true)
	bootstrapKey := r.String("BOOTSTRAP_API_KEY", "")
	operatorKey := r.String("OPERATOR_KEY", "")
	srv := &api.Server{
		OperatorKey:   operatorKey,
		Log:           log,
		MaxAttempts:   r.Int("MAX_ATTEMPTS", 4),
		MaxInputBytes: int64(r.Int("MAX_INPUT_BYTES", 25<<20)),
		UploadTTL:     r.Duration("UPLOAD_TTL", 15*time.Minute),
		ResultTTL:     r.Duration("RESULT_TTL", time.Hour),
		WorkspaceTTL:  r.Duration("WORKSPACE_TTL", 7*24*time.Hour),
		RatePerSecond: r.Float("RATE_PER_SECOND", 20),
		Burst:         r.Int("RATE_BURST", 40),
	}
	allowed := r.String("WEBHOOK_ALLOW", "")
	if err := r.Err(); err != nil {
		return err
	}
	guard, err := hooks.ParseAllow(allowed)
	if err != nil {
		return fmt.Errorf("WEBHOOK_ALLOW: %w", err)
	}
	srv.Hooks = guard
	if operatorKey != "" && len(operatorKey) < 16 {
		return errors.New("OPERATOR_KEY needs at least 16 characters")
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	startup, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	stopTracing, err := obs.StartTracing(startup, "api", log)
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
	if err := bs.EnsureBucket(startup); err != nil {
		return err
	}
	q, err := queue.Connect(startup, deps.Queue)
	if err != nil {
		return err
	}
	defer q.Close()
	if bootstrapKey != "" {
		if err := st.EnsureKey(startup, "bootstrap", bootstrapKey); err != nil {
			return err
		}
	}
	srv.Store, srv.Blob, srv.Queue = st, bs, q

	go obs.ServeMetrics(ctx, deps.MetricsAddr, log)
	if runRelay {
		rl := &relay.Relay{Store: st, Queue: q, Log: log.With("component", "relay"),
			Poll: time.Second, Batch: 100, Retain: 24 * time.Hour}
		go rl.Run(ctx)
	}
	sender := &hooks.Sender{Store: st, Client: guard.Client(10 * time.Second), Log: log.With("component", "webhooks")}
	go sender.Run(ctx, q)
	go srv.RunSchedules(ctx, time.Second)
	go srv.RunApprovals(ctx, time.Second)
	go srv.RunWorkspaces(ctx, time.Minute)

	httpSrv := &http.Server{
		Addr:              addr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       2 * time.Minute,
	}
	httpSrv.RegisterOnShutdown(srv.Stop)
	errc := make(chan error, 1)
	go func() { errc <- httpSrv.ListenAndServe() }()
	log.Info("listening", "addr", addr, "relay", runRelay)
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	// Kubernetes stops sending traffic shortly after SIGTERM; finish what
	// is in flight.
	shutdown, cancelShutdown := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancelShutdown()
	if err := httpSrv.Shutdown(shutdown); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	log.Info("stopped")
	return nil
}
