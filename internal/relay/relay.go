// Package relay moves outbox rows from Postgres to the queue.
//
// The API never publishes to the queue itself: if it did, a crash between
// committing a job and publishing its message would leave a job no worker
// ever hears of. Instead the message is written in the job's transaction
// and published here, at least once; the queue drops duplicates by job id.
package relay

import (
	"context"
	"log/slog"
	"maps"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/tranlynhathao/millrace/internal/obs"
	"github.com/tranlynhathao/millrace/internal/queue"
	"github.com/tranlynhathao/millrace/internal/store"
)

// Relay publishes the outbox.
type Relay struct {
	Store *store.Store
	Queue *queue.Queue
	Log   *slog.Logger
	// Poll is the fallback interval; new rows wake the relay at once through
	// LISTEN/NOTIFY.
	Poll  time.Duration
	Batch int
	// Retain is how long published rows are kept for debugging.
	Retain time.Duration
}

// Run publishes until ctx ends.
func (r *Relay) Run(ctx context.Context) {
	wake := make(chan struct{}, 1)
	go r.listen(ctx, wake)
	go r.housekeeping(ctx)
	ticker := time.NewTicker(r.Poll)
	defer ticker.Stop()
	backoff := 100 * time.Millisecond
	for {
		n, err := r.Store.PublishOutbox(ctx, r.Batch, func(m store.OutboxMessage) error {
			pubCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			headers := map[string]string{}
			maps.Copy(headers, m.Headers)
			pubCtx, span := obs.Tracer.Start(obs.Extract(pubCtx, headers), "publish",
				trace.WithSpanKind(trace.SpanKindProducer), trace.WithAttributes(attribute.String("job.id", m.JobID.String())))
			obs.Inject(pubCtx, headers)
			err := r.Queue.Publish(pubCtx, m.Subject, m.JobID.String(), m.Payload, headers)
			obs.End(span, err)
			return err
		})
		obs.OutboxPublished.Add(float64(n))
		if err != nil && ctx.Err() == nil {
			obs.OutboxErrors.Inc()
			r.Log.Warn("publish outbox", "err", err, "published", n, "retry_in", backoff)
			if !sleep(ctx, backoff) {
				return
			}
			backoff = min(backoff*2, 10*time.Second)
			continue
		}
		backoff = 100 * time.Millisecond
		if n == r.Batch {
			continue // more may be waiting
		}
		select {
		case <-ctx.Done():
			return
		case <-wake:
		case <-ticker.C:
		}
	}
}

// listen turns NOTIFY outbox into wake-ups, reconnecting when needed.
func (r *Relay) listen(ctx context.Context, wake chan<- struct{}) {
	for ctx.Err() == nil {
		if err := listenOnce(ctx, r.Store.Pool(), wake); err != nil && ctx.Err() == nil {
			r.Log.Warn("outbox listener", "err", err)
			sleep(ctx, time.Second)
		}
	}
}

func listenOnce(ctx context.Context, pool *pgxpool.Pool, wake chan<- struct{}) error {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, "LISTEN outbox"); err != nil {
		return err
	}
	for {
		if _, err := conn.Conn().WaitForNotification(ctx); err != nil {
			return err
		}
		select {
		case wake <- struct{}{}:
		default:
		}
	}
}

func (r *Relay) housekeeping(ctx context.Context) {
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		count, oldest, err := r.Store.OutboxBacklog(ctx)
		if err == nil {
			obs.OutboxBacklog.Set(float64(count))
			obs.OutboxOldest.Set(oldest.Seconds())
		}
		if _, err := r.Store.PruneOutbox(ctx, r.Retain); err != nil && ctx.Err() == nil {
			r.Log.Warn("prune outbox", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
