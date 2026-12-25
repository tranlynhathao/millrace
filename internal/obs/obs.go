// Package obs sets up logging and holds every Prometheus metric the service
// exports, so their names and labels are defined in one place.
package obs

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Logger returns a JSON logger tagged with the service name.
func Logger(service string) *slog.Logger {
	level := slog.LevelInfo
	if os.Getenv("LOG_LEVEL") == "debug" {
		level = slog.LevelDebug
	}
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level})).With("service", service)
}

// Registry holds the process's metrics; a fresh one per process keeps tests
// independent.
var Registry = prometheus.NewRegistry()

var factory = promauto.With(Registry)

func init() {
	Registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
}

// Buckets for job stages, from tens of milliseconds to minutes.
var stageBuckets = []float64{0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 4, 8, 15, 30, 60, 120, 300}

// API.
var (
	HTTPRequests = factory.NewCounterVec(prometheus.CounterOpts{
		Name: "millrace_http_requests_total", Help: "HTTP requests by route and status code.",
	}, []string{"route", "code"})
	HTTPDuration = factory.NewHistogramVec(prometheus.HistogramOpts{
		Name: "millrace_http_request_duration_seconds", Help: "HTTP request latency by route.",
		Buckets: []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5},
	}, []string{"route"})
	JobsCreated = factory.NewCounterVec(prometheus.CounterOpts{
		Name: "millrace_jobs_created_total", Help: "Jobs accepted, by tool.",
	}, []string{"tool"})
	ScheduleFirings = factory.NewCounterVec(prometheus.CounterOpts{
		Name: "millrace_schedule_firings_total", Help: "Moments of schedules that came, by what became of them.",
	}, []string{"outcome"})
	RateLimited = factory.NewCounter(prometheus.CounterOpts{
		Name: "millrace_rate_limited_total", Help: "Requests refused by the per-key rate limit.",
	})
)

// Outbox relay.
var (
	OutboxPublished = factory.NewCounter(prometheus.CounterOpts{
		Name: "millrace_outbox_published_total", Help: "Outbox messages published to the queue.",
	})
	MessagesRestored = factory.NewCounter(prometheus.CounterOpts{
		Name: "millrace_messages_restored_total", Help: "Queue messages published again for jobs that had none.",
	})
	OutboxErrors = factory.NewCounter(prometheus.CounterOpts{
		Name: "millrace_outbox_publish_errors_total", Help: "Failed attempts to publish an outbox batch.",
	})
	OutboxBacklog = factory.NewGauge(prometheus.GaugeOpts{
		Name: "millrace_outbox_backlog", Help: "Outbox messages not yet published.",
	})
	OutboxOldest = factory.NewGauge(prometheus.GaugeOpts{
		Name: "millrace_outbox_oldest_seconds", Help: "Age of the oldest unpublished outbox message.",
	})
)

// Workers.
var (
	JobsFinished = factory.NewCounterVec(prometheus.CounterOpts{
		Name: "millrace_jobs_finished_total",
		Help: "Attempts that ended, by tool and outcome (succeeded, failed, retried, dead, released, lost).",
	}, []string{"tool", "outcome"})
	BatchSize = factory.NewHistogramVec(prometheus.HistogramOpts{
		Name: "millrace_batch_size", Help: "Jobs a tool that takes batches was given at once.",
		Buckets: []float64{1, 2, 4, 8, 16, 32, 64},
	}, []string{"tool"})
	JobStage = factory.NewHistogramVec(prometheus.HistogramOpts{
		Name: "millrace_job_stage_seconds", Help: "Time per stage of a job attempt.", Buckets: stageBuckets,
	}, []string{"tool", "stage"})
	JobLatency = factory.NewHistogramVec(prometheus.HistogramOpts{
		Name: "millrace_job_latency_seconds", Help: "From job creation to success, as the client waits.",
		Buckets: stageBuckets,
	}, []string{"tool"})
	WorkerBusy = factory.NewGaugeVec(prometheus.GaugeOpts{
		Name: "millrace_worker_busy", Help: "Job slots in use.",
	}, []string{"tool"})
	WorkerSlots = factory.NewGaugeVec(prometheus.GaugeOpts{
		Name: "millrace_worker_slots", Help: "Job slots this worker has.",
	}, []string{"tool"})
)

// ServeMetrics serves /metrics on addr until ctx ends.
func ServeMetrics(ctx context.Context, addr string, log *slog.Logger) {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(Registry, promhttp.HandlerOpts{Registry: Registry}))
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdown)
	}()
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Error("metrics server", "err", err)
	}
}
