// Package queue is NATS JetStream: the stream jobs wait in, one consumer per
// tool, and a stream for jobs set aside as dead.
package queue

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// Names of the streams and consumers.
const (
	JobsStream = "JOBS"
	DeadStream = "JOBS_DEAD"
	HookStream = "HOOKS"
)

// Config tunes delivery. AckWait is how long a worker may stay silent before
// its message goes to another worker; workers send progress well inside it.
type Config struct {
	URL        string
	AckWait    time.Duration
	Replicas   int
	Dedupe     time.Duration
	ClientName string
}

// Queue is a connection and its JetStream context.
type Queue struct {
	nc  *nats.Conn
	js  jetstream.JetStream
	cfg Config
}

// Connect connects and makes sure the streams exist with this configuration.
func Connect(ctx context.Context, cfg Config) (*Queue, error) {
	if cfg.Replicas == 0 {
		cfg.Replicas = 1
	}
	if cfg.Dedupe == 0 {
		cfg.Dedupe = 10 * time.Minute
	}
	nc, err := nats.Connect(cfg.URL, nats.Name(cfg.ClientName), nats.MaxReconnects(-1),
		nats.ReconnectWait(500*time.Millisecond))
	if err != nil {
		return nil, fmt.Errorf("connect to nats: %w", err)
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, err
	}
	q := &Queue{nc: nc, js: js, cfg: cfg}
	if err := q.ensureStreams(ctx); err != nil {
		nc.Close()
		return nil, err
	}
	return q, nil
}

func (q *Queue) ensureStreams(ctx context.Context) error {
	// Work-queue retention: a message is deleted once a worker acknowledges
	// it, and each subject has a single consumer.
	_, err := q.js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:       JobsStream,
		Subjects:   []string{"jobs.>"},
		Retention:  jetstream.WorkQueuePolicy,
		Storage:    jetstream.FileStorage,
		Replicas:   q.cfg.Replicas,
		Duplicates: q.cfg.Dedupe,
		MaxAge:     24 * time.Hour,
	})
	if err != nil {
		return fmt.Errorf("jobs stream: %w", err)
	}
	_, err = q.js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:      DeadStream,
		Subjects:  []string{"dead.>"},
		Retention: jetstream.LimitsPolicy,
		Storage:   jetstream.FileStorage,
		Replicas:  q.cfg.Replicas,
		MaxAge:    14 * 24 * time.Hour,
	})
	if err != nil {
		return fmt.Errorf("dead stream: %w", err)
	}
	// Deliveries of webhooks: kept until sent or given up, well within MaxAge.
	_, err = q.js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:       HookStream,
		Subjects:   []string{"hooks.>"},
		Retention:  jetstream.WorkQueuePolicy,
		Storage:    jetstream.FileStorage,
		Replicas:   q.cfg.Replicas,
		Duplicates: q.cfg.Dedupe,
		MaxAge:     48 * time.Hour,
	})
	if err != nil {
		return fmt.Errorf("hooks stream: %w", err)
	}
	return nil
}

// Close drains the connection.
func (q *Queue) Close() { _ = q.nc.Drain() }

// Ready reports whether the connection is up.
func (q *Queue) Ready() error {
	if q.nc.Status() != nats.CONNECTED {
		return fmt.Errorf("nats is %s", q.nc.Status())
	}
	return nil
}

// Publish sends a message and waits for the stream to store it. msgID makes
// a repeated publish within the dedupe window a no-op.
func (q *Queue) Publish(ctx context.Context, subject, msgID string, payload []byte, headers map[string]string) error {
	msg := nats.NewMsg(subject)
	msg.Data = payload
	for k, v := range headers {
		msg.Header.Set(k, v)
	}
	_, err := q.js.PublishMsg(ctx, msg, jetstream.WithMsgID(msgID))
	return err
}

// Consumer returns the durable consumer of a tool, creating it if
// needed. MaxDeliver is unlimited: the database counts attempts, because a
// worker killed mid-job never gets to report one.
func (q *Queue) Consumer(ctx context.Context, tool string) (jetstream.Consumer, error) {
	return q.js.CreateOrUpdateConsumer(ctx, JobsStream, jetstream.ConsumerConfig{
		Durable:       "workers-" + tool,
		FilterSubject: "jobs." + tool,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       q.cfg.AckWait,
		MaxDeliver:    -1,
		MaxAckPending: 1000,
	})
}

// HookConsumer returns the consumer the replicas of the API share to send
// webhooks. The database counts attempts and says when to give up.
func (q *Queue) HookConsumer(ctx context.Context) (jetstream.Consumer, error) {
	return q.js.CreateOrUpdateConsumer(ctx, HookStream, jetstream.ConsumerConfig{
		Durable:    "senders",
		AckPolicy:  jetstream.AckExplicitPolicy,
		AckWait:    time.Minute,
		MaxDeliver: -1,
	})
}

// Pending is the number of a tool's messages not yet acknowledged: the
// queue length the autoscaler looks at.
func (q *Queue) Pending(ctx context.Context, tool string) (waiting, inFlight uint64, err error) {
	c, err := q.js.Consumer(ctx, JobsStream, "workers-"+tool)
	if errors.Is(err, jetstream.ErrConsumerNotFound) {
		return 0, 0, nil
	}
	if err != nil {
		return 0, 0, err
	}
	info, err := c.Info(ctx)
	if err != nil {
		return 0, 0, err
	}
	return info.NumPending, uint64(info.NumAckPending), nil
}
