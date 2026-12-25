package hooks

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/tranlynhathao/millrace/internal/queue"
)

// senders is how many deliveries one replica of the API makes at once.
const senders = 4

// Run delivers what waits in the queue until ctx ends.
func (s *Sender) Run(ctx context.Context, q *queue.Queue) {
	for ctx.Err() == nil {
		cons, err := q.HookConsumer(ctx)
		if err == nil {
			err = s.consume(ctx, cons)
		}
		if err != nil && ctx.Err() == nil {
			s.Log.Warn("webhooks", "err", err)
			select {
			case <-ctx.Done():
			case <-time.After(2 * time.Second):
			}
		}
	}
}

func (s *Sender) consume(ctx context.Context, cons jetstream.Consumer) error {
	slots := make(chan struct{}, senders)
	for ctx.Err() == nil {
		slots <- struct{}{}
		batch, err := cons.Fetch(1, jetstream.FetchMaxWait(2*time.Second))
		if err != nil {
			<-slots
			return err
		}
		msg, ok := <-batch.Messages()
		if !ok {
			<-slots
			if err := batch.Error(); err != nil && !errors.Is(err, jetstream.ErrNoMessages) {
				return err
			}
			continue
		}
		go func() {
			defer func() { <-slots }()
			s.handle(ctx, msg)
		}()
	}
	return nil
}

func (s *Sender) handle(ctx context.Context, msg jetstream.Msg) {
	var m struct {
		ID uuid.UUID `json:"delivery_id"`
	}
	if err := json.Unmarshal(msg.Data(), &m); err != nil {
		_ = msg.Term()
		return
	}
	again, err := s.Deliver(ctx, m.ID)
	switch {
	case err != nil:
		s.Log.Warn("webhook", "delivery", m.ID, "err", err)
		_ = msg.NakWithDelay(5 * time.Second)
	case again > 0:
		_ = msg.NakWithDelay(again)
	default:
		_ = msg.Ack()
	}
}
