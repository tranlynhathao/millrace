package relay_test

import (
	"context"
	"log/slog"
	"testing"

	"github.com/google/uuid"

	"github.com/tranlynhathao/millrace/internal/access"
	"github.com/tranlynhathao/millrace/internal/jobs"
	"github.com/tranlynhathao/millrace/internal/relay"
	"github.com/tranlynhathao/millrace/internal/store"
	"github.com/tranlynhathao/millrace/internal/store/storetest"
)

// queue counts messages by subject, and can lose them all.
type queue map[string]int

func (q queue) Publish(_ context.Context, subject, _ string, _ []byte, _ map[string]string) error {
	q[subject]++
	return nil
}

func (q queue) Pending(_ context.Context, tool string) (uint64, uint64, error) {
	return uint64(q[jobs.Subject(tool)]), 0, nil
}

// A queue that lost its messages gets them back, so that no job waits for ever.
func TestLostMessagesArePublishedAgain(t *testing.T) {
	st := storetest.Open(t)
	ctx := t.Context()
	who := access.Principal{Project: access.Project{ID: access.DefaultProject}}
	key, err := st.CreateKey(ctx, store.Operator, access.DefaultProject, access.NewKey(),
		access.Key{Name: "k", Scopes: access.All})
	if err != nil {
		t.Fatal(err)
	}
	who.Key = key
	for range 3 {
		spec := jobs.Spec{Tool: "copy", Params: []byte("{}"), Inputs: []string{uuid.NewString()}}
		if _, _, err := st.CreateJob(ctx, who, "", spec, 3, nil); err != nil {
			t.Fatal(err)
		}
	}
	q := queue{}
	r := &relay.Relay{Store: st, Queue: q, Log: slog.New(slog.DiscardHandler)}
	restore := func() {
		t.Helper()
		if err := r.Restore(ctx); err != nil {
			t.Fatal(err)
		}
	}
	// Not yet published: the outbox will send them.
	restore()
	restore()
	if len(q) != 0 {
		t.Fatalf("published before the outbox did: %v", q)
	}
	if _, err := st.PublishOutbox(ctx, 10, func(m store.OutboxMessage) error {
		return q.Publish(ctx, m.Subject, m.MsgID, m.Payload, nil)
	}); err != nil {
		t.Fatal(err)
	}
	restore()
	restore()
	if q["jobs.copy"] != 3 {
		t.Fatalf("a whole queue was added to: %v", q)
	}
	delete(q, "jobs.copy") // lost
	restore()
	if q["jobs.copy"] != 0 {
		t.Fatalf("published at the first look: %v", q)
	}
	restore()
	restore()
	restore()
	if q["jobs.copy"] != 3 {
		t.Fatalf("after the loss: %v, want 3", q)
	}
}
