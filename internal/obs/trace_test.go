package obs

import (
	"context"
	"testing"

	"github.com/nats-io/nats.go"
	"go.opentelemetry.io/otel/trace"
)

func TestTraceCrossesTheQueue(t *testing.T) {
	const parent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
	ctx := Extract(context.Background(), map[string]string{"traceparent": parent})
	stored := map[string]string{}
	Inject(ctx, stored) // as the API does, next to the job

	msg := nats.Header{}
	for k, v := range stored {
		msg.Set(k, v)
	}
	got := trace.SpanContextFromContext(ExtractMessage(context.Background(), msg))
	if want := trace.SpanContextFromContext(ctx); !got.Equal(want) || !got.IsValid() {
		t.Fatalf("got %v, want %v", got, want)
	}
}
