//go:build e2e

package e2e

import (
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/tranlynhathao/millrace/client"
)

// The running service calls a receiver on this machine when a job ends. It
// needs compose, with WEBHOOK_ALLOW naming the network the receiver is on.
func TestWebhookDelivered(t *testing.T) {
	if os.Getenv("E2E_WEBHOOKS") == "" {
		t.Skip("E2E_WEBHOOKS is not set")
	}
	ctx := within(t, 3*time.Minute)
	listener, err := net.Listen("tcp", "0.0.0.0:0")
	if err != nil {
		t.Fatal(err)
	}
	type request struct {
		signature string
		body      []byte
	}
	got := make(chan request, 8)
	receiver := &http.Server{ReadHeaderTimeout: time.Second, Handler: http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		got <- request{r.Header.Get(client.SignatureHeader), body}
	})}
	go func() { _ = receiver.Serve(listener) }()
	t.Cleanup(func() { _ = receiver.Close() })

	address := "http://host.docker.internal:" + strconv.Itoa(listener.Addr().(*net.TCPAddr).Port) + "/hook"
	hook, secret, err := api.CreateWebhook(ctx, address, []string{"job.succeeded", "job.failed"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = api.DeleteWebhook(t.Context(), hook.ID) })
	submit(ctx, t, "whole", photo("small", "img1.jpg"), photo("small", "img2.jpg"))
	select {
	case r := <-got:
		if err := client.VerifyWebhook(secret, r.signature, r.body, time.Minute); err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		found, err := api.Deliveries(t.Context(), hook.ID)
		t.Fatalf("no webhook arrived: %+v %v", found, err)
	}
}
