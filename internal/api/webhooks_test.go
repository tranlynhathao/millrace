package api_test

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/tranlynhathao/millrace/client"
	"github.com/tranlynhathao/millrace/internal/hooks"
)

func TestAWebhookIsToldAndRetried(t *testing.T) {
	s := start(t)
	k := s.project("alpha", `{}`)
	other := s.project("beta", `{}`)
	answer, got := http.StatusInternalServerError, make(chan *http.Request, 4)
	var body []byte
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ = io.ReadAll(r.Body)
		got <- r
		w.WriteHeader(answer)
	}))
	defer receiver.Close()
	guard, _ := hooks.ParseAllow("127.0.0.0/8")

	// The server as it runs by default refuses an address inside.
	s.want(http.StatusUnprocessableEntity, nil, k.Secret, "POST", "/v1/webhooks",
		`{"url":"`+receiver.URL+`","events":["job.succeeded"]}`)
	s.api.Hooks = guard
	var made struct {
		Secret  string
		Webhook struct{ ID uuid.UUID }
	}
	s.want(http.StatusCreated, &made, k.Secret, "POST", "/v1/webhooks", `{"url":"`+receiver.URL+`","events":["job.succeeded"]}`)
	s.want(http.StatusUnprocessableEntity, nil, k.Secret, "POST", "/v1/webhooks", `{"url":"https://x.example","events":["all"]}`)

	var job struct{ ID uuid.UUID }
	s.want(http.StatusAccepted, &job, k.Secret, "POST", "/v1/jobs", `{"tool":"copy","inputs":["`+s.upload(k)+`"]}`)
	s.finish(job.ID, "x")

	list := "/v1/webhooks/" + made.Webhook.ID.String() + "/deliveries"
	var sent struct {
		Deliveries []struct {
			ID           uuid.UUID
			State, Event string
			Attempts     int
		}
	}
	s.want(http.StatusOK, &sent, k.Secret, "GET", list, "")
	if len(sent.Deliveries) != 1 || sent.Deliveries[0].State != "pending" {
		t.Fatalf("after the job: %+v", sent)
	}
	var queued int
	if err := s.store.Pool().QueryRow(t.Context(), "SELECT count(*) FROM outbox WHERE subject = 'hooks.deliver'").Scan(&queued); err != nil || queued != 1 {
		t.Fatalf("%d deliveries in the outbox, %v", queued, err)
	}
	id := sent.Deliveries[0].ID
	sender := &hooks.Sender{Store: s.store, Client: guard.Client(5 * time.Second), Log: slog.New(slog.DiscardHandler)}

	again, err := sender.Deliver(t.Context(), id)
	if err != nil || again != hooks.Delays[0] {
		t.Fatalf("after a 500: again in %s, %v", again, err)
	}
	first := (<-got).Header.Get("Millrace-Delivery")
	answer = http.StatusNoContent
	if again, err = sender.Deliver(t.Context(), id); err != nil || again != 0 {
		t.Fatalf("after a 204: %s, %v", again, err)
	}
	r := <-got
	if r.Header.Get("Millrace-Delivery") != first {
		t.Error("a retry has another delivery id")
	}
	if err := client.VerifyWebhook(made.Secret, r.Header.Get(client.SignatureHeader), body, time.Minute); err != nil {
		t.Error(err)
	}
	if !strings.Contains(string(body), job.ID.String()) || !strings.Contains(string(body), "job.succeeded") {
		t.Errorf("sent %s", body)
	}
	// A message that arrives twice is not sent twice.
	if _, err := sender.Deliver(t.Context(), id); err != nil || len(got) != 0 {
		t.Errorf("a delivered event was sent again: %v", err)
	}

	// Another project sees nothing of it and cannot remove it.
	if hidden := s.want(http.StatusOK, nil, other.Secret, "GET", list, ""); strings.Contains(hidden, id.String()) {
		t.Errorf("beta reads %s", hidden)
	}
	s.want(http.StatusNotFound, nil, other.Secret, "DELETE", "/v1/webhooks/"+made.Webhook.ID.String(), "")
}
