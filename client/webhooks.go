package client

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// SignatureHeader carries a webhook's signature.
const SignatureHeader = "Millrace-Signature"

// Webhook is an address that is told what happens in a project.
type Webhook struct {
	ID        string    `json:"id"`
	URL       string    `json:"url"`
	Events    []string  `json:"events"`
	CreatedAt time.Time `json:"created_at"`
}

// Delivery is one event sent, or being sent, to a webhook.
type Delivery struct {
	ID         string    `json:"id"`
	Event      string    `json:"event"`
	State      string    `json:"state"`
	Attempts   int       `json:"attempts"`
	LastStatus int       `json:"last_status"`
	LastError  string    `json:"last_error"`
	CreatedAt  time.Time `json:"created_at"`
}

// SignWebhook signs a request body as sent at the given time: an HMAC-SHA256
// of "<unix seconds>.<body>".
func SignWebhook(secret string, at time.Time, body []byte) string {
	t := strconv.FormatInt(at.Unix(), 10)
	return "t=" + t + ",v1=" + hex.EncodeToString(mac(secret, t, body))
}

func mac(secret, t string, body []byte) []byte {
	m := hmac.New(sha256.New, []byte(secret))
	m.Write([]byte(t + "."))
	m.Write(body)
	return m.Sum(nil)
}

// VerifyWebhook checks that a request was signed with the secret no longer ago
// than tolerance, which keeps an old request from being played again. Within
// the tolerance, and across retries, the Millrace-Delivery header names the
// event: act on each id once.
func VerifyWebhook(secret, header string, body []byte, tolerance time.Duration) error {
	var t, signature string
	for part := range strings.SplitSeq(header, ",") {
		key, value, _ := strings.Cut(part, "=")
		switch key {
		case "t":
			t = value
		case "v1":
			signature = value
		}
	}
	got, err := hex.DecodeString(signature)
	if err != nil || !hmac.Equal(got, mac(secret, t, body)) {
		return errors.New("the signature does not match")
	}
	seconds, err := strconv.ParseInt(t, 10, 64)
	if err != nil {
		return fmt.Errorf("unreadable time: %w", err)
	}
	if age := time.Since(time.Unix(seconds, 0)); age > tolerance || age < -tolerance {
		return errors.New("the request is too old, or from the future")
	}
	return nil
}

// CreateWebhook adds a webhook and returns the secret its requests are signed
// with, which is not shown again.
func (c *Client) CreateWebhook(ctx context.Context, address string, events []string) (Webhook, string, error) {
	var resp struct {
		Secret  string
		Webhook Webhook
	}
	err := c.call(ctx, http.MethodPost, "/v1/webhooks", jsonBody, map[string]any{"url": address, "events": events}, &resp)
	return resp.Webhook, resp.Secret, err
}

// Webhooks lists the project's webhooks.
func (c *Client) Webhooks(ctx context.Context) ([]Webhook, error) {
	var resp struct{ Webhooks []Webhook }
	return resp.Webhooks, c.call(ctx, http.MethodGet, "/v1/webhooks", nil, nil, &resp)
}

// DeleteWebhook removes a webhook.
func (c *Client) DeleteWebhook(ctx context.Context, id string) error {
	return c.call(ctx, http.MethodDelete, "/v1/webhooks/"+url.PathEscape(id), nil, nil, nil)
}

// Deliveries lists the newest deliveries of a webhook.
func (c *Client) Deliveries(ctx context.Context, webhook string) ([]Delivery, error) {
	var resp struct{ Deliveries []Delivery }
	return resp.Deliveries, c.call(ctx, http.MethodGet, "/v1/webhooks/"+url.PathEscape(webhook)+"/deliveries", nil, nil, &resp)
}
