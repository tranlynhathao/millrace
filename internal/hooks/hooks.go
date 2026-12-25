// Package hooks sends webhooks: signed requests to addresses that projects
// choose. Because a stranger chooses the address, the sender only connects to
// addresses of the public internet.
package hooks

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"

	"github.com/tranlynhathao/millrace/client"
	"github.com/tranlynhathao/millrace/internal/store"
)

// NewSecret makes the secret a webhook's requests are signed with.
func NewSecret() string {
	b := make([]byte, 32)
	rand.Read(b) // never fails
	return "whsec_" + base64.RawURLEncoding.EncodeToString(b)
}

// ErrPrivate is returned for an address that is not on the public internet.
var ErrPrivate = errors.New("the address is not on the public internet")

// blocked are ranges that netip calls global unicast but that are not places a
// stranger may send this server to.
var blocked = prefixes("0.0.0.0/8", "100.64.0.0/10", "192.0.0.0/24", "192.0.2.0/24", "192.88.99.0/24",
	"198.18.0.0/15", "198.51.100.0/24", "203.0.113.0/24", "240.0.0.0/4",
	// Ways of writing an IPv4 address in IPv6, through which a private one could pass.
	"64:ff9b::/96", "64:ff9b:1::/48", "2001::/23", "2001:db8::/32", "2002::/16", "100::/64")

func prefixes(all ...string) (out []netip.Prefix) {
	for _, p := range all {
		out = append(out, netip.MustParsePrefix(p))
	}
	return out
}

// Guard decides which addresses may be connected to.
type Guard struct {
	// Allow lists ranges that are reachable although they are not public, for a
	// receiver inside the operator's own network.
	Allow []netip.Prefix
}

// ParseAllow reads ranges such as "10.1.0.0/16, 172.16.0.0/12".
func ParseAllow(list string) (Guard, error) {
	var g Guard
	for _, s := range strings.FieldsFunc(list, func(r rune) bool { return r == ',' || r == ' ' }) {
		p, err := netip.ParsePrefix(s)
		if err != nil {
			return g, err
		}
		g.Allow = append(g.Allow, p)
	}
	return g, nil
}

// Permits reports whether the sender may connect to the address.
func (g Guard) Permits(ip netip.Addr) bool {
	ip = ip.Unmap().WithZone("")
	for _, p := range g.Allow {
		if p.Contains(ip) {
			return true
		}
	}
	if !ip.IsGlobalUnicast() || ip.IsPrivate() {
		return false
	}
	for _, p := range blocked {
		if p.Contains(ip) {
			return false
		}
	}
	return true
}

// CheckURL refuses, when a webhook is made, what could never be sent to. The
// guard of the connection is what protects: a name can point anywhere later.
func (g Guard) CheckURL(raw string) error {
	u, err := url.Parse(raw)
	switch {
	case err != nil || len(raw) > 2000:
		return errors.New("not a URL")
	case u.Scheme != "https" && u.Scheme != "http":
		return errors.New("the URL starts with https:// or http://")
	case u.Hostname() == "" || u.User != nil:
		return errors.New("the URL needs a host and no user name")
	}
	if ip, err := netip.ParseAddr(u.Hostname()); err == nil && !g.Permits(ip) {
		return ErrPrivate
	}
	return nil
}

// Client is an HTTP client that connects only where the guard permits. The
// check is made on the address being connected to, after names are resolved,
// and redirects are not followed, so neither leads elsewhere.
func (g Guard) Client(timeout time.Duration) *http.Client {
	dialer := &net.Dialer{Timeout: 5 * time.Second, Control: func(_, address string, _ syscall.RawConn) error {
		ap, err := netip.ParseAddrPort(address)
		if err != nil || !g.Permits(ap.Addr()) {
			return ErrPrivate
		}
		return nil
	}}
	return &http.Client{
		Timeout: timeout,
		// No proxy from the environment: a proxy would connect where the guard cannot see.
		Transport:     &http.Transport{DialContext: dialer.DialContext, DisableKeepAlives: true, TLSHandshakeTimeout: 5 * time.Second},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// Delays are the waits before the second and later attempts; after the last
// one a delivery has failed.
var Delays = []time.Duration{10 * time.Second, 30 * time.Second, 2 * time.Minute, 10 * time.Minute,
	30 * time.Minute, time.Hour, 3 * time.Hour}

// Sender delivers events.
type Sender struct {
	Store  *store.Store
	Client *http.Client
	Log    *slog.Logger
}

// Deliver makes one attempt. It returns how long to wait before the next, or 0
// when there is nothing more to do.
func (s *Sender) Deliver(ctx context.Context, id uuid.UUID) (time.Duration, error) {
	a, err := s.Store.NextAttempt(ctx, id)
	if errors.Is(err, store.ErrNotFound) {
		return 0, nil // already delivered, or the webhook is gone
	}
	if err != nil {
		return 0, err
	}
	body, err := json.Marshal(map[string]any{"id": a.ID, "event": a.Event, "created_at": a.CreatedAt, "data": a.Data})
	if err != nil {
		return 0, err
	}
	status, sendErr := s.send(ctx, a, body)
	state, problem, again := "delivered", "", time.Duration(0)
	if sendErr != nil {
		// What the project reads says no more than a status or the kind of trouble.
		problem = describe(status, sendErr)
		state = "failed"
		if a.Attempts <= len(Delays) {
			state, again = "pending", Delays[a.Attempts-1]
		}
		s.Log.Warn("webhook", "delivery", a.ID, "attempt", a.Attempts, "err", sendErr)
	}
	return again, s.Store.Attempted(ctx, id, state, status, problem)
}

func (s *Sender) send(ctx context.Context, a store.Attempt, body []byte) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.URL, bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "millrace-webhook")
	req.Header.Set("Millrace-Delivery", a.ID.String())
	req.Header.Set(client.SignatureHeader, client.SignWebhook(a.Secret, time.Now(), body))
	resp, err := s.Client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return resp.StatusCode, fmt.Errorf("answered %d", resp.StatusCode)
	}
	return resp.StatusCode, nil
}

func describe(status int, err error) string {
	var timeout net.Error
	switch {
	case status != 0:
		return err.Error()
	case errors.Is(err, ErrPrivate):
		return ErrPrivate.Error()
	case errors.As(err, &timeout) && timeout.Timeout():
		return "timed out"
	}
	return "could not connect"
}
