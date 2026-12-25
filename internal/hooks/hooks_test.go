package hooks

import (
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/tranlynhathao/millrace/client"
)

func TestOnlyPublicAddresses(t *testing.T) {
	var g Guard
	for _, ip := range []string{"127.0.0.1", "127.8.9.1", "0.0.0.0", "10.0.0.1", "172.16.0.1", "192.168.1.1",
		"169.254.169.254", "100.64.0.1", "198.18.0.1", "224.0.0.1", "255.255.255.255", "240.0.0.1",
		"::", "::1", "fe80::1", "fc00::1", "fd12::1", "ff02::1", "::ffff:127.0.0.1", "::ffff:10.0.0.1",
		"64:ff9b::a00:1", "2002:7f00:1::", "2001:0:4136:e378::1"} {
		if g.Permits(netip.MustParseAddr(ip)) {
			t.Errorf("%s is let through", ip)
		}
	}
	for _, ip := range []string{"1.1.1.1", "93.184.215.14", "2606:4700::1111"} {
		if !g.Permits(netip.MustParseAddr(ip)) {
			t.Errorf("%s is refused", ip)
		}
	}
	allow, err := ParseAllow("10.1.0.0/16")
	if err != nil || !allow.Permits(netip.MustParseAddr("10.1.2.3")) || allow.Permits(netip.MustParseAddr("10.2.0.1")) {
		t.Errorf("the operator's range: %v", err)
	}
	for _, url := range []string{"file:///etc/passwd", "gopher://x.example", "http://user@x.example", "http://127.0.0.1/",
		"http://[::1]:8080/", "http://169.254.169.254/latest/meta-data/", "https://", "x"} {
		if g.CheckURL(url) == nil {
			t.Errorf("%s is accepted", url)
		}
	}
}

// Whatever a name resolves to and wherever an answer points, the connection is
// what is checked.
func TestTheSenderDoesNotReachInside(t *testing.T) {
	reached := false
	inside := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { reached = true }))
	defer inside.Close()
	var g Guard
	for _, url := range []string{inside.URL, strings.Replace(inside.URL, "127.0.0.1", "localhost", 1)} {
		if _, err := g.Client(time.Second).Post(url, "application/json", nil); err == nil || !strings.Contains(err.Error(), "not on the public internet") {
			t.Errorf("%s: %v", url, err)
		}
	}
	// A receiver that answers with a redirect is not followed there.
	front := httptest.NewServer(http.RedirectHandler(inside.URL, http.StatusTemporaryRedirect))
	defer front.Close()
	lenient, _ := ParseAllow("127.0.0.0/8")
	resp, err := lenient.Client(time.Second).Post(front.URL, "application/json", nil)
	if err != nil || resp.StatusCode != http.StatusTemporaryRedirect {
		t.Fatalf("%v %v", resp, err)
	}
	resp.Body.Close()
	if reached {
		t.Error("the inside server was reached")
	}
}

func TestSignature(t *testing.T) {
	body, secret := []byte(`{"a":1}`), NewSecret()
	now := time.Now()
	signed := client.SignWebhook(secret, now, body)
	_, mac, _ := strings.Cut(signed, ",")
	moved := "t=" + strconv.FormatInt(now.Unix()-1, 10) + "," + mac
	if err := client.VerifyWebhook(secret, signed, body, time.Minute); err != nil {
		t.Fatal(err)
	}
	for name, bad := range map[string]error{
		"another body":   client.VerifyWebhook(secret, signed, []byte(`{"a":2}`), time.Minute),
		"another secret": client.VerifyWebhook(NewSecret(), signed, body, time.Minute),
		"an old request": client.VerifyWebhook(secret, client.SignWebhook(secret, time.Now().Add(-time.Hour), body), body, time.Minute),
		"a moved time":   client.VerifyWebhook(secret, moved, body, time.Minute),
		"no signature":   client.VerifyWebhook(secret, "", body, time.Minute),
	} {
		if bad == nil {
			t.Errorf("%s is accepted", name)
		}
	}
}
