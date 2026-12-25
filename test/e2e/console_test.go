//go:build e2e

package e2e

import (
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// What the console needs of a running service: its page, what a job said, and
// an object store that lets the page read a result from another address.
func TestConsoleAndLog(t *testing.T) {
	ctx := within(t, 3*time.Minute)
	get := func(url, origin string) (*http.Response, string) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			t.Fatal(err)
		}
		if origin != "" {
			req.Header.Set("Origin", origin)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("%s: %d %v", url, resp.StatusCode, err)
		}
		return resp, string(body)
	}
	if _, page := get(api.Server+"/", ""); !strings.Contains(page, "Millrace console") {
		t.Fatalf("/ does not lead to the console: %.200s", page)
	}

	job := wait(ctx, t, submitTo(ctx, t, "pdf-text", nil, filepath.Join("..", "data", "mill.pdf")).ID)
	if job.State != "succeeded" {
		t.Fatalf("job ended %s: %s", job.State, job.Error)
	}
	lines, progress, err := api.Log(ctx, job.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	var said []string
	for _, l := range lines {
		said = append(said, l.Text)
	}
	all := strings.Join(said, "\n")
	if progress != 100 || !strings.Contains(all, "pages in the file: 1, reading 1 to 1") || !strings.Contains(all, "succeeded") {
		t.Fatalf("progress %d, log:\n%s", progress, all)
	}
	resp, _ := get(job.Outputs[0].URL, api.Server)
	if allowed := resp.Header.Get("Access-Control-Allow-Origin"); allowed != "*" && allowed != api.Server {
		t.Fatalf("the object store does not let the console read a result: Access-Control-Allow-Origin %q", allowed)
	}
}
