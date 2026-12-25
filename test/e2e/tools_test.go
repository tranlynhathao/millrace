//go:build e2e

package e2e

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// The tools that are not about pictures.
func TestTextTools(t *testing.T) {
	for _, c := range []struct{ tool, file, output, says string }{
		{"pdf-text", "mill.pdf", "text.txt", "a mill race carries water to the wheel"},
		{"transcribe", "jfk.wav", "transcript.txt", "ask not what your country can do for you"},
		{"embed", "mill.txt", "embedding.json", `"dimensions": 384`},
	} {
		t.Run(c.tool, func(t *testing.T) {
			t.Parallel()
			ctx := within(t, 4*time.Minute)
			job := wait(ctx, t, submitTo(ctx, t, c.tool, nil, filepath.Join("..", "data", c.file)).ID)
			if job.State != "succeeded" {
				t.Fatalf("job ended %s: %s", job.State, job.Error)
			}
			var text bytes.Buffer
			for _, o := range job.Outputs {
				if o.Name == c.output {
					if err := api.Download(ctx, o, &text); err != nil {
						t.Fatal(err)
					}
				}
			}
			// Without the marks, which a recogniser places as it likes.
			plain := strings.ToLower(strings.Join(strings.Fields(strings.NewReplacer(",", "", "!", " ").Replace(text.String())), " "))
			if !strings.Contains(plain, c.says) {
				t.Fatalf("%s wrote %q", c.tool, text.String())
			}
		})
	}
}

// A file that only looks like a PDF is the job's fault, once.
func TestBrokenPDF(t *testing.T) {
	ctx := within(t, 2*time.Minute)
	broken := filepath.Join(t.TempDir(), "broken.pdf")
	if err := os.WriteFile(broken, []byte("%PDF-1.4\nnothing else"), 0o600); err != nil {
		t.Fatal(err)
	}
	job := wait(ctx, t, submitTo(ctx, t, "pdf-text", nil, broken).ID)
	if job.State != "failed" || job.ErrorKind != "unreadable_pdf" || job.Attempts != 1 {
		t.Fatalf("got %s/%s after %d attempts", job.State, job.ErrorKind, job.Attempts)
	}
}
