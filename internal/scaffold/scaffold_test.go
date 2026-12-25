package scaffold

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// Every template is a tool that passes its own contract check.
func TestNewToolsPass(t *testing.T) {
	for _, language := range Languages {
		t.Run(language, func(t *testing.T) {
			if language == "python" {
				if _, err := exec.LookPath("python3"); err != nil {
					t.Skip("no python3")
				}
			}
			folder := filepath.Join(t.TempDir(), "count")
			if err := New(folder, "count", language); err != nil {
				t.Fatal(err)
			}
			out := t.TempDir()
			var said bytes.Buffer
			err := Check(t.Context(), &said, Trial{Folder: folder, Params: []byte(`{"shout":true}`), Out: out})
			if err != nil {
				t.Fatalf("%v\n%s", err, &said)
			}
			report, err := os.ReadFile(filepath.Join(out, "report.txt"))
			if err != nil || strings.TrimSpace(string(report)) != "2 LINES, 7 WORDS" {
				t.Errorf("report %q %v", report, err)
			}
			if err := New(folder, "count", language); err == nil {
				t.Error("a tool was written over another")
			}
		})
	}
	if err := New(t.TempDir(), "Not A Name", "shell"); err == nil {
		t.Error("a name no tool can have was accepted")
	}
}
