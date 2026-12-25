// Package scaffold writes the files a new tool starts from, and tries a tool
// against its contract without the service.
package scaffold

import (
	"bytes"
	"embed"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"text/template"

	"github.com/tranlynhathao/millrace/internal/tool"
	python "github.com/tranlynhathao/millrace/sdk/python"
)

//go:embed templates
var templates embed.FS

// Languages a tool can start in.
var Languages = []string{"python", "go", "shell"}

// New writes a tool called name into folder, which must not hold anything.
func New(folder, name, language string) error {
	if !slices.Contains(Languages, language) {
		return fmt.Errorf("a tool starts in one of %s", strings.Join(Languages, ", "))
	}
	root := path.Join("templates", language)
	entries, err := fs.ReadDir(templates, root)
	if err != nil {
		return err
	}
	files := map[string][]byte{}
	for _, e := range entries {
		b, err := templates.ReadFile(path.Join(root, e.Name()))
		if err != nil {
			return err
		}
		t, err := template.New(e.Name()).Parse(string(b))
		if err != nil {
			return err
		}
		var out bytes.Buffer
		if err := t.Execute(&out, map[string]string{"Name": name}); err != nil {
			return err
		}
		// Go files carry .txt here, so that this module does not build them.
		file := e.Name()
		if file != "sample.txt" {
			file = strings.TrimSuffix(file, ".txt")
		}
		files[file] = out.Bytes()
	}
	if language == "python" {
		files["millrace.py"] = python.Millrace
	}
	if _, err := tool.Parse(files["tool.yaml"]); err != nil {
		return err // above all, a name no tool can have
	}
	if found, err := os.ReadDir(folder); err == nil && len(found) > 0 {
		return fmt.Errorf("%s is not empty", folder)
	}
	if err := os.MkdirAll(folder, 0o755); err != nil {
		return err
	}
	for file, b := range files {
		if err := os.WriteFile(filepath.Join(folder, file), b, 0o644); err != nil {
			return err
		}
	}
	return nil
}
