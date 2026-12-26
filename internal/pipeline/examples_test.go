package pipeline_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/tranlynhathao/millrace/internal/pipeline"
	"github.com/tranlynhathao/millrace/internal/tool"
)

// Every example parses, and is taken by the API: it fits the tools of this
// repository before any parameter is given.
func TestTheExamplesFitTheirTools(t *testing.T) {
	tools := map[string]*tool.Tool{}
	manifests, err := filepath.Glob("../../tools/*/tool.yaml")
	if err != nil {
		t.Fatal(err)
	}
	of, err := filepath.Glob("../../examples/*/tools/*.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range append(manifests, of...) {
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		parsed, err := tool.Parse(b)
		if err != nil {
			t.Fatal(path, err)
		}
		tools[parsed.Name] = parsed
	}
	examples, err := filepath.Glob("../../examples/*.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range append(examples, "../../examples/cosmos/pipeline.yaml") {
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		p, err := pipeline.Parse(b)
		if err != nil {
			t.Fatal(path, err)
		}
		for _, files := range []int{p.Inputs.Min, p.Inputs.Max} {
			if err := p.Check(tools, nil, files); err != nil {
				t.Error(path, err)
			}
		}
	}
}
