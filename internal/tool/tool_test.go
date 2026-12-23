package tool

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const good = `
name: resize
revision: 1
description: Makes a picture smaller.
inputs: { description: The picture., min: 1, max: 1, types: [image/jpeg, image/png] }
params:
  width: { type: integer, minimum: 1, maximum: 4000, description: New width. }
  fit: { enum: [cover, contain], default: cover }
outputs:
  - { name: small.jpg, type: image/jpeg, description: The smaller picture. }
run:
  command: [resize, "--width={width}", --fit, "{fit}", "{inputs}", "{out}/small.jpg"]
  timeout: 30s
`

func TestParseRefusesBadManifests(t *testing.T) {
	if _, err := Parse([]byte(good)); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string][2]string{
		"a name NATS would split":        {"name: resize", "name: re.size"},
		"no revision":                    {"revision: 1", "revision: 0"},
		"a misspelt field":               {"revision: 1", "revison: 1"},
		"more files than a job can have": {"max: 1,", "max: 33,"},
		"a type that cannot be checked":  {"image/png", "image/heic"},
		"an output outside its folder":   {"name: small.jpg", "name: ../small.jpg"},
		"a default its schema refuses":   {"default: cover", "default: stretch"},
		"an unknown placeholder":         {"{fit}", "{fitting}"},
		"inputs inside an argument":      {`"{inputs}"`, `"--in={inputs}"`},
		"a reserved parameter name":      {"  fit: {", "  out: {"},
		"both ways to run":               {"  timeout: 30s", "  serve: [resize]"},
		"a timeout without a unit":       {"timeout: 30s", "timeout: 30"},
	} {
		t.Run(name, func(t *testing.T) {
			bad := strings.Replace(good, change[0], change[1], 1)
			if bad == good {
				t.Fatal("the change changes nothing")
			}
			if _, err := Parse([]byte(bad)); err == nil {
				t.Fatal("accepted")
			}
		})
	}
}

func TestCheckParams(t *testing.T) {
	tool, err := Parse([]byte(good))
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ in, want string }{ // an empty want is a refusal
		{`{"width": 10}`, `{"fit":"cover","width":10}`},
		{`{"width": 10, "fit": "contain"}`, `{"fit":"contain","width":10}`},
		{``, ``}, {`null`, ``}, {`{}`, ``}, {`[]`, ``},
		{`{"width": 0}`, ``}, {`{"width": "10"}`, ``}, {`{"width": 1.5}`, ``},
		{`{"width": 10, "fit": "stretch"}`, ``}, {`{"width": 10, "height": 5}`, ``},
	} {
		got, err := tool.CheckParams([]byte(c.in))
		if string(got) != c.want || (err == nil) != (c.want != "") {
			t.Errorf("%q gave %q, %v; want %q", c.in, got, err, c.want)
		}
	}
}

func TestKindLooksAtTheBytes(t *testing.T) {
	tool, err := Parse([]byte(good))
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ content, ending string }{ // an empty ending is a refusal
		{"\x89PNG\x0d\x0a\x1a\x0a", ".png"}, {"\xff\xd8\xff\xe0", ".jpg"}, {"GIF89a", ""}, {"hello", ""}, {"", ""},
	} {
		path := filepath.Join(t.TempDir(), "picture.png")
		if err := os.WriteFile(path, []byte(c.content), 0o600); err != nil {
			t.Fatal(err)
		}
		if ending, err := tool.Kind(path); ending != c.ending || (err == nil) != (c.ending != "") {
			t.Errorf("%q gave %q, %v; want %q", c.content, ending, err, c.ending)
		}
	}
}

// Every tool in the repository has a manifest that a worker accepts.
func TestToolsOfTheRepository(t *testing.T) {
	paths, err := filepath.Glob("../../tools/*/tool.yaml")
	if err != nil || len(paths) == 0 {
		t.Fatalf("found %v, %v", paths, err)
	}
	for _, path := range paths {
		got, err := Load(path)
		if err != nil {
			t.Error(err)
		} else if folder := filepath.Base(filepath.Dir(path)); got.Name != folder {
			t.Errorf("the tool in %s calls itself %s", folder, got.Name)
		}
	}
}
