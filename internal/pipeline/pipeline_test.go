package pipeline

import (
	"slices"
	"strings"
	"testing"

	"github.com/tranlynhathao/millrace/internal/tool"
)

const good = `
name: report
revision: 1
description: Copies twice and joins.
inputs: {description: Files., min: 2, max: 2, types: []}
params:
  level: {type: integer, default: 3}
steps:
  - {id: left, tool: copy, inputs: [$inputs.0], params: {level: $params.level}}
  - {id: right, tool: copy, inputs: [$inputs.1]}
  - {id: join, tool: join, inputs: [left/out.txt, right/out.txt]}
outputs: [join/out.txt]
`

func copyTool(t *testing.T, name string, files int) *tool.Tool {
	t.Helper()
	n := string(rune('0' + files))
	made, err := tool.Parse([]byte("name: " + name + "\nrevision: 1\ndescription: d\ninputs: {description: f, min: " + n +
		", max: " + n + ", types: []}\nparams: {level: {type: integer, default: 1, maximum: 5}}\n" +
		"outputs: [{name: out.txt, type: text/plain, description: o}]\nrun: {command: [true-enough]}\n"))
	if err != nil {
		t.Fatal(err)
	}
	return made
}

func TestStepsStartWhenWhatTheyUseIsThere(t *testing.T) {
	p, err := Parse([]byte(good))
	if err != nil {
		t.Fatal(err)
	}
	ids := func(steps []Step) (out []string) {
		for _, s := range steps {
			out = append(out, s.ID)
		}
		return out
	}
	if got := ids(p.Ready(map[string]bool{})); !slices.Equal(got, []string{"left", "right"}) {
		t.Errorf("at the start %v are ready", got)
	}
	if got := ids(p.Ready(map[string]bool{"left": true})); !slices.Equal(got, []string{"right"}) {
		t.Errorf("after left %v are ready", got)
	}
	tools := map[string]*tool.Tool{"copy": copyTool(t, "copy", 1), "join": copyTool(t, "join", 2)}
	params, err := p.CheckParams(nil)
	if err != nil || string(params) != `{"level":3}` {
		t.Fatalf("params %s %v", params, err)
	}
	if err := p.Check(tools, params, 2); err != nil {
		t.Fatal(err)
	}
	if err := p.Check(tools, []byte(`{"level":9}`), 2); err == nil {
		t.Error("a value the step's tool refuses was accepted")
	}
	delete(tools, "join")
	if err := p.Check(tools, params, 2); err == nil {
		t.Error("a missing tool was accepted")
	}
}

func TestWhatIsRefused(t *testing.T) {
	for wrong, edit := range map[string][2]string{
		"circle":                 {"inputs: [$inputs.1]", "inputs: [join/out.txt]"},
		"is not $inputs":         {"left/out.txt,", "nowhere/out.txt,"},
		"sure to be there":       {"$inputs.1", "$inputs.2"},
		"no parameter":           {"$params.level", "$params.depth"},
		"a name of its own":      {"id: right", "id: left"},
		"is not a step's file":   {"outputs: [join/out.txt]", "outputs: [$inputs]"},
		"unknown field":          {"name: report", "name: report\nwhen: now"},
		"there is no step \"x\"": {"id: right,", "id: right, after: [x],"},
	} {
		_, err := Parse([]byte(strings.Replace(good, edit[0], edit[1], 1)))
		if err == nil || !strings.Contains(err.Error(), wrong) {
			t.Errorf("replacing %q gave %v, want %q", edit[0], err, wrong)
		}
	}
}
