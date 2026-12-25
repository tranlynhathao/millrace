package tool

import (
	"context"
	"encoding/json"
	"slices"
	"testing"
)

// What a program says about a job reaches the job, in order.
func TestSaid(t *testing.T) {
	for name, run := range map[string]string{
		"command": `command: [sh, -c, "printf 'one\nmillrace:progress 40\ntwo\rthree' >&2"]`,
		"serve": `serve: [sh, -c, "echo '{\"ready\":true}'; read job; echo '{\"log\":\"one\"}'; echo '{\"progress\":40}'; ` +
			`echo '{\"log\":\"two\"}'; echo '{\"log\":\"three\"}'; echo '{\"result\":{}}'"]`,
	} {
		t.Run(name, func(t *testing.T) {
			m, err := Parse([]byte("name: x\nrevision: 1\ndescription: d\ninputs: {max: 1}\nrun:\n  " + run))
			if err != nil {
				t.Fatal(err)
			}
			m.dir = t.TempDir()
			var said []string
			var progress []int
			runner := m.Runner()
			defer runner.Close()
			_, err = runner.Run(context.Background(), Request{Params: json.RawMessage(`{}`),
				Say: func(line string) { said = append(said, line) }, Progress: func(p int) { progress = append(progress, p) }})
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(said, []string{"one", "two", "three"}) || !slices.Equal(progress, []int{40}) {
				t.Fatalf("heard %q and %v", said, progress)
			}
		})
	}
}
