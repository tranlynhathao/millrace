// Package pipeline describes tools run one after another: steps whose output
// files are other steps' inputs. It only reads and checks descriptions; the
// store runs them, one job for each step.
package pipeline

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"sigs.k8s.io/yaml"

	"github.com/tranlynhathao/millrace/internal/tool"
)

// MaxSteps is the most steps a pipeline can have.
const MaxSteps = 64

// MaxParts is the most times one step can run for the elements of a list: as
// many as a step after it can be given files.
const MaxParts = tool.MaxInputs

// Pipeline is a pipeline.yaml.
type Pipeline struct {
	Name        string      `json:"name"`
	Revision    int         `json:"revision"` // like a tool's: what a revision means never changes
	Description string      `json:"description"`
	Inputs      tool.Inputs `json:"inputs"`
	// Params maps each parameter of the pipeline to its JSON Schema. A step
	// uses one as $params.name.
	Params map[string]*jsonschema.Schema `json:"params,omitempty"`
	Steps  []Step                        `json:"steps"`
	// Outputs name the files that are the pipeline's result, as step/file.
	Outputs []string `json:"outputs,omitempty"`

	params *jsonschema.Resolved
}

// Step is one run of a tool.
type Step struct {
	ID   string `json:"id"`
	Tool string `json:"tool,omitempty"`
	// Approve makes the step, instead of a tool, a wait for a person's yes. It
	// takes no files and makes none; `after` says what it follows.
	Approve *Approval `json:"approve,omitempty"`
	// Inputs are $inputs (every file of the run), $inputs.N (one of them) or
	// step/file (what an earlier step made).
	Inputs []string       `json:"inputs,omitempty"`
	Params map[string]any `json:"params,omitempty"`
	// After names steps to wait for whose files are not used.
	After []string `json:"after,omitempty"`
	// Each is step.field, a list in an earlier step's result: this step then
	// runs once for every element, which its parameters name $each. A file it
	// makes is, to the steps after it, the files of all its parts in order.
	Each string `json:"each,omitempty"`
	// Parallel is the most parts that run at once; 0 sets no bound of its own.
	Parallel int `json:"parallel,omitempty"`
	// Attempts is how often the step is tried before it counts as failed; 0
	// leaves it to the service.
	Attempts int `json:"attempts,omitempty"`
	// Timeout bounds one attempt, within what the tool allows.
	Timeout tool.Duration `json:"timeout,omitempty"`
	// Cache false makes the step run even when the same work was done before.
	Cache *bool `json:"cache,omitempty"`
}

// Approval is a step a person decides.
type Approval struct {
	// Message is what the person is asked.
	Message string `json:"message"`
	// Timeout is how long the step waits before it fails; 0 is a day.
	Timeout tool.Duration `json:"timeout,omitempty"`
}

// maxWait is the longest a step may wait for a person.
const maxWait = 30 * 24 * time.Hour

// Wait is how long the step waits.
func (a Approval) Wait() time.Duration {
	if a.Timeout == 0 {
		return 24 * time.Hour
	}
	return time.Duration(a.Timeout)
}

// Cached reports whether an earlier result may stand in for the step.
func (s Step) Cached() bool { return s.Cache == nil || *s.Cache }

var name = regexp.MustCompile(`^[a-z][a-z0-9-]{0,39}$`)

// Parse reads a pipeline, in YAML or JSON, and checks what can be checked
// without its tools.
func Parse(b []byte) (*Pipeline, error) {
	var p Pipeline
	if err := yaml.UnmarshalStrict(b, &p); err != nil {
		return nil, err
	}
	return &p, p.check()
}

func (p *Pipeline) check() error {
	switch {
	case !name.MatchString(p.Name):
		return fmt.Errorf("name %q must match %s", p.Name, name)
	case p.Revision < 1:
		return errors.New("revision starts at 1")
	case p.Description == "":
		return errors.New("description is empty")
	case p.Inputs.Min < 0 || p.Inputs.Max < p.Inputs.Min || p.Inputs.Max > tool.MaxInputs:
		return fmt.Errorf("inputs: %d to %d files is not a range within 0 to %d", p.Inputs.Min, p.Inputs.Max, tool.MaxInputs)
	case len(p.Steps) == 0 || len(p.Steps) > MaxSteps:
		return fmt.Errorf("a pipeline has 1 to %d steps", MaxSteps)
	}
	ids := map[string]bool{}
	for _, s := range p.Steps {
		if !name.MatchString(s.ID) || ids[s.ID] {
			return fmt.Errorf("step id %q must be a name of its own", s.ID)
		}
		ids[s.ID] = true
		if s.Attempts < 0 || s.Attempts > 20 || s.Timeout < 0 {
			return fmt.Errorf("step %s: attempts are 0 to 20 and a timeout is not negative", s.ID)
		}
	}
	approvals := map[string]bool{}
	for _, s := range p.Steps {
		if s.Approve != nil {
			approvals[s.ID] = true
		}
	}
	for _, s := range p.Steps {
		switch a := s.Approve; {
		case (a == nil) == (s.Tool == ""):
			return fmt.Errorf("step %s needs either a tool or approve", s.ID)
		case a == nil:
		case strings.TrimSpace(a.Message) == "" || len(a.Message) > 500:
			return fmt.Errorf("step %s: approve needs a message of at most 500 bytes", s.ID)
		case a.Timeout < 0 || time.Duration(a.Timeout) > maxWait:
			return fmt.Errorf("step %s: approve.timeout is at most 720h", s.ID)
		case len(s.Inputs) > 0 || len(s.Params) > 0 || s.Attempts != 0 || s.Timeout != 0 || s.Cache != nil ||
			s.Each != "" || s.Parallel != 0:
			return fmt.Errorf("step %s: a step that waits for approval takes only after", s.ID)
		}
		for _, ref := range s.Inputs {
			step, _, err := p.ref(ref, ids)
			if err == nil && approvals[step] {
				err = fmt.Errorf("%q: %s makes no files; name it under after", ref, step)
			}
			if err != nil {
				return fmt.Errorf("step %s: %w", s.ID, err)
			}
		}
		for _, a := range s.After {
			if !ids[a] {
				return fmt.Errorf("step %s: there is no step %q to run after", s.ID, a)
			}
		}
		if err := p.checkEach(s); err != nil {
			return fmt.Errorf("step %s: %w", s.ID, err)
		}
		for key, v := range s.Params {
			if v == "$each" && s.Each == "" {
				return fmt.Errorf("step %s: %s: $each is for a step with each", s.ID, key)
			}
			if ref, ok := paramRef(v); ok && p.Params[ref] == nil {
				return fmt.Errorf("step %s: %s: the pipeline has no parameter %q", s.ID, key, ref)
			}
		}
	}
	for _, ref := range p.Outputs {
		if step, _, err := p.ref(ref, ids); err != nil || step == "" || approvals[step] {
			return fmt.Errorf("outputs: %q is not a step's file, written step/file", ref)
		}
	}
	// Steps must be able to start one after another: no circles.
	done := map[string]bool{}
	for len(done) < len(p.Steps) {
		ready := p.Ready(done)
		if len(ready) == 0 {
			return errors.New("the steps wait for each other in a circle")
		}
		for _, s := range ready {
			done[s.ID] = true
		}
	}
	var err error
	p.params, err = tool.ParamsSchema(p.Params).Resolve(&jsonschema.ResolveOptions{ValidateDefaults: true})
	if err != nil {
		return fmt.Errorf("params: %w", err)
	}
	return nil
}

var field = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,63}$`)

// Source is the step and the field that each names.
func (s Step) Source() (step, list string) {
	step, list, _ = strings.Cut(s.Each, ".")
	return step, list
}

func (p *Pipeline) checkEach(s Step) error {
	if s.Each == "" {
		if s.Parallel != 0 {
			return errors.New("parallel is for a step with each")
		}
		return nil
	}
	step, list := s.Source()
	i := slices.IndexFunc(p.Steps, func(o Step) bool { return o.ID == step })
	switch {
	case i < 0 || !field.MatchString(list) || step == s.ID:
		return fmt.Errorf("each: %q is not a list of an earlier step, written step.field", s.Each)
	case p.Steps[i].Approve != nil || p.Steps[i].Each != "":
		return fmt.Errorf("each: %s gives no list: it must be a tool that runs once", step)
	case s.Parallel < 0 || s.Parallel > MaxParts:
		return fmt.Errorf("parallel is 0 to %d", MaxParts)
	}
	return nil
}

// Elements reads the list that a step with each runs over from the result of
// the step it names.
func (s Step) Elements(result []byte) ([]any, error) {
	step, list := s.Source()
	var fields map[string]any
	if len(result) > 0 {
		if err := json.Unmarshal(result, &fields); err != nil {
			return nil, fmt.Errorf("the result of %s: %w", step, err)
		}
	}
	elements, ok := fields[list].([]any)
	if !ok {
		return nil, fmt.Errorf("the result of %s has no list %q", step, list)
	}
	if len(elements) > MaxParts {
		return nil, fmt.Errorf("the list %s.%s has %d elements; a step runs at most %d times", step, list, len(elements), MaxParts)
	}
	return elements, nil
}

// Fans reports whether any step runs once for each element of a list.
func (p *Pipeline) Fans() bool {
	return slices.ContainsFunc(p.Steps, func(s Step) bool { return s.Each != "" })
}

// ref reads an input reference: a step's file, or files of the run (step is
// then empty, and n is which one, or -1 for all).
func (p *Pipeline) ref(ref string, ids map[string]bool) (step string, n int, err error) {
	if ref == "$inputs" {
		return "", -1, nil
	}
	if rest, ok := strings.CutPrefix(ref, "$inputs."); ok {
		n, err := strconv.Atoi(rest)
		if err != nil || n < 0 || n >= p.Inputs.Min {
			return "", 0, fmt.Errorf("%q: only the first inputs.min files are sure to be there", ref)
		}
		return "", n, nil
	}
	step, file, ok := strings.Cut(ref, "/")
	if !ok || !ids[step] || file == "" {
		return "", 0, fmt.Errorf("%q is not $inputs, $inputs.N or step/file", ref)
	}
	return step, 0, nil
}

func paramRef(v any) (string, bool) {
	s, ok := v.(string)
	if !ok {
		return "", false
	}
	return strings.CutPrefix(s, "$params.")
}

// Needs lists the steps a step waits for.
func (s Step) Needs() []string {
	needs := slices.Clone(s.After)
	if step, _ := s.Source(); step != "" {
		needs = append(needs, step)
	}
	for _, ref := range s.Inputs {
		if step, _, ok := strings.Cut(ref, "/"); ok {
			needs = append(needs, step)
		}
	}
	slices.Sort(needs)
	return slices.Compact(needs)
}

// Ready returns the steps not done whose needs all are.
func (p *Pipeline) Ready(done map[string]bool) []Step {
	var ready []Step
	for _, s := range p.Steps {
		if !done[s.ID] && !slices.ContainsFunc(s.Needs(), func(n string) bool { return !done[n] }) {
			ready = append(ready, s)
		}
	}
	return ready
}

// CheckParams returns a run's parameters with the defaults filled in.
func (p *Pipeline) CheckParams(params json.RawMessage) (json.RawMessage, error) {
	return tool.CheckValues(p.params, params)
}

// Files returns the files of a step, given those of the run and a way to find
// what earlier steps made.
func (p *Pipeline) Files(s Step, inputs []string, made func(step, file string) ([]string, bool)) ([]string, error) {
	out := []string{}
	for _, ref := range s.Inputs {
		switch {
		case ref == "$inputs":
			out = append(out, inputs...)
		case strings.HasPrefix(ref, "$inputs."):
			n, err := strconv.Atoi(strings.TrimPrefix(ref, "$inputs."))
			if err != nil || n >= len(inputs) {
				return nil, fmt.Errorf("there is no input %s", ref)
			}
			out = append(out, inputs[n])
		default:
			step, file, _ := strings.Cut(ref, "/")
			keys, ok := made(step, file)
			if !ok {
				return nil, fmt.Errorf("step %s made no file %s", step, file)
			}
			out = append(out, keys...)
		}
	}
	return out, nil
}

// Values returns a step's parameters with the run's put where the step refers
// to them, and each where it refers to the element of its part.
func (s Step) Values(params json.RawMessage, each any) (json.RawMessage, error) {
	run := map[string]any{}
	if len(params) > 0 {
		if err := json.Unmarshal(params, &run); err != nil {
			return nil, err
		}
	}
	values := maps.Clone(s.Params)
	if values == nil {
		values = map[string]any{}
	}
	for key, v := range values {
		if ref, ok := paramRef(v); ok {
			values[key] = run[ref]
		} else if v == "$each" {
			values[key] = each
		}
	}
	return json.Marshal(values)
}

// Check says whether a run with these parameters and this many files fits the
// tools as they are now. With nil parameters only their names are checked.
func (p *Pipeline) Check(tools map[string]*tool.Tool, params json.RawMessage, inputs int) error {
	files := make([]string, inputs)
	for _, s := range p.Steps {
		if s.Approve != nil {
			continue
		}
		t := tools[s.Tool]
		if t == nil {
			return fmt.Errorf("step %s: there is no tool %q", s.ID, s.Tool)
		}
		var err error
		if params != nil && s.Each == "" { // the elements are not known yet
			var values json.RawMessage
			if values, err = s.Values(params, nil); err == nil {
				_, err = t.CheckParams(values)
			}
		}
		for key := range s.Params {
			if t.Params[key] == nil {
				err = fmt.Errorf("%s has no parameter %q", t.Name, key)
			}
		}
		if err != nil {
			return fmt.Errorf("step %s: %w", s.ID, err)
		}
		unknown := false
		in, err2 := p.Files(s, files, func(step, file string) ([]string, bool) {
			i := slices.IndexFunc(p.Steps, func(o Step) bool { return o.ID == step })
			unknown = unknown || p.Steps[i].Each != ""
			made := tools[p.Steps[i].Tool]
			return []string{""}, made != nil && slices.ContainsFunc(made.Outputs, func(o tool.Output) bool { return o.Name == file })
		})
		err = errors.Join(err, err2)
		// How many files the parts of a step make is known only when they have.
		if err == nil && !unknown {
			err = t.CheckInputs(len(in))
		}
		if err != nil {
			return fmt.Errorf("step %s: %w", s.ID, err)
		}
	}
	for _, ref := range p.Outputs {
		step, file, _ := strings.Cut(ref, "/")
		i := slices.IndexFunc(p.Steps, func(o Step) bool { return o.ID == step })
		if t := tools[p.Steps[i].Tool]; !slices.ContainsFunc(t.Outputs, func(o tool.Output) bool { return o.Name == file }) {
			return fmt.Errorf("outputs: %s makes no file %s", t.Name, file)
		}
	}
	return nil
}

// Limit is the step's bound on one attempt, or 0 for none of its own.
func (s Step) Limit() time.Duration { return time.Duration(s.Timeout) }
