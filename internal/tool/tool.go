// Package tool is what the service runs: a program described by a manifest.
// The manifest says what the program takes and gives and how to start it, so
// a new tool needs a manifest and an image, and no change to the service.
package tool

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"mime"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"sigs.k8s.io/yaml"
)

// MaxInputs is the most files a job can have, whatever its tool.
const MaxInputs = 32

// Tool is a manifest.
type Tool struct {
	Name string `json:"name"`
	// Revision grows with every change to the manifest. What a revision means
	// never changes, so the revision a job ran with says what ran.
	Revision    int    `json:"revision"`
	Description string `json:"description"`
	Inputs      Inputs `json:"inputs"`
	// Params maps each parameter to its JSON Schema. One without a default
	// must be given.
	Params  map[string]*jsonschema.Schema `json:"params,omitempty"`
	Outputs []Output                      `json:"outputs,omitempty"`
	Run     Run                           `json:"run"`
	// Projects, when given, are the only projects that see and use the tool.
	Projects []string `json:"projects,omitempty"`
	// Cache false says that the same inputs need not give the same outputs, so
	// an earlier result must not stand in for a run.
	Cache *bool `json:"cache,omitempty"`
	// GPU is what a worker of the tool needs to be given. Whatever starts the
	// workers has to provide it: the chart does, from the same two values.
	GPU *GPU `json:"gpu,omitempty"`
	// Sandbox is what the program is allowed when it runs isolated.
	Sandbox *Sandbox `json:"sandbox,omitempty"`
	// Workspace says that a job may name a folder of its project for the
	// program to find the files of earlier jobs in. Only a command can.
	Workspace bool `json:"workspace,omitempty"`

	dir    string // where the manifest is; the program starts there
	params *jsonschema.Resolved
}

// GPU is a number of GPUs and the least memory each must have.
type GPU struct {
	Count  int    `json:"count"`
	Memory string `json:"memory,omitempty"` // like 8Gi
}

func (g GPU) String() string {
	s := fmt.Sprintf("%d GPU", g.Count)
	if g.Count > 1 {
		s += "s"
	}
	if g.Memory != "" {
		s += " with " + g.Memory + " of memory"
	}
	return s
}

// Inputs are the files a job brings.
type Inputs struct {
	Description string `json:"description"`
	Min         int    `json:"min"`
	Max         int    `json:"max"`
	MaxBytes    int64  `json:"max_bytes,omitempty"` // of one file; 0 leaves it to the service's limit
	// Types are the kinds of file the tool reads. A worker looks at the first
	// bytes of a file, not its name, and refuses any other kind.
	Types []string `json:"types"`
}

// Output is a file every successful job leaves.
type Output struct {
	Name        string `json:"name"`
	Type        string `json:"type"`
	Description string `json:"description"`
}

// Run is how the program is started: Command once for each job, or Serve once
// for many jobs, which suits a model that takes long to load.
type Run struct {
	Command []string `json:"command,omitempty"`
	Serve   []string `json:"serve,omitempty"`
	// Env is set for the program, which sees little of the worker's own.
	Env map[string]string `json:"env,omitempty"`
	// Timeout bounds one job, StartTimeout the loading before the first.
	Timeout      Duration `json:"timeout,omitempty"`
	StartTimeout Duration `json:"start_timeout,omitempty"`
	// FinalExitCodes of a Command say that the job itself is at fault:
	// trying it again would change nothing.
	FinalExitCodes []int `json:"final_exit_codes,omitempty"`
	// Batch gives a program that stays running several jobs at once, for a
	// model that does eight things in little more than the time of one.
	Batch *Batch `json:"batch,omitempty"`
}

// Batch is how many jobs a program takes at once, and how long a worker that
// has one waits for more.
type Batch struct {
	Max  int      `json:"max"`
	Wait Duration `json:"wait,omitempty"`
}

// maxBatch bounds what one worker holds, and can lose, at a time.
const maxBatch = 64

// Duration is written like 90s in a manifest.
type Duration time.Duration

// UnmarshalJSON reads a duration string.
func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	v, err := time.ParseDuration(s)
	*d = Duration(v)
	return err
}

// MarshalJSON writes a duration string.
func (d Duration) MarshalJSON() ([]byte, error) { return json.Marshal(time.Duration(d).String()) }

// extensions are the kinds of file that can be told by their first bytes, and
// the name endings programs expect of them.
var extensions = map[string]string{
	"image/jpeg": ".jpg", "image/png": ".png", "image/gif": ".gif", "image/webp": ".webp", "image/bmp": ".bmp",
	"video/mp4": ".mp4", "video/webm": ".webm", "video/avi": ".avi",
	"audio/mpeg": ".mp3", "audio/wave": ".wav", "application/ogg": ".ogg",
	"application/pdf": ".pdf", "application/zip": ".zip", "application/x-gzip": ".gz", "text/plain": ".txt",
}

var (
	toolName  = regexp.MustCompile(`^[a-z][a-z0-9-]{0,39}$`)
	paramName = regexp.MustCompile(`^[a-z][a-z0-9_]{0,39}$`)
	gpuMemory = regexp.MustCompile(`^[1-9][0-9]{0,6}(Mi|Gi)$`)
	fileName  = regexp.MustCompile(`^[a-z0-9][a-z0-9_.-]{0,79}$`)
	// reserved names mean something else in a command or to a client.
	reserved = []string{"inputs", "out", "files", "folder", "wait_seconds", "idempotency_key"}
	// The agent's server has tools of these names itself.
	reservedTools = []string{"upload", "job", "jobs"}
)

// Load reads a manifest file.
func Load(path string) (*Tool, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	t, err := Parse(b)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	t.dir, err = filepath.Abs(filepath.Dir(path))
	return t, err
}

// Parse reads a manifest, in YAML or JSON, and checks it. A field it does not
// know is an error: it is probably a misspelt one.
func Parse(b []byte) (*Tool, error) {
	var t Tool
	if err := yaml.UnmarshalStrict(b, &t); err != nil {
		return nil, err
	}
	return finish(&t)
}

// ParseStored reads a manifest a worker registered. That worker may be of a
// newer release than the reader, so a field that is not known is passed over.
func ParseStored(b []byte) (*Tool, error) {
	var t Tool
	if err := json.Unmarshal(b, &t); err != nil {
		return nil, err
	}
	return finish(&t)
}

// finish fills in what was left out and checks the rest.
func finish(t *Tool) (*Tool, error) {
	if t.Run.Timeout == 0 {
		t.Run.Timeout = Duration(2 * time.Minute)
	}
	if t.Run.StartTimeout == 0 {
		t.Run.StartTimeout = Duration(2 * time.Minute)
	}
	return t, t.check()
}

func (t *Tool) check() error {
	switch {
	case !toolName.MatchString(t.Name):
		return fmt.Errorf("name %q must match %s", t.Name, toolName)
	case slices.Contains(reservedTools, t.Name):
		return fmt.Errorf("name %q is taken by the service", t.Name)
	case t.Revision < 1:
		return errors.New("revision starts at 1")
	case t.Description == "":
		return errors.New("description is empty; people and agents choose a tool by it")
	case t.Inputs.Min < 0 || t.Inputs.Max < max(1, t.Inputs.Min) || t.Inputs.Max > MaxInputs:
		return fmt.Errorf("inputs: %d to %d files is not a range within 0 to %d", t.Inputs.Min, t.Inputs.Max, MaxInputs)
	case (len(t.Run.Command) == 0) == (len(t.Run.Serve) == 0):
		return errors.New("run needs either command or serve")
	case t.Run.Timeout < 0 || t.Run.StartTimeout < 0:
		return errors.New("run: a timeout is negative")
	case t.Workspace && len(t.Run.Command) == 0:
		return errors.New("workspace needs run.command: a program that stays running has no folder of a job's own")
	case t.Run.Batch != nil && len(t.Run.Serve) == 0:
		return errors.New("run: batch needs serve; a command takes one job")
	case t.Run.Batch != nil && (t.Run.Batch.Max < 2 || t.Run.Batch.Max > maxBatch):
		return fmt.Errorf("run: batch.max is 2 to %d", maxBatch)
	case t.Run.Batch != nil && (t.Run.Batch.Wait < 0 || t.Run.Batch.Wait > Duration(5*time.Second)):
		return errors.New("run: batch.wait is at most 5s")
	}
	if g := t.GPU; g != nil && (g.Count < 1 || g.Count > 16 || (g.Memory != "" && !gpuMemory.MatchString(g.Memory))) {
		return errors.New("gpu: count is 1 to 16, and memory is written like 8Gi or 512Mi")
	}
	if t.Sandbox != nil {
		if err := t.Sandbox.check(); err != nil {
			return err
		}
	}
	for _, p := range t.Projects {
		if !toolName.MatchString(p) {
			return fmt.Errorf("projects: %q cannot be the name of a project", p)
		}
	}
	for _, kind := range t.Inputs.Types {
		if extensions[kind] == "" {
			return fmt.Errorf("inputs: %q cannot be told from a file's first bytes; known: %s", kind,
				strings.Join(slices.Sorted(maps.Keys(extensions)), ", "))
		}
	}
	seen := map[string]bool{}
	for _, o := range t.Outputs {
		if !fileName.MatchString(o.Name) || seen[o.Name] {
			return fmt.Errorf("outputs: %q is not a plain file name of its own", o.Name)
		}
		if _, _, err := mime.ParseMediaType(o.Type); err != nil {
			return fmt.Errorf("outputs: type of %s: %w", o.Name, err)
		}
		seen[o.Name] = true
	}
	for name := range t.Params {
		if !paramName.MatchString(name) || slices.Contains(reserved, name) {
			return fmt.Errorf("params: %q is not a name a parameter can have", name)
		}
	}
	for _, arg := range t.Run.Command {
		for _, m := range placeholder.FindAllStringSubmatch(arg, -1) {
			if t.Params[m[1]] == nil && m[1] != "inputs" && m[1] != "out" {
				return fmt.Errorf("run: %s is not a parameter", m[0])
			}
		}
		if strings.Contains(arg, "{inputs}") && arg != "{inputs}" {
			return fmt.Errorf("run: {inputs} in %q must stand alone; it becomes one argument for each file", arg)
		}
	}
	var err error
	t.params, err = t.Schema().Resolve(&jsonschema.ResolveOptions{ValidateDefaults: true})
	if err != nil {
		return fmt.Errorf("params: %w", err)
	}
	return nil
}

// Schema is the JSON Schema of the parameters together.
func (t *Tool) Schema() *jsonschema.Schema { return ParamsSchema(t.Params) }

// ParamsSchema makes one schema of an object from a schema for each parameter.
// A parameter without a default must be given.
func ParamsSchema(params map[string]*jsonschema.Schema) *jsonschema.Schema {
	s := &jsonschema.Schema{Type: "object", Properties: map[string]*jsonschema.Schema{},
		AdditionalProperties: &jsonschema.Schema{Not: &jsonschema.Schema{}}}
	for _, name := range slices.Sorted(maps.Keys(params)) {
		s.Properties[name] = params[name].CloneSchemas()
		if params[name].Default == nil {
			s.Required = append(s.Required, name)
		}
	}
	return s
}

// CheckParams returns params with the defaults filled in, or says what is
// wrong with them.
func (t *Tool) CheckParams(params json.RawMessage) (json.RawMessage, error) {
	return CheckValues(t.params, params)
}

// CheckValues checks an object of parameters against a resolved ParamsSchema.
func CheckValues(schema *jsonschema.Resolved, params json.RawMessage) (json.RawMessage, error) {
	values := map[string]any{}
	if len(params) > 0 {
		if err := json.Unmarshal(params, &values); err != nil {
			return nil, errors.New("params must be an object")
		}
	}
	if values == nil { // a literal null
		values = map[string]any{}
	}
	if err := schema.ApplyDefaults(&values); err != nil {
		return nil, err
	}
	if err := schema.Validate(values); err != nil {
		return nil, err
	}
	return json.Marshal(values)
}

// CheckInputs says whether a job can have n files.
func (t *Tool) CheckInputs(n int) error {
	if n < t.Inputs.Min || n > t.Inputs.Max {
		return fmt.Errorf("%s takes %d to %d files, not %d", t.Name, t.Inputs.Min, t.Inputs.Max, n)
	}
	return nil
}

// Dir is the folder the manifest was loaded from.
func (t *Tool) Dir() string { return t.dir }
