package tool

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/tranlynhathao/millrace/internal/workspace"
)

// Request is one job as the program sees it. Files are local paths; the
// program writes its outputs into the folder Out.
type Request struct {
	Params json.RawMessage `json:"params"`
	Inputs []string        `json:"inputs"`
	Out    string          `json:"out"`
	// Workspace is the folder kept from the project's earlier jobs, "" when the
	// job names none, and Held what was in it. A program finds it in
	// MILLRACE_WORKSPACE.
	Workspace string `json:"-"`
	Held      int64  `json:"-"`

	// Say is given each line the program writes about the job while it runs,
	// and Progress how far it says it is, in percent. Both may be nil.
	Say      func(string) `json:"-"`
	Progress func(int)    `json:"-"`
}

// progressLine is how a command says how far it is, on its error output.
const progressLine = "millrace:progress "

// hear takes one line of a program's error output.
func (r *Request) hear(line string) {
	if rest, ok := strings.CutPrefix(line, progressLine); ok {
		if percent, err := strconv.ParseFloat(strings.TrimSpace(rest), 64); err == nil && r.Progress != nil {
			r.Progress(int(percent))
			return
		}
	}
	if r.Say != nil {
		r.Say(line)
	}
}

// lines gives what is written to it to hear, one line at a time. A carriage
// return ends a line too: progress bars use it.
type lines struct {
	hear func(string)
	rest []byte
}

func (l *lines) Write(p []byte) (int, error) {
	l.rest = append(l.rest, p...)
	for {
		i := bytes.IndexAny(l.rest, "\r\n")
		if i < 0 {
			break
		}
		if i > 0 {
			l.hear(string(l.rest[:i]))
		}
		l.rest = l.rest[i+1:]
	}
	if len(l.rest) > maxReply { // a line without an end
		l.flush()
	}
	return len(p), nil
}

func (l *lines) flush() {
	if len(l.rest) > 0 {
		l.hear(string(l.rest))
		l.rest = nil
	}
}

// Error is a job that failed. A final one is the job's own fault and must not
// be tried again; any other may succeed on another attempt or machine.
type Error struct {
	Final   bool
	Kind    string // a word for programs, like no_panorama
	Message string // for people; clients see it when the error is final
}

func (e *Error) Error() string { return e.Kind + ": " + e.Message }

// Runner runs jobs one at a time, always in a child process: a crash, a hang
// or a runaway allocation costs that process and not the worker.
type Runner interface {
	// Ready starts whatever must run before a job is taken, if it is not
	// running already.
	Ready(ctx context.Context) error
	// Run does one job. Its result is a JSON object or nil, its error always
	// an *Error.
	Run(ctx context.Context, r Request) (json.RawMessage, error)
	Close()
}

// Runner returns a runner for the tool.
func (t *Tool) Runner() Runner {
	if len(t.Run.Serve) > 0 {
		return &server{tool: t}
	}
	return command{tool: t}
}

// maxReply is the longest answer a program may give.
const maxReply = 1 << 20

var placeholder = regexp.MustCompile(`\{([a-z][a-z0-9_]*)\}`)

// passed are the only variables a program gets from the worker's environment.
// The worker's own hold the keys to the database and the object store.
var passed = []string{"PATH", "HOME", "LANG", "TMPDIR", "LD_LIBRARY_PATH", "CUDA_VISIBLE_DEVICES", "NVIDIA_VISIBLE_DEVICES"}

func (t *Tool) process(ctx context.Context, argv []string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	cmd.Dir = t.dir
	cmd.Env = []string{}
	for _, name := range passed {
		if v, ok := os.LookupEnv(name); ok {
			cmd.Env = append(cmd.Env, name+"="+v)
		}
	}
	for name, v := range t.Run.Env {
		cmd.Env = append(cmd.Env, name+"="+v)
	}
	// Its own process group, so that whatever it started ends with it.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = 5 * time.Second
	return cmd
}

// command starts the program for every job.
type command struct {
	tool *Tool
	box  bool
}

func (command) Ready(context.Context) error { return nil }
func (command) Close()                      {}

func (c command) Run(ctx context.Context, r Request) (json.RawMessage, error) {
	argv, err := expand(c.tool.Run.Command, r)
	if err != nil {
		return nil, &Error{Final: true, Kind: "invalid_params", Message: err.Error()}
	}
	limited, cancel := context.WithTimeout(ctx, time.Duration(c.tool.Run.Timeout))
	defer cancel()
	cmd := c.tool.process(limited, argv)
	var stdout, stderr tail
	stdout.keep, stderr.keep = maxReply, 500
	said := &lines{hear: r.hear}
	cmd.Stdout, cmd.Stderr = &stdout, io.MultiWriter(&stderr, said)
	breach := func() string { return "" }
	write := []string{r.Out}
	if r.Workspace != "" {
		cmd.Env = append(cmd.Env, "MILLRACE_WORKSPACE="+r.Workspace)
		write = append(write, r.Workspace)
	}
	if c.box {
		tmp, err := os.MkdirTemp(filepath.Dir(r.Out), "tmp-")
		if err != nil {
			return nil, &Error{Kind: "tool_error", Message: err.Error()}
		}
		defer func() { _ = workspace.Remove(tmp) }()
		if breach, err = c.tool.isolate(cmd, tmp, r.Inputs, write, r.Held); err != nil {
			return nil, &Error{Kind: "tool_error", Message: "sandbox: " + err.Error()}
		}
		cmd.WaitDelay = sandboxWait
	}
	err = cmd.Run()
	said.flush()
	if over := c.tool.exceeded(breach()); over != nil {
		return nil, over
	}
	if stopped := interrupted(ctx, limited, c.tool); stopped != nil {
		return nil, stopped
	}
	reply := object(stdout.Bytes())
	var exit *exec.ExitError
	switch {
	case err == nil:
		return reply, nil
	case errors.As(err, &exit) && slices.Contains(c.tool.Run.FinalExitCodes, exit.ExitCode()):
		said := struct{ Error, Message string }{"refused", "the tool refused the job"}
		_ = json.Unmarshal(reply, &said) // what it did not say keeps its default
		return nil, &Error{Final: true, Kind: said.Error, Message: said.Message}
	case errors.As(err, &exit) && exit.ExitCode() == -1:
		// Ended by a signal: out of memory, most likely.
		return nil, &Error{Kind: "tool_killed", Message: exit.String() + ": " + stderr.String()}
	default:
		return nil, &Error{Kind: "tool_error", Message: fmt.Sprintf("%v: %s %s", err, reply, stderr.String())}
	}
}

// expand puts a job's values into a command. No shell reads the result, so a
// value can only do harm as an option, and none may look like one.
func expand(argv []string, r Request) ([]string, error) {
	var values map[string]any
	if err := json.Unmarshal(r.Params, &values); err != nil {
		return nil, err
	}
	var out []string
	for _, arg := range argv {
		if arg == "{inputs}" {
			out = append(out, r.Inputs...)
			continue
		}
		filled := placeholder.ReplaceAllStringFunc(arg, func(name string) string {
			name = name[1 : len(name)-1]
			if name == "out" {
				return r.Out
			}
			if s, ok := values[name].(string); ok {
				return s
			}
			b, _ := json.Marshal(values[name]) // came from JSON
			return string(b)
		})
		if m := placeholder.FindStringSubmatch(arg); m != nil && strings.HasPrefix(arg, m[0]) && strings.HasPrefix(filled, "-") {
			if _, text := values[m[1]].(string); text {
				return nil, fmt.Errorf("%s must not start with a dash", m[1])
			}
		}
		out = append(out, filled)
	}
	return out, nil
}

// server keeps the program running and gives it one job after another, as
// lines of JSON: first the program says {"ready": true}, then it answers each
// Request on its input with {"result": {...}} or
// {"error": {"kind": "...", "message": "...", "final": true}}. Before that it
// may send {"log": "a line"} and {"progress": 40} about the job. Its error
// output goes to the worker's log only: a line that came late there could not
// be told from the next job's.
type server struct {
	tool   *Tool
	folder string             // set when the program runs in a sandbox
	breach func() string      // which limit ended it, once it has ended
	cancel context.CancelFunc // nil when nothing runs
	in     io.Writer
	lines  chan []byte // closed when the program ends
	ended  chan struct{}
	stderr *tail
}

type reply struct {
	// Job says which of a batch a line is about, and Results answers them all.
	Job      *int            `json:"job"`
	Results  []reply         `json:"results"`
	Ready    bool            `json:"ready"`
	Log      *string         `json:"log"`
	Progress *float64        `json:"progress"`
	Result   json.RawMessage `json:"result"`
	Error    *struct {
		Kind    string `json:"kind"`
		Message string `json:"message"`
		Final   bool   `json:"final"`
	} `json:"error"`
}

func (s *server) Ready(ctx context.Context) error {
	if s.cancel != nil {
		select {
		case <-s.ended:
			s.Close()
		default:
			return nil
		}
	}
	life, cancel := context.WithCancel(context.Background()) // it outlives the call
	cmd := s.tool.process(life, s.tool.Run.Serve)
	s.stderr = &tail{keep: 500}
	cmd.Stderr = s.stderr
	in, err := cmd.StdinPipe()
	if err != nil {
		cancel()
		return err
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		cancel()
		return err
	}
	s.breach = nil
	if s.folder != "" {
		read, write, tmp, err := s.room()
		if err == nil {
			s.breach, err = s.tool.isolate(cmd, tmp, read, write, 0)
		}
		if err != nil {
			cancel()
			return fmt.Errorf("sandbox: %w", err)
		}
		cmd.WaitDelay = sandboxWait
	}
	if err := cmd.Start(); err != nil {
		cancel()
		if s.breach != nil {
			s.breach()
		}
		return err
	}
	s.cancel, s.in, s.lines, s.ended = cancel, in, make(chan []byte), make(chan struct{})
	go func(lines chan<- []byte, ended chan<- struct{}) {
		defer close(ended)
		scan := bufio.NewScanner(out)
		scan.Buffer(nil, maxReply)
		for scan.Scan() {
			select {
			case lines <- bytes.Clone(scan.Bytes()):
			case <-life.Done():
			}
		}
		close(lines)
		cancel() // a line too long to read ends the program too
		_ = cmd.Wait()
	}(s.lines, s.ended)

	limited, stop := context.WithTimeout(ctx, time.Duration(s.tool.Run.StartTimeout))
	defer stop()
	first, err := s.answer(limited)
	if err != nil || !first.Ready {
		s.Close()
		if over := s.limitError(); over != nil {
			return fmt.Errorf("%s did not get ready: %w", s.tool.Name, over)
		}
		return fmt.Errorf("%s did not get ready: %w", s.tool.Name, errors.Join(err, limited.Err(), errors.New(s.stderr.String())))
	}
	return nil
}

// answer waits for the program's next line. When ctx ends first, the program
// is ended too: what it would say later is about a job nobody waits for.
func (s *server) answer(ctx context.Context) (reply, error) {
	select {
	case line, ok := <-s.lines:
		if !ok {
			return reply{}, errors.New("the program ended")
		}
		var r reply
		if err := json.Unmarshal(line, &r); err != nil {
			return r, fmt.Errorf("the program said %.100q, which is not an answer", line)
		}
		return r, nil
	case <-ctx.Done():
		return reply{}, ctx.Err()
	}
}

// Outcome is what came of one job of a batch: a result, or an *Error.
type Outcome struct {
	Result json.RawMessage
	Err    error
}

func (s *server) Run(ctx context.Context, r Request) (json.RawMessage, error) {
	if s.tool.Run.Batch != nil { // such a program is always given a batch
		o := s.RunBatch(ctx, []Request{r})[0]
		return o.Result, o.Err
	}
	line, _ := json.Marshal(r) // strings and checked JSON
	got, err := s.ask(ctx, line, []Request{r}, func(got reply) bool { return got.Result != nil || got.Error != nil })
	if err != nil {
		return nil, err
	}
	o := outcome(got)
	return o.Result, o.Err
}

// RunBatch gives a program that declares batch several jobs as one line,
// {"batch": [...]}. What it says on the way names a job by its place,
// {"job": 1, "log": "..."}, and it answers {"results": [...]}, one for each.
// An answer that cannot be had fails them all, none of them for good.
func (s *server) RunBatch(ctx context.Context, batch []Request) []Outcome {
	out := make([]Outcome, len(batch))
	line, _ := json.Marshal(map[string][]Request{"batch": batch})
	got, err := s.ask(ctx, line, batch, func(got reply) bool { return got.Results != nil })
	if err == nil && len(got.Results) != len(batch) {
		s.Close()
		err = &Error{Kind: "tool_error", Message: fmt.Sprintf("%d results for %d jobs", len(got.Results), len(batch))}
	}
	for i := range out {
		if err != nil {
			out[i].Err = err
			continue
		}
		out[i] = outcome(got.Results[i])
	}
	return out
}

// ask writes a line and reads until the answer, passing on what is said about
// each job meanwhile.
func (s *server) ask(ctx context.Context, line []byte, about []Request, answered func(reply) bool) (reply, error) {
	if err := s.Ready(ctx); err != nil {
		return reply{}, &Error{Kind: "tool_error", Message: err.Error()}
	}
	limited, cancel := context.WithTimeout(ctx, time.Duration(s.tool.Run.Timeout))
	defer cancel()
	written := make(chan error, 1)
	go func() { // a program that does not read must not hold the worker
		_, err := s.in.Write(append(line, '\n'))
		written <- err
	}()
	got, err := s.answer(limited)
	for err == nil && (got.Log != nil || got.Progress != nil) && !answered(got) {
		// With several jobs at hand a line must say whose it is: guessing could
		// put one project's words in another's log.
		place := -1
		switch {
		case got.Job != nil:
			place = *got.Job
		case len(about) == 1:
			place = 0
		}
		if place >= 0 && place < len(about) {
			r := about[place]
			if got.Log != nil && r.Say != nil {
				r.Say(*got.Log)
			}
			if got.Progress != nil && r.Progress != nil {
				r.Progress(int(*got.Progress))
			}
		}
		got, err = s.answer(limited)
	}
	if err == nil && !answered(got) {
		err = errors.New("the answer has neither a result nor an error")
	}
	if err != nil {
		s.Close()
		<-written
		if over := s.limitError(); over != nil {
			// Which job of a batch did it cannot be told: each may run again.
			over.Final = len(about) == 1
			return reply{}, over
		}
		if stopped := interrupted(ctx, limited, s.tool); stopped != nil {
			return reply{}, stopped
		}
		return reply{}, &Error{Kind: "tool_error", Message: err.Error() + ": " + s.stderr.String()}
	}
	return got, nil
}

func outcome(got reply) Outcome {
	if got.Error != nil {
		return Outcome{Err: &Error{Final: got.Error.Final, Kind: got.Error.Kind, Message: got.Error.Message}}
	}
	return Outcome{Result: object(got.Result)}
}

func (s *server) Close() {
	if s.cancel == nil {
		return
	}
	s.cancel()
	<-s.ended
	s.cancel = nil
}

// limitError says which limit the program was ended for, after it has ended.
func (s *server) limitError() *Error {
	if s.breach == nil {
		return nil
	}
	breach := s.breach
	s.breach = nil
	return s.tool.exceeded(breach())
}

// interrupted tells a job that ran out of time from one the worker stopped.
func interrupted(outer, limited context.Context, t *Tool) error {
	switch {
	case outer.Err() != nil:
		return &Error{Kind: "canceled", Message: "the worker stopped the job"}
	case limited.Err() != nil:
		return &Error{Kind: "timeout", Message: fmt.Sprintf("ran longer than %s", time.Duration(t.Run.Timeout))}
	}
	return nil
}

// object returns b if it is a JSON object: some programs print other things.
func object(b []byte) json.RawMessage {
	b = bytes.TrimSpace(b)
	if len(b) == 0 || b[0] != '{' || !json.Valid(b) {
		return nil
	}
	return b
}

// tail keeps the last bytes written to it.
type tail struct {
	mu   sync.Mutex
	keep int
	b    []byte
}

func (t *tail) Write(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.b = append(t.b, p...)
	if extra := len(t.b) - t.keep; extra > 0 {
		t.b = append(t.b[:0], t.b[extra:]...)
	}
	return len(p), nil
}

func (t *tail) Bytes() []byte {
	t.mu.Lock()
	defer t.mu.Unlock()
	return bytes.Clone(t.b)
}

func (t *tail) String() string { return string(bytes.TrimSpace(t.Bytes())) }

// Kind looks at the first bytes of a file and returns the ending its name
// should have, or an error when the tool does not read such files.
func (t *Tool) Kind(path string) (ending string, err error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	head := make([]byte, 512)
	n, err := io.ReadFull(f, head)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return "", err
	}
	kind, _, _ := strings.Cut(http.DetectContentType(head[:n]), ";")
	if len(t.Inputs.Types) > 0 && !slices.Contains(t.Inputs.Types, kind) {
		return "", &Error{Final: true, Kind: "wrong_type",
			Message: fmt.Sprintf("is %s; %s reads %s", kind, t.Name, strings.Join(t.Inputs.Types, ", "))}
	}
	return extensions[kind], nil
}
