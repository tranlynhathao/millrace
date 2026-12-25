package tool

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"
)

// TestMain lets the test program play the tool: what it does is its first
// input's name.
func TestMain(m *testing.M) {
	switch os.Getenv("PLAY") {
	case "command":
		play(os.Args[len(os.Args)-1])
	case "server":
		fmt.Println(`{"ready": true}`)
		for in := bufio.NewScanner(os.Stdin); in.Scan(); {
			var r Request
			if err := json.Unmarshal(in.Bytes(), &r); err != nil {
				panic(err)
			}
			play(r.Inputs[0])
		}
	case "mute":
		time.Sleep(time.Minute)
	default:
		os.Exit(m.Run())
	}
	os.Exit(0)
}

func play(what string) {
	serving := os.Getenv("PLAY") == "server"
	say := func(result string) {
		if serving {
			result = `{"result": ` + result + `}`
		}
		fmt.Println(result)
	}
	switch what {
	case "work":
		say(fmt.Sprintf(`{"pid": %d}`, os.Getpid()))
	case "environment":
		b, _ := json.Marshal(map[string]any{"env": os.Environ()})
		say(string(b))
	case "refuse":
		if serving {
			fmt.Println(`{"error": {"kind": "too_dark", "message": "nothing to see", "final": true}}`)
			return
		}
		fmt.Println(`{"error": "too_dark", "message": "nothing to see"}`)
		os.Exit(3)
	case "crash":
		fmt.Fprintln(os.Stderr, "out of luck")
		os.Exit(1)
	case "hang":
		time.Sleep(time.Minute)
	case "babble":
		fmt.Println("loading weights...")
	}
}

func player(t *testing.T, how string) *Tool {
	t.Helper()
	tool := &Tool{Name: "play", Revision: 1, Description: "Plays.", Inputs: Inputs{Max: 1},
		// Under -race a Go program waits a second before it exits.
		Run: Run{Env: map[string]string{"PLAY": how, "GORACE": "atexit_sleep_ms=0"}, Timeout: Duration(time.Second),
			StartTimeout: Duration(5 * time.Second), FinalExitCodes: []int{3}}}
	if how == "command" {
		tool.Run.Command = []string{os.Args[0], "{inputs}"}
	} else {
		tool.Run.Serve = []string{os.Args[0]}
	}
	if err := tool.check(); err != nil {
		t.Fatal(err)
	}
	return tool
}

func do(t *testing.T, r Runner, what string) (map[string]any, *Error) {
	t.Helper()
	result, err := r.Run(t.Context(), Request{Params: []byte(`{}`), Inputs: []string{what}, Out: t.TempDir()})
	var failed *Error
	if err != nil && !errors.As(err, &failed) {
		t.Fatalf("%s: %v is not an *Error", what, err)
	}
	var values map[string]any
	if result != nil {
		if err := json.Unmarshal(result, &values); err != nil {
			t.Fatal(err)
		}
	}
	return values, failed
}

func TestBothWaysTellFailuresApart(t *testing.T) {
	for _, how := range []string{"command", "server"} {
		t.Run(how, func(t *testing.T) {
			t.Parallel()
			r := player(t, how).Runner()
			defer r.Close()
			for _, c := range []struct {
				what, kind string
				final      bool
			}{{"refuse", "too_dark", true}, {"crash", "tool_error", false}, {"hang", "timeout", false}} {
				if _, err := do(t, r, c.what); err == nil || err.Kind != c.kind || err.Final != c.final {
					t.Errorf("%s gave %+v, want %s, final %t", c.what, err, c.kind, c.final)
				}
				if got, err := do(t, r, "work"); err != nil || got["pid"] == nil {
					t.Errorf("after %s the tool gave %v, %v", c.what, got, err)
				}
			}
			if _, err := do(t, r, "crash"); !strings.Contains(err.Message, "out of luck") {
				t.Errorf("the log will not say why: %q", err.Message)
			}
		})
	}
}

func TestServerKeepsItsProcess(t *testing.T) {
	r := player(t, "server").Runner()
	defer r.Close()
	first, _ := do(t, r, "work")
	_, _ = do(t, r, "refuse")
	second, _ := do(t, r, "work")
	if first["pid"] != second["pid"] {
		t.Fatalf("processes %v and %v did two jobs that needed one", first["pid"], second["pid"])
	}
	if _, err := do(t, r, "babble"); err == nil || err.Final {
		t.Fatalf("a line that is no answer gave %v", err)
	}
	if third, _ := do(t, r, "work"); third["pid"] == first["pid"] {
		t.Fatal("a process that said something unreadable was kept")
	}
}

func TestServerThatNeverGetsReady(t *testing.T) {
	tool := player(t, "mute")
	tool.Run.StartTimeout = Duration(100 * time.Millisecond)
	if err := tool.Runner().Ready(t.Context()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
}

func TestProgramsDoNotSeeSecrets(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://secret")
	for _, how := range []string{"command", "server"} {
		r := player(t, how).Runner()
		got, err := do(t, r, "environment")
		r.Close()
		if err != nil {
			t.Fatal(err)
		}
		env := fmt.Sprint(got["env"])
		if strings.Contains(env, "secret") || !strings.Contains(env, "PLAY="+how) {
			t.Errorf("a %s sees %s", how, env)
		}
	}
}

func TestExpand(t *testing.T) {
	argv := []string{"resize", "--width={width}", "{fit}", "{inputs}", "{out}/small.jpg"}
	r := Request{Params: []byte(`{"width": -5, "fit": "a b; rm"}`), Inputs: []string{"/w/in-0.jpg", "/w/in-1.jpg"}, Out: "/w/out"}
	got, err := expand(argv, r)
	want := []string{"resize", "--width=-5", "a b; rm", "/w/in-0.jpg", "/w/in-1.jpg", "/w/out/small.jpg"}
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("got %q, %v", got, err)
	}
	r.Params = []byte(`{"width": 5, "fit": "--delete"}`)
	if got, err := expand(argv, r); err == nil {
		t.Fatalf("a value became an option: %q", got)
	}
}

// A line that does not say which job of a batch it is about goes to none.
func TestBatchLinesNameTheirJob(t *testing.T) {
	program := `echo '{"ready":true}'; read line; echo '{"log":"whose"}'; echo '{"job":1,"log":"mine"}'
echo '{"results":[{"result":{}},{"result":{}}]}'`
	s := &server{tool: &Tool{Name: "t", Run: Run{Serve: []string{"sh", "-c", program}, Batch: &Batch{Max: 2},
		Timeout: Duration(10 * time.Second), StartTimeout: Duration(10 * time.Second)}}}
	defer s.Close()
	said := make([][]string, 2)
	batch := make([]Request, 2)
	for i := range batch {
		batch[i] = Request{Say: func(line string) { said[i] = append(said[i], line) }}
	}
	for i, o := range s.RunBatch(t.Context(), batch) {
		if o.Err != nil {
			t.Fatal(i, o.Err)
		}
	}
	if len(said[0]) != 0 || len(said[1]) != 1 || said[1][0] != "mine" {
		t.Fatalf("job 0 was told %q, job 1 %q", said[0], said[1])
	}
}
