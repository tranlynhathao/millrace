//go:build linux && !race

// The sandbox is tried by programs that do their best to get out of it. Run
// without the race detector, which cannot live under the memory limits.
package tool

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/tranlynhathao/millrace/internal/sandbox"
)

// The test binary is also the sandbox's helper.
func init() { sandbox.Main() }

// job runs code as a sandboxed job of its own, in a folder of its own.
func job(t *testing.T, code string, inputs ...string) (map[string]any, string, error) {
	t.Helper()
	tl, err := Parse([]byte(`
name: trial
revision: 1
description: Runs what it is given.
inputs: { min: 0, max: 4, types: [] }
params: { code: { type: string } }
run: { command: [python3, -I, -c, "{code}", "{out}", "{inputs}"], timeout: 8s }
sandbox: { memory: 256Mi, processes: 12, disk: 32Mi }
`))
	if err != nil {
		t.Fatal(err)
	}
	tl.dir = t.TempDir()
	out := filepath.Join(t.TempDir(), "out")
	if err := os.Mkdir(out, 0o700); err != nil {
		t.Fatal(err)
	}
	params, _ := json.Marshal(map[string]string{"code": code})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	raw, err := tl.Isolated("").Run(ctx, Request{Params: params, Inputs: inputs, Out: out,
		Say: func(line string) { t.Log(line) }})
	var reply map[string]any
	_ = json.Unmarshal(raw, &reply)
	return reply, out, err
}

func needSandbox(t *testing.T) {
	t.Helper()
	if _, _, err := job(t, `print('{"ok": true}')`); err != nil {
		if os.Getenv("CI") != "" {
			t.Fatalf("the sandbox does not run here: %v", err)
		}
		t.Skip(err)
	}
}

const attempts = `
import ctypes, json, os, resource, signal, socket, sys
worker, secret, neighbour, port = @worker, @secret, @neighbour, @port
tried = {}
def attempt(name, do):
    try:
        do()
        tried[name] = "got through"
    except OSError as e:
        tried[name] = "refused"
def environment():
    if "MILLRACE_TEST_SECRET" not in os.environ: raise PermissionError
def uring():
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.syscall(425, 4, ctypes.create_string_buffer(120)) < 0: raise OSError
attempt("read its variables", environment)
attempt("read its environ file", lambda: open(f"/proc/{worker}/environ", "rb").read())
attempt("list its open files", lambda: os.listdir(f"/proc/{worker}/fd"))
attempt("read its command line", lambda: open(f"/proc/{worker}/cmdline", "rb").read())
attempt("list the processes", lambda: os.listdir("/proc"))
attempt("connect a local socket", lambda: socket.socket(socket.AF_UNIX, socket.SOCK_STREAM))
attempt("a datagram pair", lambda: socket.socketpair(socket.AF_UNIX, socket.SOCK_DGRAM))
attempt("read its file", lambda: open(secret).read())
attempt("read another job's file", lambda: open(neighbour).read())
attempt("write beside its file", lambda: open(secret + ".new", "w"))
attempt("write beside the program", lambda: open("planted", "w"))
attempt("connect", lambda: socket.create_connection(("127.0.0.1", port), 2))
attempt("udp", lambda: socket.socket(socket.AF_INET, socket.SOCK_DGRAM))
attempt("ipv6", lambda: socket.socket(socket.AF_INET6, socket.SOCK_STREAM))
attempt("netlink", lambda: socket.socket(socket.AF_NETLINK, socket.SOCK_RAW))
attempt("signal the worker", lambda: os.kill(worker, signal.SIGCONT))
attempt("limit the worker", lambda: resource.prlimit(worker, resource.RLIMIT_CPU))
attempt("leave the process group", os.setsid)
attempt("open a ring", uring)
# What is allowed still works.
given = open(sys.argv[2]).read()
open(os.path.join(sys.argv[1], "made"), "w").write(given.upper())
os.system("true")
socket.socketpair()[0].close()
open("/proc/self/status").read(), open("/proc/meminfo").read(), os.cpu_count()
tried["given"] = given
print(json.dumps(tried))
`

func TestSandboxRefusesWhatWasNotGiven(t *testing.T) {
	needSandbox(t)
	t.Setenv("MILLRACE_TEST_SECRET", "key")
	mine, theirs, input := t.TempDir(), t.TempDir(), t.TempDir()
	secret, neighbour, given := filepath.Join(mine, "secret"), filepath.Join(theirs, "in-0"), filepath.Join(input, "in-0")
	for path, content := range map[string]string{secret: "key", neighbour: "theirs", given: "mine"} {
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	code := strings.NewReplacer("@worker", strconv.Itoa(os.Getpid()), "@secret", strconv.Quote(secret),
		"@neighbour", strconv.Quote(neighbour), "@port", strconv.Itoa(listener.Addr().(*net.TCPAddr).Port)).Replace(attempts)
	tried, out, err := job(t, code, given)
	if err != nil {
		t.Fatal(err)
	}
	if tried["given"] != "mine" {
		t.Errorf("the job could not read its own input: %v", tried)
	}
	delete(tried, "given")
	if len(tried) != 19 {
		t.Fatalf("%d attempts reported: %v", len(tried), tried)
	}
	for name, came := range tried {
		if came != "refused" {
			t.Errorf("%s: %v", name, came)
		}
	}
	if made, err := os.ReadFile(filepath.Join(out, "made")); err != nil || string(made) != "MINE" {
		t.Errorf("the job's own result: %q, %v", made, err)
	}
}

// Each program is ended for what it takes, while a job beside it finishes.
func TestSandboxEndsAProgramThatTakesTooMuch(t *testing.T) {
	needSandbox(t)
	for _, c := range []struct{ name, code, kind string }{
		{"processes without end", "import os\nwhile True:\n    try: os.fork()\n    except OSError: pass", sandbox.TooManyProcesses},
		{"memory without end", "import time\nheld = []\nwhile True:\n    held.append(b'x' * (8 << 20)); time.sleep(0.002)", sandbox.OutOfMemory},
		{"memory in many processes", "import os, time\nfor i in range(6):\n    if os.fork() == 0:\n        held = b'x' * (80 << 20); time.sleep(60)\ntime.sleep(60)", sandbox.OutOfMemory},
		{"a full disk", "import sys, time\ni = 0\nwhile True:\n    open(f'{sys.argv[1]}/{i}', 'wb').write(b'x' * (4 << 20)); i += 1; time.sleep(0.002)", sandbox.DiskLimit},
		{"files without end", "i = 0\nwhile True:\n    open(__import__('sys').argv[1] + f'/{i}', 'w').close(); i += 1", sandbox.DiskLimit},
		{"a file kept after removing it", "import os, tempfile, time\nheld = []\nwhile True:\n    f = tempfile.TemporaryFile(); f.write(b'x' * (8 << 20)); f.flush(); held.append(f); time.sleep(0.002)", sandbox.DiskLimit},
	} {
		t.Run(c.name, func(t *testing.T) {
			beside := make(chan error, 1)
			go func() {
				_, _, err := job(t, `import time; time.sleep(1); print('{"done": true}')`)
				beside <- err
			}()
			_, _, err := job(t, c.code)
			var failed *Error
			if !errors.As(err, &failed) || failed.Kind != c.kind || !failed.Final {
				t.Errorf("got %v, want %s", err, c.kind)
			}
			if err := <-beside; err != nil {
				t.Errorf("the job beside it: %v", err)
			}
		})
	}
}

// Nothing a job started is left running, whether it ran out of time or ended
// well.
func TestSandboxLeavesNothingRunning(t *testing.T) {
	needSandbox(t)
	const start = `
import os, signal, sys, time
if os.fork() == 0:
    if os.fork() == 0:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        for fd in (0, 1, 2): os.close(fd)
        time.sleep(600)
    os._exit(0)
os.wait()
print(__import__("json").dumps({"made": True}))
`
	for _, c := range []struct{ name, then, kind string }{
		{"after a good end", "", ""},
		{"after its time", "sys.stdout.flush(); time.sleep(600)", "timeout"},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, _, err := job(t, start+c.then)
			var failed *Error
			if c.kind == "" && err != nil || c.kind != "" && (!errors.As(err, &failed) || failed.Kind != c.kind) {
				t.Fatalf("got %v, want %q", err, c.kind)
			}
			if left := sleepers(); left != "" {
				t.Errorf("still running: %s", left)
			}
		})
	}
}

// sleepers are the processes of this user still running the code above.
func sleepers() (found string) {
	lines, _ := filepath.Glob("/proc/[0-9]*/cmdline")
	for _, path := range lines {
		if b, err := os.ReadFile(path); err == nil && strings.Contains(string(b), "time.sleep(600)") {
			found += fmt.Sprintf("%s ", filepath.Dir(path))
		}
	}
	return found
}
