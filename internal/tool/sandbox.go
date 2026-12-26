package tool

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/tranlynhathao/millrace/internal/sandbox"
	"github.com/tranlynhathao/millrace/internal/workspace"
)

// Sandbox is what the program may reach and use when the worker isolates it,
// which workers do unless told not to. Left out, or in part, it is strict: no
// network, nothing to write but the job's own folders, and the limits below.
type Sandbox struct {
	Network   bool   `json:"network,omitempty"`
	Memory    string `json:"memory,omitempty"`    // of all its processes together; 1Gi
	CPUs      int    `json:"cpus,omitempty"`      // processors it can use; 2
	Processes int    `json:"processes,omitempty"` // at once; 16
	Disk      string `json:"disk,omitempty"`      // what it may write; 256Mi
	// Read are absolute paths it reads besides the system's and its own folder,
	// like the folder a model is kept in.
	Read []string `json:"read,omitempty"`
}

// size reads 512Mi or 2Gi.
func size(s string, otherwise int64) int64 {
	if !gpuMemory.MatchString(s) {
		return otherwise
	}
	n, _ := strconv.ParseInt(s[:len(s)-2], 10, 64)
	if strings.HasSuffix(s, "Gi") {
		return n << 30
	}
	return n << 20
}

func (s *Sandbox) check() error {
	for _, v := range []string{s.Memory, s.Disk} {
		if v != "" && !gpuMemory.MatchString(v) {
			return errors.New("sandbox: memory and disk are written like 512Mi or 2Gi")
		}
	}
	switch {
	case size(s.Memory, 1<<30) < 64<<20:
		return errors.New("sandbox: memory is at least 64Mi")
	case s.CPUs < 0 || s.CPUs > 256:
		return errors.New("sandbox: cpus is at most 256")
	case s.Processes < 0 || s.Processes > 1024:
		return errors.New("sandbox: processes is at most 1024")
	}
	for _, p := range s.Read {
		if !filepath.IsAbs(p) || filepath.Clean(p) == "/" {
			return fmt.Errorf("sandbox: read: %q is not an absolute path below /", p)
		}
	}
	return nil
}

// spec is the manifest's sandbox with the defaults filled in.
func (t *Tool) spec(read, write []string) sandbox.Spec {
	s := Sandbox{}
	if t.Sandbox != nil {
		s = *t.Sandbox
	}
	if s.CPUs == 0 {
		s.CPUs = 2
	}
	if s.Processes == 0 {
		s.Processes = 16
	}
	own := append([]string{}, s.Read...)
	if t.dir != "" {
		own = append(own, t.dir)
	}
	return sandbox.Spec{Network: s.Network, Devices: t.GPU != nil, Read: append(own, read...), Write: write,
		Memory: size(s.Memory, 1<<30), CPUs: s.CPUs, Processes: s.Processes, Disk: size(s.Disk, 256<<20)}
}

// isolate puts a command in the sandbox, with temporary files under tmp. Held is
// what the folders it may change hold already, which its limit on disk leaves
// out. The function returned says, once the command has ended, which limit
// ended it.
func (t *Tool) isolate(cmd *exec.Cmd, tmp string, read, write []string, held int64) (func() string, error) {
	spec := t.spec(read, append(write, tmp))
	spec.Disk += held
	cmd.Env = append(cmd.Env, "HOME="+tmp, "TMPDIR="+tmp, "PYTHONDONTWRITEBYTECODE=1", "OMP_NUM_THREADS="+strconv.Itoa(spec.CPUs))
	return sandbox.Wrap(cmd, spec)
}

// exceeded is the error of a job whose program was ended for going beyond a
// limit; nil when it was not.
func (t *Tool) exceeded(kind string) *Error {
	if kind == "" {
		return nil
	}
	spec := t.spec(nil, nil)
	said := map[string]string{
		sandbox.OutOfMemory:      fmt.Sprintf("used more than %d MiB of memory", spec.Memory>>20),
		sandbox.TooManyProcesses: fmt.Sprintf("ran more than %d processes at once", spec.Processes),
		sandbox.DiskLimit:        fmt.Sprintf("wrote more than %d MiB", spec.Disk>>20),
	}[kind]
	return &Error{Final: true, Kind: kind, Message: said}
}

// Isolated returns a runner that keeps the program in a sandbox. Folder is the
// runner's own: a program that stays running reads the jobs' files below it.
// Isolation needs sandbox.Check to pass and sandbox.Main to be called first
// thing by the running binary.
func (t *Tool) Isolated(folder string) Runner {
	if len(t.Run.Serve) > 0 {
		return &placed{server{tool: t, folder: folder}}
	}
	return command{tool: t, box: true}
}

// Placer is a runner that says where the files of a job have to be.
type Placer interface {
	// Place returns the folder for a job's inputs and the one for its outputs.
	Place(job string) (in, out string)
}

// placed is a server in a sandbox. It can read below in and write below out and
// tmp, and nothing else of its folder.
type placed struct{ server }

func (p *placed) Place(job string) (string, string) {
	return filepath.Join(p.folder, "in", job), filepath.Join(p.folder, "out", job)
}

func (p *placed) Close() {
	p.server.Close()
	_ = workspace.Remove(filepath.Join(p.folder, "tmp"))
}

// room makes the folders a server in a sandbox is given.
func (s *server) room() (read, write []string, tmp string, err error) {
	in, out, tmp := filepath.Join(s.folder, "in"), filepath.Join(s.folder, "out"), filepath.Join(s.folder, "tmp")
	for _, dir := range []string{in, out, tmp} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, nil, "", err
		}
	}
	return []string{in}, []string{out}, tmp, nil
}

// sandboxWait is how long a program that was told to stop is given before its
// supervisor is ended too.
const sandboxWait = 10 * time.Second
