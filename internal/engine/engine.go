// Package engine runs the stitching engine (seamd) as a child process.
//
// A process boundary costs a few milliseconds per job and buys isolation: a
// crash, a runaway allocation or a hang in the C++ code kills one child, not
// the worker, and a timeout can always be enforced.
package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"strconv"
	"syscall"
	"time"
)

// Request is one stitch.
type Request struct {
	Version int
	Mode    string
	Inputs  []string // local paths, left to right
	Output  string   // local path; .jpg or .png
}

// Report is what seamd prints on success.
type Report struct {
	Version   int                `json:"version"`
	Images    int                `json:"images"`
	Canvas    [2]int             `json:"canvas"`
	Size      [2]int             `json:"size"`
	TimingsMS map[string]float64 `json:"timings_ms"`
}

// Error is a failed run. Permanent errors are the request's fault and must
// not be retried; the others may succeed on another attempt or machine.
type Error struct {
	Permanent bool
	Kind      string
	Message   string
}

func (e *Error) Error() string { return e.Kind + ": " + e.Message }

// Runner runs seamd.
type Runner struct {
	Binary    string
	Timeout   time.Duration
	MaxPixels int64
}

// Run stitches. The error is always an *Error.
func (r Runner) Run(ctx context.Context, req Request) (Report, error) {
	ctx, cancel := context.WithTimeout(ctx, r.Timeout)
	defer cancel()
	args := []string{"--version", strconv.Itoa(req.Version), "--mode", req.Mode, "--out", req.Output}
	if r.MaxPixels > 0 {
		args = append(args, "--max-pixels", strconv.FormatInt(r.MaxPixels, 10))
	}
	args = append(args, req.Inputs...)
	cmd := exec.CommandContext(ctx, r.Binary, args...)
	// Its own process group, so a timeout kills anything it started too.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()

	if ctx.Err() == context.DeadlineExceeded {
		return Report{}, &Error{Kind: "timeout", Message: fmt.Sprintf("engine ran longer than %s", r.Timeout)}
	}
	if ctx.Err() != nil {
		return Report{}, &Error{Kind: "canceled", Message: "the worker stopped the engine"}
	}
	var out struct {
		Report
		OK      bool   `json:"ok"`
		Kind    string `json:"error"`
		Message string `json:"message"`
	}
	parseErr := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &out)
	var exitErr *exec.ExitError
	switch {
	case err == nil && parseErr == nil && out.OK:
		return out.Report, nil
	case errors.As(err, &exitErr) && exitErr.ExitCode() == 2, errors.As(err, &exitErr) && exitErr.ExitCode() == 3:
		return Report{}, &Error{Permanent: true, Kind: out.Kind, Message: out.Message}
	case errors.As(err, &exitErr) && exitErr.ExitCode() == -1:
		// Killed by a signal: out of memory, most likely.
		return Report{}, &Error{Kind: "engine_killed", Message: exitErr.String() + ": " + tail(stderr.Bytes())}
	case err != nil:
		return Report{}, &Error{Kind: "engine_error", Message: err.Error() + ": " + out.Message + tail(stderr.Bytes())}
	default:
		return Report{}, &Error{Kind: "engine_error", Message: "unreadable report: " + tail(stdout.Bytes())}
	}
}

func tail(b []byte) string {
	const n = 500
	if len(b) > n {
		b = b[len(b)-n:]
	}
	return string(bytes.TrimSpace(b))
}
