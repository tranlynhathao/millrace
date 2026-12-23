// Package jobs holds the job model shared by the API, the outbox relay and
// the workers: what a client may ask for, and the states a job goes through.
package jobs

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
)

// State is where a job is in its life. The only transitions are
//
//	queued -> running -> succeeded | failed | dead
//	running -> queued   (a retryable failure, or a worker that lost its lease)
//
// failed is the request's fault (photos that do not overlap) and is never
// retried; dead means the job kept failing for reasons that might not be its
// own and has been set aside for an operator.
type State string

const (
	Queued    State = "queued"
	Running   State = "running"
	Succeeded State = "succeeded"
	Failed    State = "failed"
	Dead      State = "dead"
)

// Terminal reports whether no worker will touch the job again.
func (s State) Terminal() bool { return s == Succeeded || s == Failed || s == Dead }

// Mode is what the engine does with the empty corners of a panorama.
type Mode string

const (
	Whole Mode = "whole" // the whole canvas, empty corners included
	Crop  Mode = "crop"  // the largest rectangle the photos cover
	Fill  Mode = "fill"  // warped to fill its bounding rectangle
)

// Limits a request must respect. MinInputs and MaxInputs bound the photos per
// job; MaxVersion is the newest engine version (Seam's V5).
const (
	MinInputs  = 2
	MaxInputs  = 8
	MaxVersion = 5
)

// Spec is what a client asks for.
type Spec struct {
	Inputs  []string `json:"inputs"`
	Version int      `json:"version"`
	Mode    Mode     `json:"mode"`
}

// ErrInvalid wraps every validation failure, so the API can answer 422.
var ErrInvalid = errors.New("invalid job")

// Validate checks the spec and fills in defaults. ownerPrefix is the object
// key prefix the caller's uploads live under: a job may only read the
// caller's own uploads.
func (s *Spec) Validate(ownerPrefix string) error {
	if s.Mode == "" {
		s.Mode = Whole
	}
	switch s.Mode {
	case Whole, Crop, Fill:
	default:
		return fmt.Errorf("%w: mode %q is not whole, crop or fill", ErrInvalid, s.Mode)
	}
	if s.Version < 0 || s.Version > MaxVersion {
		return fmt.Errorf("%w: version %d is not between 0 and %d", ErrInvalid, s.Version, MaxVersion)
	}
	if n := len(s.Inputs); n < MinInputs || n > MaxInputs {
		return fmt.Errorf("%w: %d inputs; a job takes %d to %d photos", ErrInvalid, n, MinInputs, MaxInputs)
	}
	if n := len(s.Inputs); n > 2 && s.Version != 0 && s.Version != 5 {
		return fmt.Errorf("%w: version %d stitches two photos only; use 0 or 5 for %d", ErrInvalid, s.Version, n)
	}
	seen := make(map[string]bool, len(s.Inputs))
	for _, key := range s.Inputs {
		if !strings.HasPrefix(key, ownerPrefix) || strings.Contains(key, "..") {
			return fmt.Errorf("%w: input %q is not one of your uploads", ErrInvalid, key)
		}
		if seen[key] {
			return fmt.Errorf("%w: input %q appears twice", ErrInvalid, key)
		}
		seen[key] = true
	}
	return nil
}

// Class is the kind of worker a version needs: V0 runs on any CPU, V1 to V5
// need a GPU.
func (s Spec) Class() string {
	if s.Version == 0 {
		return "cpu"
	}
	return "gpu"
}

// Hash identifies the request, so a retried POST with the same idempotency
// key can be told from a different request that reuses the key.
func (s Spec) Hash() []byte {
	b, _ := json.Marshal(s) // a Spec always marshals
	sum := sha256.Sum256(b)
	return sum[:]
}

// Job is a job as stored.
type Job struct {
	ID          uuid.UUID       `json:"id"`
	Owner       uuid.UUID       `json:"-"`
	Spec        Spec            `json:"spec"`
	Class       string          `json:"class"`
	State       State           `json:"state"`
	Attempts    int             `json:"attempts"`
	MaxAttempts int             `json:"max_attempts"`
	Epoch       int64           `json:"-"` // fencing token of the current claim
	Worker      string          `json:"worker,omitempty"`
	ResultKey   string          `json:"-"`
	Result      json.RawMessage `json:"result,omitempty"`
	ErrorKind   string          `json:"error_kind,omitempty"`
	Error       string          `json:"error,omitempty"`
	CreatedAt   time.Time       `json:"created_at"`
	StartedAt   *time.Time      `json:"started_at,omitempty"`
	FinishedAt  *time.Time      `json:"finished_at,omitempty"`
	// LeaseLeft is how much longer the worker running it has the job to itself.
	LeaseLeft time.Duration `json:"-"`
}

// Message is what travels on the queue. It carries only the id: the database
// is the source of truth, and a worker reads the job from it.
type Message struct {
	JobID uuid.UUID `json:"job_id"`
}

// Subject is the queue subject for a class of worker.
func Subject(class string) string { return "jobs." + class }
