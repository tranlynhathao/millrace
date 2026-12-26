// Package jobs holds the job model shared by the API, the outbox relay and
// the workers: what a client may ask for, and the states a job goes through.
package jobs

import (
	"crypto/sha256"
	"encoding/json"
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

// Spec is what a client asks for.
type Spec struct {
	Tool   string          `json:"tool"`
	Params json.RawMessage `json:"params"`
	Inputs []string        `json:"inputs"` // object keys of the caller's uploads
	// Cache lets an earlier result of the same work stand in for this one. The
	// steps of a pipeline do so unless they say otherwise.
	Cache bool `json:"cache,omitempty"`
	// Workspace names a folder of the project that the job starts with and, if
	// it succeeds, leaves for the next job that names it. One job of a workspace
	// runs at a time, in the order they were accepted.
	Workspace string `json:"workspace,omitempty"`
}

// CheckOwner makes sure every input is an upload under the caller's own prefix.
func (s Spec) CheckOwner(prefix string) error {
	for _, key := range s.Inputs {
		name, ok := strings.CutPrefix(key, prefix)
		if _, err := uuid.Parse(name); !ok || err != nil || len(name) != 36 {
			return fmt.Errorf("input %q is not one of your uploads", key)
		}
	}
	return nil
}

// Hash identifies the request, so a retried POST with the same idempotency
// key can be told from a different request that reuses the key.
func (s Spec) Hash() []byte {
	b, _ := json.Marshal(s) // a Spec always marshals
	sum := sha256.Sum256(b)
	return sum[:]
}

// Output is a file a finished job left in the object store.
type Output struct {
	Name  string `json:"name"`
	Type  string `json:"type"`
	Bytes int64  `json:"bytes"`
	Key   string `json:"key,omitempty"`
}

// Job is a job as stored.
type Job struct {
	ID      uuid.UUID `json:"id"`
	Owner   uuid.UUID `json:"-"` // the key that submitted it
	Project uuid.UUID `json:"-"`
	Spec
	Run         *uuid.UUID      `json:"run,omitempty"` // the pipeline run it is a step of
	Step        string          `json:"step,omitempty"`
	CachedFrom  *uuid.UUID      `json:"cached_from,omitempty"`   // the job whose result this is
	Timeout     time.Duration   `json:"-"`                       // of one attempt; 0 is the tool's
	Revision    int             `json:"tool_revision,omitempty"` // of the tool that last ran it
	State       State           `json:"state"`
	Attempts    int             `json:"attempts"`
	MaxAttempts int             `json:"max_attempts"`
	Epoch       int64           `json:"-"` // fencing token of the current claim
	Worker      string          `json:"worker,omitempty"`
	Result      json.RawMessage `json:"result,omitempty"`
	Outputs     []Output        `json:"outputs,omitempty"`
	ErrorKind   string          `json:"error_kind,omitempty"`
	Error       string          `json:"error,omitempty"`
	CreatedAt   time.Time       `json:"created_at"`
	StartedAt   *time.Time      `json:"started_at,omitempty"`
	FinishedAt  *time.Time      `json:"finished_at,omitempty"`
	// LeaseLeft is how much longer the worker running it has the job to itself.
	LeaseLeft time.Duration `json:"-"`
	// Trace holds the headers of the trace the job was submitted in.
	Trace map[string]string `json:"-"`
}

// Message is what travels on the queue: one for every job that waits. It says
// that a job of its tool wants a worker; which one runs is decided by turns
// when a worker takes the message, and the database is the source of truth.
type Message struct {
	JobID uuid.UUID `json:"job_id"`
}

// Subject is the queue subject of a tool's jobs. Each tool has a queue of its
// own, so a slow one cannot hold up the others.
func Subject(tool string) string { return "jobs." + tool }

// LogLine is one line of what a job's program wrote.
type LogLine struct {
	ID      int64     `json:"id"`
	Attempt int       `json:"attempt"`
	At      time.Time `json:"at"`
	Text    string    `json:"text"`
}
