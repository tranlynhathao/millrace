// Package access says who may do what: every API key belongs to one project
// and carries scopes and limits.
package access

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
)

// Scope is one thing a key may do. No scope includes another.
type Scope string

const (
	Submit Scope = "submit" // upload files and create jobs
	Read   Scope = "read"   // read the project's jobs and their results
	Admin  Scope = "admin"  // manage the project's keys and read its audit log
	// Approve says yes or no to the steps of runs that wait for a person.
	Approve Scope = "approve"
)

// All lists every scope.
var All = []Scope{Submit, Read, Admin, Approve}

// DefaultProject is the project that exists from the start.
var DefaultProject = uuid.MustParse("00000000-0000-0000-0000-000000000001")

// Limits bound what a project or one of its keys may use; 0 means no limit of
// its own. A key is always bound by its project's limits too.
type Limits struct {
	// RequestsPerSecond is counted by each replica of the API on its own.
	RequestsPerSecond float64 `json:"requests_per_second,omitempty"`
	// RunningJobs is how many jobs run at once; the others wait in the queue.
	RunningJobs int `json:"running_jobs,omitempty"`
	// JobsPerDay is how many jobs may be submitted in any 24 hours.
	JobsPerDay int `json:"jobs_per_day,omitempty"`
}

// Check refuses limits that mean nothing.
func (l Limits) Check() error {
	if l.RequestsPerSecond < 0 || l.RunningJobs < 0 || l.JobsPerDay < 0 {
		return errors.New("a limit is negative")
	}
	return nil
}

// Project keeps the jobs, files and keys of one tenant together.
type Project struct {
	ID        uuid.UUID `json:"id"`
	Name      string    `json:"name"`
	Limits    Limits    `json:"limits"`
	CreatedAt time.Time `json:"created_at"`
}

// Key is what is kept of an API key. The key itself is shown once, when it is
// made, and only its hash is stored.
type Key struct {
	ID        uuid.UUID  `json:"id"`
	Name      string     `json:"name"`
	Prefix    string     `json:"prefix"` // enough of the key to tell which one it is
	Scopes    []Scope    `json:"scopes"`
	Limits    Limits     `json:"limits"`
	CreatedAt time.Time  `json:"created_at"`
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
	RevokedAt *time.Time `json:"revoked_at,omitempty"`
}

// Principal is who a request comes from.
type Principal struct {
	Key     Key
	Project Project
}

// Can reports whether the key has the scope.
func (p Principal) Can(s Scope) bool { return slices.Contains(p.Key.Scopes, s) }

// Event is one line of the audit log.
type Event struct {
	ID     int64          `json:"id"`
	At     time.Time      `json:"at"`
	Actor  string         `json:"actor"` // a key's id and name, or "operator"
	Action string         `json:"action"`
	Target string         `json:"target,omitempty"`
	Detail map[string]any `json:"detail,omitempty"`
}

// NewKey makes a key with 256 random bits.
func NewKey() string {
	b := make([]byte, 32)
	rand.Read(b) // never fails
	return "mrk_" + base64.RawURLEncoding.EncodeToString(b)
}

// Hash is how keys are stored and looked up. A fast hash is enough for a key
// with this much chance in it: there is nothing to guess.
func Hash(key string) []byte {
	sum := sha256.Sum256([]byte(key))
	return sum[:]
}

// Prefix is the part of a key that may be shown again. Keys that somebody
// chose are short, so of them nothing is shown.
func Prefix(key string) string {
	if strings.HasPrefix(key, "mrk_") && len(key) > 24 {
		return key[:10]
	}
	return ""
}

var name = regexp.MustCompile(`^[a-z][a-z0-9-]{0,39}$`)

// CheckName says whether a project can be called this.
func CheckName(s string) error {
	if !name.MatchString(s) {
		return fmt.Errorf("name %q must match %s", s, name)
	}
	return nil
}

// CheckScopes returns the scopes in a fixed order, without repeats.
func CheckScopes(scopes []Scope) ([]Scope, error) {
	if len(scopes) == 0 {
		return nil, errors.New("a key needs a scope: submit, read, admin or approve")
	}
	for _, s := range scopes {
		if !slices.Contains(All, s) {
			return nil, fmt.Errorf("%q is not a scope: submit, read, admin or approve", s)
		}
	}
	var out []Scope
	for _, s := range All {
		if slices.Contains(scopes, s) {
			out = append(out, s)
		}
	}
	return out, nil
}
