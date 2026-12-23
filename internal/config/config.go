// Package config reads settings from the environment, the twelve-factor
// way: the same image runs on a laptop, in compose and in Kubernetes.
package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

// Reader collects the first error so a caller can read every setting and
// check once.
type Reader struct{ err error }

// Err is the first error met.
func (r *Reader) Err() error { return r.err }

// String returns $name or def.
func (r *Reader) String(name, def string) string {
	if v, ok := os.LookupEnv(name); ok && v != "" {
		return v
	}
	return def
}

// Required returns $name, recording an error when it is unset.
func (r *Reader) Required(name string) string {
	v := os.Getenv(name)
	if v == "" && r.err == nil {
		r.err = fmt.Errorf("%s is not set", name)
	}
	return v
}

// Int returns $name as an integer, or def.
func (r *Reader) Int(name string, def int) int {
	v, ok := os.LookupEnv(name)
	if !ok || v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil && r.err == nil {
		r.err = fmt.Errorf("%s: %w", name, err)
	}
	return n
}

// Float returns $name as a float, or def.
func (r *Reader) Float(name string, def float64) float64 {
	v, ok := os.LookupEnv(name)
	if !ok || v == "" {
		return def
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil && r.err == nil {
		r.err = fmt.Errorf("%s: %w", name, err)
	}
	return f
}

// Bool returns $name as a boolean, or def.
func (r *Reader) Bool(name string, def bool) bool {
	v, ok := os.LookupEnv(name)
	if !ok || v == "" {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil && r.err == nil {
		r.err = fmt.Errorf("%s: %w", name, err)
	}
	return b
}

// Duration returns $name as a duration such as 30s, or def.
func (r *Reader) Duration(name string, def time.Duration) time.Duration {
	v, ok := os.LookupEnv(name)
	if !ok || v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil && r.err == nil {
		r.err = fmt.Errorf("%s: %w", name, err)
	}
	return d
}
