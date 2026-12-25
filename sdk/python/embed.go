// Package python holds the helper that a tool written in Python copies.
package python

import _ "embed"

// Millrace is millrace.py.
//
//go:embed millrace.py
var Millrace []byte
