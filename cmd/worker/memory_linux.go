package main

import "golang.org/x/sys/unix"

// hideMemory keeps the tool, which runs as the same user, from reading the
// worker's environment and memory through /proc: they hold the service's keys.
func hideMemory() error { return unix.Prctl(unix.PR_SET_DUMPABLE, 0, 0, 0, 0) }
