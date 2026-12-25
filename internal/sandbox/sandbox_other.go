//go:build !linux

package sandbox

import (
	"errors"
	"os/exec"
)

// Main does nothing here.
func Main() {}

// Check says that programs cannot be isolated on this system.
func Check() error { return errors.New("isolation needs Linux") }

// Wrap cannot be done here.
func Wrap(*exec.Cmd, Spec) (func() string, error) { return nil, Check() }
