//go:build !windows

package jobs

import (
	"os/exec"
	"syscall"
)

// detach starts cmd in its own session so that it outlives the caller.
func detach(cmd *exec.Cmd) { cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true} }
