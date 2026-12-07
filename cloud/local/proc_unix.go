//go:build !windows

package local

import (
	"errors"
	"os"
	"os/exec"
	"syscall"
)

/**
 * prepare 让实例进程自成一个进程组, 好整组杀掉。
 */
func prepare(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
}

/**
 * killTree 杀掉实例进程和它起的所有子进程。
 */
func killTree(p *os.Process) error {
	err := syscall.Kill(-p.Pid, syscall.SIGKILL)
	if errors.Is(err, syscall.ESRCH) {
		return os.ErrProcessDone
	}
	return err
}
