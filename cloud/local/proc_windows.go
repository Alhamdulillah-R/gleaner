//go:build windows

package local

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
)

func prepare(cmd *exec.Cmd) {}

/**
 * killTree 用 taskkill /T 杀掉实例进程和它起的所有子进程。
 */
func killTree(p *os.Process) error {
	out, err := exec.Command("taskkill", "/T", "/F", "/PID", strconv.Itoa(p.Pid)).CombinedOutput()
	if err == nil {
		return nil
	}

	// taskkill 失败时看进程是不是已经没了
	killErr := p.Kill()
	if errors.Is(killErr, os.ErrProcessDone) {
		return os.ErrProcessDone
	}
	return fmt.Errorf("taskkill %d: %w: %s", p.Pid, err, strings.TrimSpace(string(out)))
}
