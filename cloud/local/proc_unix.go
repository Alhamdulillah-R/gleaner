//go:build !windows

package local

import (
	"bufio"
	"errors"
	"fmt"
	"log"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
)

/**
 * memoryGiB 读本机总内存。
 */
func memoryGiB() (float64, error) {
	f, err := os.Open("/proc/meminfo")
	if err != nil {
		return 0, fmt.Errorf("local: read meminfo: %w", err)
	}
	defer func() {
		closeErr := f.Close()
		if closeErr != nil {
			log.Printf("[Warning] local: close meminfo: %v", closeErr)
		}
	}()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) < 2 || fields[0] != "MemTotal:" {
			continue
		}

		kib, err := strconv.ParseFloat(fields[1], 64)
		if err != nil {
			return 0, fmt.Errorf("local: parse MemTotal %q: %w", fields[1], err)
		}
		return kib / 1024 / 1024, nil
	}
	return 0, errors.New("local: MemTotal not found in /proc/meminfo")
}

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
