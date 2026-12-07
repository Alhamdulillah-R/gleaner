//go:build windows

package local

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"unsafe"

	"golang.org/x/sys/windows"
)

// kernel32 的 MEMORYSTATUSEX
type memoryStatusEx struct {
	length               uint32
	memoryLoad           uint32
	totalPhys            uint64
	availPhys            uint64
	totalPageFile        uint64
	availPageFile        uint64
	totalVirtual         uint64
	availVirtual         uint64
	availExtendedVirtual uint64
}

/**
 * memoryGiB 读本机总内存。
 */
func memoryGiB() (float64, error) {
	status := memoryStatusEx{}
	status.length = uint32(unsafe.Sizeof(status))

	proc := windows.NewLazySystemDLL("kernel32.dll").NewProc("GlobalMemoryStatusEx")
	ok, _, err := proc.Call(uintptr(unsafe.Pointer(&status)))
	if ok == 0 {
		return 0, fmt.Errorf("local: GlobalMemoryStatusEx: %w", err)
	}
	return float64(status.totalPhys) / (1 << 30), nil
}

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
