package agent

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"syscall"
	"time"
)

/**
 * updateSelf 把本机的 gleaner 换成 brain 要的版本并重新执行自己, 已经是这个版本就直接返回。
 */
func updateSelf(ctx context.Context, gateway, token, want string) error {
	// local driver 在 Windows 上跑, 用的就是本机这份
	if want == "" || runtime.GOOS != "linux" {
		return nil
	}

	exe, err := os.Executable()
	if err != nil {
		return fmt.Errorf("agent: find own binary: %w", err)
	}
	exe, err = filepath.EvalSymlinks(exe)
	if err != nil {
		return fmt.Errorf("agent: resolve own binary: %w", err)
	}

	have, err := fileSHA256(exe)
	if err != nil {
		return err
	}
	if have == want {
		return nil
	}

	log.Printf("[Info] agent: gleaner is %s, brain wants %s, downloading it from the gateway", have[:12], want[:12])
	started := time.Now()

	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()

	err = download(ctx, "http://"+gateway+"/agent/v1/gleaner/"+want, token, want, exe+".new")
	if err != nil {
		return fmt.Errorf("agent: download gleaner %s: %w", want[:12], err)
	}
	err = os.Chmod(exe+".new", 0o755)
	if err != nil {
		return fmt.Errorf("agent: chmod new gleaner: %w", err)
	}
	err = os.Rename(exe+".new", exe)
	if err != nil {
		return fmt.Errorf("agent: replace gleaner: %w", err)
	}

	log.Printf("[Info] agent: updated gleaner to %s in %s, restarting", want[:12], time.Since(started).Round(time.Millisecond))
	return syscall.Exec(exe, os.Args, os.Environ())
}
