package agent

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/Alhamdulillah-R/gleaner/wire"
	"github.com/Alhamdulillah-R/gleaner/workload"
)

/**
 * logBuffer 攒运行日志的完整行, 每次发走最多 64KiB, 装不下的丢掉并记字节数。
 */
type logBuffer struct {
	mu      sync.Mutex
	data    []byte
	dropped int64
}

func (lb *logBuffer) add(line []byte) {
	lb.mu.Lock()
	defer lb.mu.Unlock()

	if len(lb.data)+len(line) > 64<<10 {
		lb.dropped += int64(len(line))
		return
	}
	lb.data = append(lb.data, line...)
}

/**
 * take 取走攒下的日志, 丢过的话末尾带一行说明。
 */
func (lb *logBuffer) take() string {
	lb.mu.Lock()
	defer lb.mu.Unlock()

	data := string(lb.data)
	if lb.dropped > 0 {
		data += fmt.Sprintf("[gleaner] dropped %d bytes of log output\n", lb.dropped)
		lb.dropped = 0
	}
	lb.data = lb.data[:0]
	return data
}

/**
 * lost 记下没发出去的字节数, 下次发的时候一起说明。
 */
func (lb *logBuffer) lost(n int) {
	lb.mu.Lock()
	defer lb.mu.Unlock()
	lb.dropped += int64(n)
}

/**
 * ship 每 5 秒把攒下的运行日志发给 gateway, ctx 结束时退出。
 */
func (lb *logBuffer) ship(ctx context.Context, client *http.Client, gateway, id, token string) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		data := lb.take()
		if data == "" {
			continue
		}

		err := post(ctx, client, gateway, "/agent/v1/logs", wire.AgentLogs{InstanceID: id, Token: token, Data: data}, nil)
		if err != nil {
			log.Printf("[Warning] agent: send logs: %v", err)
			lb.lost(len(data))
		}
	}
}

/**
 * logRunner 跑服务的日志命令, 命令退出后 5 秒重启, 只在 agent 主循环里调用。
 */
type logRunner struct {
	buf    *logBuffer
	cancel context.CancelFunc
	done   chan struct{}
}

/**
 * start 停掉上一个日志命令, 按新的 Spec 起一个, 没配日志命令就什么都不起。
 */
func (r *logRunner) start(ctx context.Context, spec workload.Spec, dir string, m workload.Machine) {
	r.stop()
	if strings.TrimSpace(spec.LogCommand) == "" {
		return
	}

	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	r.cancel = cancel
	r.done = done

	go func() {
		defer close(done)
		for {
			err := r.run(ctx, spec, dir, m)
			if ctx.Err() != nil {
				return
			}

			log.Printf("[Warning] agent: log command of %s exited: %v, restarting in 5s", spec.Name, err)
			r.buf.add([]byte(fmt.Sprintf("[gleaner] log command exited: %v\n", err)))

			select {
			case <-ctx.Done():
				return
			case <-time.After(5 * time.Second):
			}
		}
	}()
}

func (r *logRunner) stop() {
	if r.cancel == nil {
		return
	}
	r.cancel()
	<-r.done
	r.cancel = nil
}

/**
 * run 跑一次日志命令, 把 stdout 和 stderr 按行收进 buf, 命令退出或 ctx 结束时返回。
 */
func (r *logRunner) run(ctx context.Context, spec workload.Spec, dir string, m workload.Machine) error {
	cmd, err := workload.Command(ctx, spec.LogCommand, filepath.Join(dir, "logs"), workload.Env(spec, dir, m))
	if err != nil {
		return err
	}

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return fmt.Errorf("agent: log command pipe: %w", err)
	}
	cmd.Stderr = cmd.Stdout
	// 日志命令起的子进程还拿着管道时, 主进程退出 2 秒后强制关掉, 读的那边才能结束
	cmd.WaitDelay = 2 * time.Second

	err = cmd.Start()
	if err != nil {
		return fmt.Errorf("agent: start log command: %w", err)
	}

	read := make(chan struct{})
	go func() {
		defer close(read)
		r.scan(stdout)
	}()

	select {
	case <-read:
	case <-ctx.Done():
	}

	err = cmd.Wait()
	<-read
	return err
}

/**
 * scan 按行读日志, 超过 16KiB 的行切开。
 */
func (r *logRunner) scan(stdout io.Reader) {
	reader := bufio.NewReaderSize(stdout, 16<<10)
	for {
		chunk, err := reader.ReadSlice('\n')
		if len(chunk) > 0 {
			line := make([]byte, len(chunk), len(chunk)+1)
			copy(line, chunk)
			line = bytes.TrimSuffix(line, []byte("\n"))
			line = bytes.TrimSuffix(line, []byte("\r"))
			r.buf.add(append(line, '\n'))
		}

		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if err != nil {
			return
		}
	}
}
