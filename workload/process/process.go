package process

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strconv"

	"github.com/Alhamdulillah-R/gleaner/workload"
)

func init() {
	workload.Register("process", Process{})
}

/**
 * Process 把服务当本机子进程跑, 给开发和 local driver 用。
 */
type Process struct{}

/**
 * Start 挑一个空闲端口, 通过 PORT、GLEANER_CORES 和 GLEANER_SLOTS 交给子进程。
 */
func (Process) Start(ctx context.Context, spec workload.Spec, cores, slots int) (workload.Running, error) {
	if len(spec.Command) == 0 {
		return nil, fmt.Errorf("process: workload %s has no command", spec.Name)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("process: pick port: %w", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	err = ln.Close()
	if err != nil {
		return nil, fmt.Errorf("process: release port: %w", err)
	}

	cmd := exec.Command(spec.Command[0], spec.Command[1:]...)
	cmd.Env = append(
		os.Environ(),
		"PORT="+strconv.Itoa(port),
		"GLEANER_CORES="+strconv.Itoa(cores),
		"GLEANER_SLOTS="+strconv.Itoa(slots),
	)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr

	err = cmd.Start()
	if err != nil {
		return nil, fmt.Errorf("process: start %s: %w", spec.Name, err)
	}

	r := &running{
		cmd:  cmd,
		port: port,
		done: make(chan struct{}),
	}
	go func() {
		r.err = cmd.Wait()
		close(r.done)
	}()
	return r, nil
}

type running struct {
	cmd  *exec.Cmd
	port int
	done chan struct{}
	err  error
}

func (r *running) Port() int {
	return r.port
}

func (r *running) Wait() error {
	<-r.done
	return r.err
}

func (r *running) Stop() error {
	err := r.cmd.Process.Kill()
	if err != nil && !errors.Is(err, os.ErrProcessDone) {
		return fmt.Errorf("process: kill: %w", err)
	}
	<-r.done
	return nil
}
