package container

import (
	"bufio"
	"context"
	"fmt"
	"log"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"

	"github.com/Alhamdulillah-R/gleaner/workload"
)

func init() {
	workload.Register("container", Container{})
}

/**
 * Container 用 docker 跑服务, 绑到 1..cores 号核, 内存留 1G 给系统。
 */
type Container struct{}

/**
 * Start 起容器, 镜像要已经在本机, 不在开机时拉。
 */
func (Container) Start(ctx context.Context, spec workload.Spec, cores, slots int) (workload.Running, error) {
	if runtime.GOOS != "linux" {
		return nil, fmt.Errorf("container: needs linux, running on %s", runtime.GOOS)
	}
	if spec.Image == "" {
		return nil, fmt.Errorf("container: workload %s has no image", spec.Name)
	}
	if spec.Port <= 0 {
		return nil, fmt.Errorf("container: workload %s has no port", spec.Name)
	}

	totalMiB, err := memTotalMiB()
	if err != nil {
		return nil, err
	}
	if totalMiB <= 1024 {
		return nil, fmt.Errorf("container: only %d MiB of memory, need more than 1024", totalMiB)
	}

	name := "gleaner-" + spec.Name

	// 清掉上一次没退干净的同名容器
	out, err := exec.CommandContext(ctx, "docker", "rm", "-f", name).CombinedOutput()
	if err != nil {
		log.Printf("[Warning] container: remove stale %s: %v: %s", name, err, strings.TrimSpace(string(out)))
	}

	args := []string{
		"run", "-d",
		"--name", name,
		"--cpuset-cpus", fmt.Sprintf("1-%d", cores),
		"--memory", fmt.Sprintf("%dm", totalMiB-1024),
		"-p", fmt.Sprintf("%d:%d", spec.Port, spec.Port),
		"-e", "PORT=" + strconv.Itoa(spec.Port),
		"-e", "GLEANER_CORES=" + strconv.Itoa(cores),
		"-e", "GLEANER_SLOTS=" + strconv.Itoa(slots),
		spec.Image,
	}

	out, err = exec.CommandContext(ctx, "docker", args...).CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("container: docker run %s: %w: %s", spec.Image, err, strings.TrimSpace(string(out)))
	}

	log.Printf("[Info] container: started %s from %s on cores 1-%d", name, spec.Image, cores)
	return &running{name: name, port: spec.Port}, nil
}

type running struct {
	name string
	port int
}

func (r *running) Port() int {
	return r.port
}

/**
 * Wait 等容器退出, 退出码非 0 时返回错误。
 */
func (r *running) Wait() error {
	out, err := exec.Command("docker", "wait", r.name).CombinedOutput()
	if err != nil {
		return fmt.Errorf("container: docker wait %s: %w: %s", r.name, err, strings.TrimSpace(string(out)))
	}

	code := strings.TrimSpace(string(out))
	if code != "0" {
		return fmt.Errorf("container: %s exited with code %s", r.name, code)
	}
	return nil
}

func (r *running) Stop() error {
	out, err := exec.Command("docker", "rm", "-f", r.name).CombinedOutput()
	if err != nil {
		return fmt.Errorf("container: docker rm %s: %w: %s", r.name, err, strings.TrimSpace(string(out)))
	}
	return nil
}

func memTotalMiB() (int, error) {
	f, err := os.Open("/proc/meminfo")
	if err != nil {
		return 0, fmt.Errorf("container: read meminfo: %w", err)
	}
	defer func() {
		closeErr := f.Close()
		if closeErr != nil {
			log.Printf("[Warning] container: close meminfo: %v", closeErr)
		}
	}()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) < 2 || fields[0] != "MemTotal:" {
			continue
		}

		kib, err := strconv.Atoi(fields[1])
		if err != nil {
			return 0, fmt.Errorf("container: parse MemTotal %q: %w", fields[1], err)
		}
		return kib / 1024, nil
	}
	return 0, fmt.Errorf("container: MemTotal not found in /proc/meminfo")
}
