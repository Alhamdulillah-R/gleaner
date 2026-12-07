package workload

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

/**
 * Spec 描述一个要在 worker 上跑的服务。
 */
type Spec struct {
	Name string `json:"name"`
	// 脚本、环境变量、端口、健康检查和 generation 的哈希, 任何一项变了就要重新部署
	Revision string `json:"revision"`
	// 部署脚本, 第一行 #! 决定解释器, 没有就用 bash, 退出码 0 算成功
	Script string            `json:"script"`
	Env    map[string]string `json:"env"`
	// 跑脚本之前要下到本机的上传文件
	Artifacts []Artifact `json:"artifacts"`
	// 服务监听的端口, 0 表示由 agent 挑一个空闲端口
	Port                  int    `json:"port"`
	HealthPath            string `json:"health_path"`
	HealthIntervalSeconds int    `json:"health_interval_seconds"`
	DeployTimeoutSeconds  int    `json:"deploy_timeout_seconds"`
}

/**
 * Artifact 是一个上传给 brain 的文件, worker 经 gateway 按 sha256 下载。
 */
type Artifact struct {
	Name   string `json:"name"`
	SHA256 string `json:"sha256"`
	Size   int64  `json:"size"`
}

/**
 * Machine 是交给部署脚本的本机信息。
 */
type Machine struct {
	Port  int
	Cores int
	Slots int
}

/**
 * Deploy 在本机跑服务的部署脚本, 返回脚本输出的末尾, 退出码 0 才算成功。
 */
func Deploy(ctx context.Context, spec Spec, dir string, m Machine) (string, error) {
	err := os.MkdirAll(dir, 0o755)
	if err != nil {
		return "", fmt.Errorf("workload: create %s: %w", dir, err)
	}

	script := filepath.Join(dir, "deploy")
	err = os.WriteFile(script, []byte(spec.Script), 0o700)
	if err != nil {
		return "", fmt.Errorf("workload: write %s: %w", script, err)
	}

	// 自己解析 #! 而不是交给内核, Windows 上的 local driver 也能用, 解释器不是绝对路径时按 PATH 找
	args := []string{"bash", script}
	first, _, _ := strings.Cut(spec.Script, "\n")
	shebang, ok := strings.CutPrefix(strings.TrimSpace(first), "#!")
	if ok {
		interpreter, arg, _ := strings.Cut(strings.TrimSpace(shebang), " ")
		args = []string{interpreter}
		arg = strings.TrimSpace(arg)
		if arg != "" {
			args = append(args, arg)
		}
		args = append(args, script)
	}

	// 输出写文件不走管道, 脚本放到后台的子进程继承了输出也不会卡住 Wait
	logPath := filepath.Join(dir, "deploy.log")
	logFile, err := os.Create(logPath)
	if err != nil {
		return "", fmt.Errorf("workload: create %s: %w", logPath, err)
	}

	ctx, cancel := context.WithTimeout(ctx, time.Duration(spec.DeployTimeoutSeconds)*time.Second)
	defer cancel()

	cmd := exec.CommandContext(ctx, args[0], args[1:]...)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	cmd.Env = os.Environ()
	for k, v := range spec.Env {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	cmd.Env = append(
		cmd.Env,
		"PORT="+strconv.Itoa(m.Port),
		"GLEANER_CORES="+strconv.Itoa(m.Cores),
		"GLEANER_SLOTS="+strconv.Itoa(m.Slots),
		"GLEANER_WORKLOAD="+spec.Name,
		"GLEANER_REVISION="+spec.Revision,
		"GLEANER_DIR="+dir,
		"GLEANER_ARTIFACTS="+ArtifactDir(dir),
	)

	runErr := cmd.Run()

	closeErr := logFile.Close()
	if closeErr != nil {
		return "", fmt.Errorf("workload: close %s: %w", logPath, closeErr)
	}

	output, err := tail(logPath, 4096)
	if err != nil {
		return "", err
	}

	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return output, fmt.Errorf("workload: deploy script of %s did not finish within %d seconds", spec.Name, spec.DeployTimeoutSeconds)
	}
	if runErr != nil {
		return output, fmt.Errorf("workload: deploy script of %s failed: %w", spec.Name, runErr)
	}
	return output, nil
}

/**
 * ArtifactDir 是上传文件在 worker 上的存放目录。
 */
func ArtifactDir(dir string) string {
	return filepath.Join(dir, "artifacts")
}

func tail(path string, limit int64) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("workload: open %s: %w", path, err)
	}
	defer func() {
		closeErr := f.Close()
		if closeErr != nil {
			log.Printf("[Warning] workload: close %s: %v", path, closeErr)
		}
	}()

	info, err := f.Stat()
	if err != nil {
		return "", fmt.Errorf("workload: stat %s: %w", path, err)
	}

	offset := max(info.Size()-limit, 0)
	_, err = f.Seek(offset, io.SeekStart)
	if err != nil {
		return "", fmt.Errorf("workload: seek %s: %w", path, err)
	}

	raw, err := io.ReadAll(f)
	if err != nil {
		return "", fmt.Errorf("workload: read %s: %w", path, err)
	}
	return string(raw), nil
}
