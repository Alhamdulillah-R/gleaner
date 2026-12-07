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
	// 部署成功后一直跑着收运行日志的命令, 和部署脚本一样按 #! 选解释器, 空的不收
	LogCommand string `json:"log_command,omitempty"`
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
 * Result 是一次部署脚本的结果。
 */
type Result struct {
	StartedAt  time.Time
	FinishedAt time.Time
	// 没跑起来或超时为 -1
	ExitCode int
	TimedOut bool
	// 太长时只留开头和末尾
	Output string
}

/**
 * Deploy 在本机跑服务的部署脚本, 退出码 0 才算成功。
 */
func Deploy(ctx context.Context, spec Spec, dir string, m Machine) (Result, error) {
	result := Result{StartedAt: time.Now().UTC(), ExitCode: -1}

	err := os.MkdirAll(dir, 0o755)
	if err != nil {
		return result, fmt.Errorf("workload: create %s: %w", dir, err)
	}

	// 输出写文件不走管道, 脚本放到后台的子进程继承了输出也不会卡住 Wait
	logPath := filepath.Join(dir, "deploy.log")
	logFile, err := os.Create(logPath)
	if err != nil {
		return result, fmt.Errorf("workload: create %s: %w", logPath, err)
	}

	ctx, cancel := context.WithTimeout(ctx, time.Duration(spec.DeployTimeoutSeconds)*time.Second)
	defer cancel()

	cmd, err := Command(ctx, spec.Script, filepath.Join(dir, "deploy"), Env(spec, dir, m))
	if err != nil {
		return result, errors.Join(err, logFile.Close())
	}
	cmd.Stdout = logFile
	cmd.Stderr = logFile

	runErr := cmd.Run()
	result.FinishedAt = time.Now().UTC()
	if cmd.ProcessState != nil {
		result.ExitCode = cmd.ProcessState.ExitCode()
	}

	closeErr := logFile.Close()
	if closeErr != nil {
		return result, fmt.Errorf("workload: close %s: %w", logPath, closeErr)
	}

	result.Output, err = clip(logPath)
	if err != nil {
		return result, err
	}

	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		result.TimedOut = true
		result.ExitCode = -1
		return result, fmt.Errorf("workload: deploy script of %s did not finish within %d seconds", spec.Name, spec.DeployTimeoutSeconds)
	}
	if runErr != nil {
		return result, fmt.Errorf("workload: deploy script of %s failed: %w", spec.Name, runErr)
	}
	return result, nil
}

/**
 * Command 把脚本写到 path, 按第一行 #! 选解释器, 没有就用 bash。
 */
func Command(ctx context.Context, script, path string, env []string) (*exec.Cmd, error) {
	err := os.WriteFile(path, []byte(script), 0o700)
	if err != nil {
		return nil, fmt.Errorf("workload: write %s: %w", path, err)
	}

	// 自己解析 #! 而不是交给内核, Windows 上的 local driver 也能用, 解释器不是绝对路径时按 PATH 找
	args := []string{"bash", path}
	first, _, _ := strings.Cut(script, "\n")
	shebang, ok := strings.CutPrefix(strings.TrimSpace(first), "#!")
	if ok {
		interpreter, arg, _ := strings.Cut(strings.TrimSpace(shebang), " ")
		args = []string{interpreter}
		arg = strings.TrimSpace(arg)
		if arg != "" {
			args = append(args, arg)
		}
		args = append(args, path)
	}

	cmd := exec.CommandContext(ctx, args[0], args[1:]...)
	cmd.Env = env
	return cmd, nil
}

/**
 * Env 是部署脚本和日志命令的环境变量。
 */
func Env(spec Spec, dir string, m Machine) []string {
	env := os.Environ()
	for k, v := range spec.Env {
		env = append(env, k+"="+v)
	}
	return append(
		env,
		"PORT="+strconv.Itoa(m.Port),
		"GLEANER_CORES="+strconv.Itoa(m.Cores),
		"GLEANER_SLOTS="+strconv.Itoa(m.Slots),
		"GLEANER_WORKLOAD="+spec.Name,
		"GLEANER_REVISION="+spec.Revision,
		"GLEANER_DIR="+dir,
		"GLEANER_ARTIFACTS="+ArtifactDir(dir),
	)
}

/**
 * ArtifactDir 是上传文件在 worker 上的存放目录。
 */
func ArtifactDir(dir string) string {
	return filepath.Join(dir, "artifacts")
}

/**
 * clip 读部署输出, 超过 256KiB 时只留开头 16KiB 和末尾 240KiB。
 */
func clip(path string) (string, error) {
	const head, rest = 16 << 10, 240 << 10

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
	if info.Size() <= head+rest {
		raw, err := io.ReadAll(f)
		if err != nil {
			return "", fmt.Errorf("workload: read %s: %w", path, err)
		}
		return string(raw), nil
	}

	first := make([]byte, head)
	_, err = io.ReadFull(f, first)
	if err != nil {
		return "", fmt.Errorf("workload: read %s: %w", path, err)
	}

	last := make([]byte, rest)
	_, err = f.ReadAt(last, info.Size()-rest)
	if err != nil {
		return "", fmt.Errorf("workload: read %s: %w", path, err)
	}

	omitted := info.Size() - head - rest
	return fmt.Sprintf("%s\n[gleaner] ... %d bytes omitted ...\n%s", first, omitted, last), nil
}
