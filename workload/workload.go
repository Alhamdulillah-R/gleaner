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
	"runtime"
	"strconv"
	"time"
)

/**
 * Spec 描述一个要在 worker 上跑的服务。
 */
type Spec struct {
	Name string `json:"name"`
	// 脚本、环境变量、端口、健康检查和 generation 的哈希, 任何一项变了就要重新部署
	Revision string `json:"revision"`
	// 定义了 deploy() 的 Python 脚本
	Script string            `json:"script"`
	Env    map[string]string `json:"env"`
	// deploy() 之前要下到本机的上传文件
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
 * Machine 是交给 deploy() 的本机信息。
 */
type Machine struct {
	Port  int
	Cores int
	Slots int
}

// 加载脚本并调 deploy(), 只有返回 True 才以 0 退出
const runner = `import runpy, sys
ns = runpy.run_path(sys.argv[1], run_name="gleaner_deploy")
deploy = ns.get("deploy")
if not callable(deploy):
    sys.exit("gleaner: the script does not define deploy()")
ok = deploy()
if ok is not True:
    sys.exit("gleaner: deploy() returned %r" % (ok,))
`

/**
 * Deploy 在本机跑服务脚本的 deploy(), 返回脚本输出的末尾, deploy() 返回 True 才算成功。
 */
func Deploy(ctx context.Context, spec Spec, dir string, m Machine) (string, error) {
	err := os.MkdirAll(dir, 0o755)
	if err != nil {
		return "", fmt.Errorf("workload: create %s: %w", dir, err)
	}

	script := filepath.Join(dir, "deploy.py")
	err = os.WriteFile(script, []byte(spec.Script), 0o600)
	if err != nil {
		return "", fmt.Errorf("workload: write %s: %w", script, err)
	}

	// 输出写文件不走管道, 脚本放到后台的子进程继承了输出也不会卡住 Wait
	logPath := filepath.Join(dir, "deploy.log")
	logFile, err := os.Create(logPath)
	if err != nil {
		return "", fmt.Errorf("workload: create %s: %w", logPath, err)
	}

	ctx, cancel := context.WithTimeout(ctx, time.Duration(spec.DeployTimeoutSeconds)*time.Second)
	defer cancel()

	// Windows 上的 python3 是应用商店的占位程序
	python := "python3"
	if runtime.GOOS == "windows" {
		python = "python"
	}

	cmd := exec.CommandContext(ctx, python, "-u", "-c", runner, script)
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
		return output, fmt.Errorf("workload: deploy() of %s did not finish within %d seconds", spec.Name, spec.DeployTimeoutSeconds)
	}
	if runErr != nil {
		return output, fmt.Errorf("workload: deploy() of %s failed: %w", spec.Name, runErr)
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
