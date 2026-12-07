package workload

import (
	"context"
	"fmt"
	"slices"
	"sync"
)

/**
 * Spec 描述一个要在 worker 上跑的服务。
 */
type Spec struct {
	Name string `json:"name"`
	// 注册过的 Workload 实现名
	Kind    string `json:"kind"`
	Version string `json:"version"`
	// container 用的镜像
	Image string `json:"image,omitempty"`
	// process 用的命令行
	Command []string `json:"command,omitempty"`
	// 服务在容器里监听的端口, process 通过环境变量 PORT 拿到实际端口
	Port                  int    `json:"port"`
	HealthPath            string `json:"health_path"`
	HealthIntervalSeconds int    `json:"health_interval_seconds"`
	ConcurrencyPerCore    int    `json:"concurrency_per_core"`
}

/**
 * Running 是一个已经起来的服务。
 */
type Running interface {
	// 服务监听的端口
	Port() int
	// 服务退出时返回
	Wait() error
	Stop() error
}

/**
 * Workload 在 worker 上把服务起起来, 每种运行方式一个实现。
 */
type Workload interface {
	// cores 是可以给服务用的核数
	Start(ctx context.Context, spec Spec, cores int) (Running, error)
}

var (
	kindsMu sync.RWMutex
	kinds   = map[string]Workload{}
)

/**
 * Register 注册一种 Workload 实现, 重名直接 panic。
 */
func Register(kind string, w Workload) {
	kindsMu.Lock()
	defer kindsMu.Unlock()

	if _, dup := kinds[kind]; dup {
		panic(fmt.Sprintf("workload: kind %q registered twice", kind))
	}
	kinds[kind] = w
}

/**
 * Kinds 返回已注册的实现名, 按字母序。
 */
func Kinds() []string {
	kindsMu.RLock()
	defer kindsMu.RUnlock()

	names := make([]string, 0, len(kinds))
	for name := range kinds {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

/**
 * Open 按名字拿一种 Workload 实现。
 */
func Open(kind string) (Workload, error) {
	kindsMu.RLock()
	w, ok := kinds[kind]
	kindsMu.RUnlock()

	if !ok {
		return nil, fmt.Errorf("workload: unknown kind %q (registered: %v)", kind, Kinds())
	}
	return w, nil
}
