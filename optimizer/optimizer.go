package optimizer

import (
	"context"
	"fmt"
	"math"
	"slices"
	"sync"
	"time"
)

/**
 * Candidate 是一个可选的 (地域, 机型) 组合和它的实测数据。
 */
type Candidate struct {
	Driver       string
	Region       string
	InstanceType string
	CPU          int
	MemoryGiB    float64
	Arch         string
	// 地域里各可用区的最低 spot 价
	SpotPrice float64
	// 实测 p95, 0 表示没测过
	P95 time.Duration
	// 每天被回收的次数
	ReclaimsPerDay float64
	RegionWeight   float64
	// 云厂商给的回收风险折成的成本系数, 1 表示不加; 0 当 1
	RiskFactor float64
}

func (c Candidate) Key() string {
	return c.Driver + "/" + c.Region + "/" + c.InstanceType
}

/**
 * Demand 是一个服务要的容量: 要多少个并发槽位, 每个槽位占多少核和内存。
 */
type Demand struct {
	Workload          string
	TargetConcurrency int
	CPUPerSlot        float64
	MemoryGiBPerSlot  float64
	// 每台机器留给系统的内存, 系统核固定留 1 个
	ReservedMemoryGiB float64
	SLAP95            time.Duration
	// 至少分到两个地域, 一个地域整个出问题时服务还在
	SpreadRegions bool
	// 0 到 1, 一个地域最多放 TargetConcurrency × (1 - RegionBalance/2) 个槽位: 0 不限, 1 每个地域最多一半
	RegionBalance float64
}

/**
 * RegionCap 是一个地域最多能放的槽位数, 不限时返回 0。
 */
func (d Demand) RegionCap() int {
	if d.RegionBalance <= 0 {
		return 0
	}
	limit := int(math.Ceil(float64(d.TargetConcurrency)*(1-d.RegionBalance/2) - 1e-9))
	if limit >= d.TargetConcurrency {
		return 0
	}
	return limit
}

/**
 * State 是算方案时的输入。
 */
type State struct {
	Candidates []Candidate
	// 每个地域最多开几台, key 是 RegionKey, 不在表里的地域不能开
	MaxInstances    map[string]int
	MaxPerHour      float64
	StabilityWeight float64
}

/**
 * Item 是方案里的一行: 某个服务在某个地域开几台什么机器, 一个服务在一个地域最多两种机型。
 */
type Item struct {
	Workload     string
	Driver       string
	Region       string
	InstanceType string
	Count        int
	// 每台能接的并发
	Slots       int
	CostPerHour float64
}

/**
 * Plan 是期望的放置方案。
 */
type Plan struct {
	Items            []Item
	CostPerHour      float64
	Feasible         bool
	InfeasibleReason string
	// 每个候选的有效成本, key 是 Candidate.Key
	EffectiveCost map[string]float64
}

/**
 * Optimizer 把候选和需求算成放置方案。
 */
type Optimizer interface {
	Plan(ctx context.Context, state State, demands []Demand) (Plan, error)
}

func RegionKey(driver, region string) string {
	return driver + "/" + region
}

/**
 * Slots 是一台机器扣掉一个系统核和预留内存后, 按核和内存各自能放下的槽位数取小的那个。
 */
func Slots(cpu int, memoryGiB float64, d Demand) int {
	if cpu < 2 || d.CPUPerSlot <= 0 || d.MemoryGiBPerSlot <= 0 {
		return 0
	}

	// 加一点余量, 免得 7/0.7 这种算成 9.999
	byCPU := math.Floor(float64(cpu-1)/d.CPUPerSlot + 1e-9)
	byMemory := math.Floor((memoryGiB-d.ReservedMemoryGiB)/d.MemoryGiBPerSlot + 1e-9)
	return int(max(min(byCPU, byMemory), 0))
}

var (
	optimizersMu sync.RWMutex
	optimizers   = map[string]Optimizer{}
)

/**
 * Register 注册一个 Optimizer 实现, 重名直接 panic。
 */
func Register(name string, o Optimizer) {
	optimizersMu.Lock()
	defer optimizersMu.Unlock()

	if _, dup := optimizers[name]; dup {
		panic(fmt.Sprintf("optimizer: %q registered twice", name))
	}
	optimizers[name] = o
}

/**
 * Names 返回已注册的实现名, 按字母序。
 */
func Names() []string {
	optimizersMu.RLock()
	defer optimizersMu.RUnlock()

	names := make([]string, 0, len(optimizers))
	for name := range optimizers {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

/**
 * Open 按名字拿一个 Optimizer 实现。
 */
func Open(name string) (Optimizer, error) {
	optimizersMu.RLock()
	o, ok := optimizers[name]
	optimizersMu.RUnlock()

	if !ok {
		return nil, fmt.Errorf("optimizer: unknown %q (registered: %v)", name, Names())
	}
	return o, nil
}
