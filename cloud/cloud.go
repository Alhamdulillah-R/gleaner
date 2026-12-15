package cloud

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sync"
	"time"
)

/**
 * Offering 是某个可用区里一种在售的 spot 机型, 来自 Catalog 时还没有价格。
 */
type Offering struct {
	Region       string
	Zone         string
	InstanceType string
	CPU          int
	MemoryGiB    float64
	// amd64 / arm64
	Arch string
	// 每小时 spot 价, 币种见 Currency
	PricePerHour float64
	Currency     string
	// 可用区里已经有、或者 driver 能建好开机用的网络
	Launchable bool
	// 云厂商给的近期 spot 中断率 (0~1), 不提供时为 nil
	InterruptionRate *float64
	// 库存状态, 见 StockWithStock / StockNoRestock; 空当 StockWithStock
	Stock string
	// 规格族, 比如 ecs.u1
	Family string
	// 机型级别: entry 入门级 (共享物理核等), enterprise 企业级, credit_entry 突发型; 云厂商不提供时为空
	FamilyLevel string
	// 突发型实例的基准 CPU 百分比, 其他机型为 nil
	BaselineCPUPercent *int
	// 显卡, 例如 NVIDIA A10*1/12; 没有显卡为空
	GPU string
}

const (
	// 有货, 会持续补货
	StockWithStock = "with_stock"
	// 还有货, 但不再补货
	StockNoRestock = "closed_with_stock"
)

/**
 * SpotPrice 是一种机型在一个可用区的当前 spot 价。
 */
type SpotPrice struct {
	Zone         string
	PricePerHour float64
	Currency     string
}

/**
 * LaunchSpec 描述要开的一台 spot 实例。
 */
type LaunchSpec struct {
	Region       string
	Zone         string
	InstanceType string
	Image        string
	// 开机时交给实例的启动数据, agent 从实例 metadata 里读回
	UserData string
	// 出价上限, 0 表示跟随市场价
	MaxPricePerHour float64
	Tags            map[string]string
}

type InstanceState string

const (
	StatePending  InstanceState = "pending"
	StateRunning  InstanceState = "running"
	StateStopping InstanceState = "stopping"
)

/**
 * Instance 是 provider 看到的一台存活实例。
 */
type Instance struct {
	ID           string
	Region       string
	Zone         string
	InstanceType string
	State        InstanceState
	PrivateIP    string
	PublicIP     string
	LaunchedAt   time.Time
	Tags         map[string]string
	// 公网出方向的带宽上限 Mbps, 没有公网 IP 时为 0
	PublicBandwidthMbps int
}

/**
 * ReclaimNotice 是云厂商发出的回收通知。
 */
type ReclaimNotice struct {
	// 实例会在这个时间点被收走
	At time.Time
}

/**
 * Provider 在控制面一侧对接一家云: 报价、开机、关机、列实例。
 */
type Provider interface {
	Regions(ctx context.Context) ([]string, error)
	// 地域里所有可用区在售的 spot 机型, 不带价格
	Catalog(ctx context.Context, region string) ([]Offering, error)
	// 一种机型在地域里各可用区的 spot 价, 已知开不了的可用区不返回
	SpotPrices(ctx context.Context, region, instanceType string) ([]SpotPrice, error)
	Launch(ctx context.Context, spec LaunchSpec) (Instance, error)
	Terminate(ctx context.Context, ids []string) error
	// 只返回这些地域里还活着的实例, 每个 tag 都要匹配
	List(ctx context.Context, regions []string, tags map[string]string) ([]Instance, error)
	Close() error
}

/**
 * Metadata 在实例内部读自己的信息, 跑在 agent 里。
 */
type Metadata interface {
	InstanceID(ctx context.Context) (string, error)
	PrivateIP(ctx context.Context) (string, error)
	UserData(ctx context.Context) (string, error)
	// 收到回收通知时送出一次, 之后或 ctx 结束时关闭 channel
	WatchReclaim(ctx context.Context) (<-chan ReclaimNotice, error)
}

/**
 * Network 是一个地域里 worker 开机用的网络, 导入 gateway 时要把机器开在同一个网络里。
 */
type Network struct {
	SecurityGroupID string
	// 可用区 -> 交换机或子网
	Subnets map[string]string
}

/**
 * NetworkProvisioner 是可选能力: 在一个地域里建好开机需要的网络, 已经有的直接复用。
 */
type NetworkProvisioner interface {
	// publicPorts 是要对公网开放的 TCP 端口, 返回能开机的可用区
	EnsureNetwork(ctx context.Context, region string, publicPorts []int) ([]string, error)
	// 地域里已经有的网络, 还没建时 found 为 false
	NetworkOf(ctx context.Context, region string) (net Network, found bool, err error)
}

/**
 * ImageBuildSpec 描述要做的一个自定义镜像。
 */
type ImageBuildSpec struct {
	Region string
	Name   string
	// 以 root 跑在临时机上的 shell 脚本, 退出码非 0 算失败
	Setup string
	Tags  map[string]string
}

/**
 * ImageBuilder 是可选能力: 开临时机跑 setup 脚本, 打成自定义镜像, 再释放临时机。
 */
type ImageBuilder interface {
	// progress 收到每个阶段的说明, 失败时 error 里带上脚本输出
	BuildImage(ctx context.Context, spec ImageBuildSpec, progress func(stage string)) (string, error)
	DeleteImage(ctx context.Context, region, imageID string) error
}

/**
 * InstanceManager 是可选能力: 看和原地维护不归 brain 开关的实例, brain 用它管导入的 gateway。
 */
type InstanceManager interface {
	// 按 ID 查实例, 只返回还活着的, 不要求带 gleaner 的 tag
	Describe(ctx context.Context, region string, ids []string) ([]Instance, error)
	// 在实例上以 root 跑 shell 脚本, 返回输出, 脚本失败时 error 里带输出
	RunScript(ctx context.Context, region, instanceID, script string) (string, error)
}

/**
 * Driver 是一家云的两端实现, 各自的 init 里调 Register 注册。
 */
type Driver struct {
	// raw 是这家云自己的配置 JSON
	NewProvider func(raw json.RawMessage) (Provider, error)
	NewMetadata func() (Metadata, error)
}

var (
	driversMu sync.RWMutex
	drivers   = map[string]Driver{}
)

/**
 * Register 注册一个 driver, 重名或缺实现直接 panic。
 */
func Register(name string, d Driver) {
	driversMu.Lock()
	defer driversMu.Unlock()

	if d.NewProvider == nil || d.NewMetadata == nil {
		panic(fmt.Sprintf("cloud: driver %q is incomplete", name))
	}
	if _, dup := drivers[name]; dup {
		panic(fmt.Sprintf("cloud: driver %q registered twice", name))
	}
	drivers[name] = d
}

/**
 * Drivers 返回已注册的 driver 名, 按字母序。
 */
func Drivers() []string {
	driversMu.RLock()
	defer driversMu.RUnlock()

	names := make([]string, 0, len(drivers))
	for name := range drivers {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

/**
 * OpenProvider 按名字建一个控制面侧的 Provider。
 */
func OpenProvider(name string, raw json.RawMessage) (Provider, error) {
	d, err := lookup(name)
	if err != nil {
		return nil, err
	}
	return d.NewProvider(raw)
}

/**
 * OpenMetadata 按名字建一个实例侧的 Metadata。
 */
func OpenMetadata(name string) (Metadata, error) {
	d, err := lookup(name)
	if err != nil {
		return nil, err
	}
	return d.NewMetadata()
}

func lookup(name string) (Driver, error) {
	driversMu.RLock()
	d, ok := drivers[name]
	driversMu.RUnlock()

	if !ok {
		return Driver{}, fmt.Errorf("cloud: unknown driver %q (registered: %v)", name, Drivers())
	}
	return d, nil
}
