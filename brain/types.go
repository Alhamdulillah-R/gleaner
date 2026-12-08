package brain

import (
	"encoding/json"
	"time"

	"github.com/Alhamdulillah-R/gleaner/wire"
)

// 这里的类型和 api/openapi.yaml 一一对应, 改一边要同步改另一边

type InstanceState string

const (
	StateLaunching   InstanceState = "launching"
	StateRegistering InstanceState = "registering"
	StateReady       InstanceState = "ready"
	// 原地重新部署服务, 不接新活
	StateUpdating   InstanceState = "updating"
	StateDraining   InstanceState = "draining"
	StateTerminated InstanceState = "terminated"
)

type Instance struct {
	ID           string        `json:"id"`
	Driver       string        `json:"driver"`
	Region       string        `json:"region"`
	Zone         string        `json:"zone"`
	InstanceType string        `json:"instance_type"`
	CPU          int           `json:"cpu"`
	MemoryGiB    float64       `json:"memory_gib"`
	Arch         string        `json:"arch"`
	State        InstanceState `json:"state"`
	PricePerHour float64       `json:"price_per_hour"`
	Currency     string        `json:"currency"`
	GatewayID    string        `json:"gateway_id,omitempty"`
	Workload     string        `json:"workload,omitempty"`
	// 这台跑着的服务版本
	Revision     string `json:"revision,omitempty"`
	ImageVersion string `json:"image_version,omitempty"`
	// 开机时要它跑的 gleaner 的 sha256
	Gleaner           string     `json:"gleaner,omitempty"`
	PrivateIP         string     `json:"private_ip,omitempty"`
	LaunchedAt        time.Time  `json:"launched_at"`
	ReadyAt           *time.Time `json:"ready_at,omitempty"`
	ReclaimNoticeAt   *time.Time `json:"reclaim_notice_at,omitempty"`
	TerminatedAt      *time.Time `json:"terminated_at,omitempty"`
	TerminationReason string     `json:"termination_reason,omitempty"`
	ThroughputPerS    *float64   `json:"throughput_per_s"`
	P95Ms             *float64   `json:"p95_ms"`
	// gateway 上这台占着的 slot 数
	InFlight int `json:"in_flight"`
	// agent 报的整机负载
	Load *wire.MachineLoad `json:"load,omitempty"`
}

type Gateway struct {
	ID     string `json:"id"`
	Driver string `json:"driver"`
	Region string `json:"region"`
	// imported: 从控制台导入的; config: 用配置文件起的 (单地域部署和老的办公室 gateway)
	Source string `json:"source"`
	// pending: 导入命令还没在机器上跑; online / offline 看心跳
	Status          string         `json:"status"`
	PublicAddr      string         `json:"public_addr"`
	PrivateAddr     string         `json:"private_addr"`
	Version         string         `json:"version"`
	LastHeartbeatAt *time.Time     `json:"last_heartbeat_at,omitempty"`
	Capacity        int            `json:"capacity"`
	InFlight        int            `json:"in_flight"`
	Workers         GatewayWorkers `json:"workers"`
	// 客户端入口证书的指纹, SDK 用它固定证书
	CertSHA256 string `json:"cert_sha256"`
	// 正在换下来: 不再给它开 worker, 它上面的 worker 换到同地域别的 gateway
	Draining bool `json:"draining"`
	// 导入的 gateway 所在的云实例
	InstanceID string     `json:"instance_id,omitempty"`
	CreatedAt  *time.Time `json:"created_at,omitempty"`
	EnrolledAt *time.Time `json:"enrolled_at,omitempty"`
	// 跑的 gleaner 和 brain 发的一样, 配置文件起的 gateway 为 null
	UpToDate *bool `json:"up_to_date"`
	// 这台机器的负载, 不是 linux 或还没采到时为 null
	Load *wire.MachineLoad `json:"load"`
	// 公网出方向带宽上限, 从云 API 读, 读不到时为 null
	PublicBandwidthMbps *int `json:"public_bandwidth_mbps"`
	// 网卡发送速率占公网带宽上限的比例, 内网流量也算在里面, 所以是偏高的估计
	BandwidthUsage *float64 `json:"bandwidth_usage"`
}

/**
 * GatewayImport 是导入一台 gateway 的安装脚本, 在自己开好的机器上以 root 跑一次。
 */
type GatewayImport struct {
	ID            string    `json:"id"`
	Driver        string    `json:"driver"`
	Region        string    `json:"region"`
	InstallScript string    `json:"install_script"`
	ExpiresAt     time.Time `json:"expires_at"`
	// 安全组要对客户端放行的数据面端口, 和对 worker 放行的注册端口
	PublicPort  int `json:"public_port"`
	PrivatePort int `json:"private_port"`
}

type ImportGatewayRequest struct {
	Driver string `json:"driver"`
	Region string `json:"region"`
}

type GatewayWorkers struct {
	Ready       int `json:"ready"`
	Draining    int `json:"draining"`
	Registering int `json:"registering"`
	Updating    int `json:"updating"`
}

type Alert struct {
	ID         string    `json:"id"`
	Severity   string    `json:"severity"`
	Kind       string    `json:"kind"`
	Message    string    `json:"message"`
	Since      time.Time `json:"since"`
	GatewayID  string    `json:"gateway_id,omitempty"`
	InstanceID string    `json:"instance_id,omitempty"`
}

type Overview struct {
	Paused    bool               `json:"paused"`
	Instances OverviewInstances  `json:"instances"`
	Spend     OverviewSpend      `json:"spend"`
	Workloads []OverviewWorkload `json:"workloads"`
	Alerts    []Alert            `json:"alerts"`
}

type OverviewInstances struct {
	Total   int            `json:"total"`
	ByState map[string]int `json:"by_state"`
}

type OverviewSpend struct {
	Currency           string   `json:"currency"`
	PerHourNow         float64  `json:"per_hour_now"`
	Today              float64  `json:"today"`
	ThisMonth          float64  `json:"this_month"`
	MonthEndProjection float64  `json:"month_end_projection"`
	CapPerHour         *float64 `json:"cap_per_hour"`
	CapPerDay          *float64 `json:"cap_per_day"`
}

type OverviewWorkload struct {
	Name               string `json:"name"`
	CurrentConcurrency int    `json:"current_concurrency"`
	TargetConcurrency  int    `json:"target_concurrency"`
}

type WorkloadStatus struct {
	Name string `json:"name"`
	// 设置里当前的服务版本
	Revision string `json:"revision"`
	// 不算排空中的实例, 和其中已经跑着当前版本的
	Instances         int `json:"instances"`
	UpToDateInstances int `json:"up_to_date_instances"`
	// 当前版本部署失败后停下的那次, 没有时为 nil
	DeployFailure      *DeployFailure `json:"deploy_failure"`
	TargetConcurrency  int            `json:"target_concurrency"`
	CurrentConcurrency int            `json:"current_concurrency"`
	SLAP95Ms           int            `json:"sla_p95_ms"`
	P95Ms              *float64       `json:"p95_ms"`
	ThroughputPerS     *float64       `json:"throughput_per_s"`
	// 方案和实际在各地域的分布, 按地域排
	Regions []WorkloadRegion `json:"regions"`
}

/**
 * Artifact 是上传给 brain 的一个文件, 比如服务的 tar.gz 或 docker save 出来的镜像。
 */
type Artifact struct {
	Name       string    `json:"name"`
	SHA256     string    `json:"sha256"`
	Size       int64     `json:"size"`
	UploadedAt time.Time `json:"uploaded_at"`
	// 从镜像仓库导入的: 仓库路径、导入时填的镜像和拿到的 digest, 上传的文件没有
	Source       string `json:"source,omitempty"`
	SourceImage  string `json:"source_image,omitempty"`
	SourceDigest string `json:"source_digest,omitempty"`
}

/**
 * ImportJob 是一次从镜像仓库导入, 只在内存里, 每个文件名留最近一次。
 */
type ImportJob struct {
	Name  string `json:"name"`
	Image string `json:"image"`
	// importing, done, failed
	State      string     `json:"state"`
	StartedAt  time.Time  `json:"started_at"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
	// 已写下的字节数和按清单算的总数, 用来显示进度
	Bytes int64  `json:"bytes"`
	Total int64  `json:"total"`
	Error string `json:"error,omitempty"`
}

/**
 * DeployFailure 是一次部署失败, 同一版本不再开机和重新部署, 直到服务设置变了。
 */
type DeployFailure struct {
	Revision   string    `json:"revision"`
	InstanceID string    `json:"instance_id"`
	At         time.Time `json:"at"`
	// 错误和脚本输出的末尾
	Error string `json:"error"`
	// 这次部署的记录, 全文用 GET /deploys/{id}/output 取, 记录还没送到时为空
	DeployID string `json:"deploy_id,omitempty"`
}

/**
 * Deploy 是一台 worker 跑一次部署脚本的记录, 不含输出全文。
 */
type Deploy struct {
	ID         string    `json:"id"`
	Workload   string    `json:"workload"`
	InstanceID string    `json:"instance_id"`
	Revision   string    `json:"revision"`
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	// 没跑起来或超时为 -1
	ExitCode int  `json:"exit_code"`
	TimedOut bool `json:"timed_out"`
	// 存下来的输出字节数
	Size int `json:"size"`
}

/**
 * WorkloadRegion 是一个服务在一个地域的部分, 方案里有或者还有实例在跑的地域才列出来。
 */
type WorkloadRegion struct {
	Driver string `json:"driver"`
	Region string `json:"region"`
	// 方案里这个地域开的机型, 最多两种, 方案不再用这个地域时为空
	Machines     []PlannedMachine `json:"machines"`
	Instances    int              `json:"instances"`
	Concurrency  int              `json:"concurrency"`
	TrafficShare float64          `json:"traffic_share"`
}

type PlannedMachine struct {
	InstanceType string `json:"instance_type"`
	Count        int    `json:"count"`
	// 每台能接的并发
	Slots int `json:"slots"`
}

type Candidate struct {
	Driver           string   `json:"driver"`
	Region           string   `json:"region"`
	InstanceType     string   `json:"instance_type"`
	CPU              int      `json:"cpu"`
	MemoryGiB        float64  `json:"memory_gib"`
	Arch             string   `json:"arch"`
	SpotPrice        float64  `json:"spot_price"`
	Stock            *string  `json:"stock"`
	InterruptionRate *float64 `json:"interruption_rate"`
	// 云厂商的回收风险折成的成本系数, 见 placement.interruption_weight 和 machines.closed_stock_weight
	RiskFactor            float64  `json:"risk_factor"`
	ThroughputPerInstance *float64 `json:"throughput_per_instance"`
	P95Ms                 *float64 `json:"p95_ms"`
	ReclaimsPerDay        *float64 `json:"reclaims_per_day"`
	RegionWeight          float64  `json:"region_weight"`
	EffectiveCost         *float64 `json:"effective_cost"`
	Status                string   `json:"status"`
	ExcludedReason        string   `json:"excluded_reason,omitempty"`
}

type Plan struct {
	GeneratedAt      time.Time  `json:"generated_at"`
	SettingsVersion  int        `json:"settings_version"`
	Currency         string     `json:"currency"`
	CostPerHour      float64    `json:"cost_per_hour"`
	Feasible         bool       `json:"feasible"`
	InfeasibleReason string     `json:"infeasible_reason,omitempty"`
	Items            []PlanItem `json:"items"`
}

type PlanItem struct {
	Workload     string `json:"workload"`
	Driver       string `json:"driver"`
	Region       string `json:"region"`
	InstanceType string `json:"instance_type"`
	CurrentCount int    `json:"current_count"`
	DesiredCount int    `json:"desired_count"`
	// 每台能接的并发, 方案外的组为 0
	Slots       int     `json:"slots"`
	CostPerHour float64 `json:"cost_per_hour"`
}

type Event struct {
	ID         string          `json:"id"`
	At         time.Time       `json:"at"`
	Type       string          `json:"type"`
	Severity   string          `json:"severity"`
	Region     string          `json:"region,omitempty"`
	Workload   string          `json:"workload,omitempty"`
	InstanceID string          `json:"instance_id,omitempty"`
	GatewayID  string          `json:"gateway_id,omitempty"`
	Message    string          `json:"message"`
	Data       json.RawMessage `json:"data"`
}

type Recovery struct {
	ReclaimedInstanceID   string     `json:"reclaimed_instance_id"`
	ReplacementInstanceID string     `json:"replacement_instance_id,omitempty"`
	NoticeAt              time.Time  `json:"notice_at"`
	DrainedAt             *time.Time `json:"drained_at,omitempty"`
	ReplacementReadyAt    *time.Time `json:"replacement_ready_at,omitempty"`
	RecoverySeconds       float64    `json:"recovery_seconds"`
	// 数据面还没接上时为 null
	FailedRequests *int `json:"failed_requests"`
}

type CostReport struct {
	Currency           string    `json:"currency"`
	From               time.Time `json:"from"`
	To                 time.Time `json:"to"`
	Total              float64   `json:"total"`
	MonthEndProjection float64   `json:"month_end_projection"`
	Rows               []CostRow `json:"rows"`
}

type CostRow struct {
	Key           string  `json:"key"`
	Amount        float64 `json:"amount"`
	InstanceHours float64 `json:"instance_hours"`
}

type MetricSeries struct {
	Name   string        `json:"name"`
	Unit   string        `json:"unit"`
	Step   int           `json:"step"`
	Series []MetricGroup `json:"series"`
}

type MetricGroup struct {
	Labels map[string]string `json:"labels"`
	Points [][2]any          `json:"points"`
}

type Settings struct {
	SettingsBody
	Version int `json:"version"`
}

type SettingsBody struct {
	Regions   []RegionSettings  `json:"regions"`
	Budget    BudgetSettings    `json:"budget"`
	Placement PlacementSettings `json:"placement"`
	Machines  MachinePolicy     `json:"machines"`
	// 多个服务共用的 deploy 脚本, 服务用 script_name 引用, 各自的差别放环境变量里
	Scripts   []SharedScript     `json:"scripts"`
	Workloads []WorkloadSettings `json:"workloads"`
	Images    []ImageSettings    `json:"images"`
	Gateway   GatewaySettings    `json:"gateway"`
	// 事件推送, 接告警渠道用
	Notifications NotificationSettings `json:"notifications"`
}

type NotificationSettings struct {
	Webhooks []Webhook `json:"webhooks"`
}

/**
 * Webhook 把选中的事件逐条 POST 到一个地址, 请求体就是 Event。
 */
type Webhook struct {
	Name string `json:"name"`
	URL  string `json:"url"`
	// 事件类型, 或者 gateway.* 这样的前缀, * 表示全部
	Events []string `json:"events"`
	// 不空时请求带 X-Gleaner-Signature: sha256=<请求体的 HMAC-SHA256>
	Secret string `json:"secret"`
}

type RegionSettings struct {
	Driver           string   `json:"driver"`
	Region           string   `json:"region"`
	Enabled          bool     `json:"enabled"`
	PreferenceWeight float64  `json:"preference_weight"`
	MaxInstances     int      `json:"max_instances"`
	MaxSpotPrice     *float64 `json:"max_spot_price"`
}

type BudgetSettings struct {
	Currency               string  `json:"currency"`
	MaxPerHour             float64 `json:"max_per_hour"`
	MaxPerDay              float64 `json:"max_per_day"`
	RegisterTimeoutMinutes int     `json:"register_timeout_minutes"`
}

type PlacementSettings struct {
	Optimizer       string  `json:"optimizer"`
	StabilityWeight float64 `json:"stability_weight"`
	// 云厂商给的中断率折进有效成本: 时价 × (1 + 这个权重 × 中断率), 0 表示不看
	InterruptionWeight float64 `json:"interruption_weight"`
	BenchmarkMinutes   int     `json:"benchmark_minutes"`
	// 每台 worker 留给系统的内存, 不算进服务的槽位
	ReservedMemoryGiB float64 `json:"reserved_memory_gib"`
}

/**
 * MachinePolicy 是 brain 开 worker 时选机型的规则, 比价页没给筛选条件时也用它。
 */
type MachinePolicy struct {
	// entry / enterprise / credit_entry, 空表示不限
	FamilyLevels []string `json:"family_levels"`
	// amd64 / arm64, 空表示不限
	Arch   string `json:"arch"`
	MinCPU int    `json:"min_cpu"`
	// 0 表示不限
	MaxCPU int `json:"max_cpu"`
	// 可用区里这个机型近期中断率的上限 0~1, null 表示不限; 设了时没有中断率的不开
	MaxInterruptionRate *float64 `json:"max_interruption_rate"`
	// 云厂商不再补货的机型 (closed_with_stock) 的权重 0~1, 有效成本除以它; 0 表示不开
	ClosedStockWeight float64 `json:"closed_stock_weight"`
	// allow: 只开 list 里的; deny: 不开 list 里的
	ListMode string `json:"list_mode"`
	// 机型 (ecs.u1-c1m1.2xlarge) 或规格族 (ecs.u1)
	List []string `json:"list"`
}

type SharedScript struct {
	Name string `json:"name"`
	// 部署脚本, 第一行 #! 决定解释器, 没有就用 bash
	Script string `json:"script"`
}

type WorkloadSettings struct {
	Name string `json:"name"`
	// 部署脚本, worker 开机和重新部署时以 root 跑, 退出码 0 算成功, 和 script_name 二选一
	Script string `json:"script"`
	// 引用 scripts 里的共用脚本
	ScriptName string `json:"script_name"`
	// 交给脚本的环境变量
	Env map[string]string `json:"env"`
	// 用到的上传文件名, 跑脚本之前下到 $GLEANER_ARTIFACTS 下
	Artifacts            []string `json:"artifacts"`
	DeployTimeoutSeconds int      `json:"deploy_timeout_seconds"`
	// 部署成功后一直跑着收运行日志的命令, 例如 docker logs -f, 和部署脚本一样按 #! 选解释器, 空的不收
	LogCommand string `json:"log_command"`
	// 每点一次重新部署加一, 脚本和环境变量都没变时也会重新跑一遍部署脚本
	Generation int `json:"generation"`
	// 服务监听的端口, 0 表示由 agent 挑一个空闲端口
	Port        int         `json:"port"`
	HealthCheck HealthCheck `json:"health_check"`
	// 每个并发槽位 (线程) 占多少核和内存, 每台机器扣掉一个系统核和 placement.reserved_memory_gib 后按这两个数装
	CPUPerSlot       float64 `json:"cpu_per_slot"`
	MemoryGiBPerSlot float64 `json:"memory_gib_per_slot"`
	// 所有地域合计的并发槽位数, brain 按有效成本在启用的地域之间分, 整个服务至少两台
	TargetConcurrency int `json:"target_concurrency"`
	SLAP95Ms          int `json:"sla_p95_ms"`
	// 机器至少分到两个地域, 至少要启用两个地域才能打开
	SpreadRegions bool `json:"spread_regions"`
	// 0 到 1, 一个地域最多放 target_concurrency × (1 - region_balance/2) 个槽位: 0 只看成本, 1 每个地域最多一半
	RegionBalance float64 `json:"region_balance"`
}

type HealthCheck struct {
	Path            string `json:"path"`
	IntervalSeconds int    `json:"interval_seconds"`
}

/**
 * RegionStatus 是一个地域准备到哪一步了。
 */
type RegionStatus struct {
	Driver  string `json:"driver"`
	Region  string `json:"region"`
	Enabled bool   `json:"enabled"`
	// 后台任务正在跑
	Provisioning bool         `json:"provisioning"`
	Stage        string       `json:"stage"`
	LastError    string       `json:"last_error"`
	NetworkReady bool         `json:"network_ready"`
	Image        *RegionImage `json:"image"`
	// worker 开在这个网络里, 导入的 gateway 也要开在同一个交换机和安全组里, 还没建时为 null
	Network *RegionNetwork `json:"network"`
	// 这个地域的 gateway ID
	Gateways []string `json:"gateways"`
}

type RegionNetwork struct {
	SecurityGroupID string `json:"security_group_id"`
	// 可用区 -> 交换机或子网
	Subnets map[string]string `json:"subnets"`
}

type RegionImage struct {
	ImageID string `json:"image_id"`
	Version string `json:"version"`
	// 和当前的服务 setup、gleaner 版本一致
	Current bool `json:"current"`
}

type ImageSettings struct {
	Driver  string `json:"driver"`
	Region  string `json:"region"`
	ImageID string `json:"image_id"`
	Version string `json:"version"`
}

type GatewaySettings struct {
	RelayCacheAllowlist []string `json:"relay_cache_allowlist"`
}

type SettingsRevision struct {
	Version   int              `json:"version"`
	At        time.Time        `json:"at"`
	ChangedBy string           `json:"changed_by"`
	Changes   []SettingsChange `json:"changes"`
}

type SettingsChange struct {
	Path string `json:"path"`
	Old  any    `json:"old"`
	New  any    `json:"new"`
}

type Token struct {
	ID         string     `json:"id"`
	Name       string     `json:"name"`
	Prefix     string     `json:"prefix"`
	CreatedAt  time.Time  `json:"created_at"`
	LastUsedAt *time.Time `json:"last_used_at,omitempty"`
}

type TokenCreated struct {
	Token
	Secret string `json:"secret"`
}

type ControlState struct {
	Paused       bool       `json:"paused"`
	PausedAt     *time.Time `json:"paused_at,omitempty"`
	PausedReason string     `json:"paused_reason,omitempty"`
}

type Driver struct {
	Name    string   `json:"name"`
	Regions []string `json:"regions"`
	// 能建网络、做镜像、查实例: brain 给它的地域准备网络和 worker 镜像, 也能往它的地域导入 gateway
	ManagedRegions bool `json:"managed_regions"`
}

type Offering struct {
	Region       string  `json:"region"`
	Zone         string  `json:"zone"`
	InstanceType string  `json:"instance_type"`
	CPU          int     `json:"cpu"`
	MemoryGiB    float64 `json:"memory_gib"`
	Arch         string  `json:"arch"`
	PricePerHour float64 `json:"price_per_hour"`
	Currency     string  `json:"currency"`
	// 近期 spot 中断率 0~1, 云厂商不提供时为 null
	InterruptionRate *float64 `json:"interruption_rate"`
	// brain 会不会开它, 不会时 not_launchable_reason 说明原因
	Launchable          bool   `json:"launchable"`
	NotLaunchableReason string `json:"not_launchable_reason"`
	MachineClass
}

type OfferingList struct {
	Items []Offering `json:"items"`
	// 机型目录还没查过或正在刷新
	Refreshing bool `json:"refreshing"`
	// 还在排队查价的机型数, 查完的会出现在 items 里
	PendingPrices int `json:"pending_prices"`
}

/**
 * MachineClass 是机型的规格族和级别, 比价时用来把经济型和企业级分开。
 */
type MachineClass struct {
	Family string `json:"family"`
	// entry / enterprise / credit_entry, 云厂商不提供时为 null
	FamilyLevel *string `json:"family_level"`
	// 突发型的基准 CPU 百分比, 其他为 null
	BaselineCPUPercent *int `json:"baseline_cpu_percent"`
}

/**
 * GatewayQuote 是包年包月 gateway 的报价, 公网流量另按流量计费。
 */
/**
 * OfferingPrice 是一个地域里某个机型最便宜的可用区报价。
 */
type OfferingPrice struct {
	InstanceType     string  `json:"instance_type"`
	Zone             string  `json:"zone"`
	CPU              int     `json:"cpu"`
	MemoryGiB        float64 `json:"memory_gib"`
	Arch             string  `json:"arch"`
	PricePerHour     float64 `json:"price_per_hour"`
	PricePerVCPUHour float64 `json:"price_per_vcpu_hour"`
	// 扣掉一个系统核后每个核每小时的价格
	PricePerUsableVCPUHour float64  `json:"price_per_usable_vcpu_hour"`
	PricePerGiBHour        float64  `json:"price_per_gib_hour"`
	Currency               string   `json:"currency"`
	InterruptionRate       *float64 `json:"interruption_rate"`
	// with_stock / closed_with_stock
	Stock               string `json:"stock"`
	Launchable          bool   `json:"launchable"`
	NotLaunchableReason string `json:"not_launchable_reason"`
	MachineClass
}

/**
 * RegionPrice 是比价页上的一个地域。
 */
type RegionPrice struct {
	Region string `json:"region"`
	// 已经在设置里启用
	Enabled bool `json:"enabled"`
	// 每可用核小时最便宜的那条
	Cheapest  *OfferingPrice  `json:"cheapest"`
	Offerings []OfferingPrice `json:"offerings"`
	// 查这个地域的报价失败时的原因
	Error string `json:"error"`
}

/**
 * SizingRequest 是「配机器」的输入: 每个槽位的规格、要多少个, 在哪些地域里算。
 */
type SizingRequest struct {
	Driver string `json:"driver"`
	// 空表示 settings 里这个 driver 的地域
	Regions          []string `json:"regions"`
	CPUPerSlot       float64  `json:"cpu_per_slot"`
	MemoryGiBPerSlot float64  `json:"memory_gib_per_slot"`
	Slots            int      `json:"slots"`
	// 每个地域最多开几台
	MaxInstances int `json:"max_instances"`
	// 不给时用 settings 里的
	Machines *MachinePolicy `json:"machines"`
	// combined 至少分到两个地域
	SpreadRegions bool `json:"spread_regions"`
	// combined 里一个地域最多放的比例, 同 WorkloadSettings.region_balance
	RegionBalance float64 `json:"region_balance"`
}

type Sizing struct {
	Driver string `json:"driver"`
	// 有地域的机型目录还没查过或正在刷新, 或者还有机型在排队查价
	Refreshing    bool `json:"refreshing"`
	PendingPrices int  `json:"pending_prices"`
	// 每个地域单独开的话怎么开
	Regions []RegionSizing `json:"regions"`
	// 所有地域合起来时 brain 会怎么分, 跟真实调度用的是同一个算法
	Combined SizingPlan `json:"combined"`
}

/**
 * SizingPlan 是总槽位数跨地域分配的结果, 每台机器带着自己的地域。
 */
type SizingPlan struct {
	Feasible        bool           `json:"feasible"`
	Reason          string         `json:"reason"`
	Machines        []SizedMachine `json:"machines"`
	Slots           int            `json:"slots"`
	CostPerHour     float64        `json:"cost_per_hour"`
	CostPerSlotHour float64        `json:"cost_per_slot_hour"`
	Currency        string         `json:"currency"`
}

/**
 * RegionSizing 是一个地域里最便宜的开法。
 */
type RegionSizing struct {
	Region   string         `json:"region"`
	Feasible bool           `json:"feasible"`
	Reason   string         `json:"reason"`
	Machines []SizedMachine `json:"machines"`
	// 合计能接的并发
	Slots       int     `json:"slots"`
	CostPerHour float64 `json:"cost_per_hour"`
	// 每个槽位每小时的价格, 按要的槽位数摊
	CostPerSlotHour float64 `json:"cost_per_slot_hour"`
	Currency        string  `json:"currency"`
	Error           string  `json:"error"`
}

type SizedMachine struct {
	Region           string   `json:"region"`
	InstanceType     string   `json:"instance_type"`
	Zone             string   `json:"zone"`
	CPU              int      `json:"cpu"`
	MemoryGiB        float64  `json:"memory_gib"`
	Count            int      `json:"count"`
	Slots            int      `json:"slots"`
	PricePerHour     float64  `json:"price_per_hour"`
	InterruptionRate *float64 `json:"interruption_rate"`
	MachineClass
}

type PriceComparison struct {
	Driver string `json:"driver"`
	// 用到的目录和价格里最旧的时间, 还没查过时为 null
	AsOf *time.Time `json:"as_of"`
	// 有地域的机型目录还没查过或正在刷新, 或者还有机型在排队查价
	Refreshing bool `json:"refreshing"`
	// 还在排队查价的 (地域, 机型) 数
	PendingPrices int           `json:"pending_prices"`
	Regions       []RegionPrice `json:"regions"`
}
