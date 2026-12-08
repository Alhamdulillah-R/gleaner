package wire

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"time"

	"github.com/Alhamdulillah-R/gleaner/workload"
)

// 实例的角色, 写在 UserData 的 role 里, gleaner node 按它决定跑什么
const RoleAgent = "agent"

/**
 * NodeRole 只读 UserData 里的角色。
 */
type NodeRole struct {
	Role string `json:"role"`
}

/**
 * UserData 是 brain 开机时交给 spot worker 的启动数据, agent 从 metadata 里读回。
 */
type UserData struct {
	Role string `json:"role"`
	// gateway 给 agent 注册用的内网地址 host:port
	Gateway string `json:"gateway"`
	// 一次性注册 token
	Token    string        `json:"token"`
	Workload workload.Spec `json:"workload"`
	// 这台机器能同时接的请求数, brain 按机型规格算好
	Slots int `json:"slots"`
	// 要跑的 gleaner 的 sha256, 镜像里的不是这个版本就先从 gateway 换
	Gleaner string `json:"gleaner,omitempty"`
}

/**
 * RegisterRequest 是 agent 起好服务后向 gateway 注册。
 */
type RegisterRequest struct {
	InstanceID string `json:"instance_id"`
	Token      string `json:"token"`
	Workload   string `json:"workload"`
	// 这台跑着的服务版本
	Revision string `json:"revision"`
	// 服务的内网地址 host:port
	Addr                  string `json:"addr"`
	HealthPath            string `json:"health_path"`
	HealthIntervalSeconds int    `json:"health_interval_seconds"`
	// 这台能同时接的请求数
	Capacity int `json:"capacity"`
	// 整机负载, 没采到时为 nil
	Load *MachineLoad `json:"load,omitempty"`
	// 部署脚本失败时的错误和输出末尾, 带上它就不再接活
	DeployError string `json:"deploy_error,omitempty"`
}

/**
 * RegisterResponse 是 gateway 对注册的回复, 排空完要重新部署时带上新的 Spec。
 */
type RegisterResponse struct {
	Deploy *workload.Spec `json:"deploy,omitempty"`
}

/**
 * DeployRecord 是一次部署脚本的结果, agent 经 gateway 交给 brain 存下来。
 */
type DeployRecord struct {
	InstanceID string    `json:"instance_id"`
	Revision   string    `json:"revision"`
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	// 没跑起来或超时为 -1
	ExitCode int  `json:"exit_code"`
	TimedOut bool `json:"timed_out"`
	// 太长时只留开头 16KiB 和末尾 240KiB
	Output string `json:"output"`
}

/**
 * AgentDeploy 是 agent 报给 gateway 的部署记录。
 */
type AgentDeploy struct {
	Token  string       `json:"token"`
	Record DeployRecord `json:"record"`
}

/**
 * AgentLogs 是 agent 每隔几秒发给 gateway 的一段运行日志, 只有完整的行。
 */
type AgentLogs struct {
	InstanceID string `json:"instance_id"`
	Token      string `json:"token"`
	Data       string `json:"data"`
}

/**
 * LogChunk 是一台实例的一段运行日志。
 */
type LogChunk struct {
	InstanceID string    `json:"instance_id"`
	At         time.Time `json:"at"`
	Data       string    `json:"data"`
}

/**
 * LogBatch 是 gateway 定时转给 brain 的运行日志。
 */
type LogBatch struct {
	GatewayID string     `json:"gateway_id"`
	Chunks    []LogChunk `json:"chunks"`
}

/**
 * MachineLoad 是 agent 或 gateway 采的整机负载。
 */
type MachineLoad struct {
	// 最近一段的 CPU 占用, 0 到 100, 所有核平均
	CPUPercent     float64 `json:"cpu_percent"`
	MemoryUsedGiB  float64 `json:"memory_used_gib"`
	MemoryTotalGiB float64 `json:"memory_total_gib"`
	// 最近一段所有网卡 (不算 lo) 合计的收发速率, 公网和内网流量都在里面
	NetRxMbps float64 `json:"net_rx_mbps"`
	NetTxMbps float64 `json:"net_tx_mbps"`
}

// LatencyBucketsMs 是请求耗时直方图每一格的上界, 直方图比它多一格放更慢的
var LatencyBucketsMs = []float64{5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 25000, 60000, 120000}

/**
 * Traffic 是一段时间里转发的请求统计。
 */
type Traffic struct {
	Requests int `json:"requests"`
	// 没拿到 worker 的响应, 或者 worker 回了 5xx
	Failures int `json:"failures"`
	// 按 LatencyBucketsMs 分格的请求数
	Latency []int `json:"latency"`
	// 客户端发来的和回给客户端的消息字节数
	BytesIn  int64 `json:"bytes_in"`
	BytesOut int64 `json:"bytes_out"`
}

/**
 * Add 把另一段统计并进来。
 */
func (t *Traffic) Add(o Traffic) {
	t.Requests += o.Requests
	t.Failures += o.Failures
	t.BytesIn += o.BytesIn
	t.BytesOut += o.BytesOut
	if len(t.Latency) == 0 {
		t.Latency = make([]int, len(LatencyBucketsMs)+1)
	}
	for i, n := range o.Latency {
		t.Latency[i] += n
	}
}

/**
 * Observe 记一次请求, in 和 out 是这次请求和响应的字节数。
 */
func (t *Traffic) Observe(ms float64, failed bool, in, out int64) {
	if len(t.Latency) == 0 {
		t.Latency = make([]int, len(LatencyBucketsMs)+1)
	}
	t.Requests++
	t.BytesIn += in
	t.BytesOut += out
	if failed {
		t.Failures++
	}

	i := 0
	for i < len(LatencyBucketsMs) && ms > LatencyBucketsMs[i] {
		i++
	}
	t.Latency[i]++
}

/**
 * Quantile 按直方图估算分位数, 在格内线性插值, 没有请求时返回 false。
 */
func (t *Traffic) Quantile(q float64) (float64, bool) {
	if t.Requests == 0 || len(t.Latency) == 0 {
		return 0, false
	}

	rank := q * float64(t.Requests)
	seen := 0.0
	for i, n := range t.Latency {
		if n == 0 {
			continue
		}
		if seen+float64(n) < rank {
			seen += float64(n)
			continue
		}

		lower := 0.0
		if i > 0 {
			lower = LatencyBucketsMs[i-1]
		}
		// 最后一格没有上界, 报下界
		if i == len(LatencyBucketsMs) {
			return lower, true
		}
		upper := LatencyBucketsMs[i]
		return lower + (upper-lower)*(rank-seen)/float64(n), true
	}
	return LatencyBucketsMs[len(LatencyBucketsMs)-1], true
}

/**
 * WorkloadTraffic 是 gateway 上一个服务在一次心跳间隔里的统计。
 */
type WorkloadTraffic struct {
	Workload string  `json:"workload"`
	Traffic  Traffic `json:"traffic"`
	// 等到超时也没有空 slot 的请求
	Rejected int `json:"rejected"`
}

/**
 * ReclaimRequest 是 agent 收到回收通知后告诉 gateway。
 */
type ReclaimRequest struct {
	InstanceID string `json:"instance_id"`
	Token      string `json:"token"`
	// 通知里说的回收时间点
	At time.Time `json:"at"`
}

type WorkerState string

const (
	WorkerRegistering WorkerState = "registering"
	WorkerReady       WorkerState = "ready"
	WorkerDraining    WorkerState = "draining"
	// 不接新活, 在途的做完后让 agent 重新部署
	WorkerUpdating WorkerState = "updating"
	// 排空完成, 可以释放
	WorkerDrained WorkerState = "drained"
	// 健康检查连续失败
	WorkerFailed WorkerState = "failed"
)

/**
 * WorkerReport 是 gateway 心跳里一台 worker 的状态。
 */
type WorkerReport struct {
	InstanceID string      `json:"instance_id"`
	Workload   string      `json:"workload"`
	Revision   string      `json:"revision"`
	State      WorkerState `json:"state"`
	// 部署脚本失败时的错误和输出末尾
	DeployError  string     `json:"deploy_error,omitempty"`
	Addr         string     `json:"addr"`
	Capacity     int        `json:"capacity"`
	InFlight     int        `json:"in_flight"`
	RegisteredAt time.Time  `json:"registered_at"`
	ReadyAt      *time.Time `json:"ready_at,omitempty"`
	// 收到回收通知的时间
	ReclaimNoticeAt *time.Time `json:"reclaim_notice_at,omitempty"`
	// 通知里说的回收时间点
	ReclaimAt *time.Time `json:"reclaim_at,omitempty"`
	// 占着 slot 的 affinity 数, 也算在 InFlight 里
	Sessions int          `json:"sessions"`
	Load     *MachineLoad `json:"load,omitempty"`
	// 上次心跳以来转给这台的请求
	Traffic Traffic `json:"traffic"`
}

/**
 * GatewayHeartbeat 是 gateway 定时报给 brain 的状态。
 */
type GatewayHeartbeat struct {
	ID          string         `json:"id"`
	Driver      string         `json:"driver"`
	Region      string         `json:"region"`
	PublicAddr  string         `json:"public_addr"`
	PrivateAddr string         `json:"private_addr"`
	Version     string         `json:"version"`
	Workers     []WorkerReport `json:"workers"`
	// 客户端入口证书的指纹
	CertSHA256 string `json:"cert_sha256"`
	// 上次心跳以来每个服务的统计
	Traffic []WorkloadTraffic `json:"traffic"`
	// gateway 这台机器的负载, 只有 linux 能采, 其他系统为 nil
	Load *MachineLoad `json:"load,omitempty"`
}

/**
 * GatewayJoin 是导入 gateway 时安装脚本写下的报到信息, gateway 第一次启动时拿它换身份。
 */
type GatewayJoin struct {
	Brain string `json:"brain"`
	// brain 用自签证书时的指纹
	BrainCertSHA256 string `json:"brain_cert_sha256"`
	Driver          string `json:"driver"`
	// 一次性注册 token, 换这台 gateway 自己的密钥
	EnrollToken string `json:"enroll_token"`
}

/**
 * EnrollRequest 是导入的 gateway 第一次启动时向 brain 报到。
 */
type EnrollRequest struct {
	InstanceID  string `json:"instance_id"`
	EnrollToken string `json:"enroll_token"`
	PrivateIP   string `json:"private_ip"`
}

/**
 * EnrollResponse 是 brain 发给 gateway 的身份和密钥。
 */
type EnrollResponse struct {
	ID     string `json:"id"`
	Driver string `json:"driver"`
	Region string `json:"region"`
	// 心跳认证和校验 worker 注册 token 都用它
	Secret      string `json:"secret"`
	PrivateAddr string `json:"private_addr"`
	PublicAddr  string `json:"public_addr"`
}

/**
 * HeartbeatResponse 是 brain 对心跳的回复, 带上要 gateway 执行的动作。
 */
type HeartbeatResponse struct {
	// 要排空的实例
	Drain []string `json:"drain"`
	// 允许调数据面的客户端 key 的 SHA-256
	ClientKeys []string `json:"client_keys"`
	// 要原地重新部署的实例和新的 Spec
	Redeploy map[string]workload.Spec `json:"redeploy,omitempty"`
	// gateway 缓存里还要留着的文件的 sha256, 其余的可以删, 为 nil 时不删
	Keep []string `json:"keep,omitempty"`
	// 同地域别的在线、没在换下的 gateway, 本地一台 ready 的 worker 都没有时把请求转给它们
	Peers []GatewayPeer `json:"peers,omitempty"`
}

/**
 * GatewayPeer 是同地域另一台 gateway 的数据面, 走内网。
 */
type GatewayPeer struct {
	ID string `json:"id"`
	// 数据面的内网地址 host:port
	Addr       string `json:"addr"`
	CertSHA256 string `json:"cert_sha256"`
	// 那台有 ready worker 的服务, 只有这些服务的请求转给它
	Workloads []string `json:"workloads,omitempty"`
}

/**
 * NewToken 生成一个用 secret 签名的一次性注册 token。
 */
func NewToken(secret string) string {
	nonce := rand.Text()
	return nonce + "." + sign(secret, nonce)
}

/**
 * VerifyToken 校验 token 签名, 通过时返回其中的 nonce。
 */
func VerifyToken(secret, token string) (string, bool) {
	nonce, sig, found := strings.Cut(token, ".")
	if !found || nonce == "" {
		return "", false
	}
	if !hmac.Equal([]byte(sig), []byte(sign(secret, nonce))) {
		return "", false
	}
	return nonce, true
}

func sign(secret, nonce string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(nonce))
	return hex.EncodeToString(mac.Sum(nil))
}
