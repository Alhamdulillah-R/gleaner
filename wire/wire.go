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
const (
	RoleAgent   = "agent"
	RoleGateway = "gateway"
)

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
	Replica  string        `json:"replica"`
	// 这台机器能同时接的请求数, brain 按机型规格算好
	Slots int `json:"slots"`
}

/**
 * RegisterRequest 是 agent 起好服务后向 gateway 注册。
 */
type RegisterRequest struct {
	InstanceID string `json:"instance_id"`
	Token      string `json:"token"`
	Workload   string `json:"workload"`
	Replica    string `json:"replica"`
	Version    string `json:"version"`
	// 服务的内网地址 host:port
	Addr                  string `json:"addr"`
	HealthPath            string `json:"health_path"`
	HealthIntervalSeconds int    `json:"health_interval_seconds"`
	// 这台能同时接的请求数
	Capacity int `json:"capacity"`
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
	// 排空完成, 可以释放
	WorkerDrained WorkerState = "drained"
	// 健康检查连续失败
	WorkerFailed WorkerState = "failed"
)

/**
 * WorkerReport 是 gateway 心跳里一台 worker 的状态。
 */
type WorkerReport struct {
	InstanceID   string      `json:"instance_id"`
	Workload     string      `json:"workload"`
	Replica      string      `json:"replica"`
	Version      string      `json:"version"`
	State        WorkerState `json:"state"`
	Addr         string      `json:"addr"`
	Capacity     int         `json:"capacity"`
	InFlight     int         `json:"in_flight"`
	RegisteredAt time.Time   `json:"registered_at"`
	ReadyAt      *time.Time  `json:"ready_at,omitempty"`
	// 收到回收通知的时间
	ReclaimNoticeAt *time.Time `json:"reclaim_notice_at,omitempty"`
	// 通知里说的回收时间点
	ReclaimAt *time.Time `json:"reclaim_at,omitempty"`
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
}

/**
 * GatewayUserData 是 brain 开 gateway 时交给它的启动数据。
 */
type GatewayUserData struct {
	Role  string `json:"role"`
	Brain string `json:"brain"`
	// brain 用自签证书时的指纹
	BrainCertSHA256 string `json:"brain_cert_sha256"`
	// 一次性注册 token, 换这台 gateway 自己的密钥
	EnrollToken string `json:"enroll_token"`
}

/**
 * EnrollRequest 是 brain 开出来的 gateway 第一次启动时向 brain 报到。
 */
type EnrollRequest struct {
	InstanceID  string `json:"instance_id"`
	EnrollToken string `json:"enroll_token"`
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
