package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/Alhamdulillah-R/gleaner/certs"
	"github.com/Alhamdulillah-R/gleaner/wire"
)

/**
 * Config 是 gateway 的配置文件。
 */
type Config struct {
	ID     string `json:"id"`
	Driver string `json:"driver"`
	Region string `json:"region"`
	// brain 的地址, 例如 https://203.0.113.10:17600
	Brain string `json:"brain"`
	// brain 用自签证书时填它的 SHA-256 指纹, 只信任这张证书
	BrainCertSHA256 string `json:"brain_cert_sha256"`
	// 和 brain 共用的密钥
	Secret string `json:"secret"`
	// 给 agent 注册用的监听地址
	PrivateListen string `json:"private_listen"`
	// 写进 UserData 交给 agent 的内网地址 host:port
	PrivateAddr string `json:"private_addr"`
	// 客户端连的公网地址
	PublicAddr string `json:"public_addr"`
}

/**
 * LoadConfig 读配置文件并检查必填项。
 */
func LoadConfig(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("gateway: read config: %w", err)
	}

	var cfg Config
	err = json.Unmarshal(raw, &cfg)
	if err != nil {
		return nil, fmt.Errorf("gateway: parse config %s: %w", path, err)
	}

	err = cfg.Validate()
	if err != nil {
		return nil, fmt.Errorf("%w (%s)", err, path)
	}
	return &cfg, nil
}

/**
 * Validate 检查必填项。
 */
func (cfg *Config) Validate() error {
	if cfg.ID == "" || cfg.Driver == "" || cfg.Region == "" || cfg.Brain == "" || cfg.PrivateListen == "" || cfg.PrivateAddr == "" || cfg.PublicAddr == "" {
		return errors.New("gateway: config needs id, driver, region, brain, private_listen, private_addr and public_addr")
	}
	if len(cfg.Secret) < 16 {
		return errors.New("gateway: config needs a secret of at least 16 characters")
	}
	if cfg.BrainCertSHA256 != "" && !strings.HasPrefix(cfg.Brain, "https://") {
		return fmt.Errorf("gateway: config pins a brain certificate but brain %s is not https", cfg.Brain)
	}
	return nil
}

type worker struct {
	report wire.WorkerReport
	nonce  string
	// 健康检查 URL
	url       string
	interval  time.Duration
	nextCheck time.Time
	failures  int
	// 进入 drained / failed 的时间, 报给 brain 一段时间后删掉
	finishedAt time.Time
}

/**
 * Gateway 是一个地域的入口: 收 agent 注册, 做健康检查, 向 brain 报心跳。
 */
type Gateway struct {
	cfg *Config
	// 健康检查用
	client *http.Client
	// 心跳用, 自签证书时按指纹校验
	brainClient *http.Client

	mu      sync.Mutex
	workers map[string]*worker
	// 已用过的注册 nonce 对应的实例
	nonces map[string]string
	// 已排空或失败的实例, 不再接受注册
	finished map[string]bool
}

func New(cfg *Config) *Gateway {
	brainClient := &http.Client{Timeout: 5 * time.Second}
	if cfg.BrainCertSHA256 != "" {
		brainClient = certs.PinnedClient(strings.ToLower(cfg.BrainCertSHA256), 5*time.Second)
	}

	return &Gateway{
		cfg:         cfg,
		client:      &http.Client{Timeout: 5 * time.Second},
		brainClient: brainClient,
		workers:     map[string]*worker{},
		nonces:      map[string]string{},
		finished:    map[string]bool{},
	}
}

/**
 * Run 起 agent 接口、健康检查和心跳, ctx 结束时退出。
 */
func (g *Gateway) Run(ctx context.Context) error {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /agent/v1/register", g.handleRegister)
	mux.HandleFunc("POST /agent/v1/reclaim", g.handleReclaim)

	server := &http.Server{
		Addr:              g.cfg.PrivateListen,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}

	serveErr := make(chan error, 1)
	go func() {
		log.Printf("[Info] gateway %s: agent endpoint on %s, brain at %s", g.cfg.ID, g.cfg.PrivateListen, g.cfg.Brain)
		serveErr <- server.ListenAndServe()
	}()

	g.heartbeat(ctx)

	checkTicker := time.NewTicker(time.Second)
	defer checkTicker.Stop()
	heartbeatTicker := time.NewTicker(5 * time.Second)
	defer heartbeatTicker.Stop()

	var runErr error
loop:
	for {
		select {
		case <-ctx.Done():
			break loop
		case err := <-serveErr:
			runErr = fmt.Errorf("gateway: agent endpoint: %w", err)
			break loop
		case <-checkTicker.C:
			g.checkHealth(ctx)
		case <-heartbeatTicker.C:
			g.heartbeat(ctx)
		}
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := server.Shutdown(shutdownCtx)
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		runErr = errors.Join(runErr, fmt.Errorf("gateway: shutdown: %w", err))
	}
	return runErr
}

/**
 * handleRegister 收 agent 注册, 同一台重复注册只更新地址和容量。
 */
func (g *Gateway) handleRegister(w http.ResponseWriter, r *http.Request) {
	var req wire.RegisterRequest
	err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&req)
	if err != nil {
		http.Error(w, "bad JSON body: "+err.Error(), http.StatusBadRequest)
		return
	}
	if req.InstanceID == "" || req.Addr == "" || req.Capacity <= 0 || req.HealthIntervalSeconds <= 0 {
		http.Error(w, "instance_id, addr, a positive capacity and health_interval_seconds are required", http.StatusBadRequest)
		return
	}

	nonce, ok := wire.VerifyToken(g.cfg.Secret, req.Token)
	if !ok {
		http.Error(w, "bad token", http.StatusForbidden)
		return
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	if owner, used := g.nonces[nonce]; used && owner != req.InstanceID {
		http.Error(w, "token already used by another instance", http.StatusForbidden)
		return
	}
	if g.finished[req.InstanceID] {
		http.Error(w, "instance is drained or failed", http.StatusGone)
		return
	}
	g.nonces[nonce] = req.InstanceID

	wk, ok := g.workers[req.InstanceID]
	if !ok {
		wk = &worker{
			report: wire.WorkerReport{
				InstanceID:   req.InstanceID,
				State:        wire.WorkerRegistering,
				RegisteredAt: time.Now().UTC(),
			},
			nonce: nonce,
		}
		g.workers[req.InstanceID] = wk
		log.Printf("[Info] gateway: %s registered, %s replica %s at %s", req.InstanceID, req.Workload, req.Replica, req.Addr)
	}

	wk.report.Workload = req.Workload
	wk.report.Replica = req.Replica
	wk.report.Version = req.Version
	wk.report.Addr = req.Addr
	wk.report.Capacity = req.Capacity
	wk.interval = time.Duration(req.HealthIntervalSeconds) * time.Second
	wk.url = "http://" + req.Addr + req.HealthPath

	w.WriteHeader(http.StatusNoContent)
}

func (g *Gateway) handleReclaim(w http.ResponseWriter, r *http.Request) {
	var req wire.ReclaimRequest
	err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&req)
	if err != nil {
		http.Error(w, "bad JSON body: "+err.Error(), http.StatusBadRequest)
		return
	}

	nonce, ok := wire.VerifyToken(g.cfg.Secret, req.Token)
	if !ok {
		http.Error(w, "bad token", http.StatusForbidden)
		return
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	wk, ok := g.workers[req.InstanceID]
	if !ok || wk.nonce != nonce {
		http.Error(w, "unknown instance", http.StatusNotFound)
		return
	}

	if wk.report.ReclaimNoticeAt == nil {
		now := time.Now().UTC()
		at := req.At.UTC()
		wk.report.ReclaimNoticeAt = &now
		wk.report.ReclaimAt = &at
		log.Printf("[Info] gateway: %s will be reclaimed at %s, draining", req.InstanceID, at.Format(time.RFC3339))
	}
	g.drain(wk)

	w.WriteHeader(http.StatusNoContent)
}

/**
 * drain 停止给 worker 派新活, 调用方要持有 mu。
 */
func (g *Gateway) drain(wk *worker) {
	switch wk.report.State {
	case wire.WorkerRegistering, wire.WorkerReady:
		wk.report.State = wire.WorkerDraining
	}
}

/**
 * checkHealth 对到期的 worker 做健康检查, 并推进排空。
 */
func (g *Gateway) checkHealth(ctx context.Context) {
	now := time.Now()

	type probe struct {
		id  string
		url string
	}
	var due []probe

	g.mu.Lock()
	for id, wk := range g.workers {
		// 报给 brain 一分钟后删掉
		if !wk.finishedAt.IsZero() && now.Sub(wk.finishedAt) > time.Minute {
			delete(g.workers, id)
			continue
		}

		// 数据面接上前没有在途请求, 排空立即完成
		if wk.report.State == wire.WorkerDraining && wk.report.InFlight == 0 {
			wk.report.State = wire.WorkerDrained
			wk.finishedAt = now
			g.finished[id] = true
			log.Printf("[Info] gateway: %s drained", id)
			continue
		}

		state := wk.report.State
		if (state == wire.WorkerRegistering || state == wire.WorkerReady) && !now.Before(wk.nextCheck) {
			wk.nextCheck = now.Add(wk.interval)
			due = append(due, probe{id: id, url: wk.url})
		}
	}
	g.mu.Unlock()

	for _, p := range due {
		healthy := g.probe(ctx, p.url)

		g.mu.Lock()
		wk, ok := g.workers[p.id]
		if ok {
			g.applyProbe(wk, healthy)
		}
		g.mu.Unlock()
	}
}

/**
 * applyProbe 按一次健康检查的结果推进状态, 调用方要持有 mu。
 */
func (g *Gateway) applyProbe(wk *worker, healthy bool) {
	switch wk.report.State {
	case wire.WorkerRegistering:
		if healthy {
			now := time.Now().UTC()
			wk.report.State = wire.WorkerReady
			wk.report.ReadyAt = &now
			wk.failures = 0
			log.Printf("[Info] gateway: %s is healthy, taking work", wk.report.InstanceID)
		}

	case wire.WorkerReady:
		if healthy {
			wk.failures = 0
			return
		}
		wk.failures++
		if wk.failures >= 3 {
			wk.report.State = wire.WorkerFailed
			wk.finishedAt = time.Now()
			g.finished[wk.report.InstanceID] = true
			log.Printf("[Warning] gateway: %s failed 3 health checks in a row", wk.report.InstanceID)
		}
	}
}

func (g *Gateway) probe(ctx context.Context, url string) bool {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return false
	}

	resp, err := g.client.Do(req)
	if err != nil {
		return false
	}
	_, err = io.Copy(io.Discard, resp.Body)
	closeErr := resp.Body.Close()
	return err == nil && closeErr == nil && resp.StatusCode == http.StatusOK
}

/**
 * heartbeat 把 worker 状态报给 brain, 并执行它回复里的排空。
 */
func (g *Gateway) heartbeat(ctx context.Context) {
	g.mu.Lock()
	hb := wire.GatewayHeartbeat{
		ID:          g.cfg.ID,
		Driver:      g.cfg.Driver,
		Region:      g.cfg.Region,
		PublicAddr:  g.cfg.PublicAddr,
		PrivateAddr: g.cfg.PrivateAddr,
		Version:     "dev",
		Workers:     []wire.WorkerReport{},
	}
	for _, wk := range g.workers {
		hb.Workers = append(hb.Workers, wk.report)
	}
	g.mu.Unlock()

	body, err := json.Marshal(hb)
	if err != nil {
		log.Printf("[Error] gateway: encode heartbeat: %v", err)
		return
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, g.cfg.Brain+"/internal/v1/heartbeat", bytes.NewReader(body))
	if err != nil {
		log.Printf("[Error] gateway: build heartbeat: %v", err)
		return
	}
	req.Header.Set("Authorization", "Bearer "+g.cfg.Secret)
	req.Header.Set("Content-Type", "application/json")

	resp, err := g.brainClient.Do(req)
	if err != nil {
		if ctx.Err() == nil {
			log.Printf("[Warning] gateway: heartbeat: %v", err)
		}
		return
	}
	defer func() {
		closeErr := resp.Body.Close()
		if closeErr != nil {
			log.Printf("[Warning] gateway: close heartbeat body: %v", closeErr)
		}
	}()

	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		log.Printf("[Warning] gateway: heartbeat rejected: %d %s", resp.StatusCode, bytes.TrimSpace(msg))
		return
	}

	var out wire.HeartbeatResponse
	err = json.NewDecoder(resp.Body).Decode(&out)
	if err != nil {
		log.Printf("[Warning] gateway: decode heartbeat response: %v", err)
		return
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	for _, id := range out.Drain {
		wk, ok := g.workers[id]
		if ok {
			log.Printf("[Info] gateway: brain asked to drain %s", id)
			g.drain(wk)
		}
	}
}
