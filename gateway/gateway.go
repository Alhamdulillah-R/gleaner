package gateway

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/Alhamdulillah-R/gleaner/certs"
	"github.com/Alhamdulillah-R/gleaner/hostload"
	"github.com/Alhamdulillah-R/gleaner/wire"
	"github.com/Alhamdulillah-R/gleaner/workload"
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
	// 客户端入口的监听地址, 不填就是 public_addr 的端口
	PublicListen string `json:"public_listen"`
	// 客户端入口的证书和私钥, 文件不在就生成一张自签的
	CertFile string `json:"cert_file"`
	KeyFile  string `json:"key_file"`
	// 从 brain 拉来的上传文件的缓存目录, 不填就是证书旁边的 artifacts
	ArtifactDir string `json:"artifact_dir"`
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
	if cfg.CertFile == "" || cfg.KeyFile == "" {
		return errors.New("gateway: config needs cert_file and key_file for the client endpoint")
	}
	_, _, err := net.SplitHostPort(cfg.PublicAddr)
	if err != nil {
		return fmt.Errorf("gateway: public_addr %q: %w", cfg.PublicAddr, err)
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
	// 占着 slot 的 affinity 数和没有 affinity 的在途请求数
	sessions int
	loose    int
	// 上次心跳以来的请求统计
	traffic wire.Traffic
	// brain 要它换上的 Spec, 排空后在注册回复里交给 agent
	pending *workload.Spec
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
	// 从 brain 拉上传文件用, 文件大, 不设总超时
	artifactClient *http.Client

	// 转发给 worker 用
	upstream *http.Client

	mu      sync.Mutex
	workers map[string]*worker
	// 已用过的注册 nonce 对应的实例
	nonces map[string]string
	// 已排空或失败的实例, 不再接受注册
	finished map[string]bool

	sessions map[sessionKey]*session
	// 有 slot 空出来时关掉换新的, 等 slot 的请求在上面等
	freed chan struct{}
	// 上次心跳以来每个服务的统计和等不到 slot 的请求数
	traffic  map[string]wire.Traffic
	rejected map[string]int
	// brain 下发的客户端 key 的 SHA-256, 第一次心跳成功前是 nil
	clientKeys map[string]bool
	certSHA256 string
	// 正在从 brain 拉的上传文件, 按 sha256
	fetching map[string]*sync.Mutex
	// 还没转给 brain 的运行日志, 按实例
	logs     map[string]*pendingLog
	flushing bool

	// 整机负载, 只有 linux 能采
	meter    hostload.Meter
	sampling bool
	// 同地域别的 gateway, 本地没有 ready 的 worker 时把请求转过去, 按 gateway ID
	peers map[string]*peerConn
}

func New(cfg *Config) *Gateway {
	brainClient := &http.Client{Timeout: 5 * time.Second}
	artifactClient := &http.Client{}
	if cfg.BrainCertSHA256 != "" {
		brainClient = certs.PinnedClient(strings.ToLower(cfg.BrainCertSHA256), 5*time.Second)
		artifactClient = certs.PinnedClient(strings.ToLower(cfg.BrainCertSHA256), 0)
	}
	if cfg.ArtifactDir == "" {
		cfg.ArtifactDir = filepath.Join(filepath.Dir(cfg.CertFile), "artifacts")
	}

	return &Gateway{
		cfg:            cfg,
		client:         &http.Client{Timeout: 5 * time.Second},
		brainClient:    brainClient,
		artifactClient: artifactClient,
		fetching:       map[string]*sync.Mutex{},
		logs:           map[string]*pendingLog{},
		upstream:       newUpstream(),
		workers:        map[string]*worker{},
		nonces:         map[string]string{},
		finished:       map[string]bool{},
		sessions:       map[sessionKey]*session{},
		freed:          make(chan struct{}),
		traffic:        map[string]wire.Traffic{},
		rejected:       map[string]int{},
		sampling:       runtime.GOOS == "linux",
		peers:          map[string]*peerConn{},
	}
}

/**
 * Run 起 agent 接口、客户端入口、健康检查和心跳, ctx 结束时退出。
 */
func (g *Gateway) Run(ctx context.Context) error {
	cert, err := g.loadCert()
	if err != nil {
		return err
	}
	if g.cfg.PublicListen == "" {
		_, port, _ := net.SplitHostPort(g.cfg.PublicAddr)
		g.cfg.PublicListen = ":" + port
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	dataErr := make(chan error, 1)
	go func() {
		dataErr <- g.serveData(ctx, cert)
	}()

	mux := http.NewServeMux()
	mux.HandleFunc("POST /agent/v1/register", g.handleRegister)
	mux.HandleFunc("POST /agent/v1/reclaim", g.handleReclaim)
	mux.HandleFunc("GET /agent/v1/artifacts/{sha256}", g.handleArtifact)
	mux.HandleFunc("GET /agent/v1/gleaner/{sha256}", g.handleGleaner)
	mux.HandleFunc("POST /agent/v1/deploys", g.handleDeploy)
	mux.HandleFunc("POST /agent/v1/logs", g.handleLogs)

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
		case err := <-dataErr:
			runErr = err
			if runErr == nil {
				runErr = errors.New("gateway: client endpoint stopped")
			}
			break loop
		case <-checkTicker.C:
			g.checkHealth(ctx)
		case <-heartbeatTicker.C:
			g.heartbeat(ctx)
			g.flushLogs(ctx)
		}
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	cancel()
	err = server.Shutdown(shutdownCtx)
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
		log.Printf("[Info] gateway: %s registered, %s at %s", req.InstanceID, req.Workload, req.Addr)
	}

	wk.report.Workload = req.Workload
	wk.report.Revision = req.Revision
	wk.report.Addr = req.Addr
	wk.report.Capacity = req.Capacity
	wk.report.Load = req.Load
	wk.interval = time.Duration(req.HealthIntervalSeconds) * time.Second
	wk.url = "http://" + req.Addr + req.HealthPath

	var resp wire.RegisterResponse

	switch {
	case req.DeployError != "":
		wk.report.State = wire.WorkerFailed
		wk.report.DeployError = req.DeployError
		wk.pending = nil
		wk.finishedAt = time.Now()
		g.finished[req.InstanceID] = true
		log.Printf("[Warning] gateway: %s failed to deploy %s revision %s", req.InstanceID, req.Workload, req.Revision)

	case wk.report.State == wire.WorkerUpdating && wk.pending != nil && req.Revision == wk.pending.Revision:
		wk.report.State = wire.WorkerRegistering
		wk.report.ReadyAt = nil
		wk.pending = nil
		wk.failures = 0
		wk.nextCheck = time.Now()
		log.Printf("[Info] gateway: %s redeployed %s revision %s", req.InstanceID, req.Workload, req.Revision)

	case wk.report.State == wire.WorkerUpdating && wk.pending != nil && wk.report.InFlight == 0:
		resp.Deploy = wk.pending
	}

	writeJSON(w, resp)
}

func writeJSON(w http.ResponseWriter, body any) {
	w.Header().Set("Content-Type", "application/json")
	err := json.NewEncoder(w).Encode(body)
	if err != nil {
		log.Printf("[Warning] gateway: write response: %v", err)
	}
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
	case wire.WorkerRegistering, wire.WorkerReady, wire.WorkerUpdating:
		wk.report.State = wire.WorkerDraining
		wk.pending = nil
	}
}

/**
 * redeploy 让 worker 停接新活, 在途的做完后在注册回复里把新 Spec 交给 agent, 调用方要持有 mu。
 */
func (g *Gateway) redeploy(wk *worker, spec workload.Spec) {
	switch wk.report.State {
	case wire.WorkerRegistering, wire.WorkerReady, wire.WorkerUpdating:
		if wk.pending == nil || wk.pending.Revision != spec.Revision {
			log.Printf("[Info] gateway: brain asked to redeploy %s with revision %s", wk.report.InstanceID, spec.Revision)
		}
		wk.report.State = wire.WorkerUpdating
		wk.pending = &spec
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
	g.expireSessions(now)
	for id, wk := range g.workers {
		// 报给 brain 一分钟后删掉
		if !wk.finishedAt.IsZero() && now.Sub(wk.finishedAt) > time.Minute {
			delete(g.workers, id)
			continue
		}

		// 在途请求和 affinity 都走完才算排空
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
			g.wake()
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
	var load *wire.MachineLoad
	if g.sampling {
		var err error
		load, err = g.meter.Sample()
		if err != nil {
			log.Printf("[Warning] %v", err)
		}
	}

	g.mu.Lock()
	hb := wire.GatewayHeartbeat{
		Load:        load,
		ID:          g.cfg.ID,
		Driver:      g.cfg.Driver,
		Region:      g.cfg.Region,
		PublicAddr:  g.cfg.PublicAddr,
		PrivateAddr: g.cfg.PrivateAddr,
		Version:     wire.Version(),
		Workers:     []wire.WorkerReport{},
		CertSHA256:  g.certSHA256,
		Traffic:     []wire.WorkloadTraffic{},
	}
	for _, wk := range g.workers {
		report := wk.report
		report.Traffic = wk.traffic
		wk.traffic = wire.Traffic{}
		hb.Workers = append(hb.Workers, report)
	}
	for name, t := range g.traffic {
		hb.Traffic = append(hb.Traffic, wire.WorkloadTraffic{Workload: name, Traffic: t, Rejected: g.rejected[name]})
	}
	for name, n := range g.rejected {
		if _, ok := g.traffic[name]; !ok {
			hb.Traffic = append(hb.Traffic, wire.WorkloadTraffic{Workload: name, Rejected: n})
		}
	}
	g.traffic = map[string]wire.Traffic{}
	g.rejected = map[string]int{}
	g.mu.Unlock()

	sent := false
	defer func() {
		if !sent {
			g.restoreTraffic(hb)
		}
	}()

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

	sent = true

	var out wire.HeartbeatResponse
	err = json.NewDecoder(resp.Body).Decode(&out)
	if err != nil {
		log.Printf("[Warning] gateway: decode heartbeat response: %v", err)
		return
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	g.clientKeys = map[string]bool{}
	for _, k := range out.ClientKeys {
		g.clientKeys[k] = true
	}

	for _, id := range out.Drain {
		wk, ok := g.workers[id]
		if ok {
			log.Printf("[Info] gateway: brain asked to drain %s", id)
			g.drain(wk)
		}
	}

	for id, spec := range out.Redeploy {
		wk, ok := g.workers[id]
		if ok {
			g.redeploy(wk, spec)
		}
	}

	g.setPeers(out.Peers)

	if out.Keep != nil {
		go g.pruneCache(out.Keep)
	}
}

/**
 * restoreTraffic 心跳没送到时把统计放回去, 下次一起报。
 */
func (g *Gateway) restoreTraffic(hb wire.GatewayHeartbeat) {
	g.mu.Lock()
	defer g.mu.Unlock()

	for _, r := range hb.Workers {
		wk, ok := g.workers[r.InstanceID]
		if ok {
			wk.traffic.Add(r.Traffic)
		}
	}
	for _, wt := range hb.Traffic {
		t := g.traffic[wt.Workload]
		t.Add(wt.Traffic)
		g.traffic[wt.Workload] = t
		g.rejected[wt.Workload] += wt.Rejected
	}
}

/**
 * loadCert 读客户端入口的证书, 文件不在就按 public_addr 生成一张自签的。
 */
func (g *Gateway) loadCert() (tls.Certificate, error) {
	_, err := os.Stat(g.cfg.CertFile)
	if errors.Is(err, fs.ErrNotExist) {
		host, _, _ := net.SplitHostPort(g.cfg.PublicAddr)
		fingerprint, err := certs.Generate([]string{host, certs.GatewayName}, g.cfg.CertFile, g.cfg.KeyFile)
		if err != nil {
			return tls.Certificate{}, err
		}
		log.Printf("[Info] gateway: generated a certificate for %s, sha256 %s", host, fingerprint)
	}

	cert, err := tls.LoadX509KeyPair(g.cfg.CertFile, g.cfg.KeyFile)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("gateway: load certificate: %w", err)
	}
	g.certSHA256 = certs.Fingerprint(cert.Certificate[0])
	return cert, nil
}
