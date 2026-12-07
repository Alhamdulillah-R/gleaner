package brain

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/Alhamdulillah-R/gleaner/certs"
	"github.com/Alhamdulillah-R/gleaner/cloud"
	"github.com/Alhamdulillah-R/gleaner/optimizer"
	"github.com/Alhamdulillah-R/gleaner/wire"
)

/**
 * Brain 是控制面: 收 gateway 心跳, 按方案开关实例, 对外提供 API。
 */
type Brain struct {
	cfg       *Config
	store     *store
	providers map[string]cloud.Provider

	subsMu sync.Mutex
	subs   map[chan Event]struct{}

	mu        sync.Mutex
	settings  Settings
	control   ControlState
	instances map[string]*tracked
	gateways  map[string]*gatewayState
	// 上次采样以来的数据面统计, 按服务和按实例
	traffic         map[trafficKey]*trafficWindow
	instanceTraffic map[string]*wire.Traffic
	lastSampleAt    time.Time
	plan            optimizer.Plan
	planAt          time.Time
	recoveries      []*pendingRecovery
	rollout         bool
	alerts          map[string]Alert
	// 从控制台导入的 gateway, 按 gateway ID
	imported map[string]*importedGateway
	// 正在换下来的 gateway, 导入的和配置文件起的都可以, 存在 kv 的 gateway_draining 里
	draining map[string]bool
	// 已经报过 gateway.drained 的
	drainedAnnounced map[string]bool
	regionJobs       map[string]*regionJob
	// 做镜像时发给临时机的 gleaner, 按平台
	binaries map[string]binaryFile
	// 按 "地域/可用区/机型"
	launchBackoff map[string]*launchBackoff
	// 按服务名, 当前版本部署失败过就不再开机和重新部署
	deployFailures map[string]*DeployFailure
	// 上传的文件, 按文件名, 内容按 sha256 存在 artifactDir 下
	artifacts   map[string]Artifact
	artifactDir string
	// 从镜像仓库导入的任务, 按文件名留最近一次
	imports map[string]*importJob
	// 实例的运行日志, 按实例, 文件在 logDir 下, 锁在 mu 之后拿
	logMu  sync.Mutex
	logs   map[string]*instanceLog
	logDir string
	// 机型目录和 spot 价, 按 driver
	markets map[string]*market
}

/**
 * tracked 是内存里一台没释放的实例。
 */
type tracked struct {
	Instance
	// 要 gateway 排空它
	drainRequested bool
	// 排空完成后作为释放原因
	drainReason string
	// 已经发起释放, 等云厂商返回
	terminating bool
	// 上次释放失败, 下一轮按这个原因重试
	terminateRetry string
	// 正在原地换上的服务版本和开始的时间
	redeployTo string
	redeployAt time.Time
}

type gatewayState struct {
	Gateway
	lastHeartbeat time.Time
	workers       map[string]wire.WorkerReport
	// 连续超过告警线和连续回落的心跳次数, 按 cpu / memory / bandwidth
	hot  map[string]int
	cool map[string]int
	// 上次采样以来每次心跳的负载加起来, 采样时取平均
	loadSum   wire.MachineLoad
	loadCount int
}

type trafficKey struct {
	region   string
	workload string
	gateway  string
}

/**
 * trafficWindow 是上次采样以来一个服务在一个 gateway 上的请求统计。
 */
type trafficWindow struct {
	traffic  wire.Traffic
	rejected int
}

type pendingRecovery struct {
	Recovery
	workload string
	region   string
}

/**
 * New 打开数据库、连上各家云, 恢复上次的状态。
 */
func New(ctx context.Context, cfg *Config) (*Brain, error) {
	st, err := openStore(cfg.Database)
	if err != nil {
		return nil, err
	}

	b := &Brain{
		cfg:              cfg,
		store:            st,
		providers:        map[string]cloud.Provider{},
		subs:             map[chan Event]struct{}{},
		instances:        map[string]*tracked{},
		gateways:         map[string]*gatewayState{},
		traffic:          map[trafficKey]*trafficWindow{},
		instanceTraffic:  map[string]*wire.Traffic{},
		lastSampleAt:     time.Now(),
		alerts:           map[string]Alert{},
		imported:         map[string]*importedGateway{},
		draining:         map[string]bool{},
		drainedAnnounced: map[string]bool{},
		regionJobs:       map[string]*regionJob{},

		launchBackoff:  map[string]*launchBackoff{},
		deployFailures: map[string]*DeployFailure{},
		markets:        map[string]*market{},
	}

	b.binaries, err = loadBinaries(cfg.Binaries)
	if err != nil {
		return nil, errors.Join(err, st.close())
	}

	b.artifacts = map[string]Artifact{}
	b.imports = map[string]*importJob{}
	b.artifactDir = cfg.ArtifactDir
	if b.artifactDir == "" {
		b.artifactDir = filepath.Join(filepath.Dir(cfg.Database), "artifacts")
	}
	err = b.loadArtifacts(ctx)
	if err != nil {
		return nil, errors.Join(err, st.close())
	}

	gws, err := st.gatewayRecords(ctx)
	if err != nil {
		return nil, errors.Join(err, st.close())
	}
	for _, g := range gws {
		b.imported[g.ID] = &g
	}
	raw, found, err := st.getKV(ctx, "gateway_draining")
	if err != nil {
		return nil, errors.Join(err, st.close())
	}
	if found {
		var ids []string
		err = json.Unmarshal([]byte(raw), &ids)
		if err != nil {
			return nil, errors.Join(fmt.Errorf("brain: decode gateway_draining: %w", err), st.close())
		}
		for _, id := range ids {
			b.draining[id] = true
		}
	}

	for name, raw := range cfg.Drivers {
		p, err := cloud.OpenProvider(name, raw)
		if err != nil {
			return nil, errors.Join(err, b.closeProviders(), st.close())
		}
		b.providers[name] = p
	}
	b.startMarkets()

	settings, found, err := st.latestSettings(ctx)
	if err != nil {
		return nil, errors.Join(err, b.closeProviders(), st.close())
	}
	if !found {
		err = validateSettings(cfg.Settings, b.driverNames())
		if err != nil {
			return nil, errors.Join(fmt.Errorf("brain: settings in config: %w", err), b.closeProviders(), st.close())
		}

		settings = Settings{SettingsBody: cfg.Settings, Version: 1}
		err = st.saveSettings(ctx, settings, "config", []SettingsChange{})
		if err != nil {
			return nil, errors.Join(err, b.closeProviders(), st.close())
		}
	}
	fillEmpty(&settings.SettingsBody)
	b.settings = settings

	raw, found, err = st.getKV(ctx, "control")
	if err != nil {
		return nil, errors.Join(err, b.closeProviders(), st.close())
	}
	if found {
		err = json.Unmarshal([]byte(raw), &b.control)
		if err != nil {
			return nil, errors.Join(fmt.Errorf("brain: decode control state: %w", err), b.closeProviders(), st.close())
		}
	}

	alive, err := st.instancesAlive(ctx)
	if err != nil {
		return nil, errors.Join(err, b.closeProviders(), st.close())
	}
	for _, inst := range alive {
		b.instances[inst.ID] = &tracked{Instance: inst}
	}

	b.logs = map[string]*instanceLog{}
	b.logDir = cfg.LogDir
	if b.logDir == "" {
		b.logDir = filepath.Join(filepath.Dir(cfg.Database), "logs")
	}
	err = os.MkdirAll(b.logDir, 0o700)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("brain: create log dir: %w", err), b.closeProviders(), st.close())
	}
	err = b.removeOrphanLogs()
	if err != nil {
		return nil, errors.Join(err, b.closeProviders(), st.close())
	}

	log.Printf("[Info] brain: settings v%d, %d live instances, %d imported gateways, drivers %v (building networks and images: %v)", settings.Version, len(alive), len(b.imported), b.driverNames(), b.managedDrivers())
	return b, nil
}

/**
 * Run 起 API 服务和对账循环, ctx 结束时收尾退出。
 */
func (b *Brain) Run(ctx context.Context) error {
	server := &http.Server{
		Addr:              b.cfg.Listen,
		Handler:           b.routes(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	serveErr := make(chan error, 1)
	if b.cfg.TLS != nil {
		fingerprint, err := certs.FileFingerprint(b.cfg.TLS.CertFile)
		if err != nil {
			return err
		}

		go func() {
			log.Printf("[Info] brain: listening on https://%s, certificate sha256 %s", b.cfg.Listen, fingerprint)
			serveErr <- server.ListenAndServeTLS(b.cfg.TLS.CertFile, b.cfg.TLS.KeyFile)
		}()
	} else {
		go func() {
			log.Printf("[Info] brain: listening on http://%s", b.cfg.Listen)
			serveErr <- server.ListenAndServe()
		}()
	}

	go b.notify(ctx)
	b.reconcile(ctx)

	reconcileTicker := time.NewTicker(10 * time.Second)
	defer reconcileTicker.Stop()
	sampleTicker := time.NewTicker(time.Minute)
	defer sampleTicker.Stop()

	var runErr error
loop:
	for {
		select {
		case <-ctx.Done():
			break loop
		case err := <-serveErr:
			runErr = fmt.Errorf("brain: api server: %w", err)
			break loop
		case <-reconcileTicker.C:
			b.reconcile(ctx)
		case <-sampleTicker.C:
			b.sample(ctx)
			b.purgeOld(ctx)
		}
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := server.Shutdown(shutdownCtx)
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		runErr = errors.Join(runErr, fmt.Errorf("brain: shutdown api: %w", err))
	}
	return errors.Join(runErr, b.closeProviders(), b.store.close())
}

func (b *Brain) closeProviders() error {
	var errs []error
	for name, p := range b.providers {
		err := p.Close()
		if err != nil {
			errs = append(errs, fmt.Errorf("brain: close driver %s: %w", name, err))
		}
	}
	return errors.Join(errs...)
}

func (b *Brain) driverNames() []string {
	names := make([]string, 0, len(b.cfg.Drivers))
	for name := range b.cfg.Drivers {
		names = append(names, name)
	}
	return names
}

/**
 * managedDrivers 是能自己建网络、做镜像、查实例的 driver, brain 给它们的地域准备网络和 worker 镜像, 也只有它们能导入 gateway。
 */
func (b *Brain) managedDrivers() []string {
	var names []string
	for name, p := range b.providers {
		_, network := p.(cloud.NetworkProvisioner)
		_, images := p.(cloud.ImageBuilder)
		_, instances := p.(cloud.InstanceManager)
		if network && images && instances {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names
}

/**
 * emit 写入事件并推给所有订阅者, 写库失败只记日志。
 */
func (b *Brain) emit(e Event) {
	if e.At.IsZero() {
		e.At = time.Now().UTC()
	}
	if e.Severity == "" {
		e.Severity = "info"
	}
	if e.Data == nil {
		e.Data = json.RawMessage("{}")
	}

	err := b.store.insertEvent(context.Background(), &e)
	if err != nil {
		log.Printf("[Error] brain: %v", err)
		return
	}
	log.Printf("[Info] event %s %s: %s", e.ID, e.Type, e.Message)

	b.subsMu.Lock()
	defer b.subsMu.Unlock()

	for ch := range b.subs {
		select {
		case ch <- e:
		default:
			// 跟不上的订阅者直接断开, 它会带 Last-Event-ID 重连补齐
			close(ch)
			delete(b.subs, ch)
		}
	}
}

/**
 * subscribe 订阅之后的事件, channel 被关闭表示该重连了。
 */
func (b *Brain) subscribe() (<-chan Event, func()) {
	ch := make(chan Event, 256)

	b.subsMu.Lock()
	b.subs[ch] = struct{}{}
	b.subsMu.Unlock()

	cancel := func() {
		b.subsMu.Lock()
		defer b.subsMu.Unlock()

		if _, ok := b.subs[ch]; ok {
			close(ch)
			delete(b.subs, ch)
		}
	}
	return ch, cancel
}

/**
 * raiseAlert 挂一条告警, 同 ID 已在时保留最早的 since。
 */
func (b *Brain) raiseAlert(a Alert) {
	if prev, ok := b.alerts[a.ID]; ok {
		a.Since = prev.Since
	} else {
		a.Since = time.Now().UTC()
	}
	b.alerts[a.ID] = a
}

func (b *Brain) clearAlert(id string) {
	delete(b.alerts, id)
}

/**
 * saveInstance 落库一台实例, 调用方要持有 mu。
 */
func (b *Brain) saveInstance(t *tracked) {
	err := b.store.saveInstance(context.Background(), t.Instance)
	if err != nil {
		log.Printf("[Error] brain: %v", err)
	}
}

/**
 * markTerminated 把实例记成已释放并移出内存, 调用方要持有 mu。
 */
func (b *Brain) markTerminated(t *tracked, reason string) {
	now := time.Now().UTC()
	t.State = StateTerminated
	t.TerminatedAt = &now
	t.TerminationReason = reason
	b.saveInstance(t)
	delete(b.instances, t.ID)
	b.removeLogs(t.ID)

	b.emit(Event{
		Type:       "instance.terminated",
		Region:     t.Region,
		Workload:   t.Workload,
		InstanceID: t.ID,
		GatewayID:  t.GatewayID,
		Message:    fmt.Sprintf("Instance %s released (%s).", t.ID, reason),
		Data:       mustJSON(map[string]string{"reason": reason}),
	})
}

func mustJSON(v any) json.RawMessage {
	raw, err := json.Marshal(v)
	if err != nil {
		panic(fmt.Sprintf("brain: encode %T: %v", v, err))
	}
	return raw
}
