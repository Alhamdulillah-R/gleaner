package local

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"math"
	mrand "math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Alhamdulillah-R/gleaner/cloud"
)

func init() {
	cloud.Register("local", cloud.Driver{
		NewProvider: func(raw json.RawMessage) (cloud.Provider, error) {
			p, err := New(raw)
			if err != nil {
				return nil, err
			}
			return p, nil
		},
		NewMetadata: func() (cloud.Metadata, error) {
			m, err := NewMetadata()
			if err != nil {
				return nil, err
			}
			return m, nil
		},
	})
}

/**
 * Config 是 local driver 的配置。
 */
type Config struct {
	// 实例进程的命令行, 第一个元素是可执行文件
	Command []string `json:"command"`
	// 假报价, 给调度算法用
	PricePerHour float64 `json:"price_per_hour"`
	// 挂上回收通知到杀进程的间隔, 默认 120
	NoticeSeconds int `json:"notice_seconds"`
	// 每台实例每小时被随机回收的期望次数, 0 不随机回收
	ReclaimPerHour float64 `json:"reclaim_per_hour"`
}

type instance struct {
	info          cloud.Instance
	userData      string
	cmd           *exec.Cmd
	terminationAt time.Time
}

/**
 * Provider 把实例开成本机子进程, 并在本机提供实例 metadata。
 */
type Provider struct {
	cfg       Config
	server    *http.Server
	baseURL   string
	stop      chan struct{}
	closeOnce sync.Once
	running   sync.WaitGroup

	mu        sync.Mutex
	instances map[string]*instance
}

/**
 * New 按配置 JSON 建一个 local Provider, 同时起 metadata 服务。
 */
func New(raw json.RawMessage) (*Provider, error) {
	var cfg Config
	err := json.Unmarshal(raw, &cfg)
	if err != nil {
		return nil, fmt.Errorf("local: parse config: %w", err)
	}
	if len(cfg.Command) == 0 {
		return nil, errors.New("local: command is required")
	}
	if cfg.NoticeSeconds <= 0 {
		cfg.NoticeSeconds = 120
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("local: listen metadata: %w", err)
	}

	p := &Provider{
		cfg:       cfg,
		baseURL:   "http://" + ln.Addr().String(),
		stop:      make(chan struct{}),
		instances: map[string]*instance{},
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /{id}/{key...}", p.serveMetadata)
	p.server = &http.Server{Handler: mux}

	go func() {
		err := p.server.Serve(ln)
		if !errors.Is(err, http.ErrServerClosed) {
			log.Printf("[Error] local: metadata server stopped: %v", err)
		}
	}()

	if cfg.ReclaimPerHour > 0 {
		go p.reclaimRandomly()
	}
	return p, nil
}

func (p *Provider) Regions(ctx context.Context) ([]string, error) {
	return []string{"local"}, nil
}

/**
 * Catalog 只有一个可用区 local、一种机型 process, 规格是本机的。
 */
func (p *Provider) Catalog(ctx context.Context, region string) ([]cloud.Offering, error) {
	if region != "local" {
		return nil, fmt.Errorf("local: unknown region %q, only \"local\" exists", region)
	}

	memory, err := memoryGiB()
	if err != nil {
		return nil, err
	}

	offering := cloud.Offering{
		Region:       "local",
		Zone:         "local",
		InstanceType: "process",
		CPU:          runtime.NumCPU(),
		MemoryGiB:    math.Round(memory*10) / 10,
		Arch:         runtime.GOARCH,
		Launchable:   true,
	}
	return []cloud.Offering{offering}, nil
}

/**
 * SpotPrices 返回配置里写的价格。
 */
func (p *Provider) SpotPrices(ctx context.Context, region, instanceType string) ([]cloud.SpotPrice, error) {
	if region != "local" || instanceType != "process" {
		return nil, fmt.Errorf("local: unknown instance type %s in %s, only process in local exists", instanceType, region)
	}

	price := cloud.SpotPrice{
		Zone:         "local",
		PricePerHour: p.cfg.PricePerHour,
		Currency:     "CNY",
	}
	return []cloud.SpotPrice{price}, nil
}

/**
 * Launch 起一个子进程当作新实例。
 */
func (p *Provider) Launch(ctx context.Context, spec cloud.LaunchSpec) (cloud.Instance, error) {
	if spec.Region != "local" {
		return cloud.Instance{}, fmt.Errorf("local: unknown region %q, only \"local\" exists", spec.Region)
	}

	id := "local-" + strings.ToLower(rand.Text()[:10])

	cmd := exec.Command(p.cfg.Command[0], p.cfg.Command[1:]...)
	cmd.Env = append(os.Environ(), "GLEANER_LOCAL_METADATA="+p.baseURL+"/"+id)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	prepare(cmd)

	inst := &instance{
		info: cloud.Instance{
			ID:           id,
			Region:       "local",
			Zone:         "local",
			InstanceType: "process",
			State:        cloud.StateRunning,
			PrivateIP:    "127.0.0.1",
			LaunchedAt:   time.Now(),
			Tags:         maps.Clone(spec.Tags),
		},
		userData: spec.UserData,
		cmd:      cmd,
	}

	// 先登记再启动, 进程一起来就会读 metadata
	p.mu.Lock()
	p.instances[id] = inst
	p.mu.Unlock()

	err := cmd.Start()
	if err != nil {
		p.mu.Lock()
		delete(p.instances, id)
		p.mu.Unlock()
		return cloud.Instance{}, fmt.Errorf("local: start %s: %w", id, err)
	}

	log.Printf("[Info] local: launched %s pid=%d", id, cmd.Process.Pid)

	p.running.Add(1)
	go p.wait(inst)

	info := inst.info
	info.Tags = maps.Clone(inst.info.Tags)
	return info, nil
}

/**
 * Terminate 杀掉实例进程, 已经退出的忽略。
 */
func (p *Provider) Terminate(ctx context.Context, ids []string) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	var errs []error
	for _, id := range ids {
		inst, ok := p.instances[id]
		if !ok {
			continue
		}
		errs = append(errs, p.kill(inst))
	}
	return errors.Join(errs...)
}

/**
 * List 返回还活着、且所有 tag 都匹配的实例。
 */
func (p *Provider) List(ctx context.Context, regions []string, tags map[string]string) ([]cloud.Instance, error) {
	if !slices.Contains(regions, "local") {
		return nil, nil
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	var result []cloud.Instance
	for _, inst := range p.instances {
		matched := true
		for k, v := range tags {
			if inst.info.Tags[k] != v {
				matched = false
				break
			}
		}
		if !matched {
			continue
		}

		info := inst.info
		info.Tags = maps.Clone(inst.info.Tags)
		result = append(result, info)
	}
	return result, nil
}

/**
 * Reclaim 模拟云厂商回收: 先挂上回收通知, 提前量到了再杀进程。
 */
func (p *Provider) Reclaim(id string) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	inst, ok := p.instances[id]
	if !ok {
		return fmt.Errorf("local: unknown instance %q", id)
	}
	if !inst.terminationAt.IsZero() {
		return nil
	}

	notice := time.Duration(p.cfg.NoticeSeconds) * time.Second
	inst.terminationAt = time.Now().Add(notice)
	log.Printf("[Info] local: %s will be reclaimed at %s", id, inst.terminationAt.Format(time.RFC3339))

	time.AfterFunc(notice, func() {
		p.mu.Lock()
		defer p.mu.Unlock()

		if p.instances[id] != inst {
			return
		}
		err := p.kill(inst)
		if err != nil {
			log.Printf("[Error] local: reclaim %s: %v", id, err)
		}
	})
	return nil
}

/**
 * Close 杀掉所有实例、等进程退出, 再停 metadata 服务。
 */
func (p *Provider) Close() error {
	var errs []error
	p.closeOnce.Do(func() {
		close(p.stop)

		p.mu.Lock()
		for _, inst := range p.instances {
			errs = append(errs, p.kill(inst))
		}
		p.mu.Unlock()

		p.running.Wait()

		errs = append(errs, p.server.Close())
	})
	return errors.Join(errs...)
}

/**
 * kill 杀实例进程, 调用方要持有 mu。
 */
func (p *Provider) kill(inst *instance) error {
	if inst.info.State == cloud.StateStopping {
		return nil
	}
	inst.info.State = cloud.StateStopping

	err := killTree(inst.cmd.Process)
	if err != nil && !errors.Is(err, os.ErrProcessDone) {
		return fmt.Errorf("local: kill %s: %w", inst.info.ID, err)
	}
	return nil
}

func (p *Provider) wait(inst *instance) {
	defer p.running.Done()

	err := inst.cmd.Wait()

	p.mu.Lock()
	delete(p.instances, inst.info.ID)
	p.mu.Unlock()

	if err != nil {
		log.Printf("[Info] local: %s exited: %v", inst.info.ID, err)
		return
	}
	log.Printf("[Info] local: %s exited", inst.info.ID)
}

func (p *Provider) reclaimRandomly() {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-p.stop:
			return
		case <-ticker.C:
		}

		var ids []string
		p.mu.Lock()
		for id, inst := range p.instances {
			if inst.terminationAt.IsZero() && mrand.Float64() < p.cfg.ReclaimPerHour/60 {
				ids = append(ids, id)
			}
		}
		p.mu.Unlock()

		for _, id := range ids {
			err := p.Reclaim(id)
			if err != nil {
				log.Printf("[Warning] local: random reclaim: %v", err)
			}
		}
	}
}

func (p *Provider) serveMetadata(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	inst, found := p.instances[r.PathValue("id")]
	var body string
	if found {
		switch r.PathValue("key") {
		case "instance-id":
			body = inst.info.ID
		case "private-ip":
			body = inst.info.PrivateIP
		case "user-data":
			body = inst.userData
		case "spot/termination-time":
			if inst.terminationAt.IsZero() {
				found = false
			} else {
				body = inst.terminationAt.UTC().Format(time.RFC3339)
			}
		default:
			found = false
		}
	}
	p.mu.Unlock()

	if !found {
		http.NotFound(w, r)
		return
	}

	_, err := io.WriteString(w, body)
	if err != nil {
		log.Printf("[Warning] local: write metadata: %v", err)
	}
}
