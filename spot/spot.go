package spot

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Alhamdulillah-R/gleaner/cloud"
	"github.com/Alhamdulillah-R/gleaner/cloud/alicloud"
	"golang.org/x/crypto/ssh"
)

// ==========================================================================
// slot 实例、持久盘和快照都带 kindTag, 值分别是 slot / volume
const kindTag = "gleaner-spot"
const slotTag = "gleaner-slot"
const volumeTag = "gleaner-volume"
const priceTag = "gleaner-price"
const ownerTag = "gleaner-owner"
const osTag = "gleaner-os"
const gpuTag = "gleaner-gpu"
const passwordTag = "gleaner-password"
const protectTag = "gleaner-protect"
const servicesTag = "gleaner-services"

// slot 的 sshd 同时听 22 和 443, claudius Pod 出口会断目标端口 22
const sshPort = 443

// Windows 远程桌面, 只对 relay_cidrs 开
const rdpPort = 3389

// ==========================================================================

/**
 * Service 给调用方开、续、删临时 spot 机器, 管它们的持久盘。
 */
type Service struct {
	cfg   *Config
	cloud *alicloud.Provider

	// 检查上限和开机要串行, 不然两个并发请求会一起越过上限
	launchMu sync.Mutex

	mu       sync.Mutex
	catalogs map[string]cachedCatalog
	prices   map[string]cachedPrices
	images   map[string]cachedImage
	// 地域/机型/镜像 -> 镜像每小时另收的费用 (Windows 授权)
	licenses    map[string]float64
	volumeLocks map[string]*sync.Mutex
	jobs        map[string]*job

	// gleaner 自己登录 slot 的密钥, 公钥放进每台 slot
	signer    ssh.Signer
	publicKey string

	// 按 slot 名, 反向接服务的 ssh 连接; tunnelMu 让同一时间只有一处在建连接
	tunnels  map[string]*tunnel
	tunnelMu sync.Mutex
}

type cachedCatalog struct {
	offerings []cloud.Offering
	at        time.Time
}

type cachedPrices struct {
	prices []cloud.SpotPrice
	at     time.Time
}

type cachedImage struct {
	id string
	at time.Time
}

/**
 * QuoteRequest 是要找的机器规格, 零值字段不做限制。
 */
type QuoteRequest struct {
	Region       string
	CPU          int
	MemoryGiB    float64
	Arch         string
	InstanceType string
	Zone         string
	// 要挂持久盘, 只要支持 volume_category 的机型
	Volume bool
	// linux (默认) 或 windows
	OS string
	// 只要带显卡的机型; 为 false 时不给显卡机型, 除非 InstanceType 点名
	GPU bool
	// 开机后 1 小时内不被回收, 贵一成多
	Protect bool
	// 不要的机型, job 换机时避开刚被回收的
	ExcludeTypes []string
	// 中断率上限 (0~1), 0 表示不限; 设了上限时不给查不到中断率的
	MaxInterruptionRate float64
}

/**
 * Quote 是一种机型在一个可用区的当前 spot 报价。
 */
type Quote struct {
	Region       string  `json:"region"`
	Zone         string  `json:"zone"`
	InstanceType string  `json:"instance_type"`
	CPU          int     `json:"cpu"`
	MemoryGiB    float64 `json:"memory_gib"`
	Arch         string  `json:"arch"`
	FamilyLevel  string  `json:"family_level"`
	OS           string  `json:"os"`
	GPU          string  `json:"gpu,omitempty"`
	Protected    bool    `json:"protected"`
	// spot 价加上镜像另收的授权费
	PricePerHour     float64  `json:"price_per_hour"`
	Currency         string   `json:"currency"`
	InterruptionRate *float64 `json:"interruption_rate,omitempty"`
}

/**
 * CreateRequest 是开一台 slot 的参数。
 */
type CreateRequest struct {
	QuoteRequest
	TTLMinutes int
	// 持久盘名, 空表示不挂
	Volume string
	// 持久盘还不存在时新建的大小
	VolumeGiB int
	// 除配置里的 authorized_keys 外再放进去的公钥
	SSHKeys []string
	// 谁开的, 只记在 tag 上
	Owner string
	// 要在 slot 的 127.0.0.1 上接通的服务, 名字是配置里 services 的
	Services []string
}

/**
 * SlotView 是返回给调用方的一台 slot。
 */
type SlotView struct {
	Name         string    `json:"name"`
	ID           string    `json:"id"`
	Region       string    `json:"region"`
	Zone         string    `json:"zone"`
	InstanceType string    `json:"instance_type"`
	CPU          int       `json:"cpu"`
	MemoryGiB    float64   `json:"memory_gib"`
	Status       string    `json:"status"`
	PublicIP     string    `json:"public_ip"`
	PrivateIP    string    `json:"private_ip"`
	SSHPort      int       `json:"ssh_port"`
	SSHUser      string    `json:"ssh_user"`
	PricePerHour float64   `json:"price_per_hour"`
	CreatedAt    time.Time `json:"created_at"`
	ReleaseAt    time.Time `json:"release_at"`
	// 保护期结束时间, 之前不会被回收; 不带保护期为空
	ProtectedUntil time.Time `json:"protected_until,omitzero"`
	// 云厂商已发出回收通知, 几分钟内会被收走
	Reclaiming bool   `json:"reclaiming"`
	Volume     string `json:"volume,omitempty"`
	Owner      string `json:"owner,omitempty"`
	OS         string `json:"os"`
	GPU        string `json:"gpu,omitempty"`
	// Windows 远程桌面: 用户 Administrator, 经 CONNECT <name>:3389 中转连
	RDPPort  int    `json:"rdp_port,omitempty"`
	Password string `json:"password,omitempty"`
	// 服务名 -> slot 上 127.0.0.1 的端口, 经 gleaner 接到集群里的服务
	Services map[string]int `json:"services,omitempty"`
}

/**
 * New 建好 alicloud provider, 给每个地域的安全组放开 ssh 端口。
 */
func New(ctx context.Context, cfg *Config) (*Service, error) {
	provider, err := alicloud.New(cfg.Alicloud)
	if err != nil {
		return nil, err
	}

	for _, region := range cfg.Regions {
		_, err = provider.EnsureNetwork(ctx, region, []int{22, sshPort})
		if err != nil {
			return nil, fmt.Errorf("spot: network of %s: %w", region, err)
		}
		if cfg.WindowsImageFamily != "" {
			err = provider.AllowFrom(ctx, region, []int{rdpPort}, cfg.RelayCIDRs)
			if err != nil {
				return nil, fmt.Errorf("spot: remote desktop rule of %s: %w", region, err)
			}
		}
	}

	signer, publicKey, err := sshKey(cfg.Token)
	if err != nil {
		return nil, fmt.Errorf("spot: ssh key: %w", err)
	}

	s := &Service{
		cfg:         cfg,
		cloud:       provider,
		catalogs:    map[string]cachedCatalog{},
		prices:      map[string]cachedPrices{},
		images:      map[string]cachedImage{},
		licenses:    map[string]float64{},
		volumeLocks: map[string]*sync.Mutex{},
		jobs:        map[string]*job{},
		signer:      signer,
		publicKey:   publicKey,
		tunnels:     map[string]*tunnel{},
	}
	return s, nil
}

/**
 * region 校验地域, 空串换成默认地域。
 */
func (s *Service) region(region string) (string, error) {
	if region == "" {
		return s.cfg.Regions[0], nil
	}
	if !slices.Contains(s.cfg.Regions, region) {
		return "", fmt.Errorf("region %s is not enabled, enabled: %v", region, s.cfg.Regions)
	}
	return region, nil
}

/**
 * Quote 按规格找最便宜的几个机型和可用区, 只查价不开机。
 */
func (s *Service) Quote(ctx context.Context, req QuoteRequest) ([]Quote, error) {
	region, err := s.region(req.Region)
	if err != nil {
		return nil, err
	}
	duration := spotDuration(req.Protect)
	offerings, err := s.catalog(ctx, region, duration)
	if err != nil {
		return nil, err
	}

	osName, image, err := s.osImage(ctx, region, req.OS)
	if err != nil {
		return nil, err
	}

	arch := req.Arch
	if arch == "" {
		arch = "amd64"
	}
	if osName == "windows" && arch != "amd64" {
		return nil, errors.New("windows slots are amd64 only")
	}

	// 1G 以下的机型开机后很快就没了响应, Windows 带桌面 4G 以下太卡, 点名要才给
	minMemory := 1.0
	if osName == "windows" {
		minMemory = 4
	}

	// 先按规格筛, 同一机型的多个可用区放在一起
	byType := map[string][]cloud.Offering{}
	for _, off := range offerings {
		if !off.Launchable || off.Arch != arch || off.FamilyLevel == "credit_entry" {
			continue
		}
		if off.CPU < req.CPU || off.MemoryGiB < req.MemoryGiB {
			continue
		}
		if req.InstanceType != "" && off.InstanceType != req.InstanceType {
			continue
		}
		if slices.Contains(req.ExcludeTypes, off.InstanceType) {
			continue
		}
		if req.InstanceType == "" && off.MemoryGiB < minMemory {
			continue
		}
		if req.InstanceType == "" && (off.GPU != "") != req.GPU {
			continue
		}
		if req.Zone != "" && off.Zone != req.Zone {
			continue
		}
		if req.MaxInterruptionRate > 0 && (off.InterruptionRate == nil || *off.InterruptionRate > req.MaxInterruptionRate) {
			continue
		}
		byType[off.InstanceType] = append(byType[off.InstanceType], off)
	}
	if len(byType) == 0 {
		return nil, fmt.Errorf("no spot instance type in %s has at least %d cpu and %g GiB memory", region, req.CPU, req.MemoryGiB)
	}

	// 只给规格最贴近的十几种查价, 查价接口每个地域每分钟限 500 次
	types := make([]cloud.Offering, 0, len(byType))
	for _, offs := range byType {
		types = append(types, offs[0])
	}
	slices.SortFunc(types, func(a, b cloud.Offering) int {
		return cmp.Or(
			cmp.Compare(a.CPU, b.CPU),
			cmp.Compare(a.MemoryGiB, b.MemoryGiB),
			cmp.Compare(a.InstanceType, b.InstanceType),
		)
	})
	if len(types) > 15 {
		types = types[:15]
	}

	var quotes []Quote
	for _, t := range types {
		prices, err := s.spotPrices(ctx, region, t.InstanceType, duration)
		if err != nil {
			return nil, err
		}

		for _, off := range byType[t.InstanceType] {
			idx := slices.IndexFunc(prices, func(p cloud.SpotPrice) bool { return p.Zone == off.Zone })
			if idx < 0 {
				continue
			}
			ok, err := s.cloud.SystemDiskSupported(ctx, region, off.Zone, off.InstanceType)
			if err != nil {
				return nil, err
			}
			if !ok {
				continue
			}
			if req.Volume {
				ok, err := s.cloud.DataDiskSupported(ctx, region, off.Zone, off.InstanceType, s.cfg.VolumeCategory)
				if err != nil {
					return nil, err
				}
				if !ok {
					continue
				}
			}
			license := 0.0
			if osName == "windows" {
				price, ok, err := s.license(ctx, region, off.Zone, off.InstanceType, image, duration)
				if err != nil {
					return nil, err
				}
				if !ok {
					continue
				}
				license = price
			}

			quotes = append(quotes, Quote{
				Region:           region,
				Zone:             off.Zone,
				InstanceType:     off.InstanceType,
				CPU:              off.CPU,
				MemoryGiB:        off.MemoryGiB,
				Arch:             off.Arch,
				FamilyLevel:      off.FamilyLevel,
				OS:               osName,
				GPU:              off.GPU,
				Protected:        req.Protect,
				PricePerHour:     prices[idx].PricePerHour + license,
				Currency:         prices[idx].Currency,
				InterruptionRate: off.InterruptionRate,
			})
		}
	}
	if len(quotes) == 0 {
		return nil, fmt.Errorf("no priced spot offering in %s matches the request", region)
	}

	slices.SortFunc(quotes, func(a, b Quote) int {
		return cmp.Or(
			cmp.Compare(a.PricePerHour, b.PricePerHour),
			cmp.Compare(a.CPU, b.CPU),
			cmp.Compare(a.Zone, b.Zone),
		)
	})
	if len(quotes) > 8 {
		quotes = quotes[:8]
	}
	return quotes, nil
}

/**
 * spotDuration 把 protect 换成阿里云的保护期小时数。
 */
func spotDuration(protect bool) int {
	if protect {
		return 1
	}
	return 0
}

/**
 * catalog 返回地域里在售的 spot 机型, 带不带保护期的库存分开, 缓存 10 分钟。
 */
func (s *Service) catalog(ctx context.Context, region string, duration int) ([]cloud.Offering, error) {
	key := region + "/" + strconv.Itoa(duration)
	s.mu.Lock()
	cached, ok := s.catalogs[key]
	s.mu.Unlock()
	if ok && time.Since(cached.at) < 10*time.Minute {
		return cached.offerings, nil
	}

	offerings, err := s.cloud.CatalogWithGPU(ctx, region, duration)
	if err != nil {
		return nil, err
	}

	s.mu.Lock()
	s.catalogs[key] = cachedCatalog{offerings: offerings, at: time.Now()}
	s.mu.Unlock()
	return offerings, nil
}

/**
 * spotPrices 返回一种机型各可用区的 spot 价, 带不带保护期分开, 缓存 2 分钟。
 */
func (s *Service) spotPrices(ctx context.Context, region, instanceType string, duration int) ([]cloud.SpotPrice, error) {
	key := region + "/" + instanceType + "/" + strconv.Itoa(duration)
	s.mu.Lock()
	cached, ok := s.prices[key]
	s.mu.Unlock()
	if ok && time.Since(cached.at) < 2*time.Minute {
		return cached.prices, nil
	}

	prices, err := s.cloud.SpotPricesFor(ctx, region, instanceType, duration)
	if err != nil {
		return nil, err
	}

	s.mu.Lock()
	s.prices[key] = cachedPrices{prices: prices, at: time.Now()}
	s.mu.Unlock()
	return prices, nil
}

/**
 * osImage 校验系统 (空串当 linux), 返回地域里对应镜像族的最新镜像, 缓存一天。
 */
func (s *Service) osImage(ctx context.Context, region, osName string) (string, string, error) {
	family := s.cfg.ImageFamily
	switch osName {
	case "", "linux":
		osName = "linux"
	case "windows":
		if s.cfg.WindowsImageFamily == "" {
			return "", "", errors.New("windows slots are not enabled, set windows_image_family in the config")
		}
		family = s.cfg.WindowsImageFamily
	default:
		return "", "", fmt.Errorf("os must be linux or windows, got %q", osName)
	}

	key := region + "/" + osName
	s.mu.Lock()
	cached, ok := s.images[key]
	s.mu.Unlock()
	if ok && time.Since(cached.at) < 24*time.Hour {
		return osName, cached.id, nil
	}

	id, err := s.cloud.ImageFromFamily(ctx, region, family)
	if err != nil {
		return "", "", err
	}

	s.mu.Lock()
	s.images[key] = cachedImage{id: id, at: time.Now()}
	s.mu.Unlock()
	return osName, id, nil
}

/**
 * license 返回镜像在机型上每小时另收的授权费, 查到的一直缓存; 机型在这个可用区开不了时 ok 为 false。
 */
func (s *Service) license(ctx context.Context, region, zone, instanceType, image string, duration int) (float64, bool, error) {
	key := region + "/" + instanceType + "/" + image + "/" + strconv.Itoa(duration)
	s.mu.Lock()
	cached, ok := s.licenses[key]
	s.mu.Unlock()
	if ok {
		return cached, true, nil
	}

	price, ok, err := s.cloud.ImagePrice(ctx, region, zone, instanceType, image, duration)
	if err != nil || !ok {
		return 0, ok, err
	}

	s.mu.Lock()
	s.licenses[key] = price
	s.mu.Unlock()
	return price, true, nil
}

/**
 * List 列出所有地域里还活着的 slot。
 */
func (s *Service) List(ctx context.Context) ([]SlotView, error) {
	views := []SlotView{}
	for _, region := range s.cfg.Regions {
		slots, err := s.cloud.ListSlots(ctx, region, map[string]string{kindTag: "slot"})
		if err != nil {
			return nil, err
		}
		for _, slot := range slots {
			views = append(views, toView(slot))
		}
	}

	slices.SortFunc(views, func(a, b SlotView) int {
		return a.CreatedAt.Compare(b.CreatedAt)
	})
	return views, nil
}

func toView(slot alicloud.Slot) SlotView {
	// tag 是开机时自己写的, 解析不了就当 0
	price, _ := strconv.ParseFloat(slot.Tags[priceTag], 64)

	view := SlotView{
		Name:         slot.Tags[slotTag],
		ID:           slot.ID,
		Region:       slot.Region,
		Zone:         slot.Zone,
		InstanceType: slot.InstanceType,
		CPU:          slot.CPU,
		MemoryGiB:    slot.MemoryGiB,
		Status:       slot.Status,
		PublicIP:     slot.PublicIP,
		PrivateIP:    slot.PrivateIP,
		SSHPort:      sshPort,
		SSHUser:      "root",
		PricePerHour: price,
		CreatedAt:    slot.CreatedAt,
		ReleaseAt:    slot.ReleaseAt,
		Reclaiming:   slot.Reclaiming,
		Volume:       slot.Tags[volumeTag],
		Owner:        slot.Tags[ownerTag],
		OS:           "linux",
		GPU:          slot.Tags[gpuTag],
		Services:     parseServices(slot.Tags[servicesTag]),
	}
	if slot.Tags[protectTag] == "1" {
		view.ProtectedUntil = slot.CreatedAt.Add(time.Hour)
	}
	if slot.Tags[osTag] == "windows" {
		view.OS = "windows"
		view.SSHUser = "Administrator"
		view.RDPPort = rdpPort
		view.Password = slot.Tags[passwordTag]
	}
	return view
}

/**
 * find 按名字找一台活着的 slot。
 */
func (s *Service) find(ctx context.Context, name string) (alicloud.Slot, error) {
	for _, region := range s.cfg.Regions {
		slots, err := s.cloud.ListSlots(ctx, region, map[string]string{kindTag: "slot", slotTag: name})
		if err != nil {
			return alicloud.Slot{}, err
		}
		if len(slots) > 0 {
			return slots[0], nil
		}
	}
	return alicloud.Slot{}, fmt.Errorf("slot %s not found", name)
}

/**
 * Create 按规格开最便宜的一台 slot, 等到 ssh 端口能连上、要的服务都接通才返回。
 */
func (s *Service) Create(ctx context.Context, req CreateRequest) (SlotView, error) {
	// Windows 带显卡要七八分钟, 调用方等不及断开了也要开完, 之后从 list_slots 找到它
	ctx = context.WithoutCancel(ctx)

	_, err := s.servicesTagValue(req.Services)
	if err != nil {
		return SlotView{}, err
	}

	slot, err := s.createSlot(ctx, req)
	if err != nil || len(req.Services) == 0 {
		return slot, err
	}

	err = s.openTunnel(slot, false)
	if err != nil {
		dropErr := s.Drop(ctx, slot.Name)
		if dropErr != nil {
			log.Printf("[Error] slot %s: drop after its services failed: %v", slot.Name, dropErr)
		}
		return SlotView{}, fmt.Errorf("slot %s: services: %w", slot.Name, err)
	}
	return slot, nil
}

/**
 * createSlot 开机部分: 有盘先备好盘, 再开最便宜的一台。
 */
func (s *Service) createSlot(ctx context.Context, req CreateRequest) (SlotView, error) {
	region, err := s.region(req.Region)
	if err != nil {
		return SlotView{}, err
	}
	req.Region = region

	ttl := req.TTLMinutes
	if ttl == 0 {
		ttl = s.cfg.DefaultTTLMinutes
	}
	if ttl < 60 || ttl > s.cfg.MaxTTLMinutes {
		return SlotView{}, fmt.Errorf("ttl_minutes must be between 60 and %d", s.cfg.MaxTTLMinutes)
	}

	keys := append(slices.Clone(s.cfg.AuthorizedKeys), req.SSHKeys...)
	if len(keys) == 0 {
		return SlotView{}, errors.New("no ssh public key: pass ssh_public_key or set authorized_keys in the config")
	}
	keys = append(keys, s.publicKey)

	name := "slot-" + strings.ToLower(rand.Text()[:6])

	if req.Volume == "" {
		quotes, err := s.Quote(ctx, req.QuoteRequest)
		if err != nil {
			return SlotView{}, err
		}
		return s.launch(ctx, name, req, quotes[0], ttl, keys, "")
	}

	lock := s.volumeLock(req.Volume)
	lock.Lock()
	defer lock.Unlock()

	quote, diskID, err := s.prepareVolume(ctx, name, req)
	if err != nil {
		return SlotView{}, err
	}
	return s.launch(ctx, name, req, quote, ttl, keys, diskID)
}

/**
 * launch 检查上限后开机, 等它跑起来、挂好盘、ssh 能连; 中途失败就把机器删掉。
 */
func (s *Service) launch(ctx context.Context, name string, req CreateRequest, quote Quote, ttl int, keys []string, diskID string) (SlotView, error) {
	osName, image, err := s.osImage(ctx, req.Region, req.OS)
	if err != nil {
		return SlotView{}, err
	}

	tags := map[string]string{
		kindTag:    "slot",
		slotTag:    name,
		priceTag:   strconv.FormatFloat(quote.PricePerHour, 'f', -1, 64),
		osTag:      osName,
		protectTag: strconv.Itoa(spotDuration(quote.Protected)),
	}
	if req.Volume != "" {
		tags[volumeTag] = req.Volume
	}
	if req.Owner != "" {
		tags[ownerTag] = req.Owner
	}
	if quote.GPU != "" {
		tags[gpuTag] = quote.GPU
	}
	if len(req.Services) > 0 {
		// Create 已经校验过
		tags[servicesTag], _ = s.servicesTagValue(req.Services)
	}

	spec := alicloud.SlotSpec{
		Name:          name,
		Region:        req.Region,
		Zone:          quote.Zone,
		InstanceType:  quote.InstanceType,
		ImageID:       image,
		BandwidthMbps: s.cfg.BandwidthMbps,
		ReleaseAt:     time.Now().Add(time.Duration(ttl) * time.Minute),
		Tags:          tags,

		SpotDurationHours: spotDuration(quote.Protected),
	}

	// Windows 不走 UserData, 跑起来以后用云助手装 sshd 和显卡驱动
	setup := ""
	if osName == "windows" {
		// 阿里云要求大写、小写、数字、符号里至少三种
		spec.Password = "Gl-" + strings.ToLower(rand.Text()[:8]) + rand.Text()[:8] + "9"
		spec.SystemDiskGiB = 60
		tags[passwordTag] = spec.Password
		setup = windowsSetup(keys, quote, diskID)
	} else {
		spec.UserData = bootScript(keys, diskID)
	}

	id, err := s.launchWithinLimits(ctx, spec, quote.PricePerHour)
	if err != nil {
		return SlotView{}, err
	}
	log.Printf("[Info] slot %s launched as %s, %s in %s at %g/h", name, id, quote.InstanceType, quote.Zone, quote.PricePerHour)

	slot, err := s.waitReady(ctx, name, diskID, setup, quote.GPU != "")
	if err != nil {
		// 开出来却用不了的机器不留着计费
		delErr := s.cloud.DeleteSlot(context.WithoutCancel(ctx), req.Region, id)
		if delErr != nil {
			log.Printf("[Error] slot %s (%s) failed and could not be deleted: %v", name, id, delErr)
		}
		return SlotView{}, fmt.Errorf("slot %s (%s): %w", name, id, err)
	}
	return toView(slot), nil
}

/**
 * launchWithinLimits 在台数和每小时花费上限内开一台, 返回实例 ID。
 */
func (s *Service) launchWithinLimits(ctx context.Context, spec alicloud.SlotSpec, price float64) (string, error) {
	s.launchMu.Lock()
	defer s.launchMu.Unlock()

	slots, err := s.List(ctx)
	if err != nil {
		return "", err
	}
	if len(slots) >= s.cfg.MaxSlots {
		return "", fmt.Errorf("already %d slots alive, the limit is %d; drop one first", len(slots), s.cfg.MaxSlots)
	}

	spend := price
	for _, slot := range slots {
		spend += slot.PricePerHour
	}
	if spend > s.cfg.MaxSpendPerHour {
		return "", fmt.Errorf("spend would be %.4f/h with this slot, the limit is %g/h", spend, s.cfg.MaxSpendPerHour)
	}

	return s.cloud.LaunchSlot(ctx, spec)
}

/**
 * waitReady 等 slot 跑起来, 有盘就挂上, 有 setup 就用云助手跑 (reboot 时跑完重启), 再等 ssh 端口能连。
 */
func (s *Service) waitReady(ctx context.Context, name, diskID, setup string, reboot bool) (alicloud.Slot, error) {
	var slot alicloud.Slot
	err := poll(ctx, 3*time.Second, 5*time.Minute, func() (bool, error) {
		found, err := s.find(ctx, name)
		if err != nil {
			return false, err
		}
		slot = found
		return slot.Status == "Running" && slot.PublicIP != "", nil
	})
	if err != nil {
		return alicloud.Slot{}, fmt.Errorf("wait running: %w", err)
	}

	if diskID != "" {
		err = s.cloud.AttachDisk(ctx, slot.Region, diskID, slot.ID)
		if err != nil {
			return alicloud.Slot{}, err
		}
		err = s.waitDisk(ctx, slot.Region, diskID, "In_use")
		if err != nil {
			return alicloud.Slot{}, err
		}
	}

	if setup != "" {
		output, err := s.cloud.RunPowerShell(ctx, slot.Region, slot.ID, setup)
		if err != nil {
			return alicloud.Slot{}, fmt.Errorf("setup: %w", err)
		}
		log.Printf("[Info] slot %s set up: %s", name, strings.TrimSpace(output))

		if reboot {
			err = s.cloud.RebootSlot(ctx, slot.Region, slot.ID)
			if err != nil {
				return alicloud.Slot{}, err
			}
			// 重启请求发出后 sshd 还会应答一小会儿, 先等它真的停下来
			time.Sleep(30 * time.Second)
		}
	}

	// 开机脚本挂好盘以后才把 sshd 切到 443, 读到 ssh banner 就是都准备好了
	addr := net.JoinHostPort(slot.PublicIP, strconv.Itoa(sshPort))
	err = poll(ctx, 3*time.Second, 6*time.Minute, func() (bool, error) {
		return sshAnswers(addr), nil
	})
	if err != nil {
		return alicloud.Slot{}, fmt.Errorf("wait ssh on %s: %w", addr, err)
	}
	return slot, nil
}

/**
 * sshAnswers 判断地址上是不是 sshd 在应答, 只连上 TCP 不算 (出口代理会替对方先握手)。
 */
func sshAnswers(addr string) bool {
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return false
	}
	defer func() {
		closeErr := conn.Close()
		if closeErr != nil {
			log.Printf("[Warning] close probe to %s: %v", addr, closeErr)
		}
	}()

	err = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	if err != nil {
		return false
	}
	banner := make([]byte, 4)
	_, err = io.ReadFull(conn, banner)
	return err == nil && string(banner) == "SSH-"
}

/**
 * Extend 把 slot 的释放时间改成从现在起 ttl 分钟后。
 */
func (s *Service) Extend(ctx context.Context, name string, ttl int) (SlotView, error) {
	if ttl < 60 || ttl > s.cfg.MaxTTLMinutes {
		return SlotView{}, fmt.Errorf("ttl_minutes must be between 60 and %d", s.cfg.MaxTTLMinutes)
	}

	slot, err := s.find(ctx, name)
	if err != nil {
		return SlotView{}, err
	}

	err = s.cloud.SetReleaseTime(ctx, slot.Region, slot.ID, time.Now().Add(time.Duration(ttl)*time.Minute))
	if err != nil {
		return SlotView{}, err
	}

	slot, err = s.find(ctx, name)
	if err != nil {
		return SlotView{}, err
	}
	return toView(slot), nil
}

/**
 * Drop 释放 slot, 挂着的持久盘留下, 等它卸下来才返回, 好让调用方马上拿它开下一台。
 */
func (s *Service) Drop(ctx context.Context, name string) error {
	slot, err := s.find(ctx, name)
	if err != nil {
		return err
	}

	// 强制释放等于拔电, 盘上还在缓存里的写入会丢, 先刷盘; 机器已经卡死时刷不了也照样删
	volume := slot.Tags[volumeTag]
	if volume != "" {
		err = s.flushVolume(ctx, slot)
		if err != nil {
			log.Printf("[Warning] slot %s: flush volume %s before drop: %v", name, volume, err)
		}
	}

	s.closeTunnel(name)

	err = s.cloud.DeleteSlot(ctx, slot.Region, slot.ID)
	if err != nil {
		return err
	}
	log.Printf("[Info] slot %s (%s) dropped", name, slot.ID)

	if volume == "" {
		return nil
	}
	disks, err := s.cloud.ListDisks(ctx, slot.Region, map[string]string{kindTag: "volume", volumeTag: volume}, nil)
	if err != nil {
		return err
	}
	for _, disk := range disks {
		err = s.waitDisk(ctx, slot.Region, disk.ID, "Available")
		if err != nil {
			return fmt.Errorf("volume %s after dropping %s: %w", volume, name, err)
		}
	}
	return nil
}

/**
 * flushVolume 用云助手让 slot 把持久盘的写缓存落盘。
 */
func (s *Service) flushVolume(ctx context.Context, slot alicloud.Slot) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()

	if slot.Tags[osTag] == "windows" {
		_, err := s.cloud.RunPowerShell(ctx, slot.Region, slot.ID, "Write-VolumeCache -DriveLetter W")
		return err
	}
	_, err := s.cloud.RunScript(ctx, slot.Region, slot.ID, "sync")
	return err
}

/**
 * bootScript 是 slot 的开机脚本: 放公钥、挂持久盘到 /work, 最后让 sshd 也听 443。
 */
func bootScript(keys []string, diskID string) string {
	var b strings.Builder
	b.WriteString("#!/bin/bash\nset -euo pipefail\n\n")

	b.WriteString("mkdir -p /root/.ssh\nchmod 700 /root/.ssh\ncat >> /root/.ssh/authorized_keys <<'EOF'\n")
	for _, key := range keys {
		b.WriteString(strings.TrimSpace(key) + "\n")
	}
	b.WriteString("EOF\nchmod 600 /root/.ssh/authorized_keys\n\n")

	if diskID != "" {
		serial := diskSerial(diskID)
		fmt.Fprintf(&b, `dev=""
for i in $(seq 900); do
  dev=$(ls /dev/disk/by-id/ 2>/dev/null | grep -- '%s' | grep -v -- '-part' | head -n1 || true)
  if [ -n "$dev" ]; then dev="/dev/disk/by-id/$dev"; break; fi
  sleep 1
done
if [ -z "$dev" ]; then echo "volume %s never showed up" >&2; exit 1; fi
if ! blkid "$dev" >/dev/null 2>&1; then mkfs.ext4 -q -L work "$dev"; fi
mkdir -p /work
mount "$dev" /work
echo "UUID=$(blkid -s UUID -o value "$dev") /work ext4 defaults,nofail 0 2" >> /etc/fstab

`, serial, diskID)
	}

	// 自动升级会占着 dpkg 锁让调用方的 apt 失败; 调用方自己 apt 升级了库时 needrestart 也会重启 job 的看门狗, 把 run.sh 从头再起一遍
	b.WriteString(`cat > /etc/apt/apt.conf.d/20auto-upgrades <<'EOF'
APT::Periodic::Update-Package-Lists "0";
APT::Periodic::Unattended-Upgrade "0";
EOF
systemctl disable --now apt-daily.timer apt-daily-upgrade.timer
mkdir -p /etc/needrestart/conf.d
cat > /etc/needrestart/conf.d/10-gleaner.conf <<'EOF'
$nrconf{override_rc}{qr(^gleaner-job)} = 0;
EOF

`)

	b.WriteString(`cat > /etc/ssh/sshd_config.d/10-gleaner.conf <<'EOF'
Port 22
Port 443
PasswordAuthentication no
PermitRootLogin prohibit-password
ClientAliveInterval 15
ClientAliveCountMax 3
EOF
systemctl daemon-reload
if systemctl is-active --quiet ssh.socket; then
  systemctl restart ssh.socket
else
  systemctl restart ssh
fi
`)
	return b.String()
}

/**
 * diskSerial 是云盘在系统里看到的序列号: 盘 ID 去掉 d- 前缀, 最长 20 个字符。
 */
func diskSerial(diskID string) string {
	serial := strings.TrimPrefix(diskID, "d-")
	if len(serial) > 20 {
		serial = serial[:20]
	}
	return serial
}

/**
 * windowsSetup 是 Windows slot 跑起来后用云助手执行的 PowerShell: 装 sshd 听 22 和 443、放公钥, 有持久盘就挂到 W:, 带显卡时装 GRID 驱动。
 */
func windowsSetup(keys []string, quote Quote, diskID string) string {
	var b strings.Builder
	b.WriteString(`$ErrorActionPreference = 'Stop'
$cap = Get-WindowsCapability -Online -Name OpenSSH.Server~~~~0.0.1.0
if ($cap.State -ne 'Installed') { Add-WindowsCapability -Online -Name OpenSSH.Server~~~~0.0.1.0 | Out-Null }
Set-Service sshd -StartupType Automatic
# 第一次启动才会生成 C:\ProgramData\ssh 下的配置和主机密钥
Start-Service sshd
Stop-Service sshd

$conf = 'C:\ProgramData\ssh\sshd_config'
$lines = Get-Content $conf | Where-Object { $_ -notmatch '^\s*#?\s*(Port|ClientAliveInterval|ClientAliveCountMax)\s' }
Set-Content $conf -Value (@('Port 22', 'Port 443', 'ClientAliveInterval 15', 'ClientAliveCountMax 3') + $lines) -Encoding ascii

$auth = 'C:\ProgramData\ssh\administrators_authorized_keys'
$keys = @'
`)
	for _, key := range keys {
		b.WriteString(strings.TrimSpace(key) + "\n")
	}
	b.WriteString(`'@
Set-Content $auth -Value $keys -Encoding ascii
# 只留 Administrators 和 SYSTEM, 不然 sshd 不认这个文件
icacls.exe $auth /inheritance:r /grant '*S-1-5-32-544:F' /grant '*S-1-5-18:F' | Out-Null

New-ItemProperty -Path HKLM:\SOFTWARE\OpenSSH -Name DefaultShell -Value 'C:\Windows\System32\WindowsPowerShell\v1.0\powershell.exe' -PropertyType String -Force | Out-Null
New-NetFirewallRule -Name gleaner-ssh -DisplayName 'gleaner ssh' -Direction Inbound -Protocol TCP -LocalPort 22,443 -Action Allow | Out-Null
Start-Service sshd
'sshd ready'

# 自动更新装完会重启机器, 跑到一半的 job 就断了
New-Item -Path HKLM:\SOFTWARE\Policies\Microsoft\Windows\WindowsUpdate\AU -Force | Out-Null
New-ItemProperty -Path HKLM:\SOFTWARE\Policies\Microsoft\Windows\WindowsUpdate\AU -Name NoAutoUpdate -Value 1 -PropertyType DWord -Force | Out-Null
`)

	if diskID != "" {
		fmt.Fprintf(&b, `
$disk = $null
for ($i = 0; $i -lt 300 -and -not $disk; $i++) {
  $disk = Get-Disk | Where-Object { $_.SerialNumber -and $_.SerialNumber.Trim() -eq '%[1]s' }
  if (-not $disk) { Start-Sleep 1 }
}
if (-not $disk) { throw 'volume %[2]s never showed up' }
# 新挂的盘按 SAN 策略可能是脱机只读的
if ($disk.IsOffline) { Set-Disk -Number $disk.Number -IsOffline $false }
if ($disk.IsReadOnly) { Set-Disk -Number $disk.Number -IsReadOnly $false }
if ($disk.PartitionStyle -eq 'RAW') {
  Initialize-Disk -Number $disk.Number -PartitionStyle GPT
  New-Partition -DiskNumber $disk.Number -UseMaximumSize -DriveLetter W | Format-Volume -FileSystem NTFS -NewFileSystemLabel work -Confirm:$false | Out-Null
  'volume formatted on W:'
} else {
  $part = Get-Partition -DiskNumber $disk.Number | Where-Object { $_.Type -eq 'Basic' } | Select-Object -First 1
  if ($part.DriveLetter -ne 'W') { Set-Partition -DiskNumber $disk.Number -PartitionNumber $part.PartitionNumber -NewDriveLetter W }
  'volume reused on W:'
}
`, diskSerial(diskID), diskID)
	}

	if quote.GPU != "" {
		// vws 系列 (vGPU 切片) 和整卡机型用的是两个不同的驱动插件
		plugin := "gpu_grid_driver_install"
		if strings.Contains(quote.InstanceType, "-vws") {
			plugin = "grid_driver_install"
		}
		fmt.Fprintf(&b, `
$ErrorActionPreference = 'Continue'
$installed = $(acs-plugin-manager --list --local)
if ($installed | Select-String '%[1]s') { acs-plugin-manager --remove --plugin %[1]s }
acs-plugin-manager --fetchTimeout 0 --exec --plugin %[1]s
if ($LASTEXITCODE -ne 0) { throw "%[1]s exited $LASTEXITCODE" }
'gpu driver installed'
`, plugin)
	}
	return b.String()
}

/**
 * poll 每隔 interval 调一次 check, 直到它返回 true、出错或超时。
 */
func poll(ctx context.Context, interval, timeout time.Duration, check func() (bool, error)) error {
	deadline := time.Now().Add(timeout)
	for {
		done, err := check()
		if err != nil {
			return err
		}
		if done {
			return nil
		}
		if time.Now().After(deadline) {
			return errors.New("timed out")
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(interval):
		}
	}
}
