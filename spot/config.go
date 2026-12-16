package spot

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"regexp"
	"slices"
)

var serviceName = regexp.MustCompile(`^[a-z0-9][a-z0-9-]*$`)

/**
 * Config 是 gleaner spot 的配置。
 */
type Config struct {
	Listen string `json:"listen"`
	// MCP 和 HTTP API 的 bearer token
	Token string `json:"token"`
	// alicloud driver 的配置, 和 brain 的 drivers.alicloud 同一格式
	Alicloud json.RawMessage `json:"alicloud"`
	// 能开 slot 的地域, 第一个是默认地域
	Regions []string `json:"regions"`
	// slot 用的公共镜像族, 例如 acs:ubuntu_24_04_x64
	ImageFamily string `json:"image_family"`
	// 每台 slot 都放进 root 的 authorized_keys
	AuthorizedKeys []string `json:"authorized_keys"`
	// 公网出方向带宽上限, 按流量计费
	BandwidthMbps int `json:"bandwidth_mbps"`
	// 同时存活的 slot 上限
	MaxSlots int `json:"max_slots"`
	// 所有 slot 每小时 spot 价之和的上限
	MaxSpendPerHour float64 `json:"max_spend_per_hour"`
	// 不指定时 slot 活多久
	DefaultTTLMinutes int `json:"default_ttl_minutes"`
	// 开机或续期时最多活多久
	MaxTTLMinutes int `json:"max_ttl_minutes"`
	// 持久盘的云盘类型
	VolumeCategory string `json:"volume_category"`
	// 持久盘连续闲置多久后转快照冬眠
	HibernateAfterHours int `json:"hibernate_after_hours"`
	// Windows slot 用的公共镜像族, 例如 acs:win_2022_datacenter_x64_en; 空表示不开 Windows
	WindowsImageFamily string `json:"windows_image_family"`
	// gleaner 所在集群各节点的出口, 远程桌面这类不对公网开的端口只放行它们, 走 CONNECT 中转
	RelayCIDRs []string `json:"relay_cidrs"`
	// job 结束或卡住时往敲敲 (coin 的公共板) 发帖通知开 job 的会话; 空表示不能开 job
	Board *BoardConfig `json:"board"`
	// slot 能经 gleaner 反向访问的服务, 开机时按名字点; 没登记的一律访问不到
	Services map[string]ServiceConfig `json:"services"`
}

/**
 * ServiceConfig 是一个能让 slot 反向访问的服务。
 */
type ServiceConfig struct {
	// gleaner 这边拨的地址, 例如 10.43.42.252:5000
	Target string `json:"target"`
	// slot 上在 127.0.0.1 监听的端口
	SlotPort int `json:"slot_port"`
}

/**
 * BoardConfig 是 gleaner 在 coin 里的身份。
 */
type BoardConfig struct {
	// coin 服务地址, 例如 http://memory-recall-coin.memory-recall-coin.svc:8080
	URL   string `json:"url"`
	Token string `json:"token"`
	// device_register 给 gleaner 发的身份
	InstallationCode string `json:"installation_code"`
	DeviceCode       string `json:"device_code"`
}

/**
 * LoadConfig 读配置文件并校验。
 */
func LoadConfig(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("spot: read config: %w", err)
	}

	cfg := &Config{}
	err = json.Unmarshal(raw, cfg)
	if err != nil {
		return nil, fmt.Errorf("spot: parse config %s: %w", path, err)
	}

	err = cfg.Validate()
	if err != nil {
		return nil, err
	}
	return cfg, nil
}

func (c *Config) Validate() error {
	var errs []error
	if c.Listen == "" {
		errs = append(errs, errors.New("listen is required"))
	}
	if len(c.Token) < 16 {
		errs = append(errs, errors.New("token must be at least 16 characters"))
	}
	if len(c.Alicloud) == 0 {
		errs = append(errs, errors.New("alicloud is required"))
	}
	if len(c.Regions) == 0 {
		errs = append(errs, errors.New("regions must not be empty"))
	}
	if slices.Contains(c.Regions, "") {
		errs = append(errs, errors.New("regions must not contain an empty name"))
	}
	if c.ImageFamily == "" {
		errs = append(errs, errors.New("image_family is required, for example acs:ubuntu_24_04_x64"))
	}
	if c.BandwidthMbps < 1 {
		errs = append(errs, errors.New("bandwidth_mbps must be at least 1"))
	}
	if c.MaxSlots < 1 {
		errs = append(errs, errors.New("max_slots must be at least 1"))
	}
	if c.MaxSpendPerHour <= 0 {
		errs = append(errs, errors.New("max_spend_per_hour must be positive"))
	}
	// 阿里云的自动释放时间要晚于 30 分钟后, 留出请求路上的时间
	if c.DefaultTTLMinutes < 60 {
		errs = append(errs, errors.New("default_ttl_minutes must be at least 60"))
	}
	if c.MaxTTLMinutes < c.DefaultTTLMinutes {
		errs = append(errs, errors.New("max_ttl_minutes must not be less than default_ttl_minutes"))
	}
	if c.VolumeCategory == "" {
		errs = append(errs, errors.New("volume_category is required, for example cloud_auto"))
	}
	if c.HibernateAfterHours < 1 {
		errs = append(errs, errors.New("hibernate_after_hours must be at least 1"))
	}
	if c.WindowsImageFamily != "" && len(c.RelayCIDRs) == 0 {
		errs = append(errs, errors.New("relay_cidrs is required with windows_image_family, remote desktop is only opened to them"))
	}
	if c.Board != nil && (c.Board.URL == "" || c.Board.Token == "" || c.Board.InstallationCode == "" || c.Board.DeviceCode == "") {
		errs = append(errs, errors.New("board needs url, token, installation_code and device_code"))
	}
	ports := map[int]string{}
	for name, svc := range c.Services {
		if !serviceName.MatchString(name) {
			errs = append(errs, fmt.Errorf("services: name %q must be lowercase letters, digits and hyphens", name))
		}
		_, _, err := net.SplitHostPort(svc.Target)
		if err != nil {
			errs = append(errs, fmt.Errorf("services.%s: target must be host:port: %w", name, err))
		}
		if svc.SlotPort < 1 || svc.SlotPort > 65535 || svc.SlotPort == 22 || svc.SlotPort == sshPort || svc.SlotPort == rdpPort {
			errs = append(errs, fmt.Errorf("services.%s: slot_port must be 1-65535 and not 22, %d or %d", name, sshPort, rdpPort))
		}
		other, ok := ports[svc.SlotPort]
		if ok {
			errs = append(errs, fmt.Errorf("services.%s and services.%s use the same slot_port %d", name, other, svc.SlotPort))
		}
		ports[svc.SlotPort] = name
	}

	if len(errs) > 0 {
		return fmt.Errorf("spot: invalid config: %w", errors.Join(errs...))
	}
	return nil
}
