package spot

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
)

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

	if len(errs) > 0 {
		return fmt.Errorf("spot: invalid config: %w", errors.Join(errs...))
	}
	return nil
}
