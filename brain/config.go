package brain

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
)

/**
 * Config 是 brain 的启动配置文件, 运行时能改的东西都在 Settings 里。
 */
type Config struct {
	// 集群名, 写进实例 tag, brain 只管带这个名字的实例
	Name   string `json:"name"`
	Listen string `json:"listen"`
	// 设置后 API 走 HTTPS
	TLS *TLSConfig `json:"tls"`
	// gateway 和做镜像的临时机从公网连 brain 的地址, 例如 https://203.0.113.10:17600
	PublicURL string `json:"public_url"`
	// 做镜像时装进去的 gleaner, "linux/amd64" -> 本机文件路径
	Binaries map[string]string `json:"binaries"`
	// 控制台和 CLI 用的管理员 token
	AdminToken string `json:"admin_token"`
	// brain 和 gateway 共用的密钥, 也用来签实例注册 token
	GatewaySecret string   `json:"gateway_secret"`
	CORSOrigins   []string `json:"cors_origins"`
	// SQLite 文件路径
	Database string `json:"database"`
	// 上传文件存放的目录, 不填就是数据库旁边的 artifacts
	ArtifactDir string `json:"artifact_dir"`
	// 实例运行日志存放的目录, 不填就是数据库旁边的 logs
	LogDir string `json:"log_dir"`
	// 每个 driver 自己的配置 JSON
	Drivers map[string]json.RawMessage `json:"drivers"`
	// 第一次启动时写入的设置, 之后以数据库里的为准
	Settings SettingsBody `json:"settings"`
}

type TLSConfig struct {
	CertFile string `json:"cert_file"`
	KeyFile  string `json:"key_file"`
}

/**
 * LoadConfig 读配置文件并检查必填项。
 */
func LoadConfig(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("brain: read config: %w", err)
	}

	var cfg Config
	err = json.Unmarshal(raw, &cfg)
	if err != nil {
		return nil, fmt.Errorf("brain: parse config %s: %w", path, err)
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
	var missing []error
	if cfg.Name == "" {
		missing = append(missing, errors.New("name"))
	}
	if cfg.Listen == "" {
		missing = append(missing, errors.New("listen"))
	}
	if cfg.TLS != nil && (cfg.TLS.CertFile == "" || cfg.TLS.KeyFile == "") {
		missing = append(missing, errors.New("tls.cert_file and tls.key_file"))
	}
	if len(cfg.AdminToken) < 16 {
		missing = append(missing, errors.New("admin_token (at least 16 characters)"))
	}
	if len(cfg.GatewaySecret) < 16 {
		missing = append(missing, errors.New("gateway_secret (at least 16 characters)"))
	}
	if cfg.Database == "" {
		missing = append(missing, errors.New("database"))
	}
	if len(cfg.Drivers) == 0 {
		missing = append(missing, errors.New("drivers"))
	}
	if len(missing) > 0 {
		return fmt.Errorf("brain: config is missing: %w", errors.Join(missing...))
	}
	return nil
}
