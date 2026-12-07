package alicloud

import (
	"context"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/Alhamdulillah-R/gleaner/cloud"
)

/**
 * Metadata 在 ECS 实例里读实例元数据, 按加固模式先取 token。
 */
type Metadata struct {
	client *http.Client

	mu        sync.Mutex
	token     string
	expiresAt time.Time
}

func NewMetadata() *Metadata {
	return &Metadata{client: &http.Client{Timeout: 5 * time.Second}}
}

func (m *Metadata) InstanceID(ctx context.Context) (string, error) {
	return m.require(ctx, "/meta-data/instance-id")
}

func (m *Metadata) PrivateIP(ctx context.Context) (string, error) {
	return m.require(ctx, "/meta-data/private-ipv4")
}

func (m *Metadata) UserData(ctx context.Context) (string, error) {
	return m.require(ctx, "/user-data")
}

/**
 * WatchReclaim 轮询中断回收时间, 出现后送出一次通知。
 */
func (m *Metadata) WatchReclaim(ctx context.Context) (<-chan cloud.ReclaimNotice, error) {
	ch := make(chan cloud.ReclaimNotice, 1)

	go func() {
		defer close(ch)

		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}

			value, found, err := m.get(ctx, "/meta-data/instance/spot/termination-time")
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				log.Printf("[Warning] alicloud: poll termination time: %v", err)
				continue
			}
			if !found {
				continue
			}

			at, err := time.Parse(time.RFC3339, strings.TrimSpace(value))
			if err != nil {
				log.Printf("[Warning] alicloud: parse termination time %q: %v", value, err)
				continue
			}

			ch <- cloud.ReclaimNotice{At: at}
			return
		}
	}()
	return ch, nil
}

func (m *Metadata) require(ctx context.Context, path string) (string, error) {
	value, found, err := m.get(ctx, path)
	if err != nil {
		return "", err
	}
	if !found {
		return "", fmt.Errorf("alicloud: metadata %s not found", path)
	}
	return value, nil
}

/**
 * get 读一项元数据, 404 时 found 为 false。
 */
func (m *Metadata) get(ctx context.Context, path string) (string, bool, error) {
	token, err := m.sessionToken(ctx)
	if err != nil {
		return "", false, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://100.100.100.200/latest"+path, nil)
	if err != nil {
		return "", false, err
	}
	req.Header.Set("X-aliyun-ecs-metadata-token", token)

	resp, err := m.client.Do(req)
	if err != nil {
		return "", false, fmt.Errorf("alicloud: metadata %s: %w", path, err)
	}
	defer closeBody(resp)

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", false, fmt.Errorf("alicloud: read metadata %s: %w", path, err)
	}

	switch resp.StatusCode {
	case http.StatusOK:
		return string(body), true, nil
	case http.StatusNotFound:
		return "", false, nil
	}
	return "", false, fmt.Errorf("alicloud: metadata %s: HTTP %d %s", path, resp.StatusCode, strings.TrimSpace(string(body)))
}

/**
 * sessionToken 返回有效的元数据 token, 剩不到 10 分钟就换新的。
 */
func (m *Metadata) sessionToken(ctx context.Context) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.token != "" && time.Until(m.expiresAt) > 10*time.Minute {
		return m.token, nil
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPut, "http://100.100.100.200/latest/api/token", nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("X-aliyun-ecs-metadata-token-ttl-seconds", "21600")

	resp, err := m.client.Do(req)
	if err != nil {
		return "", fmt.Errorf("alicloud: metadata token: %w", err)
	}
	defer closeBody(resp)

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", fmt.Errorf("alicloud: read metadata token: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("alicloud: metadata token: HTTP %d %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	m.token = strings.TrimSpace(string(body))
	m.expiresAt = time.Now().Add(6 * time.Hour)
	return m.token, nil
}

func closeBody(resp *http.Response) {
	err := resp.Body.Close()
	if err != nil {
		log.Printf("[Warning] alicloud: close metadata response: %v", err)
	}
}
