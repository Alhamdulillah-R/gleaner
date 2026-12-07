package local

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/Alhamdulillah-R/gleaner/cloud"
)

/**
 * Metadata 在 local 实例进程里读 Provider 提供的 metadata。
 */
type Metadata struct {
	baseURL string
	client  *http.Client
}

/**
 * NewMetadata 从 Provider 注入的环境变量里拿 metadata 地址。
 */
func NewMetadata() (*Metadata, error) {
	baseURL := os.Getenv("GLEANER_LOCAL_METADATA")
	if baseURL == "" {
		return nil, errors.New("local: GLEANER_LOCAL_METADATA is not set, this process was not launched by the local provider")
	}

	m := &Metadata{
		baseURL: baseURL,
		client:  &http.Client{Timeout: 5 * time.Second},
	}
	return m, nil
}

func (m *Metadata) InstanceID(ctx context.Context) (string, error) {
	return m.require(ctx, "instance-id")
}

func (m *Metadata) PrivateIP(ctx context.Context) (string, error) {
	return m.require(ctx, "private-ip")
}

func (m *Metadata) UserData(ctx context.Context) (string, error) {
	return m.require(ctx, "user-data")
}

/**
 * WatchReclaim 轮询回收时间, 出现后送出一次通知。
 */
func (m *Metadata) WatchReclaim(ctx context.Context) (<-chan cloud.ReclaimNotice, error) {
	ch := make(chan cloud.ReclaimNotice, 1)

	go func() {
		defer close(ch)

		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}

			value, found, err := m.get(ctx, "spot/termination-time")
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				log.Printf("[Warning] local: poll termination time: %v", err)
				continue
			}
			if !found {
				continue
			}

			at, err := time.Parse(time.RFC3339, strings.TrimSpace(value))
			if err != nil {
				log.Printf("[Warning] local: bad termination time %q: %v", value, err)
				continue
			}

			ch <- cloud.ReclaimNotice{At: at}
			return
		}
	}()

	return ch, nil
}

func (m *Metadata) require(ctx context.Context, key string) (string, error) {
	value, found, err := m.get(ctx, key)
	if err != nil {
		return "", err
	}
	if !found {
		return "", fmt.Errorf("local: metadata %s not found", key)
	}
	return value, nil
}

/**
 * get 读一项 metadata, 不存在时 found 为 false。
 */
func (m *Metadata) get(ctx context.Context, key string) (value string, found bool, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, m.baseURL+"/"+key, nil)
	if err != nil {
		return "", false, err
	}

	resp, err := m.client.Do(req)
	if err != nil {
		return "", false, fmt.Errorf("local: get metadata %s: %w", key, err)
	}
	defer func() {
		closeErr := resp.Body.Close()
		if closeErr != nil {
			log.Printf("[Warning] local: close metadata body: %v", closeErr)
		}
	}()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", false, fmt.Errorf("local: read metadata %s: %w", key, err)
	}

	if resp.StatusCode == http.StatusNotFound {
		return "", false, nil
	}
	if resp.StatusCode != http.StatusOK {
		return "", false, fmt.Errorf("local: metadata %s: status %d", key, resp.StatusCode)
	}
	return string(body), true, nil
}
