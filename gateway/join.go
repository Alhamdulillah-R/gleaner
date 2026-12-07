package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/Alhamdulillah-R/gleaner/certs"
	"github.com/Alhamdulillah-R/gleaner/cloud"
	"github.com/Alhamdulillah-R/gleaner/wire"
)

/**
 * RunJoined 跑导入的 gateway: 第一次启动拿安装脚本写下的 join.json 向 brain 报到换身份,
 * 之后用存在 stateDir 的身份。
 */
func RunJoined(ctx context.Context, stateDir string) error {
	join, err := loadJoin(filepath.Join(stateDir, "join.json"))
	if err != nil {
		return err
	}

	brainClient := &http.Client{Timeout: 10 * time.Second}
	if join.BrainCertSHA256 != "" {
		brainClient = certs.PinnedClient(join.BrainCertSHA256, 10*time.Second)
	}

	statePath := filepath.Join(stateDir, "gateway.json")
	identity, found, err := loadIdentity(statePath)
	if err != nil {
		return err
	}
	if !found {
		if join.EnrollToken == "" {
			return fmt.Errorf("gateway: no identity in %s and no enroll_token in join.json, import the gateway again from the console", stateDir)
		}
		md, err := cloud.OpenMetadata(join.Driver)
		if err != nil {
			return err
		}
		instanceID, err := md.InstanceID(ctx)
		if err != nil {
			return err
		}
		privateIP, err := md.PrivateIP(ctx)
		if err != nil {
			return err
		}

		identity, err = enroll(ctx, brainClient, join, wire.EnrollRequest{
			InstanceID:  instanceID,
			EnrollToken: join.EnrollToken,
			PrivateIP:   privateIP,
		})
		if err != nil {
			return err
		}

		err = saveIdentity(statePath, identity)
		if err != nil {
			return err
		}
		log.Printf("[Info] gateway: enrolled as %s in %s", identity.ID, identity.Region)
	}

	cfg := &Config{
		ID:              identity.ID,
		Driver:          identity.Driver,
		Region:          identity.Region,
		Brain:           join.Brain,
		Secret:          identity.Secret,
		BrainCertSHA256: join.BrainCertSHA256,
		PrivateListen:   identity.PrivateAddr,
		PrivateAddr:     identity.PrivateAddr,
		PublicAddr:      identity.PublicAddr,
		CertFile:        filepath.Join(stateDir, "gateway.crt"),
		KeyFile:         filepath.Join(stateDir, "gateway.key"),
	}
	err = cfg.Validate()
	if err != nil {
		return err
	}
	return New(cfg).Run(ctx)
}

/**
 * loadJoin 读安装脚本写下的报到信息。
 */
func loadJoin(path string) (wire.GatewayJoin, error) {
	var join wire.GatewayJoin

	data, err := os.ReadFile(path)
	if err != nil {
		return join, fmt.Errorf("gateway: read %s, run the install command from the console first: %w", path, err)
	}
	err = json.Unmarshal(data, &join)
	if err != nil {
		return join, fmt.Errorf("gateway: decode %s: %w", path, err)
	}
	if join.Brain == "" || join.Driver == "" {
		return join, fmt.Errorf("gateway: %s needs brain and driver", path)
	}
	return join, nil
}

/**
 * enroll 拿一次性 token 向 brain 换身份, brain 暂时连不上就一直重试。
 */
func enroll(ctx context.Context, client *http.Client, join wire.GatewayJoin, req wire.EnrollRequest) (wire.EnrollResponse, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return wire.EnrollResponse{}, err
	}

	for {
		identity, retry, err := enrollOnce(ctx, client, join.Brain, body)
		if err == nil {
			return identity, nil
		}
		if !retry {
			return wire.EnrollResponse{}, err
		}
		log.Printf("[Warning] gateway: enroll: %v", err)

		select {
		case <-ctx.Done():
			return wire.EnrollResponse{}, ctx.Err()
		case <-time.After(5 * time.Second):
		}
	}
}

func enrollOnce(ctx context.Context, client *http.Client, brain string, body []byte) (identity wire.EnrollResponse, retry bool, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, brain+"/internal/v1/gateways/enroll", bytes.NewReader(body))
	if err != nil {
		return identity, false, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		return identity, true, err
	}
	defer func() {
		closeErr := resp.Body.Close()
		if closeErr != nil {
			log.Printf("[Warning] gateway: close enroll body: %v", closeErr)
		}
	}()

	data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<16))
	if err != nil {
		return identity, true, err
	}

	// 4xx 是 token 不对或用过了, 重试也没用
	if resp.StatusCode >= 400 && resp.StatusCode < 500 {
		return identity, false, fmt.Errorf("gateway: enroll rejected: HTTP %d %s", resp.StatusCode, bytes.TrimSpace(data))
	}
	if resp.StatusCode != http.StatusOK {
		return identity, true, fmt.Errorf("gateway: enroll: HTTP %d %s", resp.StatusCode, bytes.TrimSpace(data))
	}

	err = json.Unmarshal(data, &identity)
	if err != nil {
		return identity, false, fmt.Errorf("gateway: decode enroll response: %w", err)
	}
	return identity, false, nil
}

func loadIdentity(path string) (wire.EnrollResponse, bool, error) {
	var identity wire.EnrollResponse

	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return identity, false, nil
	}
	if err != nil {
		return identity, false, fmt.Errorf("gateway: read %s: %w", path, err)
	}

	err = json.Unmarshal(data, &identity)
	if err != nil {
		return identity, false, fmt.Errorf("gateway: decode %s: %w", path, err)
	}
	return identity, true, nil
}

func saveIdentity(path string, identity wire.EnrollResponse) error {
	data, err := json.Marshal(identity)
	if err != nil {
		return err
	}

	err = os.MkdirAll(filepath.Dir(path), 0o700)
	if err != nil {
		return fmt.Errorf("gateway: create %s: %w", filepath.Dir(path), err)
	}
	err = os.WriteFile(path, data, 0o600)
	if err != nil {
		return fmt.Errorf("gateway: write %s: %w", path, err)
	}
	return nil
}
