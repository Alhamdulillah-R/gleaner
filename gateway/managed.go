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
 * RunManaged 跑 brain 开出来的 gateway: 第一次启动向 brain 报到换身份, 之后用存在 stateDir 的身份。
 */
func RunManaged(ctx context.Context, driver, stateDir string) error {
	md, err := cloud.OpenMetadata(driver)
	if err != nil {
		return err
	}

	instanceID, err := md.InstanceID(ctx)
	if err != nil {
		return err
	}
	raw, err := md.UserData(ctx)
	if err != nil {
		return err
	}

	var ud wire.GatewayUserData
	err = json.Unmarshal([]byte(raw), &ud)
	if err != nil {
		return fmt.Errorf("gateway: decode user data: %w", err)
	}
	if ud.Role != wire.RoleGateway || ud.Brain == "" || ud.EnrollToken == "" {
		return errors.New("gateway: user data is not a gateway enrollment")
	}

	brainClient := &http.Client{Timeout: 10 * time.Second}
	if ud.BrainCertSHA256 != "" {
		brainClient = certs.PinnedClient(ud.BrainCertSHA256, 10*time.Second)
	}

	statePath := filepath.Join(stateDir, "gateway.json")
	identity, found, err := loadIdentity(statePath)
	if err != nil {
		return err
	}
	if !found {
		identity, err = enroll(ctx, brainClient, ud, instanceID)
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
		Brain:           ud.Brain,
		Secret:          identity.Secret,
		BrainCertSHA256: ud.BrainCertSHA256,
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
 * enroll 拿一次性 token 向 brain 换身份, brain 暂时连不上就一直重试。
 */
func enroll(ctx context.Context, client *http.Client, ud wire.GatewayUserData, instanceID string) (wire.EnrollResponse, error) {
	body, err := json.Marshal(wire.EnrollRequest{InstanceID: instanceID, EnrollToken: ud.EnrollToken})
	if err != nil {
		return wire.EnrollResponse{}, err
	}

	for {
		identity, retry, err := enrollOnce(ctx, client, ud.Brain, body)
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
