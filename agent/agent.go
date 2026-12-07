package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"runtime"
	"strconv"
	"time"

	"github.com/Alhamdulillah-R/gleaner/cloud"
	"github.com/Alhamdulillah-R/gleaner/wire"
	"github.com/Alhamdulillah-R/gleaner/workload"
)

/**
 * Run 在 spot 实例上起服务、向 gateway 注册, 收到回收通知时上报, 服务退出时返回。
 */
func Run(ctx context.Context, driver string) error {
	md, err := cloud.OpenMetadata(driver)
	if err != nil {
		return err
	}

	id, err := md.InstanceID(ctx)
	if err != nil {
		return err
	}
	ip, err := md.PrivateIP(ctx)
	if err != nil {
		return err
	}
	raw, err := md.UserData(ctx)
	if err != nil {
		return err
	}

	var ud wire.UserData
	err = json.Unmarshal([]byte(raw), &ud)
	if err != nil {
		return fmt.Errorf("agent: decode user data: %w", err)
	}

	w, err := workload.Open(ud.Workload.Kind)
	if err != nil {
		return err
	}

	// 0 号核留给系统
	cores := runtime.NumCPU() - 1
	if cores < 1 {
		return fmt.Errorf("agent: need at least 2 vCPUs, have %d", runtime.NumCPU())
	}
	if ud.Slots < 1 {
		return fmt.Errorf("agent: user data gives %d slots, need at least 1", ud.Slots)
	}

	running, err := w.Start(ctx, ud.Workload, cores, ud.Slots)
	if err != nil {
		return err
	}
	defer func() {
		stopErr := running.Stop()
		if stopErr != nil {
			log.Printf("[Warning] agent: stop workload: %v", stopErr)
		}
	}()

	exited := make(chan error, 1)
	go func() {
		exited <- running.Wait()
	}()

	reclaims, err := md.WatchReclaim(ctx)
	if err != nil {
		return err
	}

	client := &http.Client{Timeout: 5 * time.Second}
	register := wire.RegisterRequest{
		InstanceID:            id,
		Token:                 ud.Token,
		Workload:              ud.Workload.Name,
		Replica:               ud.Replica,
		Version:               ud.Workload.Version,
		Addr:                  net.JoinHostPort(ip, strconv.Itoa(running.Port())),
		HealthPath:            ud.Workload.HealthPath,
		HealthIntervalSeconds: ud.Workload.HealthIntervalSeconds,
		Capacity:              ud.Slots,
	}

	log.Printf("[Info] agent %s: %s %s on %s with %d cores, gateway %s", id, ud.Workload.Name, ud.Workload.Version, register.Addr, cores, ud.Gateway)

	// 每次重注册带上这段时间的整机负载
	var meter loadMeter
	_, err = meter.sample()
	if err != nil {
		log.Printf("[Warning] %v", err)
	}

	// 先注册, 之后定时重注册, gateway 重启后能找回这台
	err = post(ctx, client, ud.Gateway, "/agent/v1/register", register)
	if err != nil {
		log.Printf("[Warning] agent: register: %v", err)
	}

	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil

		case err := <-exited:
			return fmt.Errorf("agent: workload exited: %w", err)

		case <-ticker.C:
			load, err := meter.sample()
			if err != nil {
				log.Printf("[Warning] %v", err)
			}
			register.Load = load

			err = post(ctx, client, ud.Gateway, "/agent/v1/register", register)
			if err != nil {
				log.Printf("[Warning] agent: register: %v", err)
			}

		case notice, ok := <-reclaims:
			if !ok {
				reclaims = nil
				continue
			}
			log.Printf("[Info] agent %s: reclaim notice, reclaimed at %s", id, notice.At.Format(time.RFC3339))

			req := wire.ReclaimRequest{InstanceID: id, Token: ud.Token, At: notice.At}
			for attempt := range 5 {
				err := post(ctx, client, ud.Gateway, "/agent/v1/reclaim", req)
				if err == nil {
					break
				}
				log.Printf("[Warning] agent: report reclaim, attempt %d: %v", attempt+1, err)
				time.Sleep(time.Second)
			}
		}
	}
}

func post(ctx context.Context, client *http.Client, gateway, path string, body any) error {
	raw, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("encode %s: %w", path, err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+gateway+path, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() {
		closeErr := resp.Body.Close()
		if closeErr != nil {
			log.Printf("[Warning] agent: close %s body: %v", path, closeErr)
		}
	}()

	if resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("%s: %d %s", path, resp.StatusCode, bytes.TrimSpace(msg))
	}
	return nil
}
