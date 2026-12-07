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
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"time"

	"github.com/Alhamdulillah-R/gleaner/cloud"
	"github.com/Alhamdulillah-R/gleaner/wire"
	"github.com/Alhamdulillah-R/gleaner/workload"
)

type deployResult struct {
	spec   workload.Spec
	port   int
	output string
	err    error
}

/**
 * Run 在 spot 实例上跑服务的 deploy()、向 gateway 注册, gateway 要求时原地重新部署, 收到回收通知时上报。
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

	// 0 号核留给系统
	cores := runtime.NumCPU() - 1
	if cores < 1 {
		return fmt.Errorf("agent: need at least 2 vCPUs, have %d", runtime.NumCPU())
	}
	if ud.Slots < 1 {
		return fmt.Errorf("agent: user data gives %d slots, need at least 1", ud.Slots)
	}

	reclaims, err := md.WatchReclaim(ctx)
	if err != nil {
		return err
	}

	// local driver 一台机器上跑好几个 agent, 按实例分目录
	dir := filepath.Join(os.TempDir(), "gleaner-"+id)

	deployed := make(chan deployResult, 1)
	deploy := func(spec workload.Spec, port int) {
		result := deployResult{spec: spec, port: port}
		if spec.Port > 0 {
			result.port = spec.Port
		}
		if result.port == 0 {
			result.port, result.err = freePort()
		}
		if result.err == nil {
			result.err = fetchArtifacts(ctx, ud.Gateway, ud.Token, spec, workload.ArtifactDir(dir))
		}
		if result.err == nil {
			log.Printf("[Info] agent %s: deploying %s revision %s on port %d", id, spec.Name, spec.Revision, result.port)
			machine := workload.Machine{Port: result.port, Cores: cores, Slots: ud.Slots}
			result.output, result.err = workload.Deploy(ctx, spec, dir, machine)
		}
		deployed <- result
	}

	go deploy(ud.Workload, 0)
	deploying := true

	client := &http.Client{Timeout: 5 * time.Second}
	register := wire.RegisterRequest{
		InstanceID:            id,
		Token:                 ud.Token,
		Workload:              ud.Workload.Name,
		Replica:               ud.Replica,
		HealthPath:            ud.Workload.HealthPath,
		HealthIntervalSeconds: ud.Workload.HealthIntervalSeconds,
		Capacity:              ud.Slots,
	}
	port := 0
	failureSent := false

	// 每次重注册带上这段时间的整机负载, 只有 linux 能采
	var meter loadMeter
	sampling := runtime.GOOS == "linux"
	if sampling {
		_, err = meter.sample()
		if err != nil {
			log.Printf("[Warning] %v", err)
		}
	}

	// 定时重注册, gateway 重启后能找回这台, 要重新部署时 gateway 在回复里带上新的 Spec
	send := func() {
		var out wire.RegisterResponse
		err := post(ctx, client, ud.Gateway, "/agent/v1/register", register, &out)
		if err != nil {
			log.Printf("[Warning] agent: register: %v", err)
			return
		}
		if register.DeployError != "" {
			failureSent = true
			return
		}
		if out.Deploy != nil && !deploying {
			deploying = true
			go deploy(*out.Deploy, port)
		}
	}

	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil

		case result := <-deployed:
			deploying = false
			port = result.port

			if result.err != nil {
				log.Printf("[Error] agent %s: %v\n%s", id, result.err, result.output)
				register.DeployError = result.err.Error() + "\n" + result.output
			} else {
				log.Printf("[Info] agent %s: %s revision %s deployed on port %d", id, result.spec.Name, result.spec.Revision, port)
				register.DeployError = ""
				failureSent = false
			}
			register.Revision = result.spec.Revision
			register.Addr = net.JoinHostPort(ip, strconv.Itoa(port))
			register.HealthPath = result.spec.HealthPath
			register.HealthIntervalSeconds = result.spec.HealthIntervalSeconds
			send()

		case <-ticker.C:
			// 失败报过一次就等 brain 释放这台
			if deploying || port == 0 || failureSent {
				continue
			}

			if sampling {
				load, err := meter.sample()
				if err != nil {
					log.Printf("[Warning] %v", err)
				}
				register.Load = load
			}
			send()

		case notice, ok := <-reclaims:
			if !ok {
				reclaims = nil
				continue
			}
			log.Printf("[Info] agent %s: reclaim notice, reclaimed at %s", id, notice.At.Format(time.RFC3339))

			req := wire.ReclaimRequest{InstanceID: id, Token: ud.Token, At: notice.At}
			for attempt := range 5 {
				err := post(ctx, client, ud.Gateway, "/agent/v1/reclaim", req, nil)
				if err == nil {
					break
				}
				log.Printf("[Warning] agent: report reclaim, attempt %d: %v", attempt+1, err)
				time.Sleep(time.Second)
			}
		}
	}
}

/**
 * freePort 挑一个本机空闲端口给服务监听。
 */
func freePort() (int, error) {
	ln, err := net.Listen("tcp", ":0")
	if err != nil {
		return 0, fmt.Errorf("agent: pick port: %w", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port

	err = ln.Close()
	if err != nil {
		return 0, fmt.Errorf("agent: release port: %w", err)
	}
	return port, nil
}

/**
 * post 发一个 JSON 请求, out 不为 nil 且有响应体时解进 out。
 */
func post(ctx context.Context, client *http.Client, gateway, path string, body, out any) error {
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
	if out == nil || resp.StatusCode == http.StatusNoContent {
		return nil
	}

	err = json.NewDecoder(resp.Body).Decode(out)
	if err != nil {
		return fmt.Errorf("decode %s response: %w", path, err)
	}
	return nil
}
