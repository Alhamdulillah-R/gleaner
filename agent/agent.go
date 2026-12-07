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
	"github.com/Alhamdulillah-R/gleaner/hostload"
	"github.com/Alhamdulillah-R/gleaner/wire"
	"github.com/Alhamdulillah-R/gleaner/workload"
)

type deployResult struct {
	spec    workload.Spec
	machine workload.Machine
	run     workload.Result
	err     error
}

/**
 * Run 在 spot 实例上跑服务的部署脚本、向 gateway 注册, gateway 要求时原地重新部署, 收到回收通知时上报。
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

	// 先换成 brain 要的 gleaner, 换了会重新执行自己, 不会回到这里
	err = updateSelf(ctx, ud.Gateway, ud.Token, ud.Gleaner)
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

	reclaims, err := md.WatchReclaim(ctx)
	if err != nil {
		return err
	}

	// local driver 一台机器上跑好几个 agent, 按实例分目录
	dir := filepath.Join(os.TempDir(), "gleaner-"+id)

	deployed := make(chan deployResult, 1)
	deploy := func(spec workload.Spec, port int) {
		result := deployResult{spec: spec}
		result.machine = workload.Machine{Port: port, Cores: cores, Slots: ud.Slots}
		result.run = workload.Result{StartedAt: time.Now().UTC(), ExitCode: -1}

		if spec.Port > 0 {
			result.machine.Port = spec.Port
		}
		if result.machine.Port == 0 {
			result.machine.Port, result.err = freePort()
		}
		if result.err == nil {
			result.err = fetchArtifacts(ctx, ud.Gateway, ud.Token, spec, workload.ArtifactDir(dir))
		}
		if result.err == nil {
			log.Printf("[Info] agent %s: deploying %s revision %s on port %d", id, spec.Name, spec.Revision, result.machine.Port)
			result.run, result.err = workload.Deploy(ctx, spec, dir, result.machine)
		}

		// 脚本没跑起来时把原因当输出记下
		if result.run.FinishedAt.IsZero() {
			result.run.FinishedAt = time.Now().UTC()
			result.run.Output = result.err.Error() + "\n"
		}
		deployed <- result
	}

	go deploy(ud.Workload, 0)
	deploying := true

	client := &http.Client{Timeout: 5 * time.Second}

	logs := &logRunner{buf: &logBuffer{}}
	defer logs.stop()
	go logs.buf.ship(ctx, client, ud.Gateway, id, ud.Token)
	register := wire.RegisterRequest{
		InstanceID:            id,
		Token:                 ud.Token,
		Workload:              ud.Workload.Name,
		HealthPath:            ud.Workload.HealthPath,
		HealthIntervalSeconds: ud.Workload.HealthIntervalSeconds,
		Capacity:              ud.Slots,
	}
	port := 0
	failureSent := false

	// 每次重注册带上这段时间的整机负载, 只有 linux 能采
	var meter hostload.Meter
	sampling := runtime.GOOS == "linux"
	if sampling {
		_, err = meter.Sample()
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
			logs.stop()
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
			port = result.machine.Port

			record := wire.DeployRecord{
				InstanceID: id,
				Revision:   result.spec.Revision,
				StartedAt:  result.run.StartedAt,
				FinishedAt: result.run.FinishedAt,
				ExitCode:   result.run.ExitCode,
				TimedOut:   result.run.TimedOut,
				Output:     result.run.Output,
			}
			go sendDeploy(ctx, ud.Gateway, ud.Token, record)

			if result.err != nil {
				// deploy_failure 里只放输出末尾, 全文在部署记录里
				output := result.run.Output
				output = output[max(len(output)-4096, 0):]
				log.Printf("[Error] agent %s: %v\n%s", id, result.err, output)
				register.DeployError = result.err.Error() + "\n" + output
			} else {
				log.Printf("[Info] agent %s: %s revision %s deployed on port %d", id, result.spec.Name, result.spec.Revision, port)
				register.DeployError = ""
				failureSent = false
				logs.start(ctx, result.spec, dir, result.machine)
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
				load, err := meter.Sample()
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
 * sendDeploy 把部署记录经 gateway 交给 brain, 失败重试几次。
 */
func sendDeploy(ctx context.Context, gateway, token string, record wire.DeployRecord) {
	// 输出最多 256KiB, 跨地域转给 brain 要多给点时间
	client := &http.Client{Timeout: 30 * time.Second}

	for attempt := range 5 {
		err := post(ctx, client, gateway, "/agent/v1/deploys", wire.AgentDeploy{Token: token, Record: record}, nil)
		if err == nil {
			return
		}
		log.Printf("[Warning] agent: send deploy record, attempt %d: %v", attempt+1, err)

		select {
		case <-ctx.Done():
			return
		case <-time.After(3 * time.Second):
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
