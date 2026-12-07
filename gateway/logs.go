package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"time"

	"github.com/Alhamdulillah-R/gleaner/wire"
)

/**
 * pendingLog 是一台 worker 还没转给 brain 的运行日志。
 */
type pendingLog struct {
	data    []byte
	dropped int64
}

/**
 * handleDeploy 把 agent 的部署记录转给 brain, brain 存下来才回成功。
 */
func (g *Gateway) handleDeploy(w http.ResponseWriter, r *http.Request) {
	var req wire.AgentDeploy
	err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<20)).Decode(&req)
	if err != nil {
		http.Error(w, "bad JSON body: "+err.Error(), http.StatusBadRequest)
		return
	}
	if !g.knownWorker(req.Record.InstanceID, req.Token) {
		http.Error(w, "unknown instance", http.StatusNotFound)
		return
	}

	body, err := json.Marshal(req.Record)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	err = g.postBrain(r.Context(), "/internal/v1/deploys", body)
	if err != nil {
		log.Printf("[Warning] gateway: forward deploy record of %s: %v", req.Record.InstanceID, err)
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

/**
 * handleLogs 收 agent 的运行日志, 等下次转给 brain, 每台最多攒 128KiB。
 */
func (g *Gateway) handleLogs(w http.ResponseWriter, r *http.Request) {
	var req wire.AgentLogs
	err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req)
	if err != nil {
		http.Error(w, "bad JSON body: "+err.Error(), http.StatusBadRequest)
		return
	}
	if !g.knownWorker(req.InstanceID, req.Token) {
		http.Error(w, "unknown instance", http.StatusNotFound)
		return
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	p, ok := g.logs[req.InstanceID]
	if !ok {
		p = &pendingLog{}
		g.logs[req.InstanceID] = p
	}
	if len(p.data)+len(req.Data) > 128<<10 {
		p.dropped += int64(len(req.Data))
	} else {
		p.data = append(p.data, req.Data...)
	}
	w.WriteHeader(http.StatusNoContent)
}

/**
 * knownWorker 检查 token 是这台 worker 注册时用的。
 */
func (g *Gateway) knownWorker(id, token string) bool {
	nonce, ok := wire.VerifyToken(g.cfg.Secret, token)
	if !ok {
		return false
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	wk, ok := g.workers[id]
	return ok && wk.nonce == nonce
}

/**
 * flushLogs 把攒下的运行日志一次转给 brain, 上一次还没发完就跳过这次。
 */
func (g *Gateway) flushLogs(ctx context.Context) {
	g.mu.Lock()
	if g.flushing || len(g.logs) == 0 {
		g.mu.Unlock()
		return
	}

	batch := wire.LogBatch{GatewayID: g.cfg.ID, Chunks: []wire.LogChunk{}}
	now := time.Now().UTC()
	for id, p := range g.logs {
		data := string(p.data)
		if p.dropped > 0 {
			data += fmt.Sprintf("[gleaner] dropped %d bytes of log output\n", p.dropped)
		}
		batch.Chunks = append(batch.Chunks, wire.LogChunk{InstanceID: id, At: now, Data: data})
	}
	g.logs = map[string]*pendingLog{}
	g.flushing = true
	g.mu.Unlock()

	go func() {
		body, err := json.Marshal(batch)
		if err == nil {
			err = g.postBrain(ctx, "/internal/v1/logs", body)
		}

		g.mu.Lock()
		defer g.mu.Unlock()

		g.flushing = false
		if err == nil {
			return
		}

		// 没送到的记成丢掉的字节, 下次带一行说明
		log.Printf("[Warning] gateway: send logs: %v", err)
		for _, c := range batch.Chunks {
			p, ok := g.logs[c.InstanceID]
			if !ok {
				p = &pendingLog{}
				g.logs[c.InstanceID] = p
			}
			p.dropped += int64(len(c.Data))
		}
	}()
}

/**
 * postBrain 带上 gateway 密钥向 brain 发一个 JSON 请求, 最多等 30 秒。
 */
func (g *Gateway) postBrain(ctx context.Context, path string, body []byte) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, g.cfg.Brain+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+g.cfg.Secret)
	req.Header.Set("X-Gleaner-Gateway", g.cfg.ID)
	req.Header.Set("Content-Type", "application/json")

	resp, err := g.artifactClient.Do(req)
	if err != nil {
		return err
	}
	defer func() {
		closeErr := resp.Body.Close()
		if closeErr != nil {
			log.Printf("[Warning] gateway: close %s body: %v", path, closeErr)
		}
	}()

	if resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("%s: %d %s", path, resp.StatusCode, bytes.TrimSpace(msg))
	}
	return nil
}
