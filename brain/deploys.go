package brain

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Alhamdulillah-R/gleaner/wire"
)

/**
 * handleInternalDeploy 收 gateway 转来的部署记录。
 */
func (b *Brain) handleInternalDeploy(w http.ResponseWriter, r *http.Request) {
	if !b.fromGateway(r) {
		writeError(w, http.StatusUnauthorized, "unauthorized", "missing or wrong gateway secret")
		return
	}

	// 输出最多 256KiB, JSON 转义后会变大
	var rec wire.DeployRecord
	err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<20)).Decode(&rec)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_argument", "bad JSON body: "+err.Error())
		return
	}

	b.mu.Lock()
	t, ok := b.instances[rec.InstanceID]
	workloadName := ""
	if ok {
		workloadName = t.Workload
	}
	b.mu.Unlock()

	if !ok {
		writeError(w, http.StatusNotFound, "not_found", fmt.Sprintf("no live instance %s", rec.InstanceID))
		return
	}

	id, err := b.store.insertDeploy(r.Context(), workloadName, rec)
	if err != nil {
		writeInternal(w, err)
		return
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	if rec.ExitCode != 0 || rec.TimedOut {
		// 心跳先报了失败时, 记录这时才到
		failure := b.deployFailures[workloadName]
		if failure != nil && failure.InstanceID == rec.InstanceID && failure.Revision == rec.Revision && failure.DeployID == "" {
			failure.DeployID = id
		}
	} else {
		b.emit(Event{
			Type:       "instance.deployed",
			Region:     t.Region,
			Workload:   workloadName,
			InstanceID: rec.InstanceID,
			Message:    fmt.Sprintf("Instance %s ran the deploy script of %s revision %s in %s.", rec.InstanceID, workloadName, rec.Revision, rec.FinishedAt.Sub(rec.StartedAt).Round(time.Second)),
			Data:       mustJSON(map[string]string{"deploy_id": id, "revision": rec.Revision}),
		})
	}
	w.WriteHeader(http.StatusNoContent)
}

/**
 * handleListDeploys 按时间倒序列出一个服务的部署记录, 不含输出全文。
 */
func (b *Brain) handleListDeploys(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()

	limit := 50
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 500 {
			writeError(w, http.StatusBadRequest, "invalid_argument", "limit must be between 1 and 500")
			return
		}
		limit = n
	}

	deploys, err := b.store.listDeploys(r.Context(), r.PathValue("name"), q.Get("instance_id"), limit)
	if err != nil {
		writeInternal(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": deploys})
}

/**
 * handleDeployOutput 返回一次部署的输出全文。
 */
func (b *Brain) handleDeployOutput(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")

	output, found, err := b.store.deployOutput(r.Context(), id)
	if err != nil {
		writeInternal(w, err)
		return
	}
	if !found {
		writeError(w, http.StatusNotFound, "not_found", fmt.Sprintf("no deploy %s", id))
		return
	}

	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	_, err = io.WriteString(w, output)
	if err != nil {
		log.Printf("[Warning] brain: write deploy %s output: %v", id, err)
	}
}

/**
 * purgeOld 删掉 7 天前的部署记录。
 */
func (b *Brain) purgeOld(ctx context.Context) {
	n, err := b.store.purgeDeploys(ctx, time.Now().Add(-7*24*time.Hour))
	if err != nil {
		log.Printf("[Error] brain: %v", err)
		return
	}
	if n > 0 {
		log.Printf("[Info] brain: purged %d deploy records older than 7 days", n)
	}
}

/**
 * fromGateway 检查请求带的是 X-Gleaner-Gateway 那个 gateway 的密钥。
 */
func (b *Brain) fromGateway(r *http.Request) bool {
	token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")

	b.mu.Lock()
	secret := b.gatewaySecret(r.Header.Get("X-Gleaner-Gateway"))
	b.mu.Unlock()

	return subtle.ConstantTimeCompare([]byte(token), []byte(secret)) == 1
}
