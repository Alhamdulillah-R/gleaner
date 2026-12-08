package brain

import (
	"cmp"
	"fmt"
	"maps"
	"net"
	"slices"
	"time"

	"github.com/Alhamdulillah-R/gleaner/wire"
	"github.com/Alhamdulillah-R/gleaner/workload"
)

/**
 * heartbeat 应用 gateway 报上来的 worker 状态, 返回给它的动作和要释放的实例。
 */
func (b *Brain) heartbeat(hb wire.GatewayHeartbeat) (wire.HeartbeatResponse, []terminateAction) {
	b.mu.Lock()
	defer b.mu.Unlock()

	now := time.Now().UTC()

	gw, ok := b.gateways[hb.ID]
	if !ok {
		gw = &gatewayState{Gateway: Gateway{ID: hb.ID}}
		b.gateways[hb.ID] = gw
	}
	gw.Driver = hb.Driver
	gw.Region = hb.Region
	gw.PublicAddr = hb.PublicAddr
	gw.PrivateAddr = hb.PrivateAddr
	gw.Version = hb.Version
	gw.CertSHA256 = hb.CertSHA256
	gw.lastHeartbeat = now
	gw.Load = hb.Load
	if hb.Load != nil {
		gw.loadSum.CPUPercent += hb.Load.CPUPercent
		gw.loadSum.MemoryUsedGiB += hb.Load.MemoryUsedGiB
		gw.loadSum.MemoryTotalGiB = hb.Load.MemoryTotalGiB
		gw.loadSum.NetRxMbps += hb.Load.NetRxMbps
		gw.loadSum.NetTxMbps += hb.Load.NetTxMbps
		gw.loadCount++
	}
	b.checkGatewayLoad(gw, hb.Load)

	for _, wt := range hb.Traffic {
		k := trafficKey{hb.Region, wt.Workload, hb.ID}
		win, ok := b.traffic[k]
		if !ok {
			win = &trafficWindow{}
			b.traffic[k] = win
		}
		win.traffic.Add(wt.Traffic)
		win.rejected += wt.Rejected
	}
	gw.LastHeartbeatAt = &now

	if gw.Status != "online" {
		gw.Status = "online"
		b.clearAlert("gateway:" + hb.ID)
		b.emit(Event{
			Type:      "gateway.online",
			Region:    hb.Region,
			GatewayID: hb.ID,
			Message:   fmt.Sprintf("Gateway %s in %s is online at %s.", hb.ID, hb.Region, hb.PublicAddr),
		})
	}

	var terminates []terminateAction
	var counts GatewayWorkers
	capacity := 0
	inFlight := 0
	gw.workers = map[string]wire.WorkerReport{}

	for _, w := range hb.Workers {
		gw.workers[w.InstanceID] = w
		inFlight += w.InFlight

		switch w.State {
		case wire.WorkerReady:
			counts.Ready++
			capacity += w.Capacity
		case wire.WorkerDraining, wire.WorkerDrained:
			counts.Draining++
		case wire.WorkerRegistering:
			counts.Registering++
		case wire.WorkerUpdating:
			counts.Updating++
		}

		t, ok := b.instances[w.InstanceID]
		if !ok {
			continue
		}
		t.InFlight = w.InFlight
		t.Load = w.Load
		if w.Traffic.Requests > 0 {
			acc, ok := b.instanceTraffic[w.InstanceID]
			if !ok {
				acc = &wire.Traffic{}
				b.instanceTraffic[w.InstanceID] = acc
			}
			acc.Add(w.Traffic)
		}
		b.applyWorker(gw, t, w, now, &terminates)
	}

	gw.Capacity = capacity
	gw.InFlight = inFlight
	gw.Workers = counts

	resp := wire.HeartbeatResponse{Drain: []string{}}
	for _, t := range b.instances {
		if !t.drainRequested || t.GatewayID != hb.ID {
			continue
		}
		state := gw.workers[t.ID].State
		if state != wire.WorkerDraining && state != wire.WorkerDrained {
			resp.Drain = append(resp.Drain, t.ID)
		}
	}

	// 每次心跳都带上, gateway 按版本去重
	for _, t := range b.instances {
		if t.redeployTo == "" || t.drainRequested || t.GatewayID != hb.ID {
			continue
		}
		w, ok := workloadSettings(b.settings, t.Workload)
		if !ok {
			continue
		}
		spec := b.workloadSpec(b.settings.SettingsBody, w)
		if spec.Revision != t.redeployTo {
			continue
		}
		if resp.Redeploy == nil {
			resp.Redeploy = map[string]workload.Spec{}
		}
		resp.Redeploy[t.ID] = spec
	}

	resp.Peers = b.gatewayPeers(gw)
	return resp, terminates
}

/**
 * gatewayPeers 列出同地域别的在线 gateway 的内网数据面和各自有 ready worker 的服务, 调用方要持有 mu。
 * 换 gateway 时两边都靠它: 旧的 worker 走光后转给新的, 换回来时新的也能转给还在撤的那台。
 */
func (b *Brain) gatewayPeers(self *gatewayState) []wire.GatewayPeer {
	ready := map[string]map[string]bool{}
	for _, t := range b.instances {
		if t.State != StateReady || t.GatewayID == "" {
			continue
		}
		if ready[t.GatewayID] == nil {
			ready[t.GatewayID] = map[string]bool{}
		}
		ready[t.GatewayID][t.Workload] = true
	}

	var peers []wire.GatewayPeer
	for _, gw := range b.gateways {
		if gw.ID == self.ID || gw.Driver != self.Driver || gw.Region != self.Region {
			continue
		}
		if gw.Status != "online" || gw.CertSHA256 == "" {
			continue
		}
		// 数据面监听所有网卡, 内网 IP 加公网端口就能连上
		host, _, err1 := net.SplitHostPort(gw.PrivateAddr)
		_, port, err2 := net.SplitHostPort(gw.PublicAddr)
		if err1 != nil || err2 != nil {
			continue
		}
		workloads := slices.Sorted(maps.Keys(ready[gw.ID]))
		peers = append(peers, wire.GatewayPeer{ID: gw.ID, Addr: net.JoinHostPort(host, port), CertSHA256: gw.CertSHA256, Workloads: workloads})
	}
	slices.SortFunc(peers, func(x, y wire.GatewayPeer) int {
		return cmp.Compare(x.ID, y.ID)
	})
	return peers
}

/**
 * applyWorker 按一台 worker 的报告推进实例状态, 调用方要持有 mu。
 */
func (b *Brain) applyWorker(gw *gatewayState, t *tracked, w wire.WorkerReport, now time.Time, terminates *[]terminateAction) {
	changed := false

	if t.GatewayID == "" {
		t.GatewayID = gw.ID
		changed = true
		b.emit(Event{
			Type:       "instance.registered",
			Region:     t.Region,
			Workload:   t.Workload,
			InstanceID: t.ID,
			GatewayID:  gw.ID,
			Message:    fmt.Sprintf("Instance %s registered at gateway %s.", t.ID, gw.ID),
		})
	}

	host, _, err := net.SplitHostPort(w.Addr)
	if err == nil && host != t.PrivateIP {
		t.PrivateIP = host
		changed = true
	}

	if w.ReclaimNoticeAt != nil && t.ReclaimNoticeAt == nil {
		noticeAt := w.ReclaimNoticeAt.UTC()
		t.ReclaimNoticeAt = &noticeAt
		t.drainReason = "reclaimed"
		changed = true

		data := map[string]any{"notice_at": noticeAt}
		if w.ReclaimAt != nil {
			data["reclaim_at"] = w.ReclaimAt.UTC()
		}
		b.emit(Event{
			Type:       "instance.reclaim_notice",
			Severity:   "warning",
			Region:     t.Region,
			Workload:   t.Workload,
			InstanceID: t.ID,
			GatewayID:  gw.ID,
			Message:    fmt.Sprintf("Instance %s will be reclaimed by the cloud.", t.ID),
			Data:       mustJSON(data),
		})

		b.recoveries = append(b.recoveries, &pendingRecovery{
			Recovery: Recovery{
				ReclaimedInstanceID: t.ID,
				NoticeAt:            noticeAt,
			},
			workload: t.Workload,
			region:   t.Region,
		})
	}

	if w.DeployError == "" && w.Revision != "" && w.Revision != t.Revision {
		t.Revision = w.Revision
		changed = true
	}

	switch w.State {
	case wire.WorkerRegistering:
		if t.State == StateLaunching {
			t.State = StateRegistering
			changed = true
		}

	case wire.WorkerUpdating:
		if t.State == StateReady {
			t.State = StateUpdating
			changed = true
		}

	case wire.WorkerReady:
		if t.State == StateLaunching || t.State == StateRegistering {
			readyAt := now
			if w.ReadyAt != nil {
				readyAt = w.ReadyAt.UTC()
			}
			t.State = StateReady
			t.ReadyAt = &readyAt
			changed = true

			b.emit(Event{
				Type:       "instance.ready",
				Region:     t.Region,
				Workload:   t.Workload,
				InstanceID: t.ID,
				GatewayID:  gw.ID,
				Message:    fmt.Sprintf("Instance %s is taking work, %.0f seconds after launch.", t.ID, readyAt.Sub(t.LaunchedAt).Seconds()),
				Data:       mustJSON(map[string]float64{"boot_seconds": readyAt.Sub(t.LaunchedAt).Seconds()}),
			})
			b.completeRecovery(t)
		}

		if t.State == StateUpdating {
			t.State = StateReady
			changed = true
		}
		if t.redeployTo != "" && t.Revision == t.redeployTo {
			b.emit(Event{
				Type:       "instance.redeployed",
				Region:     t.Region,
				Workload:   t.Workload,
				InstanceID: t.ID,
				GatewayID:  gw.ID,
				Message:    fmt.Sprintf("Instance %s runs %s revision %s and is taking work again, %.0f seconds after the redeploy started.", t.ID, t.Workload, t.Revision, now.Sub(t.redeployAt).Seconds()),
				Data:       mustJSON(map[string]any{"revision": t.Revision, "seconds": now.Sub(t.redeployAt).Seconds()}),
			})
			t.redeployTo = ""
		}

	case wire.WorkerDraining, wire.WorkerDrained:
		if t.State != StateDraining {
			t.State = StateDraining
			changed = true

			reason := t.drainReason
			if reason == "" {
				reason = "drained"
			}
			b.emit(Event{
				Type:       "instance.draining",
				Region:     t.Region,
				Workload:   t.Workload,
				InstanceID: t.ID,
				GatewayID:  gw.ID,
				Message:    fmt.Sprintf("Instance %s stopped taking new work (%s).", t.ID, reason),
				Data:       mustJSON(map[string]string{"reason": reason}),
			})
		}

		if w.State == wire.WorkerDrained {
			b.markRecoveryDrained(t.ID, now)
			if !t.terminating {
				t.terminating = true
				reason := t.drainReason
				if reason == "" {
					reason = "drained"
				}
				*terminates = append(*terminates, terminateAction{id: t.ID, driver: t.Driver, reason: reason})
			}
		}

	case wire.WorkerFailed:
		if t.terminating {
			break
		}

		reason := "unhealthy"
		if w.DeployError != "" {
			reason = "deploy_failed"
			b.failDeploy(t, w.Revision, w.DeployError)
		}
		t.terminating = true
		*terminates = append(*terminates, terminateAction{id: t.ID, driver: t.Driver, reason: reason})
	}

	if changed {
		b.saveInstance(t)
	}
}

/**
 * completeRecovery 把新 ready 的实例算作最早一次同服务回收的替补, 调用方要持有 mu。
 */
func (b *Brain) completeRecovery(t *tracked) {
	for i, r := range b.recoveries {
		if r.workload != t.Workload || r.ReclaimedInstanceID == t.ID {
			continue
		}
		if t.ReadyAt.Before(r.NoticeAt) {
			continue
		}

		readyAt := *t.ReadyAt
		r.ReplacementInstanceID = t.ID
		r.ReplacementReadyAt = &readyAt
		r.RecoverySeconds = readyAt.Sub(r.NoticeAt).Seconds()
		b.recoveries = append(b.recoveries[:i], b.recoveries[i+1:]...)

		b.emit(Event{
			Type:       "recovery.completed",
			Region:     r.region,
			Workload:   r.workload,
			InstanceID: r.ReclaimedInstanceID,
			Message: fmt.Sprintf(
				"Reclaim of %s recovered by %s in %.0f seconds.",
				r.ReclaimedInstanceID,
				t.ID,
				r.RecoverySeconds,
			),
			Data: mustJSON(r.Recovery),
		})
		return
	}
}

/**
 * markRecoveryDrained 记下被回收实例排空完成的时间, 调用方要持有 mu。
 */
func (b *Brain) markRecoveryDrained(id string, at time.Time) {
	for _, r := range b.recoveries {
		if r.ReclaimedInstanceID == id && r.DrainedAt == nil {
			drainedAt := at
			r.DrainedAt = &drainedAt
			return
		}
	}
}
