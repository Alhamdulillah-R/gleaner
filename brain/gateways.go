package brain

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/Alhamdulillah-R/gleaner/wire"
)

const (
	// 导入命令生成后多久内要在机器上跑, 过期没报到的记录会删掉
	importTokenTTL = 24 * time.Hour
	// 连续这么多次心跳 (每次 5 秒) 超线才告警, 回落到线的 90% 以下同样次数才解除
	gatewayHotBeats = 12
)

/**
 * gatewayLimit 是一项 gateway 负载的告警线, 值是 0 到 1 的占用比例。
 */
type gatewayLimit struct {
	key   string
	what  string
	limit float64
}

var gatewayLimits = []gatewayLimit{
	{key: "cpu", what: "CPU", limit: 0.85},
	{key: "memory", what: "memory", limit: 0.90},
	{key: "bandwidth", what: "public bandwidth", limit: 0.80},
}

/**
 * bandwidthUsage 是网卡发送速率占公网出带宽上限的比例, 不知道上限时 ok 为 false。
 * 网卡计数里也有发给 worker 的内网流量, 所以是偏高的估计。
 */
func bandwidthUsage(load *wire.MachineLoad, capMbps int) (float64, bool) {
	if load == nil || capMbps <= 0 {
		return 0, false
	}
	return load.NetTxMbps / float64(capMbps), true
}

/**
 * gatewayUsage 算一次心跳里各项负载的占用比例, 算不出来的项不在结果里, 调用方要持有 mu。
 */
func (b *Brain) gatewayUsage(id string, load *wire.MachineLoad) map[string]float64 {
	usage := map[string]float64{}
	if load == nil {
		return usage
	}
	usage["cpu"] = load.CPUPercent / 100
	if load.MemoryTotalGiB > 0 {
		usage["memory"] = load.MemoryUsedGiB / load.MemoryTotalGiB
	}
	g, ok := b.imported[id]
	if ok {
		u, known := bandwidthUsage(load, g.PublicBandwidthMbps)
		if known {
			usage["bandwidth"] = u
		}
	}
	return usage
}

/**
 * checkGatewayLoad 按心跳里的负载更新 gateway 的告警, 持续超线一分钟才报, 调用方要持有 mu。
 */
func (b *Brain) checkGatewayLoad(gw *gatewayState, load *wire.MachineLoad) {
	if gw.hot == nil {
		gw.hot = map[string]int{}
		gw.cool = map[string]int{}
	}
	usage := b.gatewayUsage(gw.ID, load)

	for _, l := range gatewayLimits {
		id := "gateway-" + l.key + ":" + gw.ID
		u, ok := usage[l.key]
		if !ok {
			continue
		}

		switch {
		case u > l.limit:
			gw.hot[l.key]++
			gw.cool[l.key] = 0
		case u < 0.9*l.limit:
			gw.cool[l.key]++
			gw.hot[l.key] = 0
		}

		_, raised := b.alerts[id]
		if !raised && gw.hot[l.key] >= gatewayHotBeats {
			message := fmt.Sprintf("Gateway %s in %s has used %.0f%% of its %s for over a minute (alert at %.0f%%).", gw.ID, gw.Region, 100*u, l.what, 100*l.limit)
			b.raiseAlert(Alert{
				ID:        id,
				Severity:  "warning",
				Kind:      "gateway_overloaded",
				Message:   message,
				GatewayID: gw.ID,
			})
			b.emit(Event{
				Type:      "gateway.overloaded",
				Severity:  "warning",
				Region:    gw.Region,
				GatewayID: gw.ID,
				Message:   message,
				Data:      mustJSON(map[string]any{"resource": l.key, "usage": u, "limit": l.limit}),
			})
		}
		if raised && gw.cool[l.key] >= gatewayHotBeats {
			b.clearAlert(id)
		}
	}
}

/**
 * clearGatewayAlerts 清掉一台 gateway 的负载告警, 调用方要持有 mu。
 */
func (b *Brain) clearGatewayAlerts(id string) {
	for _, l := range gatewayLimits {
		b.clearAlert("gateway-" + l.key + ":" + id)
	}
}

/**
 * saveDraining 记下一台 gateway 换不换下来并落库, 调用方要持有 mu。
 */
func (b *Brain) saveDraining(ctx context.Context, id string, draining bool) error {
	if b.draining[id] == draining {
		return nil
	}

	next := maps.Clone(b.draining)
	if draining {
		next[id] = true
	} else {
		delete(next, id)
	}
	raw, err := json.Marshal(slices.Sorted(maps.Keys(next)))
	if err != nil {
		return err
	}
	err = b.store.setKV(ctx, "gateway_draining", string(raw))
	if err != nil {
		return err
	}
	b.draining = next
	delete(b.drainedAnnounced, id)

	region := ""
	gw, ok := b.gateways[id]
	if ok {
		region = gw.Region
	}
	g, ok := b.imported[id]
	if ok {
		region = g.Region
	}

	if draining {
		b.emit(Event{
			Type:      "gateway.draining",
			Region:    region,
			GatewayID: id,
			Message:   fmt.Sprintf("Gateway %s is being replaced: no new workers go to it, its workers move to another gateway in %s.", id, region),
		})
		return nil
	}
	b.emit(Event{
		Type:      "gateway.resumed",
		Region:    region,
		GatewayID: id,
		Message:   fmt.Sprintf("Gateway %s takes new workers again.", id),
	})
	return nil
}

/**
 * announceDrained 给已经没有 worker 的换下 gateway 报一次 gateway.drained, 调用方要持有 mu。
 */
func (b *Brain) announceDrained() {
	for id := range b.draining {
		if b.drainedAnnounced[id] {
			continue
		}
		busy := false
		for _, t := range b.instances {
			if t.GatewayID == id {
				busy = true
			}
		}
		if busy {
			continue
		}

		b.drainedAnnounced[id] = true
		region := ""
		gw, ok := b.gateways[id]
		if ok {
			region = gw.Region
		}
		b.emit(Event{
			Type:      "gateway.drained",
			Region:    region,
			GatewayID: id,
			Message:   fmt.Sprintf("No worker runs on gateway %s any more, remove it and release its machine.", id),
		})
	}
}
