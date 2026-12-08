package brain

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/Alhamdulillah-R/gleaner/cloud"
	"github.com/Alhamdulillah-R/gleaner/optimizer"
	"github.com/Alhamdulillah-R/gleaner/wire"
	"github.com/Alhamdulillah-R/gleaner/workload"
)

type launchAction struct {
	item         optimizer.Item
	offering     cloud.Offering
	gateway      string
	gatewayID    string
	spec         workload.Spec
	imageID      string
	imageVersion string
	maxPrice     float64
}

/**
 * launchBackoff 是一个 (地域, 可用区, 机型) 连续开机失败的次数和下次能试的时间。
 */
type launchBackoff struct {
	failures int
	until    time.Time
}

type terminateAction struct {
	id     string
	driver string
	reason string
}

type groupKey struct {
	workload     string
	driver       string
	region       string
	instanceType string
}

/**
 * reconcile 跑一轮对账: 刷新报价和实例, 算方案, 开关实例。
 */
func (b *Brain) reconcile(ctx context.Context) {
	b.syncProviders(ctx)
	b.syncGateways(ctx)
	b.provisionRegions(ctx)
	b.pruneImages(ctx)

	now := time.Now().UTC()
	dayStart := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)
	spentToday, spendErr := b.spendTotal(ctx, dayStart, now)
	if spendErr != nil {
		log.Printf("[Error] brain: %v", spendErr)
	}

	launches, terminates := b.decide(spentToday, spendErr)
	b.execute(ctx, launches, terminates)
}

/**
 * syncProviders 用云厂商的实例列表校正内存状态。
 */
func (b *Brain) syncProviders(ctx context.Context) {
	tags := map[string]string{"gleaner": b.cfg.Name}

	for name, p := range b.providers {
		// 设置里的地域加上还有实例的地域, 停用的地域里的实例也要继续跟踪
		b.mu.Lock()
		regionSet := map[string]bool{}
		for _, r := range b.settings.Regions {
			if r.Driver == name {
				regionSet[r.Region] = true
			}
		}
		for _, t := range b.instances {
			if t.Driver == name {
				regionSet[t.Region] = true
			}
		}
		b.mu.Unlock()

		regions := slices.Sorted(maps.Keys(regionSet))
		live, err := p.List(ctx, regions, tags)

		b.mu.Lock()
		if err != nil {
			log.Printf("[Warning] brain: list instances of %s: %v", name, err)
			b.raiseAlert(Alert{
				ID:       "driver:list:" + name,
				Severity: "warning",
				Kind:     "driver_error",
				Message:  fmt.Sprintf("Cannot list instances of %s: %v", name, err),
			})
			b.mu.Unlock()
			continue
		}
		b.clearAlert("driver:list:" + name)

		seen := map[string]bool{}
		for _, ci := range live {
			seen[ci.ID] = true

			t, ok := b.instances[ci.ID]
			if !ok {
				b.adopt(ctx, name, ci)
				continue
			}
			if t.State == StateLaunching && ci.State == cloud.StateRunning {
				t.State = StateRegistering
				t.PrivateIP = ci.PrivateIP
				b.saveInstance(t)
			}
		}

		for _, t := range b.instances {
			if t.Driver != name || seen[t.ID] || t.terminating {
				continue
			}
			// 云厂商的列表有延迟, 刚开的机器可能还没出现
			if time.Since(t.LaunchedAt) < 2*time.Minute {
				continue
			}

			reason := "lost"
			if t.ReclaimNoticeAt != nil {
				reason = "reclaimed"
			}
			b.markTerminated(t, reason)
		}
		b.mu.Unlock()
	}
}

/**
 * adopt 收编云上有、内存里没有的实例, 调用方要持有 mu。
 */
func (b *Brain) adopt(ctx context.Context, driver string, ci cloud.Instance) {
	if ci.State == cloud.StateStopping {
		return
	}

	prev, found, err := b.store.instance(ctx, ci.ID)
	if err != nil {
		log.Printf("[Error] brain: %v", err)
		return
	}
	if found && prev.State == StateTerminated {
		return
	}

	t := &tracked{
		Instance: Instance{
			ID:           ci.ID,
			Driver:       driver,
			Region:       ci.Region,
			Zone:         ci.Zone,
			InstanceType: ci.InstanceType,
			State:        StateRegistering,
			Workload:     ci.Tags["gleaner-workload"],
			Revision:     ci.Tags["gleaner-revision"],
			ImageVersion: ci.Tags["gleaner-image"],
			Gleaner:      ci.Tags["gleaner-binary"],
			PrivateIP:    ci.PrivateIP,
			LaunchedAt:   ci.LaunchedAt.UTC(),
		},
	}

	off, ok := b.catalogOffering(driver, ci.Region, ci.Zone, ci.InstanceType)
	if ok {
		t.CPU = off.CPU
		t.MemoryGiB = off.MemoryGiB
		t.Arch = off.Arch
		t.PricePerHour = off.PricePerHour
		t.Currency = off.Currency
	}

	b.instances[t.ID] = t
	b.saveInstance(t)
	b.emit(Event{
		Type:       "instance.launched",
		Region:     t.Region,
		Workload:   t.Workload,
		InstanceID: t.ID,
		Message:    fmt.Sprintf("Adopted instance %s found running in %s.", t.ID, optimizer.RegionKey(driver, t.Region)),
		Data:       mustJSON(map[string]bool{"adopted": true}),
	})
}

/**
 * decide 算方案并决定这一轮要开、要关、要排空哪些实例。
 */
func (b *Brain) decide(spentToday float64, spendErr error) ([]launchAction, []terminateAction) {
	b.mu.Lock()
	defer b.mu.Unlock()

	now := time.Now().UTC()
	s := b.settings
	b.checkGateways(now)

	// 上一轮释放失败的先重试, 暂停时也要释放
	var retries []terminateAction
	for _, t := range b.instances {
		if t.terminateRetry != "" {
			retries = append(retries, terminateAction{id: t.ID, driver: t.Driver, reason: t.terminateRetry})
			t.terminateRetry = ""
		}
	}

	opt, err := optimizer.Open(s.Placement.Optimizer)
	if err != nil {
		log.Printf("[Error] brain: %v", err)
		return nil, retries
	}

	plan, err := opt.Plan(context.Background(), b.optimizerState(s), demands(s))
	if err != nil {
		log.Printf("[Error] brain: optimizer %s: %v", s.Placement.Optimizer, err)
		return nil, retries
	}
	b.plan = plan
	b.planAt = now

	if plan.Feasible {
		b.clearAlert("plan")
	} else {
		b.raiseAlert(Alert{
			ID:       "plan",
			Severity: "warning",
			Kind:     "below_target",
			Message:  "No feasible placement: " + plan.InfeasibleReason,
		})
	}

	b.checkMarkets(s)
	b.finishRollout()

	if b.control.Paused {
		return nil, retries
	}

	var launches []launchAction
	terminates := retries
	raised := map[string]bool{}

	// 开机后迟迟没注册的直接释放
	timeout := time.Duration(s.Budget.RegisterTimeoutMinutes) * time.Minute
	for _, t := range b.instances {
		if t.terminating || (t.State != StateLaunching && t.State != StateRegistering) {
			continue
		}
		if now.Sub(t.LaunchedAt) <= timeout {
			continue
		}

		t.terminating = true
		terminates = append(terminates, terminateAction{id: t.ID, driver: t.Driver, reason: "register_timeout"})
		b.emit(Event{
			Type:       "instance.register_timeout",
			Severity:   "warning",
			Region:     t.Region,
			Workload:   t.Workload,
			InstanceID: t.ID,
			Message:    fmt.Sprintf("Instance %s did not register within %d minutes.", t.ID, s.Budget.RegisterTimeoutMinutes),
		})
	}

	// 服务设置变了, 上一版的失败就不算数了
	for name, failure := range b.deployFailures {
		w, ok := workloadSettings(s, name)
		if ok && b.workloadSpec(s.SettingsBody, w).Revision == failure.Revision {
			continue
		}
		delete(b.deployFailures, name)
		b.clearAlert("deploy:" + name)
	}

	// 重新部署后迟迟没回来接活的算失败
	for _, t := range b.instances {
		if t.redeployTo == "" || t.terminating {
			continue
		}
		w, ok := workloadSettings(s, t.Workload)
		if !ok {
			continue
		}
		limit := time.Duration(w.DeployTimeoutSeconds)*time.Second + timeout
		if now.Sub(t.redeployAt) <= limit {
			continue
		}

		b.failDeploy(t, t.redeployTo, fmt.Sprintf("Instance did not take work again within %s after the redeploy started.", limit))
		t.terminating = true
		terminates = append(terminates, terminateAction{id: t.ID, driver: t.Driver, reason: "deploy_failed"})
	}

	planned := map[groupKey]bool{}
	for _, item := range plan.Items {
		planned[groupKey{item.Workload, item.Driver, item.Region, item.InstanceType}] = true
	}

	perHour := 0.0
	regionCount := map[string]int{}
	active := map[groupKey][]*tracked{}
	for _, t := range b.instances {
		perHour += t.PricePerHour

		if t.terminating || t.drainRequested || t.State == StateDraining {
			continue
		}
		k := groupKey{t.Workload, t.Driver, t.Region, t.InstanceType}
		active[k] = append(active[k], t)

		// 等着被换掉的不占地域名额, 不然换机型或换镜像时新机器开不出来, 旧机器又要等新机器 ready 才撤
		if planned[k] && b.imageCurrent(s, t) {
			regionCount[optimizer.RegionKey(t.Driver, t.Region)]++
		}
	}

	tryLaunch := func(item optimizer.Item) {
		rk := optimizer.RegionKey(item.Driver, item.Region)

		if spendErr != nil {
			return
		}
		if spentToday >= s.Budget.MaxPerDay {
			raised["budget:day"] = true
			b.raiseAlert(Alert{
				ID:       "budget:day",
				Severity: "critical",
				Kind:     "budget_cap_hit",
				Message:  fmt.Sprintf("Spent %.2f %s today, at the daily cap of %.2f. No new instances.", spentToday, s.Budget.Currency, s.Budget.MaxPerDay),
			})
			return
		}

		rs, ok := regionSettings(s, item.Driver, item.Region)
		if !ok || !rs.Enabled || regionCount[rk] >= rs.MaxInstances {
			return
		}

		off, ok := b.cheapestOffering(s, item.Driver, item.Region, item.InstanceType)
		if !ok {
			return
		}
		maxPrice := 0.0
		if rs.MaxSpotPrice != nil {
			if off.PricePerHour > *rs.MaxSpotPrice {
				return
			}
			maxPrice = *rs.MaxSpotPrice
		}

		if perHour+off.PricePerHour > s.Budget.MaxPerHour {
			raised["budget:hour"] = true
			b.raiseAlert(Alert{
				ID:       "budget:hour",
				Severity: "critical",
				Kind:     "budget_cap_hit",
				Message:  fmt.Sprintf("Fleet costs %.4f %s per hour, one more %s would pass the hourly cap of %.4f.", perHour, s.Budget.Currency, item.InstanceType, s.Budget.MaxPerHour),
			})
			return
		}

		gw := b.onlineGateway(item.Driver, item.Region)
		if gw == nil {
			raised["nogw:"+rk] = true
			b.raiseAlert(Alert{
				ID:       "nogw:" + rk,
				Severity: "warning",
				Kind:     "below_target",
				Message:  fmt.Sprintf("No gateway online in %s, cannot launch there.", rk),
			})
			return
		}

		w, ok := workloadSettings(s, item.Workload)
		if !ok {
			return
		}
		spec := b.workloadSpec(s.SettingsBody, w)

		// 当前版本部署失败过, 再开也是失败
		failure := b.deployFailures[w.Name]
		if failure != nil && failure.Revision == spec.Revision {
			return
		}
		img, _ := imageSettings(s, item.Driver, item.Region)
		// 配方变了说明换了 gleaner, 旧镜像里的 agent 跟不上新的部署方式, 等新镜像做好再开
		recipe, _, err := b.imageRecipe(item.Driver)
		if err == nil && img.Version != "" && recipeOf(img.Version) != recipe {
			return
		}

		launches = append(launches, launchAction{
			item:         item,
			offering:     off,
			gateway:      gw.PrivateAddr,
			gatewayID:    gw.ID,
			spec:         spec,
			imageID:      img.ImageID,
			imageVersion: img.Version,
			maxPrice:     maxPrice,
		})
		perHour += off.PricePerHour
		regionCount[rk]++
	}

	wanted := map[groupKey]bool{}
	satisfied := map[string]bool{}
	for _, item := range plan.Items {
		k := groupKey{item.Workload, item.Driver, item.Region, item.InstanceType}
		wanted[k] = true
		if _, seen := satisfied[item.Workload]; !seen {
			satisfied[item.Workload] = true
		}

		var fresh, freshReady, outdated []*tracked
		for _, t := range active[k] {
			if !b.imageCurrent(s, t) {
				outdated = append(outdated, t)
				continue
			}
			fresh = append(fresh, t)
			if t.State == StateReady {
				freshReady = append(freshReady, t)
			}
		}
		if len(freshReady) < item.Count {
			satisfied[item.Workload] = false
		}

		for range item.Count - len(fresh) {
			tryLaunch(item)
		}

		// 多出来的先撤没 ready 的, 再撤最新 ready 的
		if extra := len(fresh) - item.Count; extra > 0 {
			slices.SortFunc(fresh, func(x, y *tracked) int {
				return cmp.Or(
					cmp.Compare(rank(x), rank(y)),
					y.LaunchedAt.Compare(x.LaunchedAt),
				)
			})
			for _, t := range fresh[:extra] {
				b.retire(t, "scaled_down", &terminates)
			}
		}

		// 新镜像 ready 够数了才撤旧镜像的
		if len(freshReady) >= item.Count {
			for _, t := range outdated {
				b.retire(t, "rollout", &terminates)
			}
		}

		b.pickRedeploy(s, item.Workload, fresh, now)
	}

	// 不在方案里的组: 服务不要了直接撤, 方案排不出来时保留, 新方案到位后再撤
	for k, list := range active {
		if wanted[k] {
			continue
		}

		w, exists := workloadSettings(s, k.workload)
		unwanted := !exists || w.TargetConcurrency == 0
		done, planned := satisfied[k.workload]
		if !unwanted && !(planned && done) {
			continue
		}

		for _, t := range list {
			b.retire(t, "scaled_down", &terminates)
		}
	}

	b.announceDrained()

	for id := range b.alerts {
		transient := id == "budget:day" || id == "budget:hour" || strings.HasPrefix(id, "nogw:")
		if transient && !raised[id] {
			b.clearAlert(id)
		}
	}
	return launches, terminates
}

/**
 * rank 决定撤实例的先后: 没 ready 的先撤。
 */
func rank(t *tracked) int {
	if t.State == StateReady {
		return 1
	}
	return 0
}

/**
 * retire 撤掉一台: ready 的先排空, 其余直接释放, 调用方要持有 mu。
 */
func (b *Brain) retire(t *tracked, reason string, terminates *[]terminateAction) {
	t.redeployTo = ""
	if (t.State == StateReady || t.State == StateUpdating) && t.GatewayID != "" {
		t.drainRequested = true
		t.drainReason = reason
		return
	}
	t.terminating = true
	*terminates = append(*terminates, terminateAction{id: t.ID, driver: t.Driver, reason: reason})
}

/**
 * execute 调云厂商执行这一轮的开关机。
 */
func (b *Brain) execute(ctx context.Context, launches []launchAction, terminates []terminateAction) {
	for _, a := range terminates {
		b.terminate(ctx, a)
	}
	for _, a := range launches {
		b.launch(ctx, a)
	}
}

func (b *Brain) terminate(ctx context.Context, a terminateAction) {
	err := b.providers[a.driver].Terminate(ctx, []string{a.id})

	b.mu.Lock()
	defer b.mu.Unlock()

	t, ok := b.instances[a.id]
	if err != nil {
		log.Printf("[Error] brain: terminate %s: %v", a.id, err)
		b.raiseAlert(Alert{
			ID:         "driver:terminate:" + a.id,
			Severity:   "critical",
			Kind:       "driver_error",
			Message:    fmt.Sprintf("Cannot release %s: %v", a.id, err),
			InstanceID: a.id,
		})
		if ok {
			t.terminateRetry = a.reason
		}
		return
	}

	b.clearAlert("driver:terminate:" + a.id)
	if ok {
		b.markTerminated(t, a.reason)
	}
}

func (b *Brain) launch(ctx context.Context, a launchAction) {
	backoffKey := optimizer.RegionKey(a.item.Driver, a.item.Region) + "/" + a.offering.Zone + "/" + a.item.InstanceType

	b.mu.Lock()
	secret := b.gatewaySecret(a.gatewayID)
	backoff := b.launchBackoff[backoffKey]
	b.mu.Unlock()

	// 连续失败的可用区按退避时间再试, 退避期间候选里没有它, 方案会换别的可用区或机型
	if backoff != nil && time.Now().Before(backoff.until) {
		return
	}

	userData, err := json.Marshal(wire.UserData{
		Role:     wire.RoleAgent,
		Gateway:  a.gateway,
		Token:    wire.NewToken(secret),
		Workload: a.spec,
		Slots:    a.item.Slots,
		Gleaner:  b.binaries[builderPlatform].sha256,
	})
	if err != nil {
		log.Printf("[Error] brain: encode user data: %v", err)
		return
	}

	spec := cloud.LaunchSpec{
		Region:          a.item.Region,
		Zone:            a.offering.Zone,
		InstanceType:    a.item.InstanceType,
		Image:           a.imageID,
		UserData:        string(userData),
		MaxPricePerHour: a.maxPrice,
		Tags: map[string]string{
			"gleaner":          b.cfg.Name,
			"gleaner-workload": a.item.Workload,
			"gleaner-revision": a.spec.Revision,
			"gleaner-image":    a.imageVersion,
			"gleaner-binary":   b.binaries[builderPlatform].sha256,
		},
	}

	ci, err := b.providers[a.item.Driver].Launch(ctx, spec)

	b.mu.Lock()
	defer b.mu.Unlock()

	rk := optimizer.RegionKey(a.item.Driver, a.item.Region)
	if err != nil {
		state := b.launchBackoff[backoffKey]
		if state == nil {
			state = &launchBackoff{}
			b.launchBackoff[backoffKey] = state
		}
		state.failures++
		delay := min(10*time.Second<<min(state.failures-1, 6), 10*time.Minute)
		state.until = time.Now().Add(delay)

		log.Printf("[Error] brain: launch %s in %s %s (failure %d, next try in %s): %v", a.item.InstanceType, rk, a.offering.Zone, state.failures, delay, err)
		b.raiseAlert(Alert{
			ID:       "driver:launch:" + rk,
			Severity: "warning",
			Kind:     "driver_error",
			Message:  fmt.Sprintf("Cannot launch %s in %s: %v", a.item.InstanceType, rk, err),
		})
		b.emit(Event{
			Type:     "instance.launch_failed",
			Severity: "warning",
			Region:   a.item.Region,
			Workload: a.item.Workload,
			Message:  fmt.Sprintf("Launching %s in %s failed (%d in a row, next try in %s): %v", a.item.InstanceType, a.offering.Zone, state.failures, delay, err),
			Data:     mustJSON(map[string]any{"instance_type": a.item.InstanceType, "zone": a.offering.Zone, "error": err.Error(), "failures": state.failures, "retry_in_seconds": int(delay.Seconds())}),
		})
		return
	}
	delete(b.launchBackoff, backoffKey)
	b.clearAlert("driver:launch:" + rk)

	launchedAt := ci.LaunchedAt.UTC()
	if launchedAt.IsZero() {
		launchedAt = time.Now().UTC()
	}

	state := StateLaunching
	if ci.State == cloud.StateRunning {
		state = StateRegistering
	}

	t := &tracked{
		Instance: Instance{
			ID:           ci.ID,
			Driver:       a.item.Driver,
			Region:       a.item.Region,
			Zone:         ci.Zone,
			InstanceType: a.item.InstanceType,
			CPU:          a.offering.CPU,
			MemoryGiB:    a.offering.MemoryGiB,
			Arch:         a.offering.Arch,
			State:        state,
			PricePerHour: a.offering.PricePerHour,
			Currency:     a.offering.Currency,
			Workload:     a.item.Workload,
			Revision:     a.spec.Revision,
			ImageVersion: a.imageVersion,
			Gleaner:      b.binaries[builderPlatform].sha256,
			PrivateIP:    ci.PrivateIP,
			LaunchedAt:   launchedAt,
		},
	}
	b.instances[t.ID] = t
	b.saveInstance(t)
	b.emit(Event{
		Type:       "instance.launched",
		Region:     t.Region,
		Workload:   t.Workload,
		InstanceID: t.ID,
		Message:    fmt.Sprintf("Launched %s %s in %s for %s.", t.InstanceType, t.ID, t.Zone, t.Workload),
		Data: mustJSON(map[string]any{
			"instance_type":  t.InstanceType,
			"zone":           t.Zone,
			"price_per_hour": t.PricePerHour,
		}),
	})
}

/**
 * checkGateways 把超过 30 秒没心跳的 gateway 记成失联, 调用方要持有 mu。
 */
func (b *Brain) checkGateways(now time.Time) {
	for _, gw := range b.gateways {
		if gw.Status != "online" || now.Sub(gw.lastHeartbeat) <= 30*time.Second {
			continue
		}

		gw.Status = "lost"
		b.raiseAlert(Alert{
			ID:        "gateway:" + gw.ID,
			Severity:  "critical",
			Kind:      "gateway_lost",
			Message:   fmt.Sprintf("Gateway %s in %s stopped sending heartbeats.", gw.ID, gw.Region),
			GatewayID: gw.ID,
		})
		b.emit(Event{
			Type:      "gateway.lost",
			Severity:  "critical",
			Region:    gw.Region,
			GatewayID: gw.ID,
			Message:   fmt.Sprintf("Gateway %s in %s stopped sending heartbeats.", gw.ID, gw.Region),
		})
	}
}

/**
 * finishRollout 在没有旧版实例后结束版本切换, 调用方要持有 mu。
 */
func (b *Brain) finishRollout() {
	if !b.rollout {
		return
	}
	for _, t := range b.instances {
		if !b.upToDate(b.settings, t) {
			return
		}
	}

	b.rollout = false
	b.emit(Event{
		Type:    "rollout.completed",
		Message: "Every instance runs the current version.",
	})
}

/**
 * upToDate 判断实例的镜像和服务版本是不是都是当前的。
 */
func (b *Brain) upToDate(s Settings, t *tracked) bool {
	w, ok := workloadSettings(s, t.Workload)
	if !ok {
		return false
	}
	return b.imageCurrent(s, t) && t.Revision == b.workloadSpec(s.SettingsBody, w).Revision
}

/**
 * imageCurrent 判断实例是不是用当前镜像和当前 gleaner 开的, 不是就要换机器, 服务旧了原地重新部署就行。
 */
func (b *Brain) imageCurrent(s Settings, t *tracked) bool {
	img, _ := imageSettings(s, t.Driver, t.Region)
	// 换下来的 gateway 上的实例也算旧的, 新的开到别的 gateway 上 ready 了再撤
	return t.ImageVersion == img.Version && t.Gleaner == b.binaries[builderPlatform].sha256 && !b.draining[t.GatewayID]
}

/**
 * pickRedeploy 在一组实例里挑一台跑旧版服务的原地重新部署, 同组一次只换一台, 调用方要持有 mu。
 */
func (b *Brain) pickRedeploy(s Settings, name string, group []*tracked, now time.Time) {
	w, ok := workloadSettings(s, name)
	if !ok {
		return
	}
	rev := b.workloadSpec(s.SettingsBody, w).Revision

	failure := b.deployFailures[name]
	if failure != nil && failure.Revision == rev {
		return
	}

	for _, t := range group {
		if t.redeployTo == "" {
			continue
		}
		// 换到一半设置又变了, 直接换成最新的
		if t.redeployTo != rev {
			t.redeployTo = rev
			t.redeployAt = now
		}
		return
	}

	for _, t := range group {
		if t.State != StateReady || t.Revision == rev {
			continue
		}
		// 没报过版本的是原地重新部署之前的 agent, 收不到新的部署, 等它跟着新镜像换掉
		if t.Revision == "" {
			continue
		}

		t.redeployTo = rev
		t.redeployAt = now
		b.emit(Event{
			Type:       "instance.redeploying",
			Region:     t.Region,
			Workload:   t.Workload,
			InstanceID: t.ID,
			Message:    fmt.Sprintf("Redeploying %s revision %s on instance %s.", name, rev, t.ID),
			Data:       mustJSON(map[string]string{"from_revision": t.Revision, "to_revision": rev}),
		})
		return
	}
}

/**
 * failDeploy 记下一次部署失败: 这个版本不再开机和重新部署, 调用方要持有 mu。
 */
func (b *Brain) failDeploy(t *tracked, revision, message string) {
	t.redeployTo = ""

	failure := &DeployFailure{
		Revision:   revision,
		InstanceID: t.ID,
		At:         time.Now().UTC(),
		Error:      message,
	}
	// 部署记录先到了就直接链上, 后到的由 handleInternalDeploy 补
	id, found, err := b.store.latestDeploy(context.Background(), t.ID, revision)
	if err != nil {
		log.Printf("[Error] brain: %v", err)
	}
	if found {
		failure.DeployID = id
	}
	b.deployFailures[t.Workload] = failure

	b.raiseAlert(Alert{
		ID:       "deploy:" + t.Workload,
		Severity: "critical",
		Kind:     "deploy_failed",
		Message:  fmt.Sprintf("Deploying %s revision %s failed on %s. Rollout stopped, fix the workload settings or redeploy.", t.Workload, revision, t.ID),
	})
	b.emit(Event{
		Type:       "deploy.failed",
		Severity:   "critical",
		Region:     t.Region,
		Workload:   t.Workload,
		InstanceID: t.ID,
		Message:    fmt.Sprintf("Deploying %s revision %s failed on instance %s.", t.Workload, revision, t.ID),
		Data:       mustJSON(failure),
	})
}

/**
 * onlineGateway 找某个地域在线、没在换下的 gateway, 调用方要持有 mu。
 */
func (b *Brain) onlineGateway(driver, region string) *gatewayState {
	var best *gatewayState
	for _, gw := range b.gateways {
		if gw.Status != "online" || gw.Driver != driver || gw.Region != region || b.draining[gw.ID] {
			continue
		}
		// 一个地域有几台时开给 worker 最少的那台
		if best == nil || len(gw.workers) < len(best.workers) || (len(gw.workers) == len(best.workers) && gw.ID < best.ID) {
			best = gw
		}
	}
	return best
}

/**
 * launchOfferings 列出地域里选机规则允许、能开、已经有价格的报价, 开机退避中的可用区不算; 调用方要持有 mu。
 */
func (b *Brain) launchOfferings(s Settings, driver, region string) []cloud.Offering {
	view := b.marketOf(driver, region, func(off cloud.Offering) bool {
		return off.Launchable && s.Machines.rejects(off) == ""
	}, true)

	now := time.Now()
	var list []cloud.Offering
	for _, off := range view.offerings {
		backoff := b.launchBackoff[optimizer.RegionKey(driver, region)+"/"+off.Zone+"/"+off.InstanceType]
		if backoff != nil && now.Before(backoff.until) {
			continue
		}
		list = append(list, off)
	}
	return list
}

/**
 * cheapestOffering 找某个机型在地域里能开、算上风险最便宜的可用区报价, 调用方要持有 mu。
 */
func (b *Brain) cheapestOffering(s Settings, driver, region, instanceType string) (cloud.Offering, bool) {
	var best cloud.Offering
	found := false
	for _, off := range b.launchOfferings(s, driver, region) {
		if off.InstanceType != instanceType {
			continue
		}
		if !found || riskyPrice(s, off) < riskyPrice(s, best) {
			best = off
			found = true
		}
	}
	return best, found
}

/**
 * catalogOffering 找一台已有实例的规格和价格, 价格还没查到时 PricePerHour 为 0; 调用方要持有 mu。
 */
func (b *Brain) catalogOffering(driver, region, zone, instanceType string) (cloud.Offering, bool) {
	cat, ok := b.markets[driver].catalogs[region]
	if !ok {
		return cloud.Offering{}, false
	}

	view := b.marketOf(driver, region, func(off cloud.Offering) bool {
		return off.InstanceType == instanceType
	}, true)
	for _, off := range view.offerings {
		if off.Zone == zone {
			return off, true
		}
	}
	for _, off := range cat.offerings {
		if off.Zone == zone && off.InstanceType == instanceType {
			return off, true
		}
	}
	return cloud.Offering{}, false
}

/**
 * checkMarkets 为启用地域的目录查询失败发告警, allow 名单里在所有启用地域都买不到的条目也发告警; 调用方要持有 mu。
 */
func (b *Brain) checkMarkets(s Settings) {
	seen := map[string]bool{}
	loaded := true

	for _, r := range s.Regions {
		if !r.Enabled {
			continue
		}
		key := optimizer.RegionKey(r.Driver, r.Region)
		cat, ok := b.markets[r.Driver].catalogs[r.Region]
		if !ok || cat.at.IsZero() {
			loaded = false
			continue
		}

		if cat.err != "" {
			loaded = false
			b.raiseAlert(Alert{
				ID:       "driver:catalog:" + key,
				Severity: "warning",
				Kind:     "driver_error",
				Message:  fmt.Sprintf("Cannot read the spot catalog of %s: %s", key, cat.err),
			})
			continue
		}
		b.clearAlert("driver:catalog:" + key)

		for _, off := range cat.offerings {
			seen[off.InstanceType] = true
			seen[off.Family] = true
		}
	}

	for id := range b.alerts {
		entry, ok := strings.CutPrefix(id, "machines:unavailable:")
		if ok && (s.Machines.ListMode != "allow" || !slices.Contains(s.Machines.List, entry)) {
			b.clearAlert(id)
		}
	}
	for _, entry := range s.Machines.List {
		id := "machines:unavailable:" + entry
		if s.Machines.ListMode == "allow" && loaded && !seen[entry] {
			b.raiseAlert(Alert{
				ID:       id,
				Severity: "warning",
				Kind:     "instance_type_unavailable",
				Message:  fmt.Sprintf("%s in the allow list is not sold as spot in any enabled region.", entry),
			})
			continue
		}
		if loaded {
			b.clearAlert(id)
		}
	}
}

func demands(s Settings) []optimizer.Demand {
	var list []optimizer.Demand
	for _, w := range s.Workloads {
		list = append(list, optimizer.Demand{
			Workload:          w.Name,
			TargetConcurrency: w.TargetConcurrency,
			CPUPerSlot:        w.CPUPerSlot,
			MemoryGiBPerSlot:  w.MemoryGiBPerSlot,
			ReservedMemoryGiB: s.Placement.ReservedMemoryGiB,
			SLAP95:            time.Duration(w.SLAP95Ms) * time.Millisecond,
			SpreadRegions:     w.SpreadRegions,
			RegionBalance:     w.RegionBalance,
		})
	}
	return list
}

func regionSettings(s Settings, driver, region string) (RegionSettings, bool) {
	for _, r := range s.Regions {
		if r.Driver == driver && r.Region == region {
			return r, true
		}
	}
	return RegionSettings{}, false
}

func workloadSettings(s Settings, name string) (WorkloadSettings, bool) {
	for _, w := range s.Workloads {
		if w.Name == name {
			return w, true
		}
	}
	return WorkloadSettings{}, false
}

func imageSettings(s Settings, driver, region string) (ImageSettings, bool) {
	for _, img := range s.Images {
		if img.Driver == driver && img.Region == region {
			return img, true
		}
	}
	return ImageSettings{}, false
}
