package brain

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"maps"
	"slices"
	"time"

	"github.com/Alhamdulillah-R/gleaner/cloud"
	"github.com/Alhamdulillah-R/gleaner/optimizer"
	"github.com/Alhamdulillah-R/gleaner/wire"
)

/**
 * regionCandidate 是一个 (地域, 机型) 的报价和回收统计。
 */
type regionCandidate struct {
	optimizer.Candidate
	excluded string
	// 观测到的实例天数不够时为 false
	reclaimsKnown bool
	// 挑中的可用区的库存状态和中断率
	stock        string
	interruption *float64
}

/**
 * regionCandidates 列出所有启用地域里的机型, 调用方要持有 mu。
 */
func (b *Brain) regionCandidates(s Settings) []regionCandidate {
	rates := b.reclaimRates()

	var list []regionCandidate
	for _, r := range s.Regions {
		if !r.Enabled {
			continue
		}

		best := map[string]cloud.Offering{}
		for _, off := range b.launchOfferings(s, r.Driver, r.Region) {
			prev, ok := best[off.InstanceType]
			if !ok || riskyPrice(s, off) < riskyPrice(s, prev) {
				best[off.InstanceType] = off
			}
		}

		for instanceType, off := range best {
			c := regionCandidate{
				Candidate: optimizer.Candidate{
					Driver:       r.Driver,
					Region:       r.Region,
					InstanceType: instanceType,
					CPU:          off.CPU,
					MemoryGiB:    off.MemoryGiB,
					Arch:         off.Arch,
					SpotPrice:    off.PricePerHour,
					RegionWeight: r.PreferenceWeight,
					RiskFactor:   riskFactor(s, off),
				},
				stock:        stockOf(off),
				interruption: off.InterruptionRate,
			}

			rate, known := rates[c.Key()]
			c.ReclaimsPerDay = rate
			c.reclaimsKnown = known

			if r.MaxSpotPrice != nil && off.PricePerHour > *r.MaxSpotPrice {
				c.excluded = fmt.Sprintf("spot price %.4f is above the cap of %.4f", off.PricePerHour, *r.MaxSpotPrice)
			}
			list = append(list, c)
		}
	}

	slices.SortFunc(list, func(x, y regionCandidate) int {
		return cmp.Compare(x.Key(), y.Key())
	})
	return list
}

/**
 * sizingState 把一个地域的报价转成 optimizer 的输入, 每个机型取算上风险最便宜的可用区; 调用方要持有 mu。
 */
func (b *Brain) sizingState(s Settings, driver, region string, maxInstances int, offerings []cloud.Offering) optimizer.State {
	rk := optimizer.RegionKey(driver, region)
	state := optimizer.State{
		MaxInstances:    map[string]int{rk: maxInstances},
		StabilityWeight: s.Placement.StabilityWeight,
	}

	weight := 1.0
	rs, ok := regionSettings(s, driver, region)
	if ok {
		weight = rs.PreferenceWeight
	}
	rates := b.reclaimRates()

	best := map[string]cloud.Offering{}
	for _, off := range offerings {
		prev, ok := best[off.InstanceType]
		if !ok || riskyPrice(s, off) < riskyPrice(s, prev) {
			best[off.InstanceType] = off
		}
	}
	for instanceType, off := range best {
		c := optimizer.Candidate{
			Driver:       driver,
			Region:       region,
			InstanceType: instanceType,
			CPU:          off.CPU,
			MemoryGiB:    off.MemoryGiB,
			Arch:         off.Arch,
			SpotPrice:    off.PricePerHour,
			RegionWeight: weight,
			RiskFactor:   riskFactor(s, off),
		}
		c.ReclaimsPerDay = rates[c.Key()]
		state.Candidates = append(state.Candidates, c)
	}
	return state
}

/**
 * cheapestIn 找某个机型算上风险最便宜的可用区报价, 和调度挑的是同一个。
 */
func cheapestIn(s Settings, offerings []cloud.Offering, instanceType string) cloud.Offering {
	var best cloud.Offering
	for _, off := range offerings {
		if off.InstanceType == instanceType && (best.InstanceType == "" || riskyPrice(s, off) < riskyPrice(s, best)) {
			best = off
		}
	}
	return best
}

/**
 * riskFactor 把云厂商给的回收风险折成成本系数: (1 + placement.interruption_weight × 中断率), 不再补货的再除以 machines.closed_stock_weight。
 */
func riskFactor(s Settings, off cloud.Offering) float64 {
	f := 1.0
	if off.InterruptionRate != nil {
		f *= 1 + s.Placement.InterruptionWeight*(*off.InterruptionRate)
	}
	if off.Stock == cloud.StockNoRestock && s.Machines.ClosedStockWeight > 0 {
		f /= s.Machines.ClosedStockWeight
	}
	return f
}

/**
 * riskyPrice 是算上风险系数的时价, 用来在可用区之间挑。
 */
func riskyPrice(s Settings, off cloud.Offering) float64 {
	return off.PricePerHour * riskFactor(s, off)
}

/**
 * reclaimRates 按 (driver, 地域, 机型) 统计近 7 天每台每天的回收次数。
 */
func (b *Brain) reclaimRates() map[string]float64 {
	now := time.Now().UTC()
	from := now.Add(-7 * 24 * time.Hour)

	list, err := b.store.instancesOverlapping(context.Background(), from, now)
	if err != nil {
		log.Printf("[Error] brain: %v", err)
		return map[string]float64{}
	}

	days := map[string]float64{}
	reclaims := map[string]float64{}
	for _, inst := range list {
		key := optimizer.RegionKey(inst.Driver, inst.Region) + "/" + inst.InstanceType
		days[key] += overlap(inst, from, now).Hours() / 24
		if inst.ReclaimNoticeAt != nil && inst.ReclaimNoticeAt.After(from) {
			reclaims[key]++
		}
	}

	rates := map[string]float64{}
	for key, d := range days {
		if d >= 0.5 {
			rates[key] = reclaims[key] / d
		}
	}
	return rates
}

/**
 * optimizerState 组装给 optimizer 的输入, 调用方要持有 mu。
 */
func (b *Brain) optimizerState(s Settings) optimizer.State {
	state := optimizer.State{
		MaxInstances:    map[string]int{},
		MaxPerHour:      s.Budget.MaxPerHour,
		StabilityWeight: s.Placement.StabilityWeight,
	}
	for _, r := range s.Regions {
		if r.Enabled {
			state.MaxInstances[optimizer.RegionKey(r.Driver, r.Region)] = r.MaxInstances
		}
	}
	for _, c := range b.regionCandidates(s) {
		if c.excluded == "" {
			state.Candidates = append(state.Candidates, c.Candidate)
		}
	}
	return state
}

/**
 * candidateViews 是 /placement/candidates 的内容, 调用方要持有 mu。
 */
func (b *Brain) candidateViews(s Settings) []Candidate {
	views := []Candidate{}
	for _, c := range b.regionCandidates(s) {
		v := Candidate{
			Driver:       c.Driver,
			Region:       c.Region,
			InstanceType: c.InstanceType,
			CPU:          c.CPU,
			MemoryGiB:    c.MemoryGiB,
			Arch:         c.Arch,
			SpotPrice:    c.SpotPrice,
			RegionWeight: c.RegionWeight,
			Status:       "unmeasured",

			Stock:            &c.stock,
			InterruptionRate: c.interruption,
			RiskFactor:       c.RiskFactor,
		}
		if c.reclaimsKnown {
			rate := c.ReclaimsPerDay
			v.ReclaimsPerDay = &rate
		}
		if cost, ok := b.plan.EffectiveCost[c.Key()]; ok {
			v.EffectiveCost = &cost
		}
		if c.excluded != "" {
			v.Status = "excluded"
			v.ExcludedReason = c.excluded
			v.EffectiveCost = nil
		}
		views = append(views, v)
	}
	return views
}

/**
 * planView 把 optimizer 的方案和当前实例数合成 /placement/plan 的内容, 调用方要持有 mu。
 */
func (b *Brain) planView(s Settings, plan optimizer.Plan, at time.Time) Plan {
	view := Plan{
		GeneratedAt:      at,
		SettingsVersion:  s.Version,
		Currency:         s.Budget.Currency,
		CostPerHour:      plan.CostPerHour,
		Feasible:         plan.Feasible,
		InfeasibleReason: plan.InfeasibleReason,
		Items:            []PlanItem{},
	}

	current := map[groupKey]int{}
	for _, t := range b.instances {
		if t.State == StateDraining || t.terminating || t.drainRequested {
			continue
		}
		current[groupKey{t.Workload, t.Driver, t.Region, t.InstanceType}]++
	}

	listed := map[groupKey]bool{}
	for _, item := range plan.Items {
		k := groupKey{item.Workload, item.Driver, item.Region, item.InstanceType}
		listed[k] = true
		view.Items = append(view.Items, PlanItem{
			Workload:     item.Workload,
			Driver:       item.Driver,
			Region:       item.Region,
			InstanceType: item.InstanceType,
			CurrentCount: current[k],
			DesiredCount: item.Count,
			Slots:        item.Slots,
			CostPerHour:  item.CostPerHour,
		})
	}

	for k, n := range current {
		if listed[k] {
			continue
		}
		view.Items = append(view.Items, PlanItem{
			Workload:     k.workload,
			Driver:       k.driver,
			Region:       k.region,
			InstanceType: k.instanceType,
			CurrentCount: n,
		})
	}

	slices.SortFunc(view.Items, func(x, y PlanItem) int {
		return cmp.Or(
			cmp.Compare(x.Workload, y.Workload),
			cmp.Compare(x.Region, y.Region),
			cmp.Compare(x.InstanceType, y.InstanceType),
		)
	})
	return view
}

/**
 * readyCapacity 按服务汇总 gateway 报上来的 ready 容量, 调用方要持有 mu。
 */
func (b *Brain) readyCapacity() map[string]int {
	capacity := map[string]int{}
	for _, gw := range b.gateways {
		if gw.Status != "online" {
			continue
		}
		for _, w := range gw.workers {
			if w.State == "ready" {
				capacity[w.Workload] += w.Capacity
			}
		}
	}
	return capacity
}

func (b *Brain) overview(ctx context.Context) (Overview, error) {
	now := time.Now().UTC()

	b.mu.Lock()
	s := b.settings
	ov := Overview{
		Paused: b.control.Paused,
		Instances: OverviewInstances{
			ByState: map[string]int{},
		},
		Workloads: []OverviewWorkload{},
		Alerts:    []Alert{},
	}
	perHour := 0.0
	for _, t := range b.instances {
		ov.Instances.Total++
		ov.Instances.ByState[string(t.State)]++
		perHour += t.PricePerHour
	}

	capacity := b.readyCapacity()
	for _, w := range s.Workloads {
		ov.Workloads = append(ov.Workloads, OverviewWorkload{
			Name:               w.Name,
			CurrentConcurrency: capacity[w.Name],
			TargetConcurrency:  w.TargetConcurrency,
		})
	}

	for _, a := range b.alerts {
		ov.Alerts = append(ov.Alerts, a)
	}
	b.mu.Unlock()

	slices.SortFunc(ov.Alerts, func(x, y Alert) int {
		return cmp.Or(x.Since.Compare(y.Since), cmp.Compare(x.ID, y.ID))
	})

	dayStart := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)
	monthStart := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)

	today, err := b.spendTotal(ctx, dayStart, now)
	if err != nil {
		return Overview{}, err
	}
	month, err := b.spendTotal(ctx, monthStart, now)
	if err != nil {
		return Overview{}, err
	}

	capHour := s.Budget.MaxPerHour
	capDay := s.Budget.MaxPerDay
	ov.Spend = OverviewSpend{
		Currency:           s.Budget.Currency,
		PerHourNow:         perHour,
		Today:              today,
		ThisMonth:          month,
		MonthEndProjection: month + perHour*monthStart.AddDate(0, 1, 0).Sub(now).Hours(),
		CapPerHour:         &capHour,
		CapPerDay:          &capDay,
	}
	return ov, nil
}

func (b *Brain) workloadViews() []WorkloadStatus {
	b.mu.Lock()
	defer b.mu.Unlock()

	// key 是服务名和 RegionKey
	capacity := map[[2]string]int{}
	for _, gw := range b.gateways {
		if gw.Status != "online" {
			continue
		}
		for _, w := range gw.workers {
			if w.State == "ready" {
				capacity[[2]string{w.Workload, optimizer.RegionKey(gw.Driver, gw.Region)}] += w.Capacity
			}
		}
	}

	views := []WorkloadStatus{}
	for _, w := range b.settings.Workloads {
		rev := b.workloadSpec(b.settings.SettingsBody, w).Revision
		view := WorkloadStatus{
			Name:              w.Name,
			Revision:          rev,
			TargetConcurrency: w.TargetConcurrency,
			SLAP95Ms:          w.SLAP95Ms,
			Regions:           []WorkloadRegion{},
		}

		failure := b.deployFailures[w.Name]
		if failure != nil && failure.Revision == rev {
			copied := *failure
			view.DeployFailure = &copied
		}
		for _, t := range b.instances {
			if t.Workload != w.Name || t.State == StateDraining || t.terminating {
				continue
			}
			view.Instances++
			if t.Revision == rev {
				view.UpToDateInstances++
			}
		}

		regions := map[string]*WorkloadRegion{}
		regionOf := func(driver, region string) *WorkloadRegion {
			rk := optimizer.RegionKey(driver, region)
			wr, ok := regions[rk]
			if !ok {
				wr = &WorkloadRegion{
					Driver:      driver,
					Region:      region,
					Machines:    []PlannedMachine{},
					Concurrency: capacity[[2]string{w.Name, rk}],
				}
				regions[rk] = wr
			}
			return wr
		}
		for _, item := range b.plan.Items {
			if item.Workload == w.Name {
				wr := regionOf(item.Driver, item.Region)
				wr.Machines = append(wr.Machines, PlannedMachine{
					InstanceType: item.InstanceType,
					Count:        item.Count,
					Slots:        item.Slots,
				})
			}
		}
		for _, t := range b.instances {
			if t.Workload == w.Name && t.State != StateDraining {
				regionOf(t.Driver, t.Region).Instances++
			}
		}

		for _, rk := range slices.Sorted(maps.Keys(regions)) {
			view.CurrentConcurrency += regions[rk].Concurrency
			view.Regions = append(view.Regions, *regions[rk])
		}

		// 客户端按容量加权分流
		for i := range view.Regions {
			if view.CurrentConcurrency > 0 {
				view.Regions[i].TrafficShare = float64(view.Regions[i].Concurrency) / float64(view.CurrentConcurrency)
			}
		}
		views = append(views, view)
	}
	return views
}

/**
 * describeImported 给导入的 gateway 的视图补上实例、版本和带宽, 调用方要持有 mu。
 */
func (b *Brain) describeImported(v *Gateway, g *importedGateway, current string) {
	v.Source = "imported"
	v.InstanceID = g.InstanceID
	created := g.CreatedAt
	v.CreatedAt = &created
	v.EnrolledAt = g.EnrolledAt
	if g.EnrolledAt != nil {
		upToDate := g.BinarySHA256 == current
		v.UpToDate = &upToDate
	}
	if g.PublicBandwidthMbps > 0 {
		capMbps := g.PublicBandwidthMbps
		v.PublicBandwidthMbps = &capMbps
	}
	u, ok := bandwidthUsage(v.Load, g.PublicBandwidthMbps)
	if ok {
		v.BandwidthUsage = &u
	}
}

func (b *Brain) gatewayViews(region string) []Gateway {
	b.mu.Lock()
	defer b.mu.Unlock()

	current := b.binaries[builderPlatform].sha256
	views := []Gateway{}
	for _, gw := range b.gateways {
		if region != "" && gw.Region != region {
			continue
		}
		v := gw.Gateway
		v.Source = "config"
		v.Draining = b.draining[gw.ID]
		g, ok := b.imported[gw.ID]
		if ok {
			b.describeImported(&v, g, current)
		}
		views = append(views, v)
	}

	// 导入命令还没在机器上跑, 或者报到了还没发过心跳
	for _, g := range b.imported {
		_, reporting := b.gateways[g.ID]
		if reporting || (region != "" && g.Region != region) {
			continue
		}
		v := Gateway{
			ID:       g.ID,
			Driver:   g.Driver,
			Region:   g.Region,
			Status:   "pending",
			Workers:  GatewayWorkers{},
			Draining: b.draining[g.ID],
		}
		if g.EnrolledAt != nil {
			v.Status = "lost"
		}
		b.describeImported(&v, g, current)
		views = append(views, v)
	}
	slices.SortFunc(views, func(x, y Gateway) int {
		return cmp.Compare(x.ID, y.ID)
	})
	return views
}

/**
 * spendTotal 估算 [from, to) 里的总花费。
 */
func (b *Brain) spendTotal(ctx context.Context, from, to time.Time) (float64, error) {
	report, err := b.costReport(ctx, from, to, "")
	if err != nil {
		return 0, err
	}
	return report.Total, nil
}

/**
 * costReport 按开机时的报价乘实际运行时长估算花费, groupBy 为空时不分组。
 */
func (b *Brain) costReport(ctx context.Context, from, to time.Time, groupBy string) (CostReport, error) {
	list, err := b.store.instancesOverlapping(ctx, from, to)
	if err != nil {
		return CostReport{}, err
	}

	b.mu.Lock()
	currency := b.settings.Budget.Currency
	b.mu.Unlock()

	amounts := map[string]float64{}
	hours := map[string]float64{}
	report := CostReport{
		Currency: currency,
		From:     from,
		To:       to,
		Rows:     []CostRow{},
	}

	for _, inst := range list {
		if groupBy != "day" {
			h := overlap(inst, from, to).Hours()
			key := ""
			switch groupBy {
			case "region":
				key = inst.Region
			case "instance_type":
				key = inst.InstanceType
			case "workload":
				key = inst.Workload
			}
			hours[key] += h
			amounts[key] += h * inst.PricePerHour
			report.Total += h * inst.PricePerHour
			continue
		}

		// 按 UTC 日拆开
		day := time.Date(from.Year(), from.Month(), from.Day(), 0, 0, 0, 0, time.UTC)
		for day.Before(to) {
			next := day.AddDate(0, 0, 1)
			h := overlap(inst, maxTime(day, from), minTime(next, to)).Hours()
			if h > 0 {
				key := day.Format(time.DateOnly)
				hours[key] += h
				amounts[key] += h * inst.PricePerHour
				report.Total += h * inst.PricePerHour
			}
			day = next
		}
	}

	if groupBy != "" {
		for key, amount := range amounts {
			report.Rows = append(report.Rows, CostRow{Key: key, Amount: amount, InstanceHours: hours[key]})
		}
		slices.SortFunc(report.Rows, func(x, y CostRow) int {
			return cmp.Compare(x.Key, y.Key)
		})
	}

	now := time.Now().UTC()
	monthStart := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
	month, err := b.spendMonth(ctx, monthStart, now, list, from, to)
	if err != nil {
		return CostReport{}, err
	}

	b.mu.Lock()
	perHour := 0.0
	for _, t := range b.instances {
		perHour += t.PricePerHour
	}
	b.mu.Unlock()

	report.MonthEndProjection = month + perHour*monthStart.AddDate(0, 1, 0).Sub(now).Hours()
	return report, nil
}

/**
 * spendMonth 算本月至今的花费, 查询区间已覆盖本月时复用已读出的实例。
 */
func (b *Brain) spendMonth(ctx context.Context, monthStart, now time.Time, list []Instance, from, to time.Time) (float64, error) {
	if from.After(monthStart) || to.Before(now) {
		var err error
		list, err = b.store.instancesOverlapping(ctx, monthStart, now)
		if err != nil {
			return 0, err
		}
	}

	total := 0.0
	for _, inst := range list {
		total += overlap(inst, monthStart, now).Hours() * inst.PricePerHour
	}
	return total, nil
}

/**
 * overlap 是实例在 [from, to) 里活着的时长。
 */
func overlap(inst Instance, from, to time.Time) time.Duration {
	end := time.Now().UTC()
	if inst.TerminatedAt != nil {
		end = *inst.TerminatedAt
	}

	start := maxTime(inst.LaunchedAt, from)
	end = minTime(end, to)
	if !end.After(start) {
		return 0
	}
	return end.Sub(start)
}

func maxTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

/**
 * metric 取一条时间序列, 数据面指标在数据面接上前返回空序列。
 */
func (b *Brain) metric(ctx context.Context, name string, from, to time.Time, step int, groupBy, region, workloadName, gatewayID string) (MetricSeries, error) {
	b.mu.Lock()
	currency := b.settings.Budget.Currency
	b.mu.Unlock()

	units := map[string]string{
		"capacity":         "concurrency",
		"in_flight":        "requests",
		"throughput":       "req/s",
		"p95_ms":           "ms",
		"error_rate":       "ratio",
		"rejected":         "requests",
		"cpu_percent":      "%",
		"memory_used_gib":  "GiB",
		"instances":        "count",
		"spend_per_hour":   currency + "/h",
		"reclaims":         "count",
		"recovery_seconds": "s",

		"traffic_in_mbps":         "Mbit/s",
		"traffic_out_mbps":        "Mbit/s",
		"gateway_cpu_percent":     "%",
		"gateway_memory_used_gib": "GiB",
		"gateway_net_rx_mbps":     "Mbit/s",
		"gateway_net_tx_mbps":     "Mbit/s",
		"gateway_bandwidth_usage": "ratio",
	}
	unit, ok := units[name]
	if !ok {
		return MetricSeries{}, fmt.Errorf("unknown metric %q", name)
	}

	result := MetricSeries{
		Name:   name,
		Unit:   unit,
		Step:   step,
		Series: []MetricGroup{},
	}

	var groups map[string][][2]any
	var err error
	switch name {
	case "capacity", "in_flight", "instances", "spend_per_hour", "throughput", "rejected", "p95_ms", "error_rate", "cpu_percent", "memory_used_gib",
		"traffic_in_mbps", "traffic_out_mbps", "gateway_cpu_percent", "gateway_memory_used_gib", "gateway_net_rx_mbps", "gateway_net_tx_mbps", "gateway_bandwidth_usage":
		filter := map[string]string{}
		if region != "" {
			filter["region"] = region
		}
		if workloadName != "" {
			filter["workload"] = workloadName
		}
		if gatewayID != "" {
			filter["gateway"] = gatewayID
		}
		// 比例和耗时不能相加, 同一时刻的几组取平均; 速率可以相加
		average := slices.Contains([]string{"p95_ms", "error_rate", "cpu_percent", "memory_used_gib", "gateway_cpu_percent", "gateway_memory_used_gib", "gateway_bandwidth_usage"}, name)
		groups, err = b.store.series(ctx, name, from, to, step, groupBy, filter, average)

	case "reclaims", "recovery_seconds":
		groups, err = b.eventSeries(ctx, name, from, to, step, groupBy, region, workloadName)

	default:
		return result, nil
	}
	if err != nil {
		return MetricSeries{}, err
	}

	keys := make([]string, 0, len(groups))
	for k := range groups {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	for _, k := range keys {
		labels := map[string]string{}
		if groupBy != "" {
			labels[groupBy] = k
		}
		result.Series = append(result.Series, MetricGroup{Labels: labels, Points: groups[k]})
	}
	return result, nil
}

/**
 * eventSeries 从事件里算回收次数和平均恢复耗时。
 */
func (b *Brain) eventSeries(ctx context.Context, name string, from, to time.Time, step int, groupBy, region, workloadName string) (map[string][][2]any, error) {
	eventType := "instance.reclaim_notice"
	if name == "recovery_seconds" {
		eventType = "recovery.completed"
	}

	events, err := b.store.listEvents(ctx, eventFilter{
		Region:   region,
		Workload: workloadName,
		Types:    []string{eventType},
		Since:    from,
	})
	if err != nil {
		return nil, err
	}

	type acc struct {
		sum   float64
		count float64
	}
	buckets := map[string]map[int64]*acc{}

	for _, e := range events {
		if !e.At.Before(to) {
			continue
		}

		key := ""
		switch groupBy {
		case "region":
			key = e.Region
		case "workload":
			key = e.Workload
		case "gateway":
			key = e.GatewayID
		}

		bucket := e.At.Unix() / int64(step) * int64(step)
		if buckets[key] == nil {
			buckets[key] = map[int64]*acc{}
		}
		a := buckets[key][bucket]
		if a == nil {
			a = &acc{}
			buckets[key][bucket] = a
		}

		a.count++
		if name == "recovery_seconds" {
			var r Recovery
			err := json.Unmarshal(e.Data, &r)
			if err != nil {
				log.Printf("[Warning] brain: event %s has bad recovery data: %v", e.ID, err)
				continue
			}
			a.sum += r.RecoverySeconds
		}
	}

	result := map[string][][2]any{}
	for key, byBucket := range buckets {
		stamps := make([]int64, 0, len(byBucket))
		for ts := range byBucket {
			stamps = append(stamps, ts)
		}
		slices.Sort(stamps)

		for _, ts := range stamps {
			a := byBucket[ts]
			value := a.count
			if name == "recovery_seconds" {
				value = a.sum / a.count
			}
			result[key] = append(result[key], [2]any{ts, value})
		}
	}
	return result, nil
}

/**
 * sample 每分钟记一次容量、实例数、花费速率、数据面统计和整机负载。
 */
func (b *Brain) sample(ctx context.Context) {
	b.mu.Lock()
	var samples []sample

	now := time.Now()
	seconds := now.Sub(b.lastSampleAt).Seconds()
	b.lastSampleAt = now

	for k, win := range b.traffic {
		labels := map[string]string{"region": k.region, "workload": k.workload, "gateway": k.gateway}
		samples = append(samples, sample{Name: "throughput", Labels: labels, Value: float64(win.traffic.Requests) / seconds})
		samples = append(samples, sample{Name: "rejected", Labels: labels, Value: float64(win.rejected)})
		samples = append(samples, sample{Name: "traffic_in_mbps", Labels: labels, Value: float64(win.traffic.BytesIn) * 8 / seconds / 1e6})
		samples = append(samples, sample{Name: "traffic_out_mbps", Labels: labels, Value: float64(win.traffic.BytesOut) * 8 / seconds / 1e6})
		if win.traffic.Requests > 0 {
			p95, _ := win.traffic.Quantile(0.95)
			samples = append(samples, sample{Name: "p95_ms", Labels: labels, Value: p95})
			samples = append(samples, sample{Name: "error_rate", Labels: labels, Value: float64(win.traffic.Failures) / float64(win.traffic.Requests)})
		}
	}
	b.traffic = map[trafficKey]*trafficWindow{}

	for _, t := range b.instances {
		if t.State != StateReady && t.State != StateDraining {
			continue
		}

		throughput := 0.0
		t.P95Ms = nil
		acc, ok := b.instanceTraffic[t.ID]
		if ok {
			throughput = float64(acc.Requests) / seconds
			p95, found := acc.Quantile(0.95)
			if found {
				t.P95Ms = &p95
			}
		}
		t.ThroughputPerS = &throughput

		if t.Load != nil {
			labels := map[string]string{"region": t.Region, "workload": t.Workload, "instance_type": t.InstanceType, "instance": t.ID}
			samples = append(samples, sample{Name: "cpu_percent", Labels: labels, Value: t.Load.CPUPercent})
			samples = append(samples, sample{Name: "memory_used_gib", Labels: labels, Value: t.Load.MemoryUsedGiB})
		}
	}
	b.instanceTraffic = map[string]*wire.Traffic{}

	type gwKey struct{ region, workload, gateway string }
	capacity := map[gwKey]float64{}
	inFlight := map[gwKey]float64{}
	for _, gw := range b.gateways {
		if gw.Status != "online" {
			continue
		}
		for _, w := range gw.workers {
			k := gwKey{gw.Region, w.Workload, gw.ID}
			inFlight[k] += float64(w.InFlight)
			if w.State == "ready" {
				capacity[k] += float64(w.Capacity)
			}
		}
	}
	for k, v := range capacity {
		samples = append(samples, sample{Name: "capacity", Labels: map[string]string{"region": k.region, "workload": k.workload, "gateway": k.gateway}, Value: v})
	}
	for k, v := range inFlight {
		samples = append(samples, sample{Name: "in_flight", Labels: map[string]string{"region": k.region, "workload": k.workload, "gateway": k.gateway}, Value: v})
	}

	// gateway 整机负载取这一分钟每次心跳的平均
	for _, gw := range b.gateways {
		if gw.loadCount == 0 {
			continue
		}
		n := float64(gw.loadCount)
		avg := wire.MachineLoad{
			CPUPercent:     gw.loadSum.CPUPercent / n,
			MemoryUsedGiB:  gw.loadSum.MemoryUsedGiB / n,
			MemoryTotalGiB: gw.loadSum.MemoryTotalGiB,
			NetRxMbps:      gw.loadSum.NetRxMbps / n,
			NetTxMbps:      gw.loadSum.NetTxMbps / n,
		}
		gw.loadSum = wire.MachineLoad{}
		gw.loadCount = 0

		labels := map[string]string{"region": gw.Region, "gateway": gw.ID}
		samples = append(samples, sample{Name: "gateway_cpu_percent", Labels: labels, Value: avg.CPUPercent})
		samples = append(samples, sample{Name: "gateway_memory_used_gib", Labels: labels, Value: avg.MemoryUsedGiB})
		samples = append(samples, sample{Name: "gateway_net_rx_mbps", Labels: labels, Value: avg.NetRxMbps})
		samples = append(samples, sample{Name: "gateway_net_tx_mbps", Labels: labels, Value: avg.NetTxMbps})
		g, ok := b.imported[gw.ID]
		if ok {
			u, known := bandwidthUsage(&avg, g.PublicBandwidthMbps)
			if known {
				samples = append(samples, sample{Name: "gateway_bandwidth_usage", Labels: labels, Value: u})
			}
		}
	}

	type instKey struct{ region, instanceType, workload string }
	counts := map[instKey]float64{}
	spend := map[instKey]float64{}
	for _, t := range b.instances {
		k := instKey{t.Region, t.InstanceType, t.Workload}
		counts[k]++
		spend[k] += t.PricePerHour
	}
	for k, v := range counts {
		labels := map[string]string{"region": k.region, "instance_type": k.instanceType, "workload": k.workload}
		samples = append(samples, sample{Name: "instances", Labels: labels, Value: v})
		samples = append(samples, sample{Name: "spend_per_hour", Labels: labels, Value: spend[k]})
	}
	b.mu.Unlock()

	if len(samples) == 0 {
		return
	}
	err := b.store.insertSamples(ctx, time.Now(), samples)
	if err != nil {
		log.Printf("[Error] brain: %v", err)
	}
}
