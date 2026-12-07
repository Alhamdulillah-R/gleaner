package cost

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"

	"github.com/Alhamdulillah-R/gleaner/optimizer"
)

func init() {
	optimizer.Register("cost", Cost{})
}

/**
 * Cost 在每个地域里找总有效成本最低的机型组合, A / B 副本分开地域。
 */
type Cost struct{}

/**
 * mix 是一个地域里的一种开法: 一种机型若干台, 或者两种机型各若干台。
 */
type mix struct {
	parts     []part
	cost      float64
	instances int
	slots     int
}

type part struct {
	c     optimizer.Candidate
	slots int
	count int
}

func (Cost) Plan(ctx context.Context, state optimizer.State, demands []optimizer.Demand) (optimizer.Plan, error) {
	plan := optimizer.Plan{
		Feasible:      true,
		EffectiveCost: map[string]float64{},
	}

	// 每台的有效成本 = 时价 × (1 + 稳定权重 × 日回收次数) / 地域偏好权重
	instanceCost := map[string]float64{}
	byRegion := map[string][]optimizer.Candidate{}
	for _, c := range state.Candidates {
		if c.CPU < 2 || c.RegionWeight <= 0 {
			continue
		}
		cost := c.SpotPrice * (1 + state.StabilityWeight*c.ReclaimsPerDay) / c.RegionWeight
		instanceCost[c.Key()] = cost
		plan.EffectiveCost[c.Key()] = cost / float64(c.CPU-1)

		rk := optimizer.RegionKey(c.Driver, c.Region)
		byRegion[rk] = append(byRegion[rk], c)
	}
	regions := slices.Sorted(maps.Keys(byRegion))

	sorted := slices.Clone(demands)
	slices.SortFunc(sorted, func(a, b optimizer.Demand) int {
		return cmp.Compare(a.Workload, b.Workload)
	})

	used := map[string]int{}
	var reasons []string
	for _, d := range sorted {
		if d.TargetConcurrency <= 0 {
			continue
		}

		a, ok := place(byRegion, regions, instanceCost, d, d.TargetConcurrency, "", state.MaxInstances, used)
		if !ok {
			reasons = append(reasons, fmt.Sprintf("no region has room for %s", d.Workload))
			continue
		}
		plan.Items = append(plan.Items, items(d, "A", a)...)
		if a.slots < d.TargetConcurrency {
			reasons = append(reasons, fmt.Sprintf("only room for %d of %d concurrency of %s", a.slots, d.TargetConcurrency, d.Workload))
		}

		if d.ReplicaBShare <= 0 {
			continue
		}
		need := int(math.Ceil(float64(d.TargetConcurrency) * d.ReplicaBShare))
		aRegion := optimizer.RegionKey(a.parts[0].c.Driver, a.parts[0].c.Region)
		b, ok := place(byRegion, regions, instanceCost, d, need, aRegion, state.MaxInstances, used)
		if !ok {
			reasons = append(reasons, fmt.Sprintf("replica B of %s needs a region other than %s", d.Workload, a.parts[0].c.Region))
			continue
		}
		plan.Items = append(plan.Items, items(d, "B", b)...)
		if b.slots < need {
			reasons = append(reasons, fmt.Sprintf("replica B of %s only has room for %d of %d concurrency", d.Workload, b.slots, need))
		}
	}

	for _, item := range plan.Items {
		plan.CostPerHour += item.CostPerHour
	}
	if state.MaxPerHour > 0 && plan.CostPerHour > state.MaxPerHour {
		reasons = append(reasons, fmt.Sprintf("plan costs %.4f per hour, above the cap of %.4f", plan.CostPerHour, state.MaxPerHour))
	}

	if len(reasons) > 0 {
		plan.Feasible = false
		plan.InfeasibleReason = strings.Join(reasons, "; ")
	}
	return plan, nil
}

/**
 * place 在除 excludeRegion 外的地域里挑总有效成本最低、装得下 need 的组合;
 * 哪里都装不下时, 用能放下最多并发的地域把空位占满。一台都放不下时 ok 为 false。
 */
func place(
	byRegion map[string][]optimizer.Candidate,
	regions []string,
	instanceCost map[string]float64,
	d optimizer.Demand,
	need int,
	excludeRegion string,
	maxInstances map[string]int,
	used map[string]int,
) (mix, bool) {
	var best, partial *mix
	bestRegion, partialRegion := "", ""

	for _, rk := range regions {
		if rk == excludeRegion {
			continue
		}
		room := maxInstances[rk] - used[rk]
		if room <= 0 {
			continue
		}

		var parts []part
		for _, c := range byRegion[rk] {
			if c.P95 > 0 && d.SLAP95 > 0 && c.P95 > d.SLAP95 {
				continue
			}
			slots := optimizer.Slots(c.CPU, c.MemoryGiB, d)
			if slots > 0 {
				parts = append(parts, part{c: c, slots: slots})
			}
		}

		m, ok := bestMix(parts, instanceCost, need, room)
		if ok && (best == nil || better(m, *best)) {
			best = &m
			bestRegion = rk
		}

		f, ok := fill(parts, instanceCost, room)
		if ok && (partial == nil || f.slots > partial.slots || (f.slots == partial.slots && f.cost < partial.cost)) {
			partial = &f
			partialRegion = rk
		}
	}

	if best != nil {
		used[bestRegion] += best.instances
		return *best, true
	}
	if partial != nil {
		used[partialRegion] += partial.instances
		return *partial, true
	}
	return mix{}, false
}

/**
 * bestMix 在一个地域里枚举一种机型、或者两种机型的台数, 至少开两台、并发凑够 need, 取总有效成本最低的。
 */
func bestMix(parts []part, instanceCost map[string]float64, need, room int) (mix, bool) {
	// 至少两台, 一台被回收时不会整个副本归零
	minInstances := 2
	if room < minInstances {
		return mix{}, false
	}

	parts = cheapestPerSlots(parts, instanceCost)
	var best *mix
	consider := func(m mix) {
		if best == nil || better(m, *best) {
			best = &m
		}
	}

	for i, big := range parts {
		n := max(minInstances, ceilDiv(need, big.slots))
		if n <= room {
			consider(newMix(instanceCost, part{c: big.c, slots: big.slots, count: n}))
		}

		// 大机型先开 a 台, 剩下的用另一种机型补齐
		for a := 1; a*big.slots < need && a < room; a++ {
			for j, small := range parts {
				if j == i {
					continue
				}
				b := ceilDiv(need-a*big.slots, small.slots)
				if a+b > room {
					continue
				}
				consider(newMix(instanceCost,
					part{c: big.c, slots: big.slots, count: a},
					part{c: small.c, slots: small.slots, count: b},
				))
			}
		}
	}

	if best == nil {
		return mix{}, false
	}
	return *best, true
}

/**
 * fill 用一个地域的空位能放下最多并发的单一机型占满空位, 装不下 need 时用。
 */
func fill(parts []part, instanceCost map[string]float64, room int) (mix, bool) {
	var best *mix
	for _, p := range parts {
		m := newMix(instanceCost, part{c: p.c, slots: p.slots, count: room})
		if best == nil || m.slots > best.slots || (m.slots == best.slots && m.cost < best.cost) {
			best = &m
		}
	}
	if best == nil {
		return mix{}, false
	}
	return *best, true
}

/**
 * cheapestPerSlots 同样槽位数的机型只留有效成本最低的一个, 免得组合数白白翻倍。
 */
func cheapestPerSlots(parts []part, instanceCost map[string]float64) []part {
	best := map[int]part{}
	for _, p := range parts {
		prev, ok := best[p.slots]
		if !ok || instanceCost[p.c.Key()] < instanceCost[prev.c.Key()] ||
			(instanceCost[p.c.Key()] == instanceCost[prev.c.Key()] && p.c.Key() < prev.c.Key()) {
			best[p.slots] = p
		}
	}

	list := make([]part, 0, len(best))
	for _, p := range best {
		list = append(list, p)
	}
	slices.SortFunc(list, func(x, y part) int {
		return cmp.Compare(y.slots, x.slots)
	})
	return list
}

func newMix(instanceCost map[string]float64, parts ...part) mix {
	m := mix{parts: parts}
	for _, p := range parts {
		m.cost += float64(p.count) * instanceCost[p.c.Key()]
		m.instances += p.count
		m.slots += p.count * p.slots
	}
	return m
}

/**
 * better 比两种开法: 总有效成本低的好, 一样时台数少的好, 再一样时机型少的好。
 */
func better(x, y mix) bool {
	if math.Abs(x.cost-y.cost) > 1e-9 {
		return x.cost < y.cost
	}
	if x.instances != y.instances {
		return x.instances < y.instances
	}
	if len(x.parts) != len(y.parts) {
		return len(x.parts) < len(y.parts)
	}
	return mixKey(x) < mixKey(y)
}

func mixKey(m mix) string {
	keys := make([]string, 0, len(m.parts))
	for _, p := range m.parts {
		keys = append(keys, fmt.Sprintf("%s*%d", p.c.Key(), p.count))
	}
	return strings.Join(keys, ",")
}

func ceilDiv(a, b int) int {
	return (a + b - 1) / b
}

func items(d optimizer.Demand, replica string, m mix) []optimizer.Item {
	var list []optimizer.Item
	for _, p := range m.parts {
		list = append(list, optimizer.Item{
			Workload:     d.Workload,
			Replica:      replica,
			Driver:       p.c.Driver,
			Region:       p.c.Region,
			InstanceType: p.c.InstanceType,
			Count:        p.count,
			Slots:        p.slots,
			CostPerHour:  float64(p.count) * p.c.SpotPrice,
		})
	}
	return list
}
