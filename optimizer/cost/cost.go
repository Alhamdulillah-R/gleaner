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
 * Cost 把每个服务的目标并发在所有地域之间分配, 取总有效成本最低的开法, 整个服务至少两台。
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

/**
 * spread 是一个服务跨地域的开法, 每个地域最多一个 mix。
 */
type spread struct {
	mixes     []mix
	cost      float64
	instances int
	slots     int
}

func (Cost) Plan(ctx context.Context, state optimizer.State, demands []optimizer.Demand) (optimizer.Plan, error) {
	plan := optimizer.Plan{
		Feasible:      true,
		EffectiveCost: map[string]float64{},
	}

	// 每台的有效成本 = 时价 × 风险系数 × (1 + 稳定权重 × 日回收次数) / 地域偏好权重
	instanceCost := map[string]float64{}
	byRegion := map[string][]optimizer.Candidate{}
	for _, c := range state.Candidates {
		if c.CPU < 2 || c.RegionWeight <= 0 {
			continue
		}
		risk := c.RiskFactor
		if risk <= 0 {
			risk = 1
		}
		cost := c.SpotPrice * risk * (1 + state.StabilityWeight*c.ReclaimsPerDay) / c.RegionWeight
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

		sp, ok := place(byRegion, regions, instanceCost, d, state.MaxInstances, used)
		if !ok && d.SpreadRegions {
			reasons = append(reasons, fmt.Sprintf("no room for %s in two regions", d.Workload))
			continue
		}
		if !ok && d.RegionCap() > 0 {
			reasons = append(reasons, fmt.Sprintf("no room for two instances of %s with at most %d slots per region", d.Workload, d.RegionCap()))
			continue
		}
		if !ok {
			reasons = append(reasons, fmt.Sprintf("no room for two instances of %s", d.Workload))
			continue
		}
		for _, m := range sp.mixes {
			plan.Items = append(plan.Items, items(d, m)...)
		}
		if sp.slots < d.TargetConcurrency && d.RegionCap() > 0 {
			reasons = append(reasons, fmt.Sprintf("only room for %d of %d concurrency of %s with at most %d slots per region", sp.slots, d.TargetConcurrency, d.Workload, d.RegionCap()))
		} else if sp.slots < d.TargetConcurrency {
			reasons = append(reasons, fmt.Sprintf("only room for %d of %d concurrency of %s", sp.slots, d.TargetConcurrency, d.Workload))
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
 * place 把 d 的目标并发分到各地域, 总有效成本最低, 合计至少两台 (d.SpreadRegions 时至少两个地域), 每个地域不超过剩下的名额和 d.RegionCap();
 * 哪种分法都凑不够时, 取能放下最多并发里最便宜的。连两台 (两个地域) 都开不出来时 ok 为 false。
 */
func place(
	byRegion map[string][]optimizer.Candidate,
	regions []string,
	instanceCost map[string]float64,
	d optimizer.Demand,
	maxInstances map[string]int,
	used map[string]int,
) (spread, bool) {
	need := d.TargetConcurrency

	// best[s][n][r]: 已经看过的地域合计盖住 s 个并发 (s 封顶 need)、开了 n 台 (n 封顶 2)、用了 r 个地域 (r 封顶 2) 时最便宜的分法
	best := make([][3][3]*spread, need+1)
	best[0][0][0] = &spread{}

	for _, rk := range regions {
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
		curve := regionCurve(cheapestPerSlots(parts, instanceCost), instanceCost, need, room, d.RegionCap())

		next := make([][3][3]*spread, need+1)
		copy(next, best)
		for s := range best {
			for n := range best[s] {
				for r, prev := range best[s][n] {
					if prev == nil {
						continue
					}
					for k := 1; k <= need; k++ {
						for _, m := range curve[k] {
							if m == nil {
								continue
							}
							to := min(need, s+k)
							tn := min(2, n+m.instances)
							tr := min(2, r+1)
							cur := next[to][tn][tr]
							if cur != nil && prev.cost+m.cost > cur.cost+1e-9 {
								continue
							}
							cand := prev.with(*m)
							if cur == nil || cand.better(*cur) {
								next[to][tn][tr] = &cand
							}
						}
					}
				}
			}
		}
		best = next
	}

	for s := need; s > 0; s-- {
		sp := best[s][2][2]
		if !d.SpreadRegions && (sp == nil || (best[s][2][1] != nil && best[s][2][1].better(*sp))) {
			sp = best[s][2][1]
		}
		if sp == nil {
			continue
		}
		for _, m := range sp.mixes {
			rk := optimizer.RegionKey(m.parts[0].c.Driver, m.parts[0].c.Region)
			used[rk] += m.instances
		}
		return *sp, true
	}
	return spread{}, false
}

/**
 * regionCurve 算一个地域放下至少 k 个并发 (k = 1..need) 的最便宜开法: [0] 不限台数, [1] 至少两台, 没有开法的为 nil。
 * limit 大于 0 时槽位合计超过它的开法不要。
 */
func regionCurve(parts []part, instanceCost map[string]float64, need, room, limit int) [][2]*mix {
	// 先按刚好盖住的并发数 (封顶 need) 记最便宜的, 再从大往小取后缀最小值
	exact := make([][2]*mix, need+1)
	consider := func(m mix) {
		if limit > 0 && m.slots > limit {
			return
		}
		s := min(need, m.slots)
		for i, enough := range []bool{true, m.instances >= 2} {
			if enough && (exact[s][i] == nil || better(m, *exact[s][i])) {
				exact[s][i] = &m
			}
		}
	}

	for i, big := range parts {
		for a := 1; a <= min(room, max(2, ceilDiv(need, big.slots))); a++ {
			consider(newMix(instanceCost, part{c: big.c, slots: big.slots, count: a}))

			// 大机型开 a 台, 剩下的用一种更小的机型补; 大机型已经够时也试补一台, 凑够两台可能比两台大的便宜
			for _, small := range parts[i+1:] {
				for b := 1; a+b <= room && (b == 1 || a*big.slots+(b-1)*small.slots < need); b++ {
					consider(newMix(instanceCost,
						part{c: big.c, slots: big.slots, count: a},
						part{c: small.c, slots: small.slots, count: b},
					))
				}
			}
		}
	}

	curve := make([][2]*mix, need+1)
	var suffix [2]*mix
	for s := need; s >= 1; s-- {
		for i := range suffix {
			if exact[s][i] != nil && (suffix[i] == nil || better(*exact[s][i], *suffix[i])) {
				suffix[i] = exact[s][i]
			}
		}
		curve[s] = suffix
	}
	return curve
}

/**
 * cheapestPerSlots 同样槽位数的机型只留有效成本最低的一个, 免得组合数白白翻倍; 按槽位数从大到小排。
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

func (sp spread) with(m mix) spread {
	return spread{
		mixes:     append(slices.Clone(sp.mixes), m),
		cost:      sp.cost + m.cost,
		instances: sp.instances + m.instances,
		slots:     sp.slots + m.slots,
	}
}

/**
 * better 比两种分法: 总有效成本低的好, 一样时台数少的好, 再一样时用到的地域少的好。
 */
func (sp spread) better(o spread) bool {
	if math.Abs(sp.cost-o.cost) > 1e-9 {
		return sp.cost < o.cost
	}
	if sp.instances != o.instances {
		return sp.instances < o.instances
	}
	if len(sp.mixes) != len(o.mixes) {
		return len(sp.mixes) < len(o.mixes)
	}
	return spreadKey(sp) < spreadKey(o)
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

func spreadKey(sp spread) string {
	keys := make([]string, 0, len(sp.mixes))
	for _, m := range sp.mixes {
		keys = append(keys, mixKey(m))
	}
	return strings.Join(keys, ";")
}

func ceilDiv(a, b int) int {
	return (a + b - 1) / b
}

func items(d optimizer.Demand, m mix) []optimizer.Item {
	var list []optimizer.Item
	for _, p := range m.parts {
		list = append(list, optimizer.Item{
			Workload:     d.Workload,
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
