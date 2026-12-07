package cost

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/Alhamdulillah-R/gleaner/optimizer"
)

func init() {
	optimizer.Register("cost", Cost{})
}

/**
 * Cost 按风险调整后的每可用核价格挑最便宜的放置, A / B 副本分开地域。
 */
type Cost struct{}

func (Cost) Plan(ctx context.Context, state optimizer.State, demands []optimizer.Demand) (optimizer.Plan, error) {
	plan := optimizer.Plan{
		Feasible:      true,
		EffectiveCost: map[string]float64{},
	}

	// 有效成本 = 每可用核时价 × (1 + 稳定权重 × 日回收次数) / 地域偏好权重
	var ranked []optimizer.Candidate
	for _, c := range state.Candidates {
		if c.CPU < 2 || c.RegionWeight <= 0 {
			continue
		}
		perCore := c.SpotPrice / float64(c.CPU-1)
		plan.EffectiveCost[c.Key()] = perCore * (1 + state.StabilityWeight*c.ReclaimsPerDay) / c.RegionWeight
		ranked = append(ranked, c)
	}
	slices.SortFunc(ranked, func(a, b optimizer.Candidate) int {
		return cmp.Or(
			cmp.Compare(plan.EffectiveCost[a.Key()], plan.EffectiveCost[b.Key()]),
			cmp.Compare(a.Key(), b.Key()),
		)
	})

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

		var eligible []optimizer.Candidate
		for _, c := range ranked {
			if c.P95 > 0 && d.SLAP95 > 0 && c.P95 > d.SLAP95 {
				continue
			}
			eligible = append(eligible, c)
		}

		a, placed, ok := pick(eligible, d, "A", d.TargetConcurrency, "", state.MaxInstances, used)
		if !ok {
			reasons = append(reasons, fmt.Sprintf("no candidate has room for %s", d.Workload))
			continue
		}
		plan.Items = append(plan.Items, a)
		if placed < d.TargetConcurrency {
			reasons = append(reasons, fmt.Sprintf("only room for %d of %d concurrency of %s", placed, d.TargetConcurrency, d.Workload))
		}

		if d.ReplicaBShare <= 0 {
			continue
		}
		need := int(math.Ceil(float64(d.TargetConcurrency) * d.ReplicaBShare))
		b, placed, ok := pick(eligible, d, "B", need, optimizer.RegionKey(a.Driver, a.Region), state.MaxInstances, used)
		if !ok {
			reasons = append(reasons, fmt.Sprintf("replica B of %s needs a region other than %s", d.Workload, a.Region))
			continue
		}
		plan.Items = append(plan.Items, b)
		if placed < need {
			reasons = append(reasons, fmt.Sprintf("replica B of %s only has room for %d of %d concurrency", d.Workload, placed, need))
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
 * pick 按排名找第一个装得下的候选; 都装不下时用排名最前、还有空位的候选把空位占满。
 * 返回放下的并发数, 一台都放不下时 ok 为 false。
 */
func pick(
	ranked []optimizer.Candidate,
	d optimizer.Demand,
	replica string,
	need int,
	excludeRegion string,
	maxInstances map[string]int,
	used map[string]int,
) (item optimizer.Item, placed int, ok bool) {
	var partial *optimizer.Candidate
	partialCount := 0

	for _, c := range ranked {
		rk := optimizer.RegionKey(c.Driver, c.Region)
		if rk == excludeRegion {
			continue
		}

		slots := optimizer.Slots(c.CPU, d.ConcurrencyPerCore)
		room := maxInstances[rk] - used[rk]
		if slots <= 0 || room <= 0 {
			continue
		}

		count := (need + slots - 1) / slots
		if count <= room {
			used[rk] += count
			return newItem(d, replica, c, count), count * slots, true
		}
		if partial == nil {
			partial = &c
			partialCount = room
		}
	}

	if partial == nil {
		return optimizer.Item{}, 0, false
	}

	used[optimizer.RegionKey(partial.Driver, partial.Region)] += partialCount
	slots := optimizer.Slots(partial.CPU, d.ConcurrencyPerCore)
	return newItem(d, replica, *partial, partialCount), partialCount * slots, true
}

func newItem(d optimizer.Demand, replica string, c optimizer.Candidate, count int) optimizer.Item {
	return optimizer.Item{
		Workload:     d.Workload,
		Replica:      replica,
		Driver:       c.Driver,
		Region:       c.Region,
		InstanceType: c.InstanceType,
		Count:        count,
		CostPerHour:  float64(count) * c.SpotPrice,
	}
}
