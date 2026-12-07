package brain

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/Alhamdulillah-R/gleaner/optimizer"
	"github.com/Alhamdulillah-R/gleaner/workload"
)

// managed gateway 可选的购买月数
var periodMonthValues = []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 12, 24, 36}

/**
 * validateSettings 检查一份设置, 返回所有问题而不是第一个。
 */
func validateSettings(s SettingsBody, drivers []string, managedDrivers []string) error {
	var errs []error
	bad := func(format string, args ...any) {
		errs = append(errs, fmt.Errorf(format, args...))
	}

	regions := map[string]bool{}
	for i, r := range s.Regions {
		p := fmt.Sprintf("regions[%d]", i)
		if !slices.Contains(drivers, r.Driver) {
			bad("%s.driver %q is not configured (configured: %v)", p, r.Driver, drivers)
		}
		if r.Region == "" {
			bad("%s.region is empty", p)
		}
		key := optimizer.RegionKey(r.Driver, r.Region)
		if regions[key] {
			bad("%s: %s is listed twice", p, key)
		}
		regions[key] = true
		if r.PreferenceWeight <= 0 {
			bad("%s.preference_weight must be above 0", p)
		}
		if r.MaxInstances < 0 {
			bad("%s.max_instances must not be negative", p)
		}
		if r.MaxSpotPrice != nil && *r.MaxSpotPrice <= 0 {
			bad("%s.max_spot_price must be above 0 or null", p)
		}

		switch r.Gateway.Mode {
		case "external":
		case "managed":
			if !slices.Contains(managedDrivers, r.Driver) {
				bad("%s.gateway.mode managed needs a driver that creates networks and images (these do: %v)", p, managedDrivers)
			}
			if r.Gateway.InstanceType == "" {
				bad("%s.gateway.instance_type is required for a managed gateway", p)
			}
			if r.Gateway.PublicBandwidthMbps < 1 {
				bad("%s.gateway.public_bandwidth_mbps must be at least 1 for a managed gateway", p)
			}
			if !slices.Contains(periodMonthValues, r.Gateway.PeriodMonths) {
				bad("%s.gateway.period_months must be 1-9, 12, 24 or 36 for a managed gateway", p)
			}
		default:
			bad("%s.gateway.mode must be managed or external", p)
		}
	}

	if s.Budget.Currency == "" {
		bad("budget.currency is empty")
	}
	if s.Budget.MaxPerHour <= 0 {
		bad("budget.max_per_hour must be above 0")
	}
	if s.Budget.MaxPerDay <= 0 {
		bad("budget.max_per_day must be above 0")
	}
	if s.Budget.RegisterTimeoutMinutes < 1 {
		bad("budget.register_timeout_minutes must be at least 1")
	}

	if !slices.Contains(optimizer.Names(), s.Placement.Optimizer) {
		bad("placement.optimizer %q is not registered (registered: %v)", s.Placement.Optimizer, optimizer.Names())
	}
	if s.Placement.StabilityWeight < 0 {
		bad("placement.stability_weight must not be negative")
	}
	if s.Placement.BenchmarkMinutes < 1 {
		bad("placement.benchmark_minutes must be at least 1")
	}

	namePattern := regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)
	names := map[string]bool{}
	for i, w := range s.Workloads {
		p := fmt.Sprintf("workloads[%d]", i)
		if !namePattern.MatchString(w.Name) {
			bad("%s.name %q must match %s", p, w.Name, namePattern)
		}
		if names[w.Name] {
			bad("%s.name %q is used twice", p, w.Name)
		}
		names[w.Name] = true

		switch {
		case !slices.Contains(workload.Kinds(), w.Kind):
			bad("%s.kind %q is not registered (registered: %v)", p, w.Kind, workload.Kinds())
		case w.Kind == "container" && (w.Image == "" || w.Port <= 0):
			bad("%s: kind container needs image and port", p)
		case w.Kind == "process" && len(w.Command) == 0:
			bad("%s: kind process needs command", p)
		}

		if w.Version == "" {
			bad("%s.version is empty", p)
		}
		if !strings.HasPrefix(w.HealthCheck.Path, "/") {
			bad("%s.health_check.path must start with /", p)
		}
		if w.HealthCheck.IntervalSeconds < 1 {
			bad("%s.health_check.interval_seconds must be at least 1", p)
		}
		if w.ConcurrencyPerCore < 1 {
			bad("%s.concurrency_per_core must be at least 1", p)
		}
		if w.TargetConcurrency < 0 {
			bad("%s.target_concurrency must not be negative", p)
		}
		if w.SLAP95Ms < 1 {
			bad("%s.sla_p95_ms must be at least 1", p)
		}
		if w.ReplicaBPeakShare < 0 || w.ReplicaBPeakShare > 1 {
			bad("%s.replica_b_peak_share must be between 0 and 1", p)
		}
	}

	images := map[string]bool{}
	for i, img := range s.Images {
		p := fmt.Sprintf("images[%d]", i)
		key := optimizer.RegionKey(img.Driver, img.Region)
		if !regions[key] {
			bad("%s: %s is not in regions", p, key)
		}
		if images[key] {
			bad("%s: %s has two images", p, key)
		}
		images[key] = true
		if img.ImageID == "" {
			bad("%s.image_id is empty", p)
		}
		if img.Version == "" {
			bad("%s.version is empty", p)
		}
	}

	return errors.Join(errs...)
}

/**
 * workloadSpec 把设置里的服务转成交给 agent 的 Spec。
 */
func workloadSpec(w WorkloadSettings) workload.Spec {
	return workload.Spec{
		Name:                  w.Name,
		Kind:                  w.Kind,
		Version:               w.Version,
		Image:                 w.Image,
		Command:               w.Command,
		Port:                  w.Port,
		HealthPath:            w.HealthCheck.Path,
		HealthIntervalSeconds: w.HealthCheck.IntervalSeconds,
		ConcurrencyPerCore:    w.ConcurrencyPerCore,
	}
}

/**
 * diffSettings 列出两份设置里不同的叶子, 路径是 JSON Pointer。
 */
func diffSettings(prev, next SettingsBody) ([]SettingsChange, error) {
	var a, b any
	err := roundTrip(prev, &a)
	if err != nil {
		return nil, err
	}
	err = roundTrip(next, &b)
	if err != nil {
		return nil, err
	}

	changes := []SettingsChange{}
	diffValue("", a, b, &changes)
	return changes, nil
}

func diffValue(path string, a, b any, changes *[]SettingsChange) {
	am, aIsMap := a.(map[string]any)
	bm, bIsMap := b.(map[string]any)
	if aIsMap && bIsMap {
		keys := map[string]bool{}
		for k := range am {
			keys[k] = true
		}
		for k := range bm {
			keys[k] = true
		}
		sorted := make([]string, 0, len(keys))
		for k := range keys {
			sorted = append(sorted, k)
		}
		slices.Sort(sorted)

		for _, k := range sorted {
			diffValue(path+"/"+k, am[k], bm[k], changes)
		}
		return
	}

	as, aIsSlice := a.([]any)
	bs, bIsSlice := b.([]any)
	if aIsSlice && bIsSlice {
		for i := range max(len(as), len(bs)) {
			var av, bv any
			if i < len(as) {
				av = as[i]
			}
			if i < len(bs) {
				bv = bs[i]
			}
			diffValue(path+"/"+strconv.Itoa(i), av, bv, changes)
		}
		return
	}

	if !reflect.DeepEqual(a, b) {
		*changes = append(*changes, SettingsChange{Path: path, Old: a, New: b})
	}
}

func roundTrip(v any, out *any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("settings: encode: %w", err)
	}
	return json.Unmarshal(raw, out)
}
