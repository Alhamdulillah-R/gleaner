package brain

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/Alhamdulillah-R/gleaner/cloud"
	"github.com/Alhamdulillah-R/gleaner/optimizer"
	"github.com/Alhamdulillah-R/gleaner/workload"
)

// managed gateway 可选的购买月数
var periodMonthValues = []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 12, 24, 36}

var familyLevels = []string{"entry", "enterprise", "credit_entry"}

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
	if s.Placement.ReservedMemoryGiB < 0 {
		bad("placement.reserved_memory_gib must not be negative")
	}

	errs = append(errs, validateMachines(s.Machines)...)

	namePattern := regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)
	envPattern := regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

	scripts := map[string]bool{}
	for i, sc := range s.Scripts {
		p := fmt.Sprintf("scripts[%d]", i)
		if !namePattern.MatchString(sc.Name) {
			bad("%s.name %q must match %s", p, sc.Name, namePattern)
		}
		if scripts[sc.Name] {
			bad("%s.name %q is used twice", p, sc.Name)
		}
		scripts[sc.Name] = true
		if strings.TrimSpace(sc.Script) == "" {
			bad("%s.script is empty", p)
		}
	}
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
		case w.Script != "" && w.ScriptName != "":
			bad("%s: set either script or script_name, not both", p)
		case w.ScriptName != "" && !scripts[w.ScriptName]:
			bad("%s.script_name %q is not in scripts", p, w.ScriptName)
		case w.ScriptName == "" && strings.TrimSpace(w.Script) == "":
			bad("%s: set script or script_name", p)
		}
		for k := range w.Env {
			switch {
			case !envPattern.MatchString(k):
				bad("%s.env key %q must match %s", p, k, envPattern)
			case k == "PORT" || strings.HasPrefix(k, "GLEANER_"):
				bad("%s.env key %q is set by gleaner", p, k)
			}
		}
		for _, name := range w.Artifacts {
			if !artifactName.MatchString(name) {
				bad("%s.artifacts: %q must match %s", p, name, artifactName)
			}
		}
		if w.DeployTimeoutSeconds < 10 || w.DeployTimeoutSeconds > 3600 {
			bad("%s.deploy_timeout_seconds must be between 10 and 3600", p)
		}
		if w.Generation < 0 {
			bad("%s.generation must not be negative", p)
		}
		if w.Port < 0 || w.Port > 65535 {
			bad("%s.port must be between 0 and 65535", p)
		}
		if !strings.HasPrefix(w.HealthCheck.Path, "/") {
			bad("%s.health_check.path must start with /", p)
		}
		if w.HealthCheck.IntervalSeconds < 1 {
			bad("%s.health_check.interval_seconds must be at least 1", p)
		}
		if w.CPUPerSlot <= 0 {
			bad("%s.cpu_per_slot must be above 0", p)
		}
		if w.MemoryGiBPerSlot <= 0 {
			bad("%s.memory_gib_per_slot must be above 0", p)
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
 * validateMachines 检查选机规则, 返回所有问题。
 */
func validateMachines(m MachinePolicy) []error {
	var errs []error
	bad := func(format string, args ...any) {
		errs = append(errs, fmt.Errorf(format, args...))
	}

	for _, level := range m.FamilyLevels {
		if !slices.Contains(familyLevels, level) {
			bad("machines.family_levels: %q is not one of %v", level, familyLevels)
		}
	}
	if m.Arch != "" && m.Arch != "amd64" && m.Arch != "arm64" {
		bad("machines.arch must be amd64, arm64 or empty")
	}
	if m.MinCPU < 0 {
		bad("machines.min_cpu must not be negative")
	}
	if m.MaxCPU != 0 && m.MaxCPU < max(m.MinCPU, 2) {
		bad("machines.max_cpu must be 0 or at least min_cpu and 2")
	}
	if m.MaxInterruptionRate != nil && (*m.MaxInterruptionRate < 0 || *m.MaxInterruptionRate > 1) {
		bad("machines.max_interruption_rate must be between 0 and 1 or null")
	}
	switch m.ListMode {
	case "allow":
		if len(m.List) == 0 {
			bad("machines.list must not be empty in allow mode")
		}
	case "deny":
	default:
		bad("machines.list_mode must be allow or deny")
	}
	for i, entry := range m.List {
		if strings.TrimSpace(entry) == "" || slices.Contains(m.List[:i], entry) {
			bad("machines.list[%d] %q is empty or listed twice", i, entry)
		}
	}
	return errs
}

/**
 * rejects 说明选机规则为什么不开这个报价, 规则允许时返回空串。
 */
func (m MachinePolicy) rejects(off cloud.Offering) string {
	listed := slices.Contains(m.List, off.InstanceType) || slices.Contains(m.List, off.Family)
	switch m.ListMode {
	case "allow":
		if !listed {
			return "not in the allow list"
		}
	case "deny":
		if listed {
			return "in the deny list"
		}
	default:
		return "machines.list_mode is not set"
	}

	if off.CPU < 2 {
		return "needs at least 2 vCPUs, one is reserved for the system"
	}
	if len(m.FamilyLevels) > 0 && !slices.Contains(m.FamilyLevels, off.FamilyLevel) {
		return fmt.Sprintf("family level %q is not one of %v", off.FamilyLevel, m.FamilyLevels)
	}
	if m.Arch != "" && off.Arch != m.Arch {
		return fmt.Sprintf("arch %s is not %s", off.Arch, m.Arch)
	}
	if off.CPU < m.MinCPU {
		return fmt.Sprintf("%d vCPUs is below the minimum of %d", off.CPU, m.MinCPU)
	}
	if m.MaxCPU > 0 && off.CPU > m.MaxCPU {
		return fmt.Sprintf("%d vCPUs is above the maximum of %d", off.CPU, m.MaxCPU)
	}
	if m.MaxInterruptionRate != nil {
		if off.InterruptionRate == nil {
			return "the cloud gives no interruption rate"
		}
		if *off.InterruptionRate > *m.MaxInterruptionRate {
			return fmt.Sprintf("interruption rate %.4g is above the cap of %.4g", *off.InterruptionRate, *m.MaxInterruptionRate)
		}
	}
	return ""
}

/**
 * fillEmpty 把没填的列表和 map 换成空的, API 里它们总是数组和对象, 不是 null。
 */
func fillEmpty(s *SettingsBody) {
	if s.Scripts == nil {
		s.Scripts = []SharedScript{}
	}
	for i := range s.Workloads {
		if s.Workloads[i].Env == nil {
			s.Workloads[i].Env = map[string]string{}
		}
		if s.Workloads[i].Artifacts == nil {
			s.Workloads[i].Artifacts = []string{}
		}
	}
}

/**
 * workloadSpec 把设置里的服务转成交给 agent 的 Spec。
 */
func (b *Brain) workloadSpec(body SettingsBody, w WorkloadSettings) workload.Spec {
	script := w.Script
	for _, sc := range body.Scripts {
		if w.ScriptName != "" && sc.Name == w.ScriptName {
			script = sc.Script
		}
	}

	artifacts := []workload.Artifact{}
	for _, name := range w.Artifacts {
		a := b.artifacts[name]
		artifacts = append(artifacts, workload.Artifact{Name: name, SHA256: a.SHA256, Size: a.Size})
	}

	spec := workload.Spec{
		Name:                  w.Name,
		Script:                script,
		Env:                   w.Env,
		Artifacts:             artifacts,
		Port:                  w.Port,
		HealthPath:            w.HealthCheck.Path,
		HealthIntervalSeconds: w.HealthCheck.IntervalSeconds,
		DeployTimeoutSeconds:  w.DeployTimeoutSeconds,
		LogCommand:            w.LogCommand,
	}

	// map 编码时按 key 排序, 同样的内容总是同一个哈希
	raw, err := json.Marshal(struct {
		Spec       workload.Spec
		Generation int
	}{spec, w.Generation})
	if err != nil {
		panic(fmt.Sprintf("brain: encode workload %s: %v", w.Name, err))
	}
	sum := sha256.Sum256(raw)
	spec.Revision = hex.EncodeToString(sum[:])[:12]
	return spec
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
