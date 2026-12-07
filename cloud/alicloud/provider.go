package alicloud

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"slices"
	"strconv"
	"sync"
	"time"

	openapiutil "github.com/alibabacloud-go/darabonba-openapi/v2/utils"
	ecs "github.com/alibabacloud-go/ecs-20140526/v7/client"
	"github.com/alibabacloud-go/tea/dara"

	"github.com/Alhamdulillah-R/gleaner/cloud"
)

func init() {
	cloud.Register("alicloud", cloud.Driver{
		NewProvider: func(raw json.RawMessage) (cloud.Provider, error) {
			return New(raw)
		},
		NewMetadata: func() (cloud.Metadata, error) {
			return NewMetadata(), nil
		},
	})
}

/**
 * Config 是 alicloud driver 的配置。
 */
type Config struct {
	AccessKeyID     string `json:"access_key_id"`
	AccessKeySecret string `json:"access_key_secret"`
	// 保护期小时数, 只能是 0 或 1
	SpotDurationHours *int             `json:"spot_duration_hours"`
	SystemDisk        SystemDiskConfig `json:"system_disk"`
	// 地域 ID -> 该地域的网络和机型
	Regions map[string]RegionConfig `json:"regions"`
}

type SystemDiskConfig struct {
	Category string `json:"category"`
	SizeGiB  int    `json:"size_gib"`
}

type RegionConfig struct {
	SecurityGroupID string `json:"security_group_id"`
	// 可用区 -> 交换机, 只在这些可用区开机
	VSwitches     map[string]string `json:"vswitches"`
	InstanceTypes []string          `json:"instance_types"`
	// 公网出带宽 Mbps, 0 表示不分配公网 IP
	InternetMaxBandwidthOut int `json:"internet_max_bandwidth_out"`
}

type instanceSpec struct {
	cpu       int
	memoryGiB float64
	arch      string
}

/**
 * Provider 用阿里云 ECS OpenAPI 开关抢占式实例。
 */
type Provider struct {
	cfg     Config
	clients map[string]*ecs.Client

	mu sync.Mutex
	// 机型规格不会变, 查过一次就记住
	specs map[string]instanceSpec
	// 实例 ID -> 地域, 删除时要按地域调用
	regionOf map[string]string
}

/**
 * New 校验配置并给每个地域建一个 ECS client。
 */
func New(raw json.RawMessage) (*Provider, error) {
	cfg := Config{}
	err := json.Unmarshal(raw, &cfg)
	if err != nil {
		return nil, fmt.Errorf("alicloud: parse config: %w", err)
	}

	err = validate(cfg)
	if err != nil {
		return nil, err
	}

	p := &Provider{
		cfg:      cfg,
		clients:  map[string]*ecs.Client{},
		specs:    map[string]instanceSpec{},
		regionOf: map[string]string{},
	}

	for region := range cfg.Regions {
		client, err := ecs.NewClient(&openapiutil.Config{
			AccessKeyId:     dara.String(cfg.AccessKeyID),
			AccessKeySecret: dara.String(cfg.AccessKeySecret),
			RegionId:        dara.String(region),
		})
		if err != nil {
			return nil, fmt.Errorf("alicloud: client for %s: %w", region, err)
		}
		p.clients[region] = client
	}
	return p, nil
}

func validate(cfg Config) error {
	var errs []error

	if cfg.AccessKeyID == "" || cfg.AccessKeySecret == "" {
		errs = append(errs, errors.New("access_key_id and access_key_secret are required"))
	}
	if cfg.SpotDurationHours == nil {
		errs = append(errs, errors.New("spot_duration_hours is required (0 or 1)"))
	} else if *cfg.SpotDurationHours != 0 && *cfg.SpotDurationHours != 1 {
		errs = append(errs, errors.New("spot_duration_hours must be 0 or 1"))
	}
	if cfg.SystemDisk.Category == "" {
		errs = append(errs, errors.New("system_disk.category is required"))
	}
	if cfg.SystemDisk.SizeGiB < 20 {
		errs = append(errs, errors.New("system_disk.size_gib must be at least 20"))
	}
	if len(cfg.Regions) == 0 {
		errs = append(errs, errors.New("regions must not be empty"))
	}

	for region, rc := range cfg.Regions {
		if rc.SecurityGroupID == "" {
			errs = append(errs, fmt.Errorf("regions.%s.security_group_id is required", region))
		}
		if len(rc.VSwitches) == 0 {
			errs = append(errs, fmt.Errorf("regions.%s.vswitches must not be empty", region))
		}
		if len(rc.InstanceTypes) == 0 {
			errs = append(errs, fmt.Errorf("regions.%s.instance_types must not be empty", region))
		}
		if rc.InternetMaxBandwidthOut < 0 {
			errs = append(errs, fmt.Errorf("regions.%s.internet_max_bandwidth_out must not be negative", region))
		}
	}

	if len(errs) > 0 {
		return fmt.Errorf("alicloud: invalid config: %w", errors.Join(errs...))
	}
	return nil
}

func (p *Provider) Regions(ctx context.Context) ([]string, error) {
	regions := slices.Collect(maps.Keys(p.cfg.Regions))
	slices.Sort(regions)
	return regions, nil
}

/**
 * Offerings 列出配置的机型在各可用区有货的 spot 报价。
 */
func (p *Provider) Offerings(ctx context.Context, region string) ([]cloud.Offering, error) {
	rc, client, err := p.region(region)
	if err != nil {
		return nil, err
	}

	specs, err := p.instanceSpecs(ctx, client, rc.InstanceTypes)
	if err != nil {
		return nil, err
	}

	type pair struct{ zone, instanceType string }
	var pairs []pair
	for _, zone := range slices.Sorted(maps.Keys(rc.VSwitches)) {
		stocked, err := p.stockedTypes(ctx, client, region, zone)
		if err != nil {
			return nil, err
		}
		for _, t := range rc.InstanceTypes {
			if stocked[t] {
				pairs = append(pairs, pair{zone, t})
			}
		}
	}

	offerings := make([]*cloud.Offering, len(pairs))
	errs := make([]error, len(pairs))
	sem := make(chan struct{}, 8)
	wg := sync.WaitGroup{}

	for i, pr := range pairs {
		wg.Go(func() {
			sem <- struct{}{}
			defer func() { <-sem }()

			price, currency, found, err := p.spotPrice(ctx, client, region, pr.zone, pr.instanceType)
			if err != nil {
				errs[i] = err
				return
			}
			if !found {
				log.Printf("[Warning] alicloud: no spot price for %s in %s, skipped", pr.instanceType, pr.zone)
				return
			}

			spec := specs[pr.instanceType]
			offerings[i] = &cloud.Offering{
				Region:       region,
				Zone:         pr.zone,
				InstanceType: pr.instanceType,
				CPU:          spec.cpu,
				MemoryGiB:    spec.memoryGiB,
				Arch:         spec.arch,
				PricePerHour: price,
				Currency:     currency,
			}
		})
	}
	wg.Wait()

	err = errors.Join(errs...)
	if err != nil {
		return nil, err
	}

	var list []cloud.Offering
	for _, off := range offerings {
		if off != nil {
			list = append(list, *off)
		}
	}
	return list, nil
}

/**
 * instanceSpecs 查机型的核数、内存和架构, 查过的走缓存。
 */
func (p *Provider) instanceSpecs(ctx context.Context, client *ecs.Client, types []string) (map[string]instanceSpec, error) {
	p.mu.Lock()
	var missing []string
	for _, t := range types {
		if _, ok := p.specs[t]; !ok {
			missing = append(missing, t)
		}
	}
	p.mu.Unlock()

	// 一次最多查 10 个机型
	for chunk := range slices.Chunk(missing, 10) {
		resp, err := client.DescribeInstanceTypesWithContext(ctx, &ecs.DescribeInstanceTypesRequest{
			InstanceTypes: dara.StringSlice(chunk),
		}, &dara.RuntimeOptions{})
		if err != nil {
			return nil, fmt.Errorf("alicloud: DescribeInstanceTypes: %w", err)
		}

		for _, it := range resp.Body.InstanceTypes.InstanceType {
			arch, err := goArch(dara.StringValue(it.CpuArchitecture))
			if err != nil {
				return nil, fmt.Errorf("alicloud: %s: %w", dara.StringValue(it.InstanceTypeId), err)
			}

			p.mu.Lock()
			p.specs[dara.StringValue(it.InstanceTypeId)] = instanceSpec{
				cpu:       int(dara.Int32Value(it.CpuCoreCount)),
				memoryGiB: toFloat64(dara.Float32Value(it.MemorySize)),
				arch:      arch,
			}
			p.mu.Unlock()
		}
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	specs := map[string]instanceSpec{}
	for _, t := range types {
		spec, ok := p.specs[t]
		if !ok {
			return nil, fmt.Errorf("alicloud: unknown instance type %q", t)
		}
		specs[t] = spec
	}
	return specs, nil
}

func goArch(cpuArchitecture string) (string, error) {
	switch cpuArchitecture {
	case "X86":
		return "amd64", nil
	case "ARM":
		return "arm64", nil
	}
	return "", fmt.Errorf("unsupported CPU architecture %q", cpuArchitecture)
}

/**
 * stockedTypes 返回某个可用区里按量 spot 有货的机型。
 */
func (p *Provider) stockedTypes(ctx context.Context, client *ecs.Client, region, zone string) (map[string]bool, error) {
	resp, err := client.DescribeAvailableResourceWithContext(ctx, &ecs.DescribeAvailableResourceRequest{
		RegionId:            dara.String(region),
		ZoneId:              dara.String(zone),
		DestinationResource: dara.String("InstanceType"),
		InstanceChargeType:  dara.String("PostPaid"),
		SpotStrategy:        dara.String("SpotAsPriceGo"),
		SpotDuration:        dara.Int32(int32(*p.cfg.SpotDurationHours)),
	}, &dara.RuntimeOptions{})
	if err != nil {
		return nil, fmt.Errorf("alicloud: DescribeAvailableResource %s: %w", zone, err)
	}

	stocked := map[string]bool{}
	if resp.Body.AvailableZones == nil {
		return stocked, nil
	}

	for _, z := range resp.Body.AvailableZones.AvailableZone {
		if dara.StringValue(z.ZoneId) != zone || z.AvailableResources == nil {
			continue
		}
		for _, r := range z.AvailableResources.AvailableResource {
			if dara.StringValue(r.Type) != "InstanceType" || r.SupportedResources == nil {
				continue
			}
			for _, s := range r.SupportedResources.SupportedResource {
				if dara.StringValue(s.Status) == "Available" && dara.StringValue(s.StatusCategory) == "WithStock" {
					stocked[dara.StringValue(s.Value)] = true
				}
			}
		}
	}
	return stocked, nil
}

/**
 * spotPrice 取最近三小时里最新的一条 spot 成交价。
 */
func (p *Provider) spotPrice(ctx context.Context, client *ecs.Client, region, zone, instanceType string) (float64, string, bool, error) {
	resp, err := client.DescribeSpotPriceHistoryWithContext(ctx, &ecs.DescribeSpotPriceHistoryRequest{
		RegionId:     dara.String(region),
		ZoneId:       dara.String(zone),
		InstanceType: dara.String(instanceType),
		NetworkType:  dara.String("vpc"),
		SpotDuration: dara.Int32(int32(*p.cfg.SpotDurationHours)),
		StartTime:    dara.String(time.Now().UTC().Add(-3 * time.Hour).Format("2006-01-02T15:04:05Z")),
	}, &dara.RuntimeOptions{})
	if err != nil {
		return 0, "", false, fmt.Errorf("alicloud: DescribeSpotPriceHistory %s %s: %w", instanceType, zone, err)
	}

	if resp.Body.SpotPrices == nil {
		return 0, "", false, nil
	}

	latest := ""
	price := 0.0
	for _, sp := range resp.Body.SpotPrices.SpotPriceType {
		ts := dara.StringValue(sp.Timestamp)
		if ts > latest {
			latest = ts
			price = toFloat64(dara.Float32Value(sp.SpotPrice))
		}
	}
	if latest == "" {
		return 0, "", false, nil
	}
	return price, dara.StringValue(resp.Body.Currency), true, nil
}

/**
 * Launch 按量开一台抢占式实例, 被中断时直接释放。
 */
func (p *Provider) Launch(ctx context.Context, spec cloud.LaunchSpec) (cloud.Instance, error) {
	rc, client, err := p.region(spec.Region)
	if err != nil {
		return cloud.Instance{}, err
	}

	vswitch, ok := rc.VSwitches[spec.Zone]
	if !ok {
		return cloud.Instance{}, fmt.Errorf("alicloud: zone %s has no vswitch configured", spec.Zone)
	}

	req := &ecs.RunInstancesRequest{
		RegionId:                 dara.String(spec.Region),
		ZoneId:                   dara.String(spec.Zone),
		InstanceType:             dara.String(spec.InstanceType),
		ImageId:                  dara.String(spec.Image),
		SecurityGroupId:          dara.String(rc.SecurityGroupID),
		VSwitchId:                dara.String(vswitch),
		InstanceChargeType:       dara.String("PostPaid"),
		SpotStrategy:             dara.String("SpotAsPriceGo"),
		SpotDuration:             dara.Int32(int32(*p.cfg.SpotDurationHours)),
		SpotInterruptionBehavior: dara.String("Terminate"),
		SystemDisk: &ecs.RunInstancesRequestSystemDisk{
			Category: dara.String(p.cfg.SystemDisk.Category),
			Size:     dara.String(strconv.Itoa(p.cfg.SystemDisk.SizeGiB)),
		},
		InstanceName: dara.String("gleaner"),
		UserData:     dara.String(base64.StdEncoding.EncodeToString([]byte(spec.UserData))),
		Amount:       dara.Int32(1),
		ClientToken:  dara.String(rand.Text()),
	}

	if spec.MaxPricePerHour > 0 {
		req.SpotStrategy = dara.String("SpotWithPriceLimit")
		req.SpotPriceLimit = dara.Float32(float32(spec.MaxPricePerHour))
	}
	if rc.InternetMaxBandwidthOut > 0 {
		req.InternetChargeType = dara.String("PayByTraffic")
		req.InternetMaxBandwidthOut = dara.Int32(int32(rc.InternetMaxBandwidthOut))
	}
	for _, k := range slices.Sorted(maps.Keys(spec.Tags)) {
		req.Tag = append(req.Tag, &ecs.RunInstancesRequestTag{
			Key:   dara.String(k),
			Value: dara.String(spec.Tags[k]),
		})
	}

	resp, err := client.RunInstancesWithContext(ctx, req, &dara.RuntimeOptions{})
	if err != nil {
		return cloud.Instance{}, fmt.Errorf("alicloud: RunInstances: %w", err)
	}

	var ids []*string
	if resp.Body.InstanceIdSets != nil {
		ids = resp.Body.InstanceIdSets.InstanceIdSet
	}
	if len(ids) != 1 {
		return cloud.Instance{}, fmt.Errorf("alicloud: RunInstances returned %d instances (request %s)", len(ids), dara.StringValue(resp.Body.RequestId))
	}

	id := dara.StringValue(ids[0])
	p.mu.Lock()
	p.regionOf[id] = spec.Region
	p.mu.Unlock()

	inst := cloud.Instance{
		ID:           id,
		Region:       spec.Region,
		Zone:         spec.Zone,
		InstanceType: spec.InstanceType,
		State:        cloud.StatePending,
		LaunchedAt:   time.Now(),
		Tags:         maps.Clone(spec.Tags),
	}
	return inst, nil
}

/**
 * Terminate 强制释放实例, 已经不存在的算释放成功。
 */
func (p *Provider) Terminate(ctx context.Context, ids []string) error {
	var errs []error

	for _, id := range ids {
		p.mu.Lock()
		region, ok := p.regionOf[id]
		p.mu.Unlock()

		if !ok {
			errs = append(errs, fmt.Errorf("alicloud: region of %s is unknown", id))
			continue
		}

		_, err := p.clients[region].DeleteInstancesWithContext(ctx, &ecs.DeleteInstancesRequest{
			RegionId:              dara.String(region),
			InstanceId:            dara.StringSlice([]string{id}),
			Force:                 dara.Bool(true),
			TerminateSubscription: dara.Bool(false),
		}, &dara.RuntimeOptions{})
		if err != nil && errorCode(err) != "InvalidInstanceId.NotFound" {
			errs = append(errs, fmt.Errorf("alicloud: DeleteInstances %s: %w", id, err))
			continue
		}

		p.mu.Lock()
		delete(p.regionOf, id)
		p.mu.Unlock()
	}
	return errors.Join(errs...)
}

/**
 * List 列出所有地域里带这些 tag、还没释放的实例。
 */
func (p *Provider) List(ctx context.Context, tags map[string]string) ([]cloud.Instance, error) {
	var filter []*ecs.DescribeInstancesRequestTag
	for _, k := range slices.Sorted(maps.Keys(tags)) {
		filter = append(filter, &ecs.DescribeInstancesRequestTag{
			Key:   dara.String(k),
			Value: dara.String(tags[k]),
		})
	}

	var list []cloud.Instance
	for _, region := range slices.Sorted(maps.Keys(p.clients)) {
		token := ""
		for {
			req := &ecs.DescribeInstancesRequest{
				RegionId:   dara.String(region),
				Tag:        filter,
				MaxResults: dara.Int32(100),
			}
			if token != "" {
				req.NextToken = dara.String(token)
			}

			resp, err := p.clients[region].DescribeInstancesWithContext(ctx, req, &dara.RuntimeOptions{})
			if err != nil {
				return nil, fmt.Errorf("alicloud: DescribeInstances %s: %w", region, err)
			}

			if resp.Body.Instances != nil {
				for _, raw := range resp.Body.Instances.Instance {
					inst, alive, err := toInstance(region, raw)
					if err != nil {
						return nil, err
					}
					if !alive {
						continue
					}

					p.mu.Lock()
					p.regionOf[inst.ID] = region
					p.mu.Unlock()
					list = append(list, inst)
				}
			}

			token = dara.StringValue(resp.Body.NextToken)
			if token == "" {
				break
			}
		}
	}
	return list, nil
}

func toInstance(region string, raw *ecs.DescribeInstancesResponseBodyInstancesInstance) (cloud.Instance, bool, error) {
	id := dara.StringValue(raw.InstanceId)

	var state cloud.InstanceState
	switch dara.StringValue(raw.Status) {
	case "Pending", "Starting":
		state = cloud.StatePending
	case "Running":
		state = cloud.StateRunning
	case "Stopping", "Stopped":
		state = cloud.StateStopping
	default:
		return cloud.Instance{}, false, nil
	}

	// CreationTime 精确到分钟, 形如 2026-12-07T05:37Z
	launchedAt, err := time.Parse("2006-01-02T15:04Z", dara.StringValue(raw.CreationTime))
	if err != nil {
		return cloud.Instance{}, false, fmt.Errorf("alicloud: creation time of %s: %w", id, err)
	}

	privateIP := ""
	if raw.VpcAttributes != nil && raw.VpcAttributes.PrivateIpAddress != nil && len(raw.VpcAttributes.PrivateIpAddress.IpAddress) > 0 {
		privateIP = dara.StringValue(raw.VpcAttributes.PrivateIpAddress.IpAddress[0])
	}

	tags := map[string]string{}
	if raw.Tags != nil {
		for _, t := range raw.Tags.Tag {
			tags[dara.StringValue(t.TagKey)] = dara.StringValue(t.TagValue)
		}
	}

	inst := cloud.Instance{
		ID:           id,
		Region:       region,
		Zone:         dara.StringValue(raw.ZoneId),
		InstanceType: dara.StringValue(raw.InstanceType),
		State:        state,
		PrivateIP:    privateIP,
		LaunchedAt:   launchedAt,
		Tags:         tags,
	}
	return inst, true, nil
}

func (p *Provider) Close() error {
	return nil
}

func (p *Provider) region(region string) (RegionConfig, *ecs.Client, error) {
	rc, ok := p.cfg.Regions[region]
	if !ok {
		return RegionConfig{}, nil, fmt.Errorf("alicloud: region %s is not configured", region)
	}
	return rc, p.clients[region], nil
}

// SDK 的价格是 float32, 按十进制转, 0.012 不会变成 0.012000000104
func toFloat64(f float32) float64 {
	v, _ := strconv.ParseFloat(strconv.FormatFloat(float64(f), 'f', -1, 32), 64)
	return v
}

func errorCode(err error) string {
	sdkErr := &dara.SDKError{}
	if errors.As(err, &sdkErr) {
		return dara.StringValue(sdkErr.Code)
	}
	return ""
}
