package alicloud

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"sync"
	"time"

	openapiutil "github.com/alibabacloud-go/darabonba-openapi/v2/utils"
	ecs "github.com/alibabacloud-go/ecs-20140526/v7/client"
	"github.com/alibabacloud-go/tea/dara"
	"github.com/alibabacloud-go/tea/tea"
	vpc "github.com/alibabacloud-go/vpc-20160428/v7/client"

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
	// spot 保护期小时数, 只能是 0 或 1
	SpotDurationHours *int             `json:"spot_duration_hours"`
	SystemDisk        SystemDiskConfig `json:"system_disk"`
	// 做镜像用的公共镜像族, 例如 acs:ubuntu_24_04_x64
	BaseImageFamily string `json:"base_image_family"`
	// 做镜像的临时机机型
	BuilderInstanceType string `json:"builder_instance_type"`
	// 单独配置的地域; 没写网络的地域由 EnsureNetwork 自动建
	Regions map[string]RegionConfig `json:"regions"`
}

type SystemDiskConfig struct {
	// 按偏好排序, 每个机型用它支持的第一种
	Categories []string `json:"categories"`
	SizeGiB    int      `json:"size_gib"`
}

type RegionConfig struct {
	// 手动建好的网络, 和 vswitches 一起填
	SecurityGroupID string `json:"security_group_id"`
	// 可用区 -> 交换机
	VSwitches map[string]string `json:"vswitches"`
}

type instanceSpec struct {
	cpu       int
	memoryGiB float64
	arch      string
	family    string
	// 见 cloud.Offering.FamilyLevel
	level              string
	baselineCPUPercent *int
	// 见 cloud.Offering.GPU
	gpu string
}

// 一个地域里开机用的网络
type network struct {
	securityGroupID string
	// 可用区 -> 交换机
	vswitches map[string]string
}

/**
 * Provider 用阿里云 ECS 和 VPC OpenAPI 管实例、网络和镜像。
 */
type Provider struct {
	cfg Config

	mu         sync.Mutex
	ecsClients map[string]*ecs.Client
	vpcClients map[string]*vpc.Client
	regionIDs  []string
	networks   map[string]network
	// 所有机型的规格, 第一次用到时全量查
	specs map[string]instanceSpec
	// 地域/可用区/机型 -> 选中的系统盘类型
	diskCategories map[string]string
	// 实例 ID -> 地域, 删除时要按地域调用
	regionOf map[string]string
}

/**
 * New 校验配置, client 按地域在第一次用到时建。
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
		cfg:            cfg,
		ecsClients:     map[string]*ecs.Client{},
		vpcClients:     map[string]*vpc.Client{},
		networks:       map[string]network{},
		diskCategories: map[string]string{},
		regionOf:       map[string]string{},
	}

	for region, rc := range cfg.Regions {
		if rc.SecurityGroupID != "" {
			p.networks[region] = network{securityGroupID: rc.SecurityGroupID, vswitches: rc.VSwitches}
		}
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
	if len(cfg.SystemDisk.Categories) == 0 {
		errs = append(errs, errors.New("system_disk.categories must not be empty, for example [\"cloud_essd_entry\", \"cloud_auto\", \"cloud_essd\"]"))
	}
	if cfg.SystemDisk.SizeGiB < 20 {
		errs = append(errs, errors.New("system_disk.size_gib must be at least 20"))
	}
	if cfg.BaseImageFamily == "" {
		errs = append(errs, errors.New("base_image_family is required, for example acs:ubuntu_24_04_x64"))
	}
	if cfg.BuilderInstanceType == "" {
		errs = append(errs, errors.New("builder_instance_type is required"))
	}

	for region, rc := range cfg.Regions {
		if (rc.SecurityGroupID == "") != (len(rc.VSwitches) == 0) {
			errs = append(errs, fmt.Errorf("regions.%s: set security_group_id and vswitches together, or neither to let gleaner create the network", region))
		}
	}

	if len(errs) > 0 {
		return fmt.Errorf("alicloud: invalid config: %w", errors.Join(errs...))
	}
	return nil
}

func (p *Provider) ecs(region string) (*ecs.Client, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	client, ok := p.ecsClients[region]
	if ok {
		return client, nil
	}

	client, err := ecs.NewClient(p.openapiConfig(region))
	if err != nil {
		return nil, fmt.Errorf("alicloud: ecs client for %s: %w", region, err)
	}
	p.ecsClients[region] = client
	return client, nil
}

func (p *Provider) vpc(region string) (*vpc.Client, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	client, ok := p.vpcClients[region]
	if ok {
		return client, nil
	}

	client, err := vpc.NewClient(p.openapiConfig(region))
	if err != nil {
		return nil, fmt.Errorf("alicloud: vpc client for %s: %w", region, err)
	}
	p.vpcClients[region] = client
	return client, nil
}

func (p *Provider) openapiConfig(region string) *openapiutil.Config {
	return &openapiutil.Config{
		AccessKeyId:     dara.String(p.cfg.AccessKeyID),
		AccessKeySecret: dara.String(p.cfg.AccessKeySecret),
		RegionId:        dara.String(region),
	}
}

/**
 * Regions 返回账号能开 ECS 的所有地域。
 */
func (p *Provider) Regions(ctx context.Context) ([]string, error) {
	p.mu.Lock()
	cached := p.regionIDs
	p.mu.Unlock()
	if cached != nil {
		return cached, nil
	}

	client, err := p.ecs("cn-hangzhou")
	if err != nil {
		return nil, err
	}

	resp, err := client.DescribeRegionsWithContext(ctx, &ecs.DescribeRegionsRequest{}, &dara.RuntimeOptions{})
	if err != nil {
		return nil, fmt.Errorf("alicloud: DescribeRegions: %w", err)
	}

	// 返回的就是账号能用的地域, 响应里不带 Status
	regions := []string{}
	if resp.Body.Regions != nil {
		for _, r := range resp.Body.Regions.Region {
			regions = append(regions, dara.StringValue(r.RegionId))
		}
	}
	slices.Sort(regions)

	p.mu.Lock()
	p.regionIDs = regions
	p.mu.Unlock()
	return regions, nil
}

/**
 * Catalog 列出地域里所有可用区按量 spot 有货的机型, 带规格和中断率, 不带价格, 不含 GPU 机型。
 */
func (p *Provider) Catalog(ctx context.Context, region string) ([]cloud.Offering, error) {
	return p.catalog(ctx, region, false, *p.cfg.SpotDurationHours)
}

/**
 * CatalogWithGPU 和 Catalog 一样, 但也列出 GPU 机型, 库存按给定的保护期小时数查。
 */
func (p *Provider) CatalogWithGPU(ctx context.Context, region string, spotDuration int) ([]cloud.Offering, error) {
	return p.catalog(ctx, region, true, spotDuration)
}

func (p *Provider) catalog(ctx context.Context, region string, withGPU bool, spotDuration int) ([]cloud.Offering, error) {
	client, err := p.ecs(region)
	if err != nil {
		return nil, err
	}

	specs, err := p.instanceSpecs(ctx, client)
	if err != nil {
		return nil, err
	}
	launchZones, err := p.launchZones(ctx, region)
	if err != nil {
		return nil, err
	}
	stocked, err := p.stockedTypes(ctx, client, region, spotDuration)
	if err != nil {
		return nil, err
	}
	rates, err := p.interruptionRates(ctx, client, region)
	if err != nil {
		return nil, err
	}

	var list []cloud.Offering
	for _, zone := range slices.Sorted(maps.Keys(stocked)) {
		for _, instanceType := range slices.Sorted(maps.Keys(stocked[zone])) {
			spec, ok := specs[instanceType]
			if !ok || (spec.gpu != "" && !withGPU) {
				continue
			}

			off := cloud.Offering{
				Region:       region,
				Zone:         zone,
				InstanceType: instanceType,
				CPU:          spec.cpu,
				MemoryGiB:    spec.memoryGiB,
				Arch:         spec.arch,
				Launchable:   slices.Contains(launchZones, zone),
				Stock:        stocked[zone][instanceType],

				Family:             spec.family,
				FamilyLevel:        spec.level,
				BaselineCPUPercent: spec.baselineCPUPercent,
				GPU:                spec.gpu,
			}
			rate, ok := rates[zone+"/"+instanceType]
			if ok {
				off.InterruptionRate = &rate
			}
			list = append(list, off)
		}
	}
	return list, nil
}

/**
 * SpotPrices 取一种机型在地域里各可用区最近三小时最新的 spot 成交价, 系统盘已知不合适的可用区去掉。
 */
func (p *Provider) SpotPrices(ctx context.Context, region, instanceType string) ([]cloud.SpotPrice, error) {
	return p.SpotPricesFor(ctx, region, instanceType, *p.cfg.SpotDurationHours)
}

/**
 * SpotPricesFor 和 SpotPrices 一样, 但按给定的保护期小时数查价。
 */
func (p *Provider) SpotPricesFor(ctx context.Context, region, instanceType string, spotDuration int) ([]cloud.SpotPrice, error) {
	client, err := p.ecs(region)
	if err != nil {
		return nil, err
	}

	resp, err := client.DescribeSpotPriceHistoryWithContext(ctx, &ecs.DescribeSpotPriceHistoryRequest{
		RegionId:     dara.String(region),
		InstanceType: dara.String(instanceType),
		NetworkType:  dara.String("vpc"),
		SpotDuration: dara.Int32(int32(spotDuration)),
		StartTime:    dara.String(time.Now().UTC().Add(-3 * time.Hour).Format("2006-01-02T15:04:05Z")),
	}, &dara.RuntimeOptions{})
	if err != nil {
		return nil, fmt.Errorf("alicloud: DescribeSpotPriceHistory %s %s: %w", region, instanceType, err)
	}
	if resp.Body.SpotPrices == nil {
		return []cloud.SpotPrice{}, nil
	}

	latest := map[string]string{}
	prices := map[string]float64{}
	for _, sp := range resp.Body.SpotPrices.SpotPriceType {
		zone := dara.StringValue(sp.ZoneId)
		ts := dara.StringValue(sp.Timestamp)
		if ts > latest[zone] {
			latest[zone] = ts
			prices[zone] = toFloat64(dara.Float32Value(sp.SpotPrice))
		}
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	list := []cloud.SpotPrice{}
	for _, zone := range slices.Sorted(maps.Keys(prices)) {
		category, checked := p.diskCategories[region+"/"+zone+"/"+instanceType]
		if checked && category == "" {
			continue
		}
		list = append(list, cloud.SpotPrice{
			Zone:         zone,
			PricePerHour: prices[zone],
			Currency:     dara.StringValue(resp.Body.Currency),
		})
	}
	return list, nil
}

/**
 * instanceSpecs 返回所有机型的核数、内存、架构、级别和显卡, 第一次调用时全量查一遍。
 */
func (p *Provider) instanceSpecs(ctx context.Context, client *ecs.Client) (map[string]instanceSpec, error) {
	p.mu.Lock()
	cached := p.specs
	p.mu.Unlock()
	if cached != nil {
		return cached, nil
	}

	specs := map[string]instanceSpec{}
	token := ""
	for {
		req := &ecs.DescribeInstanceTypesRequest{MaxResults: dara.Int64(1600)}
		if token != "" {
			req.NextToken = dara.String(token)
		}

		resp, err := client.DescribeInstanceTypesWithContext(ctx, req, &dara.RuntimeOptions{})
		if err != nil {
			return nil, fmt.Errorf("alicloud: DescribeInstanceTypes: %w", err)
		}

		for _, it := range resp.Body.InstanceTypes.InstanceType {
			arch, ok := goArch(dara.StringValue(it.CpuArchitecture))
			if !ok {
				continue
			}

			spec := instanceSpec{
				cpu:       int(dara.Int32Value(it.CpuCoreCount)),
				memoryGiB: toFloat64(dara.Float32Value(it.MemorySize)),
				arch:      arch,
				family:    dara.StringValue(it.InstanceTypeFamily),
			}
			if dara.Int32Value(it.GPUAmount) > 0 {
				spec.gpu = dara.StringValue(it.GPUSpec)
				if spec.gpu == "" {
					spec.gpu = "unknown"
				}
			}
			switch dara.StringValue(it.InstanceFamilyLevel) {
			case "EntryLevel":
				spec.level = "entry"
			case "EnterpriseLevel":
				spec.level = "enterprise"
			case "CreditEntryLevel":
				spec.level = "credit_entry"
				baseline := int(dara.Int32Value(it.BaselineCredit))
				spec.baselineCPUPercent = &baseline
			}
			specs[dara.StringValue(it.InstanceTypeId)] = spec
		}

		token = dara.StringValue(resp.Body.NextToken)
		if token == "" {
			break
		}
	}

	p.mu.Lock()
	p.specs = specs
	p.mu.Unlock()
	return specs, nil
}

func goArch(cpuArchitecture string) (string, bool) {
	switch cpuArchitecture {
	case "X86":
		return "amd64", true
	case "ARM":
		return "arm64", true
	}
	return "", false
}

/**
 * stockedTypes 返回地域里每个可用区按量 spot 有货的机型和它的库存状态 (cloud.StockWithStock / cloud.StockNoRestock)。
 */
func (p *Provider) stockedTypes(ctx context.Context, client *ecs.Client, region string, spotDuration int) (map[string]map[string]string, error) {
	resp, err := client.DescribeAvailableResourceWithContext(ctx, &ecs.DescribeAvailableResourceRequest{
		RegionId:            dara.String(region),
		DestinationResource: dara.String("InstanceType"),
		InstanceChargeType:  dara.String("PostPaid"),
		SpotStrategy:        dara.String("SpotAsPriceGo"),
		SpotDuration:        dara.Int32(int32(spotDuration)),
	}, &dara.RuntimeOptions{})
	if err != nil {
		return nil, fmt.Errorf("alicloud: DescribeAvailableResource %s: %w", region, err)
	}

	stocked := map[string]map[string]string{}
	if resp.Body.AvailableZones == nil {
		return stocked, nil
	}

	for _, z := range resp.Body.AvailableZones.AvailableZone {
		if z.AvailableResources == nil {
			continue
		}
		zone := dara.StringValue(z.ZoneId)
		for _, r := range z.AvailableResources.AvailableResource {
			if dara.StringValue(r.Type) != "InstanceType" || r.SupportedResources == nil {
				continue
			}
			for _, s := range r.SupportedResources.SupportedResource {
				if dara.StringValue(s.Status) != "Available" {
					continue
				}
				// WithStock 有货会补; ClosedWithStock 还有货但不再补, 开不开由 brain 的 machines.closed_stock_weight 定; 售罄的不要
				var stock string
				switch dara.StringValue(s.StatusCategory) {
				case "WithStock":
					stock = cloud.StockWithStock
				case "ClosedWithStock":
					stock = cloud.StockNoRestock
				default:
					continue
				}
				if stocked[zone] == nil {
					stocked[zone] = map[string]string{}
				}
				stocked[zone][dara.StringValue(s.Value)] = stock
			}
		}
	}
	return stocked, nil
}

/**
 * diskCategory 选机型在这个可用区支持的第一种系统盘, 一种都不支持时 found 为 false。
 */
func (p *Provider) diskCategory(ctx context.Context, client *ecs.Client, region, zone, instanceType string, spot bool) (string, bool, error) {
	key := region + "/" + zone + "/" + instanceType
	p.mu.Lock()
	category, ok := p.diskCategories[key]
	p.mu.Unlock()
	if ok {
		return category, category != "", nil
	}

	req := &ecs.DescribeAvailableResourceRequest{
		RegionId:            dara.String(region),
		ZoneId:              dara.String(zone),
		InstanceType:        dara.String(instanceType),
		DestinationResource: dara.String("SystemDisk"),
		InstanceChargeType:  dara.String("PostPaid"),
	}
	if spot {
		req.SpotStrategy = dara.String("SpotAsPriceGo")
	}

	resp, err := client.DescribeAvailableResourceWithContext(ctx, req, &dara.RuntimeOptions{})
	if err != nil {
		return "", false, fmt.Errorf("alicloud: system disks of %s in %s: %w", instanceType, zone, err)
	}

	supported := map[string]bool{}
	if resp.Body.AvailableZones != nil {
		for _, z := range resp.Body.AvailableZones.AvailableZone {
			if z.AvailableResources == nil {
				continue
			}
			for _, r := range z.AvailableResources.AvailableResource {
				if dara.StringValue(r.Type) != "SystemDisk" || r.SupportedResources == nil {
					continue
				}
				for _, s := range r.SupportedResources.SupportedResource {
					if dara.StringValue(s.Status) == "Available" {
						supported[dara.StringValue(s.Value)] = true
					}
				}
			}
		}
	}

	category = ""
	for _, c := range p.cfg.SystemDisk.Categories {
		if supported[c] {
			category = c
			break
		}
	}

	p.mu.Lock()
	p.diskCategories[key] = category
	p.mu.Unlock()
	return category, category != "", nil
}

/**
 * Launch 开一台实例: 默认是被中断时直接释放的 spot, OnDemand 时是按量付费的普通实例。
 */
func (p *Provider) Launch(ctx context.Context, spec cloud.LaunchSpec) (cloud.Instance, error) {
	net, err := p.network(ctx, spec.Region)
	if err != nil {
		return cloud.Instance{}, err
	}

	vswitch, ok := net.vswitches[spec.Zone]
	if !ok {
		return cloud.Instance{}, fmt.Errorf("alicloud: zone %s has no vswitch", spec.Zone)
	}

	client, err := p.ecs(spec.Region)
	if err != nil {
		return cloud.Instance{}, err
	}
	category, found, err := p.diskCategory(ctx, client, spec.Region, spec.Zone, spec.InstanceType, true)
	if err != nil {
		return cloud.Instance{}, err
	}
	if !found {
		return cloud.Instance{}, fmt.Errorf("alicloud: %s in %s supports none of the system disk categories %v", spec.InstanceType, spec.Zone, p.cfg.SystemDisk.Categories)
	}

	req := &ecs.RunInstancesRequest{
		RegionId:           dara.String(spec.Region),
		ZoneId:             dara.String(spec.Zone),
		InstanceType:       dara.String(spec.InstanceType),
		ImageId:            dara.String(spec.Image),
		SecurityGroupId:    dara.String(net.securityGroupID),
		VSwitchId:          dara.String(vswitch),
		InstanceChargeType: dara.String("PostPaid"),
		SystemDisk: &ecs.RunInstancesRequestSystemDisk{
			Category: dara.String(category),
			Size:     dara.String(strconv.Itoa(p.cfg.SystemDisk.SizeGiB)),
		},
		InstanceName:             dara.String("gleaner"),
		UserData:                 dara.String(base64.StdEncoding.EncodeToString([]byte(spec.UserData))),
		Amount:                   dara.Int32(1),
		ClientToken:              dara.String(rand.Text()),
		SpotStrategy:             dara.String("SpotAsPriceGo"),
		SpotDuration:             dara.Int32(int32(*p.cfg.SpotDurationHours)),
		SpotInterruptionBehavior: dara.String("Terminate"),
	}
	if spec.MaxPricePerHour > 0 {
		req.SpotStrategy = dara.String("SpotWithPriceLimit")
		req.SpotPriceLimit = dara.Float32(float32(spec.MaxPricePerHour))
	}
	for _, k := range slices.Sorted(maps.Keys(spec.Tags)) {
		req.Tag = append(req.Tag, &ecs.RunInstancesRequestTag{
			Key:   dara.String(k),
			Value: dara.String(spec.Tags[k]),
		})
	}

	id, err := p.runInstance(ctx, spec.Region, req)
	if err != nil {
		return cloud.Instance{}, err
	}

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
 * runInstance 调 RunInstances 开一台并记下它的地域。
 */
func (p *Provider) runInstance(ctx context.Context, region string, req *ecs.RunInstancesRequest) (string, error) {
	client, err := p.ecs(region)
	if err != nil {
		return "", err
	}

	resp, err := client.RunInstancesWithContext(ctx, req, &dara.RuntimeOptions{})
	if err != nil {
		return "", fmt.Errorf("alicloud: RunInstances: %w", err)
	}

	var ids []*string
	if resp.Body.InstanceIdSets != nil {
		ids = resp.Body.InstanceIdSets.InstanceIdSet
	}
	if len(ids) != 1 {
		return "", fmt.Errorf("alicloud: RunInstances returned %d instances (request %s)", len(ids), dara.StringValue(resp.Body.RequestId))
	}

	id := dara.StringValue(ids[0])
	p.mu.Lock()
	p.regionOf[id] = region
	p.mu.Unlock()
	return id, nil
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

		err := p.deleteInstance(ctx, region, id)
		if err != nil {
			errs = append(errs, err)
			continue
		}

		p.mu.Lock()
		delete(p.regionOf, id)
		p.mu.Unlock()
	}
	return errors.Join(errs...)
}

func (p *Provider) deleteInstance(ctx context.Context, region, id string) error {
	client, err := p.ecs(region)
	if err != nil {
		return err
	}

	_, err = client.DeleteInstancesWithContext(ctx, &ecs.DeleteInstancesRequest{
		RegionId:              dara.String(region),
		InstanceId:            dara.StringSlice([]string{id}),
		Force:                 dara.Bool(true),
		TerminateSubscription: dara.Bool(false),
	}, &dara.RuntimeOptions{})
	if err != nil && errorCode(err) != "InvalidInstanceId.NotFound" {
		return fmt.Errorf("alicloud: DeleteInstances %s: %w", id, err)
	}
	return nil
}

/**
 * List 列出这些地域里带这些 tag、还没释放的实例。
 */
func (p *Provider) List(ctx context.Context, regions []string, tags map[string]string) ([]cloud.Instance, error) {
	var filter []*ecs.DescribeInstancesRequestTag
	for _, k := range slices.Sorted(maps.Keys(tags)) {
		filter = append(filter, &ecs.DescribeInstancesRequestTag{
			Key:   dara.String(k),
			Value: dara.String(tags[k]),
		})
	}

	var list []cloud.Instance
	for _, region := range regions {
		client, err := p.ecs(region)
		if err != nil {
			return nil, err
		}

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

			resp, err := client.DescribeInstancesWithContext(ctx, req, &dara.RuntimeOptions{})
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

	// 公网 IP 要么是开机时分配的固定公网 IP, 要么是绑上去的 EIP, 带宽上限各记在各自那里
	publicIP := ""
	bandwidth := 0
	if raw.PublicIpAddress != nil && len(raw.PublicIpAddress.IpAddress) > 0 {
		publicIP = dara.StringValue(raw.PublicIpAddress.IpAddress[0])
		bandwidth = int(dara.Int32Value(raw.InternetMaxBandwidthOut))
	}
	if raw.EipAddress != nil && dara.StringValue(raw.EipAddress.IpAddress) != "" {
		publicIP = dara.StringValue(raw.EipAddress.IpAddress)
		bandwidth = int(dara.Int32Value(raw.EipAddress.Bandwidth))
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
		PublicIP:     publicIP,
		LaunchedAt:   launchedAt,
		Tags:         tags,

		PublicBandwidthMbps: bandwidth,
	}
	return inst, true, nil
}

func (p *Provider) Close() error {
	return nil
}

// SDK 的价格是 float32, 按十进制转, 0.012 不会变成 0.012000000104
func toFloat64(f float32) float64 {
	v, _ := strconv.ParseFloat(strconv.FormatFloat(float64(f), 'f', -1, 32), 64)
	return v
}

// ECS 和 VPC client 返回的是 tea 包的 SDKError, 不是 dara 的
func errorCode(err error) string {
	sdkErr := &tea.SDKError{}
	if errors.As(err, &sdkErr) {
		return dara.StringValue(sdkErr.Code)
	}
	return ""
}
