package alicloud

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	ecs "github.com/alibabacloud-go/ecs-20140526/v7/client"
	"github.com/alibabacloud-go/tea/dara"
)

/**
 * SlotSpec 描述一台给人直接登录用的临时 spot 实例: 带公网 IP, 到点自动释放。
 */
type SlotSpec struct {
	Name         string
	Region       string
	Zone         string
	InstanceType string
	ImageID      string
	// 系统盘大小, 0 用配置里的 system_disk.size_gib
	SystemDiskGiB int
	UserData      string
	// 公网出方向带宽上限, 按流量计费
	BandwidthMbps int
	ReleaseAt     time.Time
	Tags          map[string]string
	// 管理员密码, Windows 远程桌面用; 空表示不设
	Password string
	// spot 保护期小时数, 0 或 1
	SpotDurationHours int
}

/**
 * Slot 是一台带 slot tag 的实例, 字段取自 DescribeInstances。
 */
type Slot struct {
	ID           string
	Name         string
	Region       string
	Zone         string
	InstanceType string
	CPU          int
	MemoryGiB    float64
	// Pending / Starting / Running / Stopping / Stopped
	Status    string
	PublicIP  string
	PrivateIP string
	CreatedAt time.Time
	// 没设自动释放时为零值
	ReleaseAt time.Time
	// 云厂商已经发出 spot 回收通知
	Reclaiming bool
	Tags       map[string]string
}

/**
 * Disk 是一块云盘, 字段取自 DescribeDisks。
 */
type Disk struct {
	ID       string
	Zone     string
	Category string
	SizeGiB  int
	// Available / In_use / Attaching / Detaching / Creating / ReIniting
	Status     string
	InstanceID string
	CreatedAt  time.Time
	// 从没挂过时为零值
	DetachedAt time.Time
	Tags       map[string]string
}

/**
 * Snapshot 是一份快照, 字段取自 DescribeSnapshots。
 */
type Snapshot struct {
	ID           string
	SourceDiskID string
	SourceGiB    int
	// progressing / accomplished / failed
	Status string
	// 0~100
	Progress  int
	CreatedAt time.Time
	Tags      map[string]string
}

/**
 * ImageFromFamily 返回镜像族里最新的可用镜像。
 */
func (p *Provider) ImageFromFamily(ctx context.Context, region, family string) (string, error) {
	client, err := p.ecs(region)
	if err != nil {
		return "", err
	}

	resp, err := client.DescribeImageFromFamilyWithContext(ctx, &ecs.DescribeImageFromFamilyRequest{
		RegionId:    dara.String(region),
		ImageFamily: dara.String(family),
	}, &dara.RuntimeOptions{})
	if err != nil {
		return "", fmt.Errorf("alicloud: DescribeImageFromFamily %s %s: %w", region, family, err)
	}
	if resp.Body.Image == nil || dara.StringValue(resp.Body.Image.ImageId) == "" {
		return "", fmt.Errorf("alicloud: image family %s has no image in %s", family, region)
	}
	return dara.StringValue(resp.Body.Image.ImageId), nil
}

/**
 * SystemDiskSupported 判断机型在这个可用区开 spot 时支不支持配置里的某种系统盘。
 */
func (p *Provider) SystemDiskSupported(ctx context.Context, region, zone, instanceType string) (bool, error) {
	client, err := p.ecs(region)
	if err != nil {
		return false, err
	}
	_, found, err := p.diskCategory(ctx, client, region, zone, instanceType, true)
	return found, err
}

/**
 * DataDiskSupported 判断机型在这个可用区开 spot 时能不能挂这种数据盘。
 */
func (p *Provider) DataDiskSupported(ctx context.Context, region, zone, instanceType, category string) (bool, error) {
	key := "data/" + region + "/" + zone + "/" + instanceType + "/" + category
	p.mu.Lock()
	cached, ok := p.diskCategories[key]
	p.mu.Unlock()
	if ok {
		return cached != "", nil
	}

	client, err := p.ecs(region)
	if err != nil {
		return false, err
	}

	resp, err := client.DescribeAvailableResourceWithContext(ctx, &ecs.DescribeAvailableResourceRequest{
		RegionId:            dara.String(region),
		ZoneId:              dara.String(zone),
		InstanceType:        dara.String(instanceType),
		DestinationResource: dara.String("DataDisk"),
		InstanceChargeType:  dara.String("PostPaid"),
		SpotStrategy:        dara.String("SpotAsPriceGo"),
	}, &dara.RuntimeOptions{})
	if err != nil {
		return false, fmt.Errorf("alicloud: data disks of %s in %s: %w", instanceType, zone, err)
	}

	supported := false
	if resp.Body.AvailableZones != nil {
		for _, z := range resp.Body.AvailableZones.AvailableZone {
			if z.AvailableResources == nil {
				continue
			}
			for _, r := range z.AvailableResources.AvailableResource {
				if dara.StringValue(r.Type) != "DataDisk" || r.SupportedResources == nil {
					continue
				}
				for _, s := range r.SupportedResources.SupportedResource {
					if dara.StringValue(s.Value) == category && dara.StringValue(s.Status) == "Available" {
						supported = true
					}
				}
			}
		}
	}

	value := ""
	if supported {
		value = category
	}
	p.mu.Lock()
	p.diskCategories[key] = value
	p.mu.Unlock()
	return supported, nil
}

/**
 * LaunchSlot 开一台按流量计费公网 IP、到点自动释放的 spot 实例, 返回实例 ID。
 */
func (p *Provider) LaunchSlot(ctx context.Context, spec SlotSpec) (string, error) {
	net, err := p.network(ctx, spec.Region)
	if err != nil {
		return "", err
	}

	vswitch, ok := net.vswitches[spec.Zone]
	if !ok {
		return "", fmt.Errorf("alicloud: zone %s has no vswitch", spec.Zone)
	}

	client, err := p.ecs(spec.Region)
	if err != nil {
		return "", err
	}
	category, found, err := p.diskCategory(ctx, client, spec.Region, spec.Zone, spec.InstanceType, true)
	if err != nil {
		return "", err
	}
	if !found {
		return "", fmt.Errorf("alicloud: %s in %s supports none of the system disk categories %v", spec.InstanceType, spec.Zone, p.cfg.SystemDisk.Categories)
	}

	size := spec.SystemDiskGiB
	if size == 0 {
		size = p.cfg.SystemDisk.SizeGiB
	}

	req := &ecs.RunInstancesRequest{
		RegionId:           dara.String(spec.Region),
		ZoneId:             dara.String(spec.Zone),
		InstanceType:       dara.String(spec.InstanceType),
		ImageId:            dara.String(spec.ImageID),
		SecurityGroupId:    dara.String(net.securityGroupID),
		VSwitchId:          dara.String(vswitch),
		InstanceChargeType: dara.String("PostPaid"),
		SystemDisk: &ecs.RunInstancesRequestSystemDisk{
			Category: dara.String(category),
			Size:     dara.String(strconv.Itoa(size)),
		},
		InstanceName:             dara.String(spec.Name),
		HostName:                 dara.String(spec.Name),
		UserData:                 dara.String(base64.StdEncoding.EncodeToString([]byte(spec.UserData))),
		InternetChargeType:       dara.String("PayByTraffic"),
		InternetMaxBandwidthOut:  dara.Int32(int32(spec.BandwidthMbps)),
		AutoReleaseTime:          dara.String(spec.ReleaseAt.UTC().Format("2006-01-02T15:04:05Z")),
		Amount:                   dara.Int32(1),
		ClientToken:              dara.String(rand.Text()),
		SpotStrategy:             dara.String("SpotAsPriceGo"),
		SpotDuration:             dara.Int32(int32(spec.SpotDurationHours)),
		SpotInterruptionBehavior: dara.String("Terminate"),
	}
	if spec.Password != "" {
		req.Password = dara.String(spec.Password)
	}
	for _, k := range slices.Sorted(maps.Keys(spec.Tags)) {
		req.Tag = append(req.Tag, &ecs.RunInstancesRequestTag{
			Key:   dara.String(k),
			Value: dara.String(spec.Tags[k]),
		})
	}

	return p.runInstance(ctx, spec.Region, req)
}

/**
 * RunPowerShell 等云助手上线后在实例上跑一段 PowerShell, 返回输出。
 */
func (p *Provider) RunPowerShell(ctx context.Context, region, id, script string) (string, error) {
	client, err := p.ecs(region)
	if err != nil {
		return "", err
	}

	err = p.waitCloudAssistant(ctx, client, region, id)
	if err != nil {
		return "", err
	}
	return p.runCommand(ctx, client, region, id, "RunPowerShellScript", script)
}

/**
 * RebootSlot 重启实例。
 */
func (p *Provider) RebootSlot(ctx context.Context, region, id string) error {
	client, err := p.ecs(region)
	if err != nil {
		return err
	}

	_, err = client.RebootInstanceWithContext(ctx, &ecs.RebootInstanceRequest{
		InstanceId: dara.String(id),
	}, &dara.RuntimeOptions{})
	if err != nil {
		return fmt.Errorf("alicloud: RebootInstance %s: %w", id, err)
	}
	return nil
}

/**
 * AllowFrom 在地域的安全组里给 cidrs 放开 TCP ports, 已有的规则不重复加。
 */
func (p *Provider) AllowFrom(ctx context.Context, region string, ports []int, cidrs []string) error {
	net, err := p.network(ctx, region)
	if err != nil {
		return err
	}
	client, err := p.ecs(region)
	if err != nil {
		return err
	}

	resp, err := client.DescribeSecurityGroupAttributeWithContext(ctx, &ecs.DescribeSecurityGroupAttributeRequest{
		RegionId:        dara.String(region),
		SecurityGroupId: dara.String(net.securityGroupID),
		Direction:       dara.String("ingress"),
	}, &dara.RuntimeOptions{})
	if err != nil {
		return fmt.Errorf("alicloud: DescribeSecurityGroupAttribute %s: %w", net.securityGroupID, err)
	}

	have := map[string]bool{}
	if resp.Body.Permissions != nil {
		for _, perm := range resp.Body.Permissions.Permission {
			key := strings.ToLower(dara.StringValue(perm.IpProtocol)) + " " + dara.StringValue(perm.PortRange) + " " + dara.StringValue(perm.SourceCidrIp)
			have[key] = true
		}
	}

	var missing []*ecs.AuthorizeSecurityGroupRequestPermissions
	for _, port := range ports {
		portRange := fmt.Sprintf("%d/%d", port, port)
		for _, cidr := range cidrs {
			if have["tcp "+portRange+" "+cidr] {
				continue
			}
			missing = append(missing, &ecs.AuthorizeSecurityGroupRequestPermissions{
				IpProtocol:   dara.String("tcp"),
				PortRange:    dara.String(portRange),
				SourceCidrIp: dara.String(cidr),
				Description:  dara.String("gleaner relay"),
			})
		}
	}
	if len(missing) == 0 {
		return nil
	}

	_, err = client.AuthorizeSecurityGroupWithContext(ctx, &ecs.AuthorizeSecurityGroupRequest{
		RegionId:        dara.String(region),
		SecurityGroupId: dara.String(net.securityGroupID),
		Permissions:     missing,
	}, &dara.RuntimeOptions{})
	if err != nil {
		return fmt.Errorf("alicloud: AuthorizeSecurityGroup %s: %w", net.securityGroupID, err)
	}
	return nil
}

/**
 * ImagePrice 返回镜像在这个机型上每小时另收的费用, 比如 Windows 授权费, 免费镜像为 0; 机型在这个可用区开不了时 ok 为 false。
 */
func (p *Provider) ImagePrice(ctx context.Context, region, zone, instanceType, imageID string, spotDuration int) (float64, bool, error) {
	client, err := p.ecs(region)
	if err != nil {
		return 0, false, err
	}
	// 不传系统盘时按默认的高效云盘询价, 很多新机型不支持会直接报错
	category, found, err := p.diskCategory(ctx, client, region, zone, instanceType, true)
	if err != nil || !found {
		return 0, false, err
	}

	resp, err := client.DescribePriceWithContext(ctx, &ecs.DescribePriceRequest{
		RegionId:     dara.String(region),
		ZoneId:       dara.String(zone),
		ResourceType: dara.String("instance"),
		InstanceType: dara.String(instanceType),
		ImageId:      dara.String(imageID),
		SpotStrategy: dara.String("SpotAsPriceGo"),
		SpotDuration: dara.Int32(int32(spotDuration)),
		SystemDisk: &ecs.DescribePriceRequestSystemDisk{
			Category: dara.String(category),
		},
	}, &dara.RuntimeOptions{})
	if err != nil {
		return 0, false, fmt.Errorf("alicloud: DescribePrice %s %s: %w", instanceType, imageID, err)
	}

	info := resp.Body.PriceInfo
	if info == nil || info.Price == nil || info.Price.DetailInfos == nil {
		return 0, true, nil
	}
	for _, d := range info.Price.DetailInfos.DetailInfo {
		if dara.StringValue(d.Resource) == "image" {
			return toFloat64(dara.Float32Value(d.TradePrice)), true, nil
		}
	}
	return 0, true, nil
}

/**
 * DeleteSlot 强制释放一台实例, 还在创建中就等到能删, 已经不存在的算成功。
 */
func (p *Provider) DeleteSlot(ctx context.Context, region, id string) error {
	return poll(ctx, 5*time.Second, 10*time.Minute, func() (bool, error) {
		err := p.deleteInstance(ctx, region, id)
		if err != nil && errorCode(err) == "IncorrectInstanceStatus.Initializing" {
			return false, nil
		}
		return err == nil, err
	})
}

/**
 * SetReleaseTime 改实例的自动释放时间。
 */
func (p *Provider) SetReleaseTime(ctx context.Context, region, id string, at time.Time) error {
	client, err := p.ecs(region)
	if err != nil {
		return err
	}

	_, err = client.ModifyInstanceAutoReleaseTimeWithContext(ctx, &ecs.ModifyInstanceAutoReleaseTimeRequest{
		RegionId:        dara.String(region),
		InstanceId:      dara.String(id),
		AutoReleaseTime: dara.String(at.UTC().Format("2006-01-02T15:04:05Z")),
	}, &dara.RuntimeOptions{})
	if err != nil {
		return fmt.Errorf("alicloud: ModifyInstanceAutoReleaseTime %s: %w", id, err)
	}
	return nil
}

/**
 * ListSlots 列出地域里带这些 tag、还没释放的实例。
 */
func (p *Provider) ListSlots(ctx context.Context, region string, tags map[string]string) ([]Slot, error) {
	client, err := p.ecs(region)
	if err != nil {
		return nil, err
	}

	var filter []*ecs.DescribeInstancesRequestTag
	for _, k := range slices.Sorted(maps.Keys(tags)) {
		filter = append(filter, &ecs.DescribeInstancesRequestTag{
			Key:   dara.String(k),
			Value: dara.String(tags[k]),
		})
	}

	list := []Slot{}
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
				slot, err := toSlot(region, raw)
				if err != nil {
					return nil, err
				}
				list = append(list, slot)
			}
		}

		token = dara.StringValue(resp.Body.NextToken)
		if token == "" {
			break
		}
	}
	return list, nil
}

func toSlot(region string, raw *ecs.DescribeInstancesResponseBodyInstancesInstance) (Slot, error) {
	id := dara.StringValue(raw.InstanceId)

	createdAt, err := time.Parse("2006-01-02T15:04Z", dara.StringValue(raw.CreationTime))
	if err != nil {
		return Slot{}, fmt.Errorf("alicloud: creation time of %s: %w", id, err)
	}

	// 和 CreationTime 一样精确到分钟
	var releaseAt time.Time
	if dara.StringValue(raw.AutoReleaseTime) != "" {
		releaseAt, err = time.Parse("2006-01-02T15:04Z", dara.StringValue(raw.AutoReleaseTime))
		if err != nil {
			return Slot{}, fmt.Errorf("alicloud: auto release time of %s: %w", id, err)
		}
	}

	publicIP := ""
	if raw.PublicIpAddress != nil && len(raw.PublicIpAddress.IpAddress) > 0 {
		publicIP = dara.StringValue(raw.PublicIpAddress.IpAddress[0])
	}
	privateIP := ""
	if raw.VpcAttributes != nil && raw.VpcAttributes.PrivateIpAddress != nil && len(raw.VpcAttributes.PrivateIpAddress.IpAddress) > 0 {
		privateIP = dara.StringValue(raw.VpcAttributes.PrivateIpAddress.IpAddress[0])
	}

	reclaiming := false
	if raw.OperationLocks != nil {
		for _, lock := range raw.OperationLocks.LockReason {
			if dara.StringValue(lock.LockReason) == "Recycling" {
				reclaiming = true
			}
		}
	}

	tags := map[string]string{}
	if raw.Tags != nil {
		for _, t := range raw.Tags.Tag {
			tags[dara.StringValue(t.TagKey)] = dara.StringValue(t.TagValue)
		}
	}

	slot := Slot{
		ID:           id,
		Name:         dara.StringValue(raw.InstanceName),
		Region:       region,
		Zone:         dara.StringValue(raw.ZoneId),
		InstanceType: dara.StringValue(raw.InstanceType),
		CPU:          int(dara.Int32Value(raw.Cpu)),
		MemoryGiB:    float64(dara.Int32Value(raw.Memory)) / 1024,
		Status:       dara.StringValue(raw.Status),
		PublicIP:     publicIP,
		PrivateIP:    privateIP,
		CreatedAt:    createdAt,
		ReleaseAt:    releaseAt,
		Reclaiming:   reclaiming,
		Tags:         tags,
	}
	return slot, nil
}

/**
 * CreateDisk 建一块按量付费的数据盘, snapshotID 非空时从快照恢复, 返回盘 ID。
 */
func (p *Provider) CreateDisk(ctx context.Context, region, zone, category string, sizeGiB int, snapshotID, name string, tags map[string]string) (string, error) {
	client, err := p.ecs(region)
	if err != nil {
		return "", err
	}

	req := &ecs.CreateDiskRequest{
		RegionId:     dara.String(region),
		ZoneId:       dara.String(zone),
		DiskCategory: dara.String(category),
		DiskName:     dara.String(name),
		ClientToken:  dara.String(rand.Text()),
	}
	if snapshotID != "" {
		req.SnapshotId = dara.String(snapshotID)
	}
	if sizeGiB > 0 {
		req.Size = dara.Int32(int32(sizeGiB))
	}
	for _, k := range slices.Sorted(maps.Keys(tags)) {
		req.Tag = append(req.Tag, &ecs.CreateDiskRequestTag{
			Key:   dara.String(k),
			Value: dara.String(tags[k]),
		})
	}

	resp, err := client.CreateDiskWithContext(ctx, req, &dara.RuntimeOptions{})
	if err != nil {
		return "", fmt.Errorf("alicloud: CreateDisk in %s: %w", zone, err)
	}
	return dara.StringValue(resp.Body.DiskId), nil
}

/**
 * AttachDisk 把数据盘挂到实例上, 释放实例时盘留下。
 */
func (p *Provider) AttachDisk(ctx context.Context, region, diskID, instanceID string) error {
	client, err := p.ecs(region)
	if err != nil {
		return err
	}

	_, err = client.AttachDiskWithContext(ctx, &ecs.AttachDiskRequest{
		DiskId:             dara.String(diskID),
		InstanceId:         dara.String(instanceID),
		DeleteWithInstance: dara.Bool(false),
	}, &dara.RuntimeOptions{})
	if err != nil {
		return fmt.Errorf("alicloud: AttachDisk %s to %s: %w", diskID, instanceID, err)
	}
	return nil
}

/**
 * DeleteDisk 释放一块数据盘, 已经不存在的算成功。
 */
func (p *Provider) DeleteDisk(ctx context.Context, region, diskID string) error {
	client, err := p.ecs(region)
	if err != nil {
		return err
	}

	_, err = client.DeleteDiskWithContext(ctx, &ecs.DeleteDiskRequest{
		DiskId: dara.String(diskID),
	}, &dara.RuntimeOptions{})
	if err != nil && errorCode(err) != "InvalidDiskId.NotFound" {
		return fmt.Errorf("alicloud: DeleteDisk %s: %w", diskID, err)
	}
	return nil
}

/**
 * ListDisks 列出地域里带这些 tag 的云盘, ids 非空时只查这些盘。
 */
func (p *Provider) ListDisks(ctx context.Context, region string, tags map[string]string, ids []string) ([]Disk, error) {
	client, err := p.ecs(region)
	if err != nil {
		return nil, err
	}

	var filter []*ecs.DescribeDisksRequestTag
	for _, k := range slices.Sorted(maps.Keys(tags)) {
		filter = append(filter, &ecs.DescribeDisksRequestTag{
			Key:   dara.String(k),
			Value: dara.String(tags[k]),
		})
	}

	list := []Disk{}
	token := ""
	for {
		req := &ecs.DescribeDisksRequest{
			RegionId:   dara.String(region),
			Tag:        filter,
			MaxResults: dara.Int32(100),
		}
		if len(ids) > 0 {
			raw, err := json.Marshal(ids)
			if err != nil {
				return nil, err
			}
			req.DiskIds = dara.String(string(raw))
		}
		if token != "" {
			req.NextToken = dara.String(token)
		}

		resp, err := client.DescribeDisksWithContext(ctx, req, &dara.RuntimeOptions{})
		if err != nil {
			return nil, fmt.Errorf("alicloud: DescribeDisks %s: %w", region, err)
		}

		if resp.Body.Disks != nil {
			for _, raw := range resp.Body.Disks.Disk {
				disk, err := toDisk(raw)
				if err != nil {
					return nil, err
				}
				list = append(list, disk)
			}
		}

		token = dara.StringValue(resp.Body.NextToken)
		if token == "" {
			break
		}
	}
	return list, nil
}

func toDisk(raw *ecs.DescribeDisksResponseBodyDisksDisk) (Disk, error) {
	id := dara.StringValue(raw.DiskId)

	createdAt, err := time.Parse(time.RFC3339, dara.StringValue(raw.CreationTime))
	if err != nil {
		return Disk{}, fmt.Errorf("alicloud: creation time of %s: %w", id, err)
	}

	var detachedAt time.Time
	if dara.StringValue(raw.DetachedTime) != "" {
		detachedAt, err = time.Parse(time.RFC3339, dara.StringValue(raw.DetachedTime))
		if err != nil {
			return Disk{}, fmt.Errorf("alicloud: detached time of %s: %w", id, err)
		}
	}

	tags := map[string]string{}
	if raw.Tags != nil {
		for _, t := range raw.Tags.Tag {
			tags[dara.StringValue(t.TagKey)] = dara.StringValue(t.TagValue)
		}
	}

	disk := Disk{
		ID:         id,
		Zone:       dara.StringValue(raw.ZoneId),
		Category:   dara.StringValue(raw.Category),
		SizeGiB:    int(dara.Int32Value(raw.Size)),
		Status:     dara.StringValue(raw.Status),
		InstanceID: dara.StringValue(raw.InstanceId),
		CreatedAt:  createdAt,
		DetachedAt: detachedAt,
		Tags:       tags,
	}
	return disk, nil
}

/**
 * CreateSnapshot 给云盘打一份快照, 返回快照 ID。
 */
func (p *Provider) CreateSnapshot(ctx context.Context, region, diskID, name string, tags map[string]string) (string, error) {
	client, err := p.ecs(region)
	if err != nil {
		return "", err
	}

	req := &ecs.CreateSnapshotRequest{
		DiskId:       dara.String(diskID),
		SnapshotName: dara.String(name),
		ClientToken:  dara.String(rand.Text()),
	}
	for _, k := range slices.Sorted(maps.Keys(tags)) {
		req.Tag = append(req.Tag, &ecs.CreateSnapshotRequestTag{
			Key:   dara.String(k),
			Value: dara.String(tags[k]),
		})
	}

	resp, err := client.CreateSnapshotWithContext(ctx, req, &dara.RuntimeOptions{})
	if err != nil {
		return "", fmt.Errorf("alicloud: CreateSnapshot of %s: %w", diskID, err)
	}
	return dara.StringValue(resp.Body.SnapshotId), nil
}

/**
 * DeleteSnapshot 删一份快照, 已经不存在的算成功。
 */
func (p *Provider) DeleteSnapshot(ctx context.Context, region, snapshotID string) error {
	client, err := p.ecs(region)
	if err != nil {
		return err
	}

	_, err = client.DeleteSnapshotWithContext(ctx, &ecs.DeleteSnapshotRequest{
		SnapshotId: dara.String(snapshotID),
	}, &dara.RuntimeOptions{})
	if err != nil && errorCode(err) != "InvalidSnapshotId.NotFound" {
		return fmt.Errorf("alicloud: DeleteSnapshot %s: %w", snapshotID, err)
	}
	return nil
}

/**
 * CopySnapshot 把快照复制到另一个地域, 返回目标地域里的新快照 ID。
 */
func (p *Provider) CopySnapshot(ctx context.Context, region, snapshotID, destRegion, name string, tags map[string]string) (string, error) {
	client, err := p.ecs(region)
	if err != nil {
		return "", err
	}

	req := &ecs.CopySnapshotRequest{
		RegionId:                dara.String(region),
		SnapshotId:              dara.String(snapshotID),
		DestinationRegionId:     dara.String(destRegion),
		DestinationSnapshotName: dara.String(name),
		// 接口要求必填
		DestinationSnapshotDescription: dara.String("copied from " + region + " " + snapshotID),
		ClientToken:                    dara.String(rand.Text()),
	}
	for _, k := range slices.Sorted(maps.Keys(tags)) {
		req.Tag = append(req.Tag, &ecs.CopySnapshotRequestTag{
			Key:   dara.String(k),
			Value: dara.String(tags[k]),
		})
	}

	resp, err := client.CopySnapshotWithContext(ctx, req, &dara.RuntimeOptions{})
	if err != nil {
		return "", fmt.Errorf("alicloud: CopySnapshot %s to %s: %w", snapshotID, destRegion, err)
	}
	return dara.StringValue(resp.Body.SnapshotId), nil
}

/**
 * TagSnapshot 给快照加 tag, 同名的覆盖。
 */
func (p *Provider) TagSnapshot(ctx context.Context, region, snapshotID string, tags map[string]string) error {
	return p.tagResource(ctx, region, "snapshot", snapshotID, tags)
}

/**
 * TagDisk 给云盘加 tag, 同名的覆盖。
 */
func (p *Provider) TagDisk(ctx context.Context, region, diskID string, tags map[string]string) error {
	return p.tagResource(ctx, region, "disk", diskID, tags)
}

/**
 * TagInstance 给实例加 tag, 同名的覆盖。
 */
func (p *Provider) TagInstance(ctx context.Context, region, instanceID string, tags map[string]string) error {
	return p.tagResource(ctx, region, "instance", instanceID, tags)
}

func (p *Provider) tagResource(ctx context.Context, region, resourceType, id string, tags map[string]string) error {
	client, err := p.ecs(region)
	if err != nil {
		return err
	}

	req := &ecs.TagResourcesRequest{
		RegionId:     dara.String(region),
		ResourceType: dara.String(resourceType),
		ResourceId:   dara.StringSlice([]string{id}),
	}
	for _, k := range slices.Sorted(maps.Keys(tags)) {
		req.Tag = append(req.Tag, &ecs.TagResourcesRequestTag{
			Key:   dara.String(k),
			Value: dara.String(tags[k]),
		})
	}

	_, err = client.TagResourcesWithContext(ctx, req, &dara.RuntimeOptions{})
	if err != nil {
		return fmt.Errorf("alicloud: TagResources %s: %w", id, err)
	}
	return nil
}

/**
 * ListSnapshots 列出地域里带这些 tag 的快照。
 */
func (p *Provider) ListSnapshots(ctx context.Context, region string, tags map[string]string) ([]Snapshot, error) {
	client, err := p.ecs(region)
	if err != nil {
		return nil, err
	}

	var filter []*ecs.DescribeSnapshotsRequestTag
	for _, k := range slices.Sorted(maps.Keys(tags)) {
		filter = append(filter, &ecs.DescribeSnapshotsRequestTag{
			Key:   dara.String(k),
			Value: dara.String(tags[k]),
		})
	}

	list := []Snapshot{}
	token := ""
	for {
		req := &ecs.DescribeSnapshotsRequest{
			RegionId:   dara.String(region),
			Tag:        filter,
			MaxResults: dara.Int32(100),
		}
		if token != "" {
			req.NextToken = dara.String(token)
		}

		resp, err := client.DescribeSnapshotsWithContext(ctx, req, &dara.RuntimeOptions{})
		if err != nil {
			return nil, fmt.Errorf("alicloud: DescribeSnapshots %s: %w", region, err)
		}

		if resp.Body.Snapshots != nil {
			for _, raw := range resp.Body.Snapshots.Snapshot {
				snap, err := toSnapshot(raw)
				if err != nil {
					return nil, err
				}
				list = append(list, snap)
			}
		}

		token = dara.StringValue(resp.Body.NextToken)
		if token == "" {
			break
		}
	}
	return list, nil
}

func toSnapshot(raw *ecs.DescribeSnapshotsResponseBodySnapshotsSnapshot) (Snapshot, error) {
	id := dara.StringValue(raw.SnapshotId)

	createdAt, err := time.Parse(time.RFC3339, dara.StringValue(raw.CreationTime))
	if err != nil {
		return Snapshot{}, fmt.Errorf("alicloud: creation time of %s: %w", id, err)
	}

	// Progress 形如 "100%"
	progress := 0
	text := dara.StringValue(raw.Progress)
	if len(text) > 0 && text[len(text)-1] == '%' {
		progress, err = strconv.Atoi(text[:len(text)-1])
		if err != nil {
			return Snapshot{}, fmt.Errorf("alicloud: progress of %s: %w", id, err)
		}
	}

	sourceGiB := 0
	if dara.StringValue(raw.SourceDiskSize) != "" {
		sourceGiB, err = strconv.Atoi(dara.StringValue(raw.SourceDiskSize))
		if err != nil {
			return Snapshot{}, fmt.Errorf("alicloud: source disk size of %s: %w", id, err)
		}
	}

	tags := map[string]string{}
	if raw.Tags != nil {
		for _, t := range raw.Tags.Tag {
			tags[dara.StringValue(t.TagKey)] = dara.StringValue(t.TagValue)
		}
	}

	snap := Snapshot{
		ID:           id,
		SourceDiskID: dara.StringValue(raw.SourceDiskId),
		SourceGiB:    sourceGiB,
		Status:       dara.StringValue(raw.Status),
		Progress:     progress,
		CreatedAt:    createdAt,
		Tags:         tags,
	}
	return snap, nil
}
