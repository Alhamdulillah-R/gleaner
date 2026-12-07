package alicloud

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	ecs "github.com/alibabacloud-go/ecs-20140526/v7/client"
	"github.com/alibabacloud-go/tea/dara"
	vpc "github.com/alibabacloud-go/vpc-20160428/v7/client"

	"github.com/Alhamdulillah-R/gleaner/cloud"
)

// gleaner 自建的 VPC、交换机和安全组都带这个 tag
const networkTag = "gleaner-network"

// 自建 VPC 的网段, 交换机按可用区切 /24
const vpcCIDR = "172.16.0.0/16"

/**
 * network 找到地域里能开机的网络: 先看配置, 再按 tag 找自建的, 不会新建。
 */
func (p *Provider) network(ctx context.Context, region string) (network, error) {
	net, found, err := p.lookupNetwork(ctx, region)
	if err != nil {
		return network{}, err
	}
	if !found {
		return network{}, fmt.Errorf("alicloud: region %s has no network yet, enable the region to create one", region)
	}
	return net, nil
}

/**
 * lookupNetwork 先查配置和缓存, 再按 tag 找自建的网络。
 */
func (p *Provider) lookupNetwork(ctx context.Context, region string) (network, bool, error) {
	p.mu.Lock()
	net, ok := p.networks[region]
	p.mu.Unlock()
	if ok {
		return net, true, nil
	}

	net, found, err := p.findNetwork(ctx, region)
	if err != nil || !found {
		return network{}, false, err
	}

	p.mu.Lock()
	p.networks[region] = net
	p.mu.Unlock()
	return net, true, nil
}

/**
 * NetworkOf 返回地域里已经有的网络, 导入 gateway 时给使用者看该开在哪个交换机和安全组里。
 */
func (p *Provider) NetworkOf(ctx context.Context, region string) (cloud.Network, bool, error) {
	net, found, err := p.lookupNetwork(ctx, region)
	if err != nil || !found {
		return cloud.Network{}, false, err
	}
	return cloud.Network{SecurityGroupID: net.securityGroupID, Subnets: maps.Clone(net.vswitches)}, true, nil
}

/**
 * launchZones 是能开实例的可用区: 有网络就是交换机所在的可用区, 还没建网络就是建网络时会覆盖的可用区。
 */
func (p *Provider) launchZones(ctx context.Context, region string) ([]string, error) {
	net, found, err := p.lookupNetwork(ctx, region)
	if err != nil {
		return nil, err
	}
	if found {
		return slices.Sorted(maps.Keys(net.vswitches)), nil
	}

	client, err := p.ecs(region)
	if err != nil {
		return nil, err
	}
	return p.networkZones(ctx, client, region)
}

/**
 * networkZones 是地域里能同时建交换机和开实例的可用区, 建网络时每个都建一个交换机。
 */
func (p *Provider) networkZones(ctx context.Context, client *ecs.Client, region string) ([]string, error) {
	resp, err := client.DescribeZonesWithContext(ctx, &ecs.DescribeZonesRequest{
		RegionId: dara.String(region),
	}, &dara.RuntimeOptions{})
	if err != nil {
		return nil, fmt.Errorf("alicloud: DescribeZones %s: %w", region, err)
	}

	zones := []string{}
	for _, z := range resp.Body.Zones.Zone {
		if z.AvailableResourceCreation == nil {
			continue
		}
		types := dara.StringSliceValue(z.AvailableResourceCreation.ResourceTypes)
		if slices.Contains(types, "Instance") && slices.Contains(types, "VSwitch") {
			zones = append(zones, dara.StringValue(z.ZoneId))
		}
	}
	slices.Sort(zones)
	return zones, nil
}

/**
 * findNetwork 按 tag 找自建的 VPC、它的交换机和安全组。
 */
func (p *Provider) findNetwork(ctx context.Context, region string) (network, bool, error) {
	vpcID, found, err := p.findVPC(ctx, region)
	if err != nil || !found {
		return network{}, false, err
	}

	vswitches, err := p.vswitches(ctx, region, vpcID)
	if err != nil {
		return network{}, false, err
	}
	sgID, found, err := p.findSecurityGroup(ctx, region, vpcID)
	if err != nil || !found || len(vswitches) == 0 {
		return network{}, false, err
	}

	return network{securityGroupID: sgID, vswitches: vswitches}, true, nil
}

/**
 * EnsureNetwork 建好地域里缺的 VPC、交换机、安全组和规则, 返回能开机的可用区。
 */
func (p *Provider) EnsureNetwork(ctx context.Context, region string, publicPorts []int) ([]string, error) {
	rc, manual := p.cfg.Regions[region]
	if manual && rc.SecurityGroupID != "" {
		err := p.ensureRules(ctx, region, rc.SecurityGroupID, "", publicPorts)
		if err != nil {
			return nil, err
		}
		return slices.Sorted(maps.Keys(rc.VSwitches)), nil
	}

	vpcID, found, err := p.findVPC(ctx, region)
	if err != nil {
		return nil, err
	}
	if !found {
		vpcID, err = p.createVPC(ctx, region)
		if err != nil {
			return nil, err
		}
	}

	vswitches, err := p.ensureVSwitches(ctx, region, vpcID)
	if err != nil {
		return nil, err
	}

	sgID, found, err := p.findSecurityGroup(ctx, region, vpcID)
	if err != nil {
		return nil, err
	}
	if !found {
		sgID, err = p.createSecurityGroup(ctx, region, vpcID)
		if err != nil {
			return nil, err
		}
	}

	err = p.ensureRules(ctx, region, sgID, vpcCIDR, publicPorts)
	if err != nil {
		return nil, err
	}

	p.mu.Lock()
	p.networks[region] = network{securityGroupID: sgID, vswitches: vswitches}
	p.mu.Unlock()
	return slices.Sorted(maps.Keys(vswitches)), nil
}

func (p *Provider) findVPC(ctx context.Context, region string) (string, bool, error) {
	client, err := p.vpc(region)
	if err != nil {
		return "", false, err
	}

	resp, err := client.DescribeVpcsWithContext(ctx, &vpc.DescribeVpcsRequest{
		RegionId: dara.String(region),
		Tag: []*vpc.DescribeVpcsRequestTag{
			{Key: dara.String(networkTag), Value: dara.String("managed")},
		},
	}, &dara.RuntimeOptions{})
	if err != nil {
		return "", false, fmt.Errorf("alicloud: DescribeVpcs %s: %w", region, err)
	}

	if resp.Body.Vpcs == nil || len(resp.Body.Vpcs.Vpc) == 0 {
		return "", false, nil
	}
	return dara.StringValue(resp.Body.Vpcs.Vpc[0].VpcId), true, nil
}

func (p *Provider) createVPC(ctx context.Context, region string) (string, error) {
	client, err := p.vpc(region)
	if err != nil {
		return "", err
	}

	resp, err := client.CreateVpcWithContext(ctx, &vpc.CreateVpcRequest{
		RegionId:  dara.String(region),
		CidrBlock: dara.String(vpcCIDR),
		VpcName:   dara.String("gleaner"),
		Tag: []*vpc.CreateVpcRequestTag{
			{Key: dara.String(networkTag), Value: dara.String("managed")},
		},
	}, &dara.RuntimeOptions{})
	if err != nil {
		return "", fmt.Errorf("alicloud: CreateVpc %s: %w", region, err)
	}
	vpcID := dara.StringValue(resp.Body.VpcId)

	err = poll(ctx, 3*time.Second, 2*time.Minute, func() (bool, error) {
		resp, err := client.DescribeVpcsWithContext(ctx, &vpc.DescribeVpcsRequest{
			RegionId: dara.String(region),
			VpcId:    dara.String(vpcID),
		}, &dara.RuntimeOptions{})
		if err != nil {
			return false, fmt.Errorf("alicloud: DescribeVpcs %s: %w", vpcID, err)
		}
		return resp.Body.Vpcs != nil && len(resp.Body.Vpcs.Vpc) == 1 && dara.StringValue(resp.Body.Vpcs.Vpc[0].Status) == "Available", nil
	})
	if err != nil {
		return "", fmt.Errorf("alicloud: wait for VPC %s: %w", vpcID, err)
	}
	return vpcID, nil
}

/**
 * vswitches 返回 VPC 里每个可用区的交换机。
 */
func (p *Provider) vswitches(ctx context.Context, region, vpcID string) (map[string]string, error) {
	list, err := p.describeVSwitches(ctx, region, vpcID)
	if err != nil {
		return nil, err
	}

	vswitches := map[string]string{}
	for _, vs := range list {
		vswitches[dara.StringValue(vs.ZoneId)] = dara.StringValue(vs.VSwitchId)
	}
	return vswitches, nil
}

func (p *Provider) describeVSwitches(ctx context.Context, region, vpcID string) ([]*vpc.DescribeVSwitchesResponseBodyVSwitchesVSwitch, error) {
	client, err := p.vpc(region)
	if err != nil {
		return nil, err
	}

	resp, err := client.DescribeVSwitchesWithContext(ctx, &vpc.DescribeVSwitchesRequest{
		RegionId: dara.String(region),
		VpcId:    dara.String(vpcID),
		PageSize: dara.Int32(50),
	}, &dara.RuntimeOptions{})
	if err != nil {
		return nil, fmt.Errorf("alicloud: DescribeVSwitches %s: %w", vpcID, err)
	}

	if resp.Body.VSwitches == nil {
		return nil, nil
	}
	return resp.Body.VSwitches.VSwitch, nil
}

/**
 * ensureVSwitches 给每个能开实例的可用区建一个 /24 交换机。
 */
func (p *Provider) ensureVSwitches(ctx context.Context, region, vpcID string) (map[string]string, error) {
	ecsClient, err := p.ecs(region)
	if err != nil {
		return nil, err
	}
	vpcClient, err := p.vpc(region)
	if err != nil {
		return nil, err
	}

	zones, err := p.networkZones(ctx, ecsClient, region)
	if err != nil {
		return nil, err
	}

	existing, err := p.describeVSwitches(ctx, region, vpcID)
	if err != nil {
		return nil, err
	}

	vswitches := map[string]string{}
	usedCIDRs := map[string]bool{}
	for _, vs := range existing {
		vswitches[dara.StringValue(vs.ZoneId)] = dara.StringValue(vs.VSwitchId)
		usedCIDRs[dara.StringValue(vs.CidrBlock)] = true
	}

	next := 1
	for _, zone := range zones {
		if _, ok := vswitches[zone]; ok {
			continue
		}

		for usedCIDRs[fmt.Sprintf("172.16.%d.0/24", next)] {
			next++
		}
		cidr := fmt.Sprintf("172.16.%d.0/24", next)
		usedCIDRs[cidr] = true

		resp, err := vpcClient.CreateVSwitchWithContext(ctx, &vpc.CreateVSwitchRequest{
			RegionId:    dara.String(region),
			VpcId:       dara.String(vpcID),
			ZoneId:      dara.String(zone),
			CidrBlock:   dara.String(cidr),
			VSwitchName: dara.String("gleaner-" + zone),
			Tag: []*vpc.CreateVSwitchRequestTag{
				{Key: dara.String(networkTag), Value: dara.String("managed")},
			},
		}, &dara.RuntimeOptions{})
		if err != nil {
			return nil, fmt.Errorf("alicloud: CreateVSwitch %s: %w", zone, err)
		}
		vswitches[zone] = dara.StringValue(resp.Body.VSwitchId)
	}

	err = poll(ctx, 3*time.Second, 2*time.Minute, func() (bool, error) {
		list, err := p.describeVSwitches(ctx, region, vpcID)
		if err != nil {
			return false, err
		}
		for _, vs := range list {
			if dara.StringValue(vs.Status) != "Available" {
				return false, nil
			}
		}
		return true, nil
	})
	if err != nil {
		return nil, fmt.Errorf("alicloud: wait for vswitches in %s: %w", vpcID, err)
	}
	return vswitches, nil
}

func (p *Provider) findSecurityGroup(ctx context.Context, region, vpcID string) (string, bool, error) {
	client, err := p.ecs(region)
	if err != nil {
		return "", false, err
	}

	resp, err := client.DescribeSecurityGroupsWithContext(ctx, &ecs.DescribeSecurityGroupsRequest{
		RegionId: dara.String(region),
		VpcId:    dara.String(vpcID),
		Tag: []*ecs.DescribeSecurityGroupsRequestTag{
			{Key: dara.String(networkTag), Value: dara.String("managed")},
		},
	}, &dara.RuntimeOptions{})
	if err != nil {
		return "", false, fmt.Errorf("alicloud: DescribeSecurityGroups %s: %w", vpcID, err)
	}

	if resp.Body.SecurityGroups == nil || len(resp.Body.SecurityGroups.SecurityGroup) == 0 {
		return "", false, nil
	}
	return dara.StringValue(resp.Body.SecurityGroups.SecurityGroup[0].SecurityGroupId), true, nil
}

func (p *Provider) createSecurityGroup(ctx context.Context, region, vpcID string) (string, error) {
	client, err := p.ecs(region)
	if err != nil {
		return "", err
	}

	resp, err := client.CreateSecurityGroupWithContext(ctx, &ecs.CreateSecurityGroupRequest{
		RegionId:          dara.String(region),
		VpcId:             dara.String(vpcID),
		SecurityGroupName: dara.String("gleaner"),
		SecurityGroupType: dara.String("normal"),
		Tag: []*ecs.CreateSecurityGroupRequestTag{
			{Key: dara.String(networkTag), Value: dara.String("managed")},
		},
	}, &dara.RuntimeOptions{})
	if err != nil {
		return "", fmt.Errorf("alicloud: CreateSecurityGroup %s: %w", vpcID, err)
	}
	return dara.StringValue(resp.Body.SecurityGroupId), nil
}

/**
 * ensureRules 补上缺的入方向规则: 内网网段全放, publicPorts 对公网放 TCP。
 */
func (p *Provider) ensureRules(ctx context.Context, region, sgID, internalCIDR string, publicPorts []int) error {
	client, err := p.ecs(region)
	if err != nil {
		return err
	}

	resp, err := client.DescribeSecurityGroupAttributeWithContext(ctx, &ecs.DescribeSecurityGroupAttributeRequest{
		RegionId:        dara.String(region),
		SecurityGroupId: dara.String(sgID),
		Direction:       dara.String("ingress"),
	}, &dara.RuntimeOptions{})
	if err != nil {
		return fmt.Errorf("alicloud: DescribeSecurityGroupAttribute %s: %w", sgID, err)
	}

	have := map[string]bool{}
	if resp.Body.Permissions != nil {
		for _, perm := range resp.Body.Permissions.Permission {
			key := strings.ToLower(dara.StringValue(perm.IpProtocol)) + " " + dara.StringValue(perm.PortRange) + " " + dara.StringValue(perm.SourceCidrIp)
			have[key] = true
		}
	}

	var missing []*ecs.AuthorizeSecurityGroupRequestPermissions
	if internalCIDR != "" && !have["all -1/-1 "+internalCIDR] {
		missing = append(missing, &ecs.AuthorizeSecurityGroupRequestPermissions{
			IpProtocol:   dara.String("all"),
			PortRange:    dara.String("-1/-1"),
			SourceCidrIp: dara.String(internalCIDR),
			Description:  dara.String("gleaner internal"),
		})
	}
	for _, port := range publicPorts {
		portRange := fmt.Sprintf("%d/%d", port, port)
		if have["tcp "+portRange+" 0.0.0.0/0"] {
			continue
		}
		missing = append(missing, &ecs.AuthorizeSecurityGroupRequestPermissions{
			IpProtocol:   dara.String("tcp"),
			PortRange:    dara.String(portRange),
			SourceCidrIp: dara.String("0.0.0.0/0"),
			Description:  dara.String("gleaner public"),
		})
	}
	if len(missing) == 0 {
		return nil
	}

	_, err = client.AuthorizeSecurityGroupWithContext(ctx, &ecs.AuthorizeSecurityGroupRequest{
		RegionId:        dara.String(region),
		SecurityGroupId: dara.String(sgID),
		Permissions:     missing,
	}, &dara.RuntimeOptions{})
	if err != nil {
		return fmt.Errorf("alicloud: AuthorizeSecurityGroup %s: %w", sgID, err)
	}
	return nil
}

/**
 * poll 每隔 interval 调一次 check, 直到它返回 true、出错或超时。
 */
func poll(ctx context.Context, interval, timeout time.Duration, check func() (bool, error)) error {
	deadline := time.Now().Add(timeout)
	for {
		done, err := check()
		if err != nil {
			return err
		}
		if done {
			return nil
		}
		if time.Now().After(deadline) {
			return errors.New("timed out")
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(interval):
		}
	}
}
