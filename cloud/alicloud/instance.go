package alicloud

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"

	ecs "github.com/alibabacloud-go/ecs-20140526/v7/client"
	"github.com/alibabacloud-go/tea/dara"

	"github.com/Alhamdulillah-R/gleaner/cloud"
)

var _ cloud.InstanceManager = (*Provider)(nil)

/**
 * Describe 按 ID 查实例, 一次最多查 100 台。
 */
func (p *Provider) Describe(ctx context.Context, region string, ids []string) ([]cloud.Instance, error) {
	client, err := p.ecs(region)
	if err != nil {
		return nil, err
	}

	var list []cloud.Instance
	for chunk := range slices.Chunk(ids, 100) {
		raw, err := json.Marshal(chunk)
		if err != nil {
			return nil, err
		}
		resp, err := client.DescribeInstancesWithContext(ctx, &ecs.DescribeInstancesRequest{
			RegionId:    dara.String(region),
			InstanceIds: dara.String(string(raw)),
			MaxResults:  dara.Int32(100),
		}, &dara.RuntimeOptions{})
		if err != nil {
			return nil, fmt.Errorf("alicloud: DescribeInstances %s %v: %w", region, chunk, err)
		}
		if resp.Body.Instances == nil {
			continue
		}
		for _, item := range resp.Body.Instances.Instance {
			inst, alive, err := toInstance(region, item)
			if err != nil {
				return nil, err
			}
			if alive {
				list = append(list, inst)
			}
		}
	}
	return list, nil
}

/**
 * RunScript 通过云助手在实例上跑脚本。
 */
func (p *Provider) RunScript(ctx context.Context, region, instanceID, script string) (string, error) {
	client, err := p.ecs(region)
	if err != nil {
		return "", err
	}
	return p.runScript(ctx, client, region, instanceID, script)
}
