package alicloud

import (
	"context"
	"fmt"

	ecs "github.com/alibabacloud-go/ecs-20140526/v7/client"
	"github.com/alibabacloud-go/tea/dara"

	"github.com/Alhamdulillah-R/gleaner/cloud"
)

var _ cloud.InstanceManager = (*Provider)(nil)

/**
 * SetAutoRenew 开关包年包月实例的按月自动续费。
 */
func (p *Provider) SetAutoRenew(ctx context.Context, region, instanceID string, renew bool) error {
	client, err := p.ecs(region)
	if err != nil {
		return err
	}

	req := &ecs.ModifyInstanceAutoRenewAttributeRequest{
		RegionId:      dara.String(region),
		InstanceId:    dara.String(instanceID),
		RenewalStatus: dara.String("NotRenewal"),
	}
	if renew {
		req.RenewalStatus = dara.String("AutoRenewal")
		req.Duration = dara.Int32(1)
		req.PeriodUnit = dara.String("Month")
	}

	_, err = client.ModifyInstanceAutoRenewAttributeWithContext(ctx, req, &dara.RuntimeOptions{})
	if err != nil {
		return fmt.Errorf("alicloud: ModifyInstanceAutoRenewAttribute %s: %w", instanceID, err)
	}
	return nil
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
