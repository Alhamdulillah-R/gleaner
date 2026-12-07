package alicloud

import (
	"context"
	"fmt"
	"math"

	ecs "github.com/alibabacloud-go/ecs-20140526/v7/client"
	"github.com/alibabacloud-go/tea/dara"
)

/**
 * interruptionRates 查地域里各可用区、各机型近期的 spot 中断率 (0~1), 键是 "可用区/机型"。
 */
func (p *Provider) interruptionRates(ctx context.Context, client *ecs.Client, region string) (map[string]float64, error) {
	resp, err := client.DescribeSpotAdviceWithContext(ctx, &ecs.DescribeSpotAdviceRequest{
		RegionId: dara.String(region),
	}, &dara.RuntimeOptions{})
	if err != nil {
		return nil, fmt.Errorf("alicloud: DescribeSpotAdvice %s: %w", region, err)
	}

	rates := map[string]float64{}
	if resp.Body.AvailableSpotZones == nil {
		return rates, nil
	}
	for _, z := range resp.Body.AvailableSpotZones.AvailableSpotZone {
		if z.AvailableSpotResources == nil {
			continue
		}
		for _, r := range z.AvailableSpotResources.AvailableSpotResource {
			// 接口给的是百分数, 保留 4 位小数免得 2.67/100 变成 0.026699999999999998
			percent := toFloat64(dara.Float32Value(r.InterruptionRate))
			rates[dara.StringValue(z.ZoneId)+"/"+dara.StringValue(r.InstanceType)] = math.Round(percent*100) / 10000
		}
	}
	return rates, nil
}
