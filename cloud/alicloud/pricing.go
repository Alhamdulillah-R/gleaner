package alicloud

import (
	"context"
	"fmt"
	"math"
	"strconv"

	ecs "github.com/alibabacloud-go/ecs-20140526/v7/client"
	"github.com/alibabacloud-go/tea/dara"

	"github.com/Alhamdulillah-R/gleaner/cloud"
)

var _ cloud.SubscriptionPricer = (*Provider)(nil)

/**
 * interruptionRates 查地域里各可用区、各机型近期的 spot 中断率 (0~1), 键是 "可用区/机型"。
 */
func (p *Provider) interruptionRates(ctx context.Context, client *ecs.Client, region string, types []string) (map[string]float64, error) {
	resp, err := client.DescribeSpotAdviceWithContext(ctx, &ecs.DescribeSpotAdviceRequest{
		RegionId:      dara.String(region),
		InstanceTypes: dara.StringSlice(types),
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

/**
 * SubscriptionPrice 用 DescribePrice 给包年包月实例询价, 系统盘按这台机型能用的盘计。
 */
func (p *Provider) SubscriptionPrice(ctx context.Context, region, instanceType string, months, publicBandwidthMbps int) (cloud.SubscriptionQuote, error) {
	client, err := p.ecs(region)
	if err != nil {
		return cloud.SubscriptionQuote{}, err
	}

	zones, err := p.launchZones(ctx, region)
	if err != nil {
		return cloud.SubscriptionQuote{}, err
	}
	category := ""
	for _, zone := range zones {
		c, found, err := p.diskCategory(ctx, client, region, zone, instanceType, false)
		if err != nil {
			return cloud.SubscriptionQuote{}, err
		}
		if found {
			category = c
			break
		}
	}
	if category == "" {
		return cloud.SubscriptionQuote{}, fmt.Errorf("alicloud: %s is not sold as a subscription with system disk %v in any zone of %s", instanceType, p.cfg.SystemDisk.Categories, region)
	}

	first, currency, err := p.describePrice(ctx, client, region, instanceType, category, months, publicBandwidthMbps)
	if err != nil {
		return cloud.SubscriptionQuote{}, err
	}
	monthly, _, err := p.describePrice(ctx, client, region, instanceType, category, 1, publicBandwidthMbps)
	if err != nil {
		return cloud.SubscriptionQuote{}, err
	}

	quote := cloud.SubscriptionQuote{
		FirstPayment:   first,
		MonthlyRenewal: monthly,
		Currency:       currency,
	}
	return quote, nil
}

/**
 * describePrice 查买 months 个月的成交价, 12 的整数倍按年询价。
 */
func (p *Provider) describePrice(ctx context.Context, client *ecs.Client, region, instanceType, category string, months, publicBandwidthMbps int) (float64, string, error) {
	req := &ecs.DescribePriceRequest{
		RegionId:           dara.String(region),
		ResourceType:       dara.String("instance"),
		InstanceType:       dara.String(instanceType),
		PriceUnit:          dara.String("Month"),
		Period:             dara.Int32(int32(months)),
		InternetChargeType: dara.String("PayByTraffic"),
		SystemDisk: &ecs.DescribePriceRequestSystemDisk{
			Category: dara.String(category),
			Size:     dara.Int32(int32(p.cfg.SystemDisk.SizeGiB)),
		},
	}
	// 按月询价只接受 1~9 个月
	if months%12 == 0 {
		req.PriceUnit = dara.String("Year")
		req.Period = dara.Int32(int32(months / 12))
	}
	if publicBandwidthMbps > 0 {
		req.InternetMaxBandwidthOut = dara.Int32(int32(publicBandwidthMbps))
	}

	resp, err := client.DescribePriceWithContext(ctx, req, &dara.RuntimeOptions{})
	if err != nil {
		return 0, "", fmt.Errorf("alicloud: DescribePrice %s %s for %d months: %w", region, instanceType, months, err)
	}
	if resp.Body.PriceInfo == nil || resp.Body.PriceInfo.Price == nil {
		return 0, "", fmt.Errorf("alicloud: DescribePrice %s %s returned no price", region, instanceType)
	}

	price := resp.Body.PriceInfo.Price
	trade, err := strconv.ParseFloat(strconv.FormatFloat(float64(dara.Float32Value(price.TradePrice)), 'f', -1, 32), 64)
	if err != nil {
		return 0, "", err
	}
	return trade, dara.StringValue(price.Currency), nil
}
