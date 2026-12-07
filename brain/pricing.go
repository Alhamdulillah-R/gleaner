package brain

import (
	"cmp"
	"context"
	"fmt"
	"log"
	"slices"
	"sync"
	"time"

	"github.com/Alhamdulillah-R/gleaner/cloud"
)

// 比价数据和 gateway 报价的有效期
const priceTTL = time.Hour

/**
 * priceSnapshot 是一个 driver 所有地域的 spot 报价, 给比价页用。
 */
type priceSnapshot struct {
	at         time.Time
	refreshing bool
	regions    map[string]regionOfferings
}

type regionOfferings struct {
	offerings []cloud.Offering
	err       string
}

type cachedQuote struct {
	at    time.Time
	quote cloud.SubscriptionQuote
	err   string
}

/**
 * gatewayQuote 给包年包月 gateway 询价, 同样的参数一小时内走缓存。
 */
func (b *Brain) gatewayQuote(ctx context.Context, driver, region, instanceType string, months, bandwidth int) (cloud.SubscriptionQuote, time.Time, error) {
	pricer, ok := b.providers[driver].(cloud.SubscriptionPricer)
	if !ok {
		return cloud.SubscriptionQuote{}, time.Time{}, fmt.Errorf("driver %s cannot quote subscription prices", driver)
	}

	key := fmt.Sprintf("%s/%s/%s/%d/%d", driver, region, instanceType, months, bandwidth)
	b.mu.Lock()
	cached, ok := b.quotes[key]
	b.mu.Unlock()
	if ok && time.Since(cached.at) < priceTTL {
		if cached.err != "" {
			return cloud.SubscriptionQuote{}, cached.at, fmt.Errorf("%s", cached.err)
		}
		return cached.quote, cached.at, nil
	}

	quote, err := pricer.SubscriptionPrice(ctx, region, instanceType, months, bandwidth)
	entry := cachedQuote{at: time.Now().UTC(), quote: quote}
	if err != nil {
		entry.err = err.Error()
	}

	b.mu.Lock()
	b.quotes[key] = entry
	b.mu.Unlock()
	return quote, entry.at, err
}

/**
 * pricesOf 返回 driver 的比价数据, 过期时在后台刷新, 调用方要持有 mu。
 */
func (b *Brain) pricesOf(driver string) *priceSnapshot {
	snap, ok := b.prices[driver]
	if !ok {
		snap = &priceSnapshot{regions: map[string]regionOfferings{}}
		b.prices[driver] = snap
	}
	if !snap.refreshing && time.Since(snap.at) >= priceTTL {
		snap.refreshing = true
		go b.refreshPrices(driver)
	}
	return snap
}

/**
 * refreshPrices 查 driver 每个地域的 spot 报价, 一次并发查 4 个地域。
 */
func (b *Brain) refreshPrices(driver string) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()

	started := time.Now()
	p := b.providers[driver]
	regions, err := p.Regions(ctx)
	if err != nil {
		log.Printf("[Warning] brain: prices of %s: %v", driver, err)
		b.mu.Lock()
		b.prices[driver].refreshing = false
		b.mu.Unlock()
		return
	}

	results := make([]regionOfferings, len(regions))
	sem := make(chan struct{}, 4)
	wg := sync.WaitGroup{}
	for i, region := range regions {
		wg.Go(func() {
			sem <- struct{}{}
			defer func() { <-sem }()

			offerings, err := p.Offerings(ctx, region)
			if err != nil {
				results[i] = regionOfferings{err: err.Error()}
				return
			}
			results[i] = regionOfferings{offerings: offerings}
		})
	}
	wg.Wait()

	failed := 0
	snapshot := map[string]regionOfferings{}
	for i, region := range regions {
		snapshot[region] = results[i]
		if results[i].err != "" {
			failed++
		}
	}
	log.Printf("[Info] brain: prices of %s refreshed in %s, %d regions, %d failed", driver, time.Since(started).Round(time.Second), len(regions), failed)

	b.mu.Lock()
	defer b.mu.Unlock()

	snap := b.prices[driver]
	snap.regions = snapshot
	snap.at = time.Now().UTC()
	snap.refreshing = false
}

func machineClass(off cloud.Offering) MachineClass {
	mc := MachineClass{Family: off.Family, BaselineCPUPercent: off.BaselineCPUPercent}
	if off.FamilyLevel != "" {
		level := off.FamilyLevel
		mc.FamilyLevel = &level
	}
	return mc
}

/**
 * priceFilter 是比价页的筛选条件。
 */
type priceFilter struct {
	instanceTypes []string
	minCPU        int
	arch          string
	// 只保留这些级别, 级别未知的机型在有这个条件时一律去掉
	familyLevels []string
}

func (f priceFilter) match(off cloud.Offering) bool {
	if len(f.instanceTypes) > 0 && !slices.Contains(f.instanceTypes, off.InstanceType) {
		return false
	}
	if len(f.familyLevels) > 0 && !slices.Contains(f.familyLevels, off.FamilyLevel) {
		return false
	}
	if off.CPU < f.minCPU {
		return false
	}
	return f.arch == "" || off.Arch == f.arch
}

/**
 * comparePrices 把比价数据整理成每个地域每个机型最便宜的可用区, 地域按每 vCPU 小时价从低到高排。
 */
func (b *Brain) comparePrices(snap *priceSnapshot, filter priceFilter, enabled map[string]bool) []RegionPrice {
	list := []RegionPrice{}
	for region, ro := range snap.regions {
		rp := RegionPrice{
			Region:    region,
			Enabled:   enabled[region],
			Error:     ro.err,
			Offerings: []OfferingPrice{},
		}

		cheapest := map[string]cloud.Offering{}
		for _, off := range ro.offerings {
			if !filter.match(off) {
				continue
			}
			best, ok := cheapest[off.InstanceType]
			if !ok || off.PricePerHour < best.PricePerHour {
				cheapest[off.InstanceType] = off
			}
		}

		for _, off := range cheapest {
			rp.Offerings = append(rp.Offerings, OfferingPrice{
				InstanceType:     off.InstanceType,
				Zone:             off.Zone,
				CPU:              off.CPU,
				MemoryGiB:        off.MemoryGiB,
				Arch:             off.Arch,
				PricePerHour:     off.PricePerHour,
				PricePerVCPUHour: off.PricePerHour / float64(off.CPU),
				PricePerGiBHour:  off.PricePerHour / off.MemoryGiB,
				Currency:         off.Currency,
				InterruptionRate: off.InterruptionRate,
				MachineClass:     machineClass(off),
			})
		}
		slices.SortFunc(rp.Offerings, func(x, y OfferingPrice) int {
			return cmp.Compare(x.PricePerVCPUHour, y.PricePerVCPUHour)
		})
		if len(rp.Offerings) > 0 {
			rp.Cheapest = &rp.Offerings[0]
		}
		list = append(list, rp)
	}

	// 有报价的按每 vCPU 小时价排, 没有的放最后按地域名排
	slices.SortFunc(list, func(x, y RegionPrice) int {
		if (x.Cheapest == nil) != (y.Cheapest == nil) {
			if x.Cheapest == nil {
				return 1
			}
			return -1
		}
		if x.Cheapest != nil {
			c := cmp.Compare(x.Cheapest.PricePerVCPUHour, y.Cheapest.PricePerVCPUHour)
			if c != 0 {
				return c
			}
		}
		return cmp.Compare(x.Region, y.Region)
	})
	return list
}

/**
 * attachGatewayPrices 给每个有报价的地域查 gateway 月费, 一次并发查 8 个。
 */
func (b *Brain) attachGatewayPrices(ctx context.Context, driver string, list []RegionPrice, instanceType string, months, bandwidth int) {
	sem := make(chan struct{}, 8)
	wg := sync.WaitGroup{}
	for i := range list {
		if list[i].Cheapest == nil {
			continue
		}
		wg.Go(func() {
			sem <- struct{}{}
			defer func() { <-sem }()

			quote, _, err := b.gatewayQuote(ctx, driver, list[i].Region, instanceType, months, bandwidth)
			if err != nil {
				list[i].GatewayError = err.Error()
				return
			}
			list[i].Gateway = &GatewayQuote{
				FirstPayment:   quote.FirstPayment,
				MonthlyRenewal: quote.MonthlyRenewal,
				Currency:       quote.Currency,
			}
		})
	}
	wg.Wait()
}
