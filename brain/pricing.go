package brain

import (
	"cmp"
	"context"
	"fmt"
	"log"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Alhamdulillah-R/gleaner/cloud"
)

// 机型目录、spot 价和 gateway 报价的有效期
const priceTTL = time.Hour

/**
 * market 是一个 driver 的机型目录和 spot 价缓存, 缺的价格排队交给后台查。
 */
type market struct {
	// 按地域
	catalogs map[string]*regionCatalog
	// 按 "地域/机型"
	prices map[string]*typePrices
	// 等着查价的 "地域/机型", 调度要用的排 urgent
	urgent []string
	bulk   []string
	queued map[string]bool
	wake   chan struct{}
}

type regionCatalog struct {
	at         time.Time
	refreshing bool
	offerings  []cloud.Offering
	err        string
}

type typePrices struct {
	at     time.Time
	prices []cloud.SpotPrice
	err    string
}

type cachedQuote struct {
	at    time.Time
	quote cloud.SubscriptionQuote
	err   string
}

/**
 * marketView 是按条件挑出来、带上价格的机型, 还在查的部分记在 pending 里。
 */
type marketView struct {
	offerings []cloud.Offering
	// 目录还没查过或正在刷新
	refreshing bool
	// 还在排队查价的机型数
	pending int
	// 用到的目录和价格里最旧的时间
	asOf time.Time
	err  string
}

/**
 * startMarkets 给每个 driver 建价格缓存, 起后台查价的 worker。
 */
func (b *Brain) startMarkets() {
	for driver := range b.providers {
		m := &market{
			catalogs: map[string]*regionCatalog{},
			prices:   map[string]*typePrices{},
			queued:   map[string]bool{},
			wake:     make(chan struct{}, 1),
		}
		b.markets[driver] = m

		for range 8 {
			go b.priceWorker(driver, m)
		}
	}
}

/**
 * marketOf 取地域里符合 want 的机型并填上价格, 目录过期时后台刷新, 缺价的机型排队查; 调用方要持有 mu。
 */
func (b *Brain) marketOf(driver, region string, want func(cloud.Offering) bool, urgent bool) marketView {
	m := b.markets[driver]
	now := time.Now()

	cat, ok := m.catalogs[region]
	if !ok {
		cat = &regionCatalog{}
		m.catalogs[region] = cat
	}
	if !cat.refreshing && now.Sub(cat.at) >= priceTTL {
		cat.refreshing = true
		go b.refreshCatalog(driver, region)
	}

	view := marketView{
		refreshing: cat.refreshing,
		err:        cat.err,
		asOf:       cat.at,
	}
	if cat.at.IsZero() {
		return view
	}

	waiting := map[string]bool{}
	for _, off := range cat.offerings {
		if !want(off) {
			continue
		}

		key := region + "/" + off.InstanceType
		tp, ok := m.prices[key]
		stale := !ok || now.Sub(tp.at) >= priceTTL || (tp.err != "" && now.Sub(tp.at) >= time.Minute)
		if stale && !m.queued[key] {
			m.queued[key] = true
			if urgent {
				m.urgent = append(m.urgent, key)
			} else {
				m.bulk = append(m.bulk, key)
			}
			select {
			case m.wake <- struct{}{}:
			default:
			}
		}
		if m.queued[key] {
			waiting[key] = true
		}
		if !ok || tp.err != "" {
			continue
		}

		for _, sp := range tp.prices {
			if sp.Zone != off.Zone {
				continue
			}
			priced := off
			priced.PricePerHour = sp.PricePerHour
			priced.Currency = sp.Currency
			view.offerings = append(view.offerings, priced)
			if tp.at.Before(view.asOf) {
				view.asOf = tp.at
			}
		}
	}
	view.pending = len(waiting)
	return view
}

/**
 * refreshCatalog 重新查一个地域的机型目录。
 */
func (b *Brain) refreshCatalog(driver, region string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	list, err := b.providers[driver].Catalog(ctx, region)

	b.mu.Lock()
	defer b.mu.Unlock()

	cat := b.markets[driver].catalogs[region]
	cat.refreshing = false
	cat.at = time.Now()
	if err != nil {
		log.Printf("[Warning] brain: catalog of %s/%s: %v", driver, region, err)
		cat.err = err.Error()
		cat.offerings = nil
		return
	}
	cat.err = ""
	cat.offerings = list
}

/**
 * priceWorker 从队列里取机型查价, 先查 urgent 的。
 */
func (b *Brain) priceWorker(driver string, m *market) {
	for range m.wake {
		for {
			b.mu.Lock()
			key := ""
			if len(m.urgent) > 0 {
				key = m.urgent[0]
				m.urgent = m.urgent[1:]
			} else if len(m.bulk) > 0 {
				key = m.bulk[0]
				m.bulk = m.bulk[1:]
			}
			more := len(m.urgent)+len(m.bulk) > 0
			b.mu.Unlock()

			if key == "" {
				break
			}
			// 还有活就叫醒别的 worker 一起查
			if more {
				select {
				case m.wake <- struct{}{}:
				default:
				}
			}

			b.fetchPrices(driver, m, key)
		}
	}
}

func (b *Brain) fetchPrices(driver string, m *market, key string) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	region, instanceType, _ := strings.Cut(key, "/")
	prices, err := b.providers[driver].SpotPrices(ctx, region, instanceType)

	b.mu.Lock()
	defer b.mu.Unlock()

	tp := &typePrices{at: time.Now(), prices: prices}
	if err != nil {
		log.Printf("[Warning] brain: spot prices of %s/%s: %v", driver, key, err)
		tp.err = err.Error()
	}
	m.prices[key] = tp
	delete(m.queued, key)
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

func machineClass(off cloud.Offering) MachineClass {
	mc := MachineClass{Family: off.Family, BaselineCPUPercent: off.BaselineCPUPercent}
	if off.FamilyLevel != "" {
		level := off.FamilyLevel
		mc.FamilyLevel = &level
	}
	return mc
}

/**
 * priceFilter 是比价和机型列表的筛选条件, 没给的条件用 settings 里选机规则的。
 */
type priceFilter struct {
	instanceTypes       []string
	familyLevels        []string
	arch                string
	minCPU              int
	maxCPU              int
	maxInterruptionRate *float64
}

func (f priceFilter) match(off cloud.Offering) bool {
	if len(f.instanceTypes) > 0 && !slices.Contains(f.instanceTypes, off.InstanceType) {
		return false
	}
	if len(f.familyLevels) > 0 && !slices.Contains(f.familyLevels, off.FamilyLevel) {
		return false
	}
	if f.arch != "" && off.Arch != f.arch {
		return false
	}
	if off.CPU < f.minCPU || (f.maxCPU > 0 && off.CPU > f.maxCPU) {
		return false
	}
	if f.maxInterruptionRate != nil && (off.InterruptionRate == nil || *off.InterruptionRate > *f.maxInterruptionRate) {
		return false
	}
	return true
}

/**
 * notLaunchable 说明 brain 为什么不会开这个报价, 能开时返回空串。
 */
func notLaunchable(policy MachinePolicy, off cloud.Offering) string {
	if !off.Launchable {
		return fmt.Sprintf("zone %s has no network for gleaner", off.Zone)
	}
	return policy.rejects(off)
}

/**
 * offeringPrice 把一条报价转成比价页的一行。
 */
func offeringPrice(policy MachinePolicy, off cloud.Offering) OfferingPrice {
	reason := notLaunchable(policy, off)
	return OfferingPrice{
		InstanceType:           off.InstanceType,
		Zone:                   off.Zone,
		CPU:                    off.CPU,
		MemoryGiB:              off.MemoryGiB,
		Arch:                   off.Arch,
		PricePerHour:           off.PricePerHour,
		PricePerVCPUHour:       off.PricePerHour / float64(off.CPU),
		PricePerUsableVCPUHour: usableCorePrice(off),
		PricePerGiBHour:        off.PricePerHour / off.MemoryGiB,
		Currency:               off.Currency,
		InterruptionRate:       off.InterruptionRate,
		Launchable:             reason == "",
		NotLaunchableReason:    reason,
		MachineClass:           machineClass(off),
	}
}

/**
 * usableCorePrice 是扣掉一个系统核后每个核每小时的价格, 只有一个核的机型没法用, 记成 0。
 */
func usableCorePrice(off cloud.Offering) float64 {
	if off.CPU < 2 {
		return 0
	}
	return off.PricePerHour / float64(off.CPU-1)
}

/**
 * comparePrices 列出地域里每可用核最便宜的 limit 个机型, 每个机型取最便宜的可用区, 能开的可用区优先。
 */
func comparePrices(policy MachinePolicy, region string, enabled bool, view marketView, limit int) RegionPrice {
	rp := RegionPrice{
		Region:    region,
		Enabled:   enabled,
		Error:     view.err,
		Offerings: []OfferingPrice{},
	}

	best := map[string]OfferingPrice{}
	for _, off := range view.offerings {
		if off.CPU < 2 {
			continue
		}
		row := offeringPrice(policy, off)
		prev, ok := best[off.InstanceType]
		if !ok || betterRow(row, prev) {
			best[off.InstanceType] = row
		}
	}

	for _, row := range best {
		rp.Offerings = append(rp.Offerings, row)
	}
	slices.SortFunc(rp.Offerings, func(x, y OfferingPrice) int {
		return cmp.Or(
			cmp.Compare(x.PricePerUsableVCPUHour, y.PricePerUsableVCPUHour),
			cmp.Compare(x.InstanceType, y.InstanceType),
		)
	})
	rp.Offerings = rp.Offerings[:min(limit, len(rp.Offerings))]
	if len(rp.Offerings) > 0 {
		rp.Cheapest = &rp.Offerings[0]
	}
	return rp
}

/**
 * betterRow 判断同一机型的两个可用区里 x 是否更值得展示: 能开的优先, 再比价格。
 */
func betterRow(x, y OfferingPrice) bool {
	if x.Launchable != y.Launchable {
		return x.Launchable
	}
	return x.PricePerHour < y.PricePerHour
}

/**
 * sortRegionPrices 有报价的地域按最便宜那条的每可用核价排, 没有的放最后按地域名排。
 */
func sortRegionPrices(list []RegionPrice) {
	slices.SortFunc(list, func(x, y RegionPrice) int {
		if (x.Cheapest == nil) != (y.Cheapest == nil) {
			if x.Cheapest == nil {
				return 1
			}
			return -1
		}
		if x.Cheapest != nil {
			c := cmp.Compare(x.Cheapest.PricePerUsableVCPUHour, y.Cheapest.PricePerUsableVCPUHour)
			if c != 0 {
				return c
			}
		}
		return cmp.Compare(x.Region, y.Region)
	})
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
