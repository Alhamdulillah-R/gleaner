package brain

import (
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"maps"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Alhamdulillah-R/gleaner/certs"
	"github.com/Alhamdulillah-R/gleaner/cloud"
	"github.com/Alhamdulillah-R/gleaner/optimizer"
	"github.com/Alhamdulillah-R/gleaner/wire"
)

// managed gateway 收 agent 注册的内网端口和对公网的数据面端口
const (
	gatewayPrivatePort = 17610
	gatewayPublicPort  = 17620
)

// 做镜像的临时机都是这个平台
const builderPlatform = "linux/amd64"

/**
 * managedGateway 是 brain 买的一台包年包月 gateway, 只原地维护, 不由 brain 删除。
 */
type managedGateway struct {
	ID         string `json:"id"`
	Driver     string `json:"driver"`
	Region     string `json:"region"`
	InstanceID string `json:"instance_id"`
	// 开它用的镜像
	ImageID string `json:"image_id"`
	// 一次性注册 token 里的 nonce, 报到后清空
	EnrollNonce string     `json:"enroll_nonce"`
	Secret      string     `json:"secret"`
	PrivateIP   string     `json:"private_ip"`
	PublicIP    string     `json:"public_ip"`
	LaunchedAt  time.Time  `json:"launched_at"`
	EnrolledAt  *time.Time `json:"enrolled_at,omitempty"`
	ExpiresAt   *time.Time `json:"expires_at,omitempty"`
	AutoRenew   bool       `json:"auto_renew"`
	// 上面跑的 gleaner 的 sha256
	BinarySHA256 string `json:"binary_sha256"`

	// 上次原地重装 gleaner 的时间
	maintainedAt time.Time
}

/**
 * regionJob 是一个 managed 地域在后台准备到哪一步了。
 */
type regionJob struct {
	running      bool
	networkReady bool
	zones        []string
	stage        string
	lastError    string
	// 同一份镜像配方失败后隔一段时间再试
	failedRecipe string
	failedAt     time.Time
	forceImage   bool
	// 上次自动买 gateway 的时间, 24 小时内不再自动买第二台
	boughtAt time.Time
}

/**
 * purchaseBlocked 判断这个地域刚自动买过 gateway, 不能再自动买。
 */
func (j *regionJob) purchaseBlocked() bool {
	return !j.boughtAt.IsZero() && time.Since(j.boughtAt) < 24*time.Hour
}

type binaryFile struct {
	path   string
	sha256 string
}

/**
 * loadBinaries 算好每个要发给临时机的 gleaner 文件的 sha256。
 */
func loadBinaries(paths map[string]string) (map[string]binaryFile, error) {
	files := map[string]binaryFile{}
	for platform, path := range paths {
		f, err := os.Open(path)
		if err != nil {
			return nil, fmt.Errorf("brain: binary for %s: %w", platform, err)
		}

		h := sha256.New()
		_, err = io.Copy(h, f)
		closeErr := f.Close()
		if err != nil {
			return nil, fmt.Errorf("brain: hash %s: %w", path, err)
		}
		if closeErr != nil {
			return nil, fmt.Errorf("brain: close %s: %w", path, closeErr)
		}

		files[platform] = binaryFile{path: path, sha256: hex.EncodeToString(h.Sum(nil))}
	}
	return files, nil
}

func (b *Brain) job(rk string) *regionJob {
	j, ok := b.regionJobs[rk]
	if !ok {
		j = &regionJob{}
		b.regionJobs[rk] = j
	}
	return j
}

/**
 * imageRecipe 生成做镜像的 setup 脚本, 版本号是脚本的哈希, 服务的 setup 或 gleaner 变了版本就变。
 */
func (b *Brain) imageRecipe(s SettingsBody, driver string) (version string, script string, err error) {
	install, err := b.nodeInstallScript(driver)
	if err != nil {
		return "", "", err
	}

	sb := strings.Builder{}
	sb.WriteString(install)

	workloads := slices.Clone(s.Workloads)
	slices.SortFunc(workloads, func(x, y WorkloadSettings) int {
		return cmp.Compare(x.Name, y.Name)
	})
	for _, w := range workloads {
		if w.Setup == "" {
			continue
		}
		fmt.Fprintf(&sb, "\n# workload %s\n(\n%s\n)\n", w.Name, strings.TrimSpace(w.Setup))
	}

	script = sb.String()
	sum := sha256.Sum256([]byte(script))
	return hex.EncodeToString(sum[:])[:12], script, nil
}

/**
 * nodeInstallScript 下载 brain 发的 gleaner 并装成 gleaner-node 服务, 做镜像和原地升级 gateway 共用。
 */
func (b *Brain) nodeInstallScript(driver string) (string, error) {
	if b.cfg.PublicURL == "" {
		return "", fmt.Errorf("public_url is not set in the brain config, new instances cannot reach the brain")
	}
	bin, ok := b.binaries[builderPlatform]
	if !ok {
		return "", fmt.Errorf("binaries[%q] is not set in the brain config", builderPlatform)
	}

	sb := strings.Builder{}
	sb.WriteString("set -eu\nexport DEBIAN_FRONTEND=noninteractive\n\n")
	// 证书是自签的, 下载后按 sha256 校验
	fmt.Fprintf(&sb, "curl -fsSk --retry 5 --retry-delay 3 -o /usr/local/bin/gleaner.download %s/internal/v1/binaries/%s\n", b.cfg.PublicURL, builderPlatform)
	fmt.Fprintf(&sb, "echo '%s  /usr/local/bin/gleaner.download' | sha256sum -c -\n", bin.sha256)
	sb.WriteString("install -m 755 /usr/local/bin/gleaner.download /usr/local/bin/gleaner\nrm /usr/local/bin/gleaner.download\n\n")
	sb.WriteString("mkdir -p /var/lib/gleaner\n")
	sb.WriteString("cat > /etc/systemd/system/gleaner-node.service <<'UNIT'\n")
	sb.WriteString("[Unit]\nDescription=Gleaner node\nAfter=network-online.target\nWants=network-online.target\n\n")
	fmt.Fprintf(&sb, "[Service]\nExecStart=/usr/local/bin/gleaner node -driver %s -state-dir /var/lib/gleaner\nRestart=on-failure\nRestartSec=2\n\n", driver)
	sb.WriteString("[Install]\nWantedBy=multi-user.target\nUNIT\n")
	sb.WriteString("systemctl daemon-reload\nsystemctl enable gleaner-node\n")
	return sb.String(), nil
}

/**
 * recipeOf 取镜像版本里的配方部分, 版本是 "<配方>-<构建时间>"。
 */
func recipeOf(version string) string {
	recipe, _, _ := strings.Cut(version, "-")
	return recipe
}

/**
 * provisionRegions 给还没准备好的 managed 地域各起一个后台任务。
 */
func (b *Brain) provisionRegions(ctx context.Context) {
	b.mu.Lock()
	// 能建网络和做镜像的 driver, external 地域也由 brain 做镜像, 只是不开 gateway
	managed := b.managedDrivers()
	var start []RegionSettings
	for _, r := range b.settings.Regions {
		if !r.Enabled || !slices.Contains(managed, r.Driver) {
			continue
		}

		rk := optimizer.RegionKey(r.Driver, r.Region)
		j := b.job(rk)
		if j.running || b.regionReady(r, j) {
			continue
		}
		j.running = true
		start = append(start, r)
	}
	b.mu.Unlock()

	for _, r := range start {
		go b.provisionRegion(ctx, r)
	}
}

/**
 * regionReady 判断地域的网络、镜像和 gateway 是不是都到位了, 调用方要持有 mu。
 */
func (b *Brain) regionReady(r RegionSettings, j *regionJob) bool {
	if !j.networkReady || j.forceImage {
		return false
	}

	recipe, _, err := b.imageRecipe(b.settings.SettingsBody, r.Driver)
	if err != nil {
		// 配置缺东西时不反复起任务, 由任务本身报告一次
		return j.lastError != ""
	}

	img, ok := imageSettings(b.settings, r.Driver, r.Region)
	if !ok || recipeOf(img.Version) != recipe {
		if j.failedRecipe == recipe && time.Since(j.failedAt) < 30*time.Minute {
			return true
		}
		return false
	}
	if r.Gateway.Mode != "managed" || b.managedGatewayOf(r.Driver, r.Region) != nil {
		return true
	}
	// 不许自动买时只让任务跑一次, 把原因报出来
	return j.purchaseBlocked() && j.lastError != ""
}

func (b *Brain) managedGatewayOf(driver, region string) *managedGateway {
	for _, g := range b.managed {
		if g.Driver == driver && g.Region == region {
			return g
		}
	}
	return nil
}

/**
 * provisionRegion 依次建网络、做镜像、开 gateway, 哪一步失败就停在那里并告警。
 */
func (b *Brain) provisionRegion(ctx context.Context, r RegionSettings) {
	rk := optimizer.RegionKey(r.Driver, r.Region)
	defer func() {
		b.mu.Lock()
		j := b.job(rk)
		j.running = false
		j.stage = ""
		b.mu.Unlock()
	}()

	setStage := func(stage string) {
		b.mu.Lock()
		b.job(rk).stage = stage
		b.mu.Unlock()
	}
	fail := func(step string, err error) {
		log.Printf("[Error] brain: %s %s: %v", rk, step, err)
		b.mu.Lock()
		defer b.mu.Unlock()

		b.job(rk).lastError = fmt.Sprintf("%s: %v", step, err)
		b.raiseAlert(Alert{
			ID:       "region:" + rk,
			Severity: "critical",
			Kind:     "region_setup",
			Message:  fmt.Sprintf("Setting up %s failed at %s: %v", rk, step, err),
		})
		b.emit(Event{
			Type:     "region.setup_failed",
			Severity: "critical",
			Region:   r.Region,
			Message:  fmt.Sprintf("Setting up %s failed at %s: %v", rk, step, err),
			Data:     mustJSON(map[string]string{"step": step, "error": err.Error()}),
		})
	}

	p := b.providers[r.Driver]
	provisioner, ok1 := p.(cloud.NetworkProvisioner)
	builder, ok2 := p.(cloud.ImageBuilder)
	if !ok1 || !ok2 {
		fail("driver", fmt.Errorf("driver %s cannot create networks and images", r.Driver))
		return
	}

	b.mu.Lock()
	j := b.job(rk)
	networkReady := j.networkReady
	zones := j.zones
	b.mu.Unlock()

	if !networkReady {
		setStage("Creating the network.")
		started := time.Now()

		var ports []int
		if r.Gateway.Mode == "managed" {
			ports = []int{gatewayPublicPort}
		}

		var err error
		zones, err = provisioner.EnsureNetwork(ctx, r.Region, ports)
		if err != nil {
			fail("network", err)
			return
		}

		b.mu.Lock()
		j.networkReady = true
		j.zones = zones
		b.emit(Event{
			Type:    "region.network_ready",
			Region:  r.Region,
			Message: fmt.Sprintf("Network of %s is ready in %d zones after %s.", rk, len(zones), time.Since(started).Round(time.Second)),
			Data:    mustJSON(map[string]any{"zones": zones}),
		})
		b.mu.Unlock()
	}

	b.mu.Lock()
	recipe, script, recipeErr := b.imageRecipe(b.settings.SettingsBody, r.Driver)
	img, haveImage := imageSettings(b.settings, r.Driver, r.Region)
	force := j.forceImage
	b.mu.Unlock()
	if recipeErr != nil {
		fail("image", recipeErr)
		return
	}

	imageID := img.ImageID
	if !haveImage || recipeOf(img.Version) != recipe || force {
		setStage("Building the image.")
		started := time.Now()
		// 每次构建的版本都不同, 手动重做也会换代, 旧镜像按版本就能判断有没有人在用
		version := recipe + "-" + started.UTC().Format("20060102150405")
		b.mu.Lock()
		b.emit(Event{
			Type:    "image.build_started",
			Region:  r.Region,
			Message: fmt.Sprintf("Building image %s for %s.", version, rk),
			Data:    mustJSON(map[string]string{"version": version}),
		})
		b.mu.Unlock()

		progress := func(stage string) {
			setStage(stage)
			b.mu.Lock()
			b.emit(Event{
				Type:    "image.build_progress",
				Region:  r.Region,
				Message: stage,
				Data:    mustJSON(map[string]string{"version": version}),
			})
			b.mu.Unlock()
		}

		built, err := builder.BuildImage(ctx, cloud.ImageBuildSpec{
			Region: r.Region,
			Name:   "gleaner-" + version,
			Setup:  script,
			Tags:   map[string]string{"gleaner-image": b.cfg.Name},
		}, progress)
		if err != nil {
			b.mu.Lock()
			j.failedRecipe = recipe
			j.failedAt = time.Now()
			b.mu.Unlock()
			fail("image", err)
			return
		}
		imageID = built

		b.mu.Lock()
		j.forceImage = false
		j.failedRecipe = ""
		err = b.store.saveBuiltImage(ctx, ImageSettings{Driver: r.Driver, Region: r.Region, ImageID: built, Version: version})
		if err == nil {
			err = b.installImage(ctx, r.Driver, r.Region, built, version)
		}
		if err == nil {
			b.emit(Event{
				Type:    "image.built",
				Region:  r.Region,
				Message: fmt.Sprintf("Image %s (%s) for %s is ready after %s.", built, version, rk, time.Since(started).Round(time.Second)),
				Data:    mustJSON(map[string]string{"image_id": built, "version": version}),
			})
		}
		b.mu.Unlock()
		if err != nil {
			fail("image", err)
			return
		}
	}

	b.mu.Lock()
	have := b.managedGatewayOf(r.Driver, r.Region) != nil
	blocked := j.purchaseBlocked()
	boughtAt := j.boughtAt
	b.mu.Unlock()
	if r.Gateway.Mode == "managed" && !have && blocked {
		fail("gateway", fmt.Errorf("a gateway bought at %s is gone; not buying another one within 24 hours, check the instance in the cloud console", boughtAt.UTC().Format(time.RFC3339)))
		return
	}
	if r.Gateway.Mode == "managed" && !have {
		setStage("Buying the gateway.")
		err := b.launchGateway(ctx, r, imageID, zones)
		if err != nil {
			fail("gateway", err)
			return
		}
	}

	b.mu.Lock()
	j.lastError = ""
	b.clearAlert("region:" + rk)
	b.mu.Unlock()
}

/**
 * installImage 把新镜像写进设置, 已有旧镜像时会触发换代, 调用方要持有 mu。
 */
func (b *Brain) installImage(ctx context.Context, driver, region, imageID, version string) error {
	next := b.settings.SettingsBody
	next.Images = slices.Clone(next.Images)

	entry := ImageSettings{Driver: driver, Region: region, ImageID: imageID, Version: version}
	replaced := false
	for i, img := range next.Images {
		if img.Driver == driver && img.Region == region {
			next.Images[i] = entry
			replaced = true
		}
	}
	if !replaced {
		next.Images = append(next.Images, entry)
	}

	_, err := b.commitSettings(ctx, next, "image-builder")
	return err
}

/**
 * launchGateway 用地域镜像买一台包年包月 gateway, 可用区按顺序试到买成为止。
 */
func (b *Brain) launchGateway(ctx context.Context, r RegionSettings, imageID string, zones []string) error {
	// 旧版本存下来的设置可能没有这个字段, 0 会被 driver 当成 spot
	if r.Gateway.PeriodMonths < 1 {
		return fmt.Errorf("gateway.period_months of %s/%s is not set, save the region settings again", r.Driver, r.Region)
	}

	// 云上已有没记录的 gateway 时不买, 免得同一个地域买两台
	live, err := b.providers[r.Driver].List(ctx, []string{r.Region}, map[string]string{"gleaner-gateway": b.cfg.Name})
	if err != nil {
		return err
	}
	b.mu.Lock()
	var unknown []string
	for _, ci := range live {
		known := false
		for _, g := range b.managed {
			if g.InstanceID == ci.ID {
				known = true
			}
		}
		if !known {
			unknown = append(unknown, ci.ID)
		}
	}
	bin := b.binaries[builderPlatform]
	b.mu.Unlock()
	if len(unknown) > 0 {
		return fmt.Errorf("found gateway instances the brain has no record of: %v; release them or let them expire before the brain buys a new one", unknown)
	}

	fingerprint := ""
	if b.cfg.TLS != nil {
		var err error
		fingerprint, err = certs.FileFingerprint(b.cfg.TLS.CertFile)
		if err != nil {
			return err
		}
	}

	token := wire.NewToken(b.cfg.GatewaySecret)
	nonce, _ := wire.VerifyToken(b.cfg.GatewaySecret, token)
	userData, err := json.Marshal(wire.GatewayUserData{
		Role:            wire.RoleGateway,
		Brain:           b.cfg.PublicURL,
		BrainCertSHA256: fingerprint,
		EnrollToken:     token,
	})
	if err != nil {
		return err
	}

	id := r.Region + "-" + strings.ToLower(rand.Text()[:6])
	var errs []string
	for _, zone := range zones {
		inst, err := b.providers[r.Driver].Launch(ctx, cloud.LaunchSpec{
			Region:              r.Region,
			Zone:                zone,
			InstanceType:        r.Gateway.InstanceType,
			Image:               imageID,
			UserData:            string(userData),
			SubscriptionMonths:  r.Gateway.PeriodMonths,
			PublicBandwidthMbps: r.Gateway.PublicBandwidthMbps,
			Tags: map[string]string{
				"gleaner-gateway":    b.cfg.Name,
				"gleaner-gateway-id": id,
			},
		})
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s: %v", zone, err))
			continue
		}

		g := &managedGateway{
			ID:           id,
			Driver:       r.Driver,
			Region:       r.Region,
			InstanceID:   inst.ID,
			ImageID:      imageID,
			EnrollNonce:  nonce,
			LaunchedAt:   time.Now().UTC(),
			AutoRenew:    true,
			BinarySHA256: bin.sha256,
		}

		b.mu.Lock()
		defer b.mu.Unlock()

		b.job(optimizer.RegionKey(r.Driver, r.Region)).boughtAt = time.Now()
		b.managed[id] = g
		err = b.store.saveManagedGateway(ctx, *g)
		if err != nil {
			return err
		}
		b.emit(Event{
			Type:      "gateway.launched",
			Region:    r.Region,
			GatewayID: id,
			Message:   fmt.Sprintf("Bought gateway %s on %s (%s, %d months, renewed monthly) in %s.", id, inst.ID, r.Gateway.InstanceType, r.Gateway.PeriodMonths, zone),
			Data:      mustJSON(map[string]any{"instance_id": inst.ID, "zone": zone, "period_months": r.Gateway.PeriodMonths}),
		})
		return nil
	}
	return fmt.Errorf("no zone could launch %s: %s", r.Gateway.InstanceType, strings.Join(errs, "; "))
}

/**
 * gatewayTask 是一次要对 gateway 做的维护。
 */
type gatewayTask struct {
	g *managedGateway
	// 重装 gleaner 并重启
	reinstall bool
	reason    string
	// 要改成的自动续费状态, nil 表示不改
	renew *bool
}

/**
 * syncManagedGateways 更新 managed gateway 的地址和到期时间, 忘掉已经到期没了的, 再做原地维护和续费调整。
 */
func (b *Brain) syncManagedGateways(ctx context.Context) {
	b.mu.Lock()
	byDriver := map[string]map[string]bool{}
	for _, g := range b.managed {
		if byDriver[g.Driver] == nil {
			byDriver[g.Driver] = map[string]bool{}
		}
		byDriver[g.Driver][g.Region] = true
	}
	b.mu.Unlock()

	for driver, regionSet := range byDriver {
		regions := slices.Sorted(maps.Keys(regionSet))
		live, err := b.providers[driver].List(ctx, regions, map[string]string{"gleaner-gateway": b.cfg.Name})
		if err != nil {
			log.Printf("[Warning] brain: list gateways of %s: %v", driver, err)
			continue
		}

		byInstance := map[string]cloud.Instance{}
		for _, ci := range live {
			byInstance[ci.ID] = ci
		}

		b.mu.Lock()
		var tasks []gatewayTask
		now := time.Now().UTC()
		current := b.binaries[builderPlatform].sha256
		for _, g := range b.managed {
			if g.Driver != driver {
				continue
			}

			ci, alive := byInstance[g.InstanceID]
			if !alive {
				if now.Sub(g.LaunchedAt) > 2*time.Minute {
					b.forgetGateway(ctx, g, "its instance is gone, it expired or was released by hand")
				}
				continue
			}

			changed := ci.PrivateIP != g.PrivateIP || ci.PublicIP != g.PublicIP
			changed = changed || !equalTime(ci.ExpiresAt, g.ExpiresAt)
			if changed {
				g.PrivateIP = ci.PrivateIP
				g.PublicIP = ci.PublicIP
				g.ExpiresAt = ci.ExpiresAt
				err = b.store.saveManagedGateway(ctx, *g)
				if err != nil {
					log.Printf("[Error] brain: %v", err)
				}
			}

			task := gatewayTask{g: g}
			wanted := b.gatewayWanted(g)
			if g.ExpiresAt != nil && wanted != g.AutoRenew {
				task.renew = &wanted
			}

			stuck := g.EnrolledAt == nil && now.Sub(g.LaunchedAt) > 10*time.Minute
			outdated := g.EnrolledAt != nil && g.BinarySHA256 != current
			if wanted && (stuck || outdated) && now.Sub(g.maintainedAt) > 10*time.Minute {
				task.reinstall = true
				task.reason = "its gleaner is older than the brain's"
				if stuck {
					task.reason = "it did not enroll within 10 minutes"
				}
				g.maintainedAt = now
			}

			if task.renew != nil || task.reinstall {
				tasks = append(tasks, task)
			}
		}
		b.mu.Unlock()

		for _, task := range tasks {
			if task.renew != nil {
				b.setGatewayRenewal(ctx, task.g, *task.renew)
			}
			if task.reinstall {
				b.reinstallGateway(ctx, task.g, task.reason)
			}
		}
	}
}

func equalTime(x, y *time.Time) bool {
	if x == nil || y == nil {
		return x == y
	}
	return x.Equal(*y)
}

/**
 * setGatewayRenewal 开关 gateway 的自动续费: 地域不再需要它时关掉, 到期自然释放; 又需要时打开。
 */
func (b *Brain) setGatewayRenewal(ctx context.Context, g *managedGateway, renew bool) {
	manager := b.providers[g.Driver].(cloud.InstanceManager)
	err := manager.SetAutoRenew(ctx, g.Region, g.InstanceID, renew)
	if err != nil {
		log.Printf("[Warning] brain: set auto-renew of gateway %s to %v: %v", g.ID, renew, err)
		return
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	g.AutoRenew = renew
	err = b.store.saveManagedGateway(ctx, *g)
	if err != nil {
		log.Printf("[Error] brain: %v", err)
	}

	expires := g.ExpiresAt.UTC().Format(time.RFC3339)
	if renew {
		b.clearAlert("gateway-expiring:" + g.ID)
		b.emit(Event{
			Type:      "gateway.renewal_changed",
			Region:    g.Region,
			GatewayID: g.ID,
			Message:   fmt.Sprintf("Gateway %s is needed again, monthly auto-renew is back on (paid until %s).", g.ID, expires),
			Data:      mustJSON(map[string]any{"auto_renew": true, "expires_at": g.ExpiresAt}),
		})
		return
	}

	message := fmt.Sprintf("Gateway %s (%s) is no longer needed, auto-renew is off and it is released when it expires at %s.", g.ID, g.InstanceID, expires)
	b.raiseAlert(Alert{
		ID:       "gateway-expiring:" + g.ID,
		Severity: "warning",
		Kind:     "gateway_expiring",
		Message:  message,
	})
	b.emit(Event{
		Type:      "gateway.renewal_changed",
		Severity:  "warning",
		Region:    g.Region,
		GatewayID: g.ID,
		Message:   message,
		Data:      mustJSON(map[string]any{"auto_renew": false, "expires_at": g.ExpiresAt}),
	})
}

/**
 * reinstallGateway 原地重装 brain 发的 gleaner 并重启 gateway, 用来升级和修复, 机器和 IP 不变。
 */
func (b *Brain) reinstallGateway(ctx context.Context, g *managedGateway, reason string) {
	b.mu.Lock()
	install, err := b.nodeInstallScript(g.Driver)
	sha := b.binaries[builderPlatform].sha256
	b.mu.Unlock()
	if err != nil {
		log.Printf("[Error] brain: reinstall gateway %s: %v", g.ID, err)
		return
	}

	manager := b.providers[g.Driver].(cloud.InstanceManager)
	started := time.Now()
	_, err = manager.RunScript(ctx, g.Region, g.InstanceID, install+"systemctl restart gleaner-node\n")

	b.mu.Lock()
	defer b.mu.Unlock()

	if err != nil {
		message := fmt.Sprintf("Reinstalling gleaner on gateway %s (%s) because %s failed: %v", g.ID, g.InstanceID, reason, err)
		b.raiseAlert(Alert{
			ID:       "gateway-maintenance:" + g.ID,
			Severity: "critical",
			Kind:     "gateway_maintenance",
			Message:  message,
		})
		b.emit(Event{
			Type:      "gateway.maintenance_failed",
			Severity:  "critical",
			Region:    g.Region,
			GatewayID: g.ID,
			Message:   message,
			Data:      mustJSON(map[string]string{"reason": reason, "error": err.Error()}),
		})
		return
	}

	g.BinarySHA256 = sha
	err = b.store.saveManagedGateway(ctx, *g)
	if err != nil {
		log.Printf("[Error] brain: %v", err)
	}
	b.clearAlert("gateway-maintenance:" + g.ID)
	b.emit(Event{
		Type:      "gateway.updated",
		Region:    g.Region,
		GatewayID: g.ID,
		Message:   fmt.Sprintf("Reinstalled gleaner on gateway %s in place because %s, took %s.", g.ID, reason, time.Since(started).Round(time.Second)),
		Data:      mustJSON(map[string]string{"reason": reason, "binary_sha256": sha}),
	})
}

/**
 * pruneImages 删掉 brain 自己做的、已经被换下且没有实例和 gateway 在用的镜像。
 */
func (b *Brain) pruneImages(ctx context.Context) {
	built, err := b.store.builtImages(ctx)
	if err != nil {
		log.Printf("[Error] brain: %v", err)
		return
	}

	b.mu.Lock()
	var unused []ImageSettings
	for _, img := range built {
		if !b.imageInUse(img) {
			unused = append(unused, img)
		}
	}
	b.mu.Unlock()

	for _, img := range unused {
		builder, ok := b.providers[img.Driver].(cloud.ImageBuilder)
		if !ok {
			continue
		}

		err = builder.DeleteImage(ctx, img.Region, img.ImageID)
		if err != nil {
			log.Printf("[Warning] brain: delete old image %s in %s: %v", img.ImageID, img.Region, err)
			continue
		}

		b.mu.Lock()
		err = b.store.deleteBuiltImage(ctx, img.ImageID)
		if err != nil {
			log.Printf("[Error] brain: %v", err)
		}
		b.emit(Event{
			Type:    "image.deleted",
			Region:  img.Region,
			Message: fmt.Sprintf("Deleted old image %s (%s), nothing uses it any more.", img.ImageID, img.Version),
			Data:    mustJSON(map[string]string{"image_id": img.ImageID, "version": img.Version}),
		})
		b.mu.Unlock()
	}
}

/**
 * imageInUse 判断镜像还是地域的当前镜像, 或者还有实例、gateway 是用它开的, 调用方要持有 mu。
 */
func (b *Brain) imageInUse(img ImageSettings) bool {
	current, ok := imageSettings(b.settings, img.Driver, img.Region)
	if ok && current.ImageID == img.ImageID {
		return true
	}
	for _, t := range b.instances {
		if t.Driver == img.Driver && t.Region == img.Region && t.ImageVersion == img.Version {
			return true
		}
	}
	for _, g := range b.managed {
		if g.ImageID == img.ImageID {
			return true
		}
	}
	return false
}

/**
 * gatewayWanted 判断地域还要不要这台 gateway: 地域停用或改成 external 后, 实例都走了才算不要, 调用方要持有 mu。
 */
func (b *Brain) gatewayWanted(g *managedGateway) bool {
	for _, r := range b.settings.Regions {
		if r.Driver == g.Driver && r.Region == g.Region && r.Enabled && r.Gateway.Mode == "managed" {
			return true
		}
	}
	for _, t := range b.instances {
		if t.Driver == g.Driver && t.Region == g.Region {
			return true
		}
	}
	return false
}

/**
 * forgetGateway 删掉已经没了的 gateway 的记录和心跳状态, 调用方要持有 mu。
 */
func (b *Brain) forgetGateway(ctx context.Context, g *managedGateway, reason string) {
	delete(b.managed, g.ID)
	delete(b.gateways, g.ID)
	b.clearAlert("gateway-expiring:" + g.ID)
	b.clearAlert("gateway-maintenance:" + g.ID)

	// worker 的启动数据里写死了这台 gateway 的地址, 换了 gateway 就连不上, 下一轮释放后按计划重开
	for _, t := range b.instances {
		if t.GatewayID == g.ID && !t.terminating {
			t.terminateRetry = "gateway_gone"
		}
	}

	err := b.store.deleteManagedGateway(ctx, g.ID)
	if err != nil {
		log.Printf("[Error] brain: %v", err)
	}

	b.emit(Event{
		Type:      "gateway.released",
		Severity:  "warning",
		Region:    g.Region,
		GatewayID: g.ID,
		Message:   fmt.Sprintf("Gateway %s (%s) is gone: %s.", g.ID, g.InstanceID, reason),
		Data:      mustJSON(map[string]string{"instance_id": g.InstanceID, "reason": reason}),
	})
}

/**
 * gatewaySecret 是这台 gateway 校验 worker token 用的密钥, 自己部署的 gateway 用共享密钥, 调用方要持有 mu。
 */
func (b *Brain) gatewaySecret(id string) string {
	g, ok := b.managed[id]
	if ok && g.Secret != "" {
		return g.Secret
	}
	return b.cfg.GatewaySecret
}

/**
 * enrollGateway 用一次性 token 给 brain 开出来的 gateway 发身份和密钥。
 */
func (b *Brain) enrollGateway(ctx context.Context, req wire.EnrollRequest) (wire.EnrollResponse, int, error) {
	nonce, ok := wire.VerifyToken(b.cfg.GatewaySecret, req.EnrollToken)
	if !ok {
		return wire.EnrollResponse{}, 401, fmt.Errorf("bad enroll token")
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	var g *managedGateway
	for _, candidate := range b.managed {
		if candidate.EnrollNonce != "" && candidate.EnrollNonce == nonce {
			g = candidate
		}
	}
	if g == nil {
		return wire.EnrollResponse{}, 401, fmt.Errorf("enroll token is unknown or already used")
	}
	if g.InstanceID != req.InstanceID {
		return wire.EnrollResponse{}, 403, fmt.Errorf("enroll token belongs to another instance")
	}
	// 地址要等下一轮同步才知道, gateway 会重试
	if g.PrivateIP == "" || g.PublicIP == "" {
		return wire.EnrollResponse{}, 503, fmt.Errorf("addresses of %s are not known yet", g.InstanceID)
	}

	now := time.Now().UTC()
	g.Secret = rand.Text()
	g.EnrollNonce = ""
	g.EnrolledAt = &now
	err := b.store.saveManagedGateway(ctx, *g)
	if err != nil {
		return wire.EnrollResponse{}, 500, err
	}

	b.emit(Event{
		Type:      "gateway.enrolled",
		Region:    g.Region,
		GatewayID: g.ID,
		Message:   fmt.Sprintf("Gateway %s enrolled %s after launch.", g.ID, now.Sub(g.LaunchedAt).Round(time.Second)),
	})

	resp := wire.EnrollResponse{
		ID:          g.ID,
		Driver:      g.Driver,
		Region:      g.Region,
		Secret:      g.Secret,
		PrivateAddr: net.JoinHostPort(g.PrivateIP, strconv.Itoa(gatewayPrivatePort)),
		PublicAddr:  net.JoinHostPort(g.PublicIP, strconv.Itoa(gatewayPublicPort)),
	}
	return resp, 200, nil
}

/**
 * regionViews 是每个地域准备到哪一步, 给控制台看。
 */
func (b *Brain) regionViews() []RegionStatus {
	b.mu.Lock()
	defer b.mu.Unlock()

	views := []RegionStatus{}
	for _, r := range b.settings.Regions {
		rk := optimizer.RegionKey(r.Driver, r.Region)
		j := b.job(rk)

		v := RegionStatus{
			Driver:       r.Driver,
			Region:       r.Region,
			Enabled:      r.Enabled,
			GatewayMode:  r.Gateway.Mode,
			Provisioning: j.running,
			Stage:        j.stage,
			LastError:    j.lastError,
			NetworkReady: j.networkReady || r.Gateway.Mode == "external",
		}

		img, ok := imageSettings(b.settings, r.Driver, r.Region)
		if ok {
			v.Image = &RegionImage{ImageID: img.ImageID, Version: img.Version}
			if r.Gateway.Mode == "managed" {
				recipe, _, err := b.imageRecipe(b.settings.SettingsBody, r.Driver)
				v.Image.Current = err == nil && recipe == recipeOf(img.Version)
			} else {
				v.Image.Current = true
			}
		}

		g := b.managedGatewayOf(r.Driver, r.Region)
		if g != nil {
			v.ManagedGateway = &RegionGatewayInstance{
				ID:         g.ID,
				InstanceID: g.InstanceID,
				PublicIP:   g.PublicIP,
				PrivateIP:  g.PrivateIP,
				LaunchedAt: g.LaunchedAt,
				EnrolledAt: g.EnrolledAt,
				ExpiresAt:  g.ExpiresAt,
				AutoRenew:  g.AutoRenew,
				UpToDate:   g.BinarySHA256 == b.binaries[builderPlatform].sha256,
			}
		}

		views = append(views, v)
	}
	return views
}
