package brain

import (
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

// 导入的 gateway 收 agent 注册的内网端口和对公网的数据面端口
const (
	gatewayPrivatePort = 17610
	gatewayPublicPort  = 17620
)

// 做镜像的临时机都是这个平台
const builderPlatform = "linux/amd64"

/**
 * importedGateway 是使用者自己开、从控制台导入的一台 gateway。机器归使用者管, brain 只记录、监控、原地升级 gleaner。
 */
type importedGateway struct {
	ID     string `json:"id"`
	Driver string `json:"driver"`
	Region string `json:"region"`
	// 报到时才知道
	InstanceID string `json:"instance_id"`
	// 一次性注册 token 里的 nonce, 报到后清空
	EnrollNonce string `json:"enroll_nonce"`
	Secret      string `json:"secret"`
	PrivateIP   string `json:"private_ip"`
	PublicIP    string `json:"public_ip"`
	// 公网出方向带宽上限, 从云 API 读, 不知道时为 0
	PublicBandwidthMbps int `json:"public_bandwidth_mbps"`
	// 生成导入命令的时间, 沿用 managed gateway 时期的字段名, 库里的旧记录不用迁移
	CreatedAt  time.Time  `json:"launched_at"`
	EnrolledAt *time.Time `json:"enrolled_at,omitempty"`
	// 上面跑的 gleaner 的 sha256
	BinarySHA256 string `json:"binary_sha256"`
	// 换下来的 gateway: 不再给它开 worker, 它上面的 worker 换到同地域别的 gateway
	Draining bool `json:"draining"`

	// 上次原地重装 gleaner 的时间
	maintainedAt time.Time
}

/**
 * regionJob 是一个地域在后台准备网络和镜像到哪一步了。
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
 * imageRecipe 生成做镜像的 setup 脚本, 装 gleaner、docker 和 make, 版本号是不含 gleaner 版本的脚本哈希。
 */
func (b *Brain) imageRecipe(driver string) (version string, script string, err error) {
	install, err := b.nodeInstallScript(driver)
	if err != nil {
		return "", "", err
	}

	// 部署脚本常用 docker 和 make, 预装好省得每次开机再装
	script = install + "\napt-get update -q\napt-get install -y -q docker.io make\nsystemctl enable docker\n"
	// gleaner 的版本不算进来, worker 开机时会从 gateway 换成当前的, 升级 gleaner 不用重做镜像
	sum := sha256.Sum256([]byte(strings.ReplaceAll(script, b.binaries[builderPlatform].sha256, "")))
	return hex.EncodeToString(sum[:])[:12], script, nil
}

/**
 * binaryInstallScript 下载 brain 发的 gleaner 装到 /usr/local/bin, 做镜像、导入和原地升级 gateway 共用。
 */
func (b *Brain) binaryInstallScript() (string, error) {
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
	return sb.String(), nil
}

/**
 * nodeInstallScript 装 gleaner 并装成 worker 镜像的开机服务 gleaner-node。
 */
func (b *Brain) nodeInstallScript(driver string) (string, error) {
	install, err := b.binaryInstallScript()
	if err != nil {
		return "", err
	}

	sb := strings.Builder{}
	sb.WriteString(install)
	sb.WriteString("mkdir -p /var/lib/gleaner\n")
	sb.WriteString("cat > /etc/systemd/system/gleaner-node.service <<'UNIT'\n")
	sb.WriteString("[Unit]\nDescription=Gleaner node\nAfter=network-online.target\nWants=network-online.target\n\n")
	// 镜像版本是这段脚本的哈希, 改一个字都会让所有地域重做镜像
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
 * provisionRegions 给网络或镜像还没准备好的地域各起一个后台任务。
 */
func (b *Brain) provisionRegions(ctx context.Context) {
	b.mu.Lock()
	// 能建网络和做镜像的 driver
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
 * regionReady 判断地域的网络和镜像是不是都到位了, 调用方要持有 mu。
 */
func (b *Brain) regionReady(r RegionSettings, j *regionJob) bool {
	if !j.networkReady || j.forceImage {
		return false
	}

	recipe, _, err := b.imageRecipe(r.Driver)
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
	return true
}

/**
 * provisionRegion 依次建网络、做镜像, 哪一步失败就停在那里并告警。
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

		// 导入的 gateway 开在同一个安全组里, 数据面端口对公网开放
		var err error
		zones, err = provisioner.EnsureNetwork(ctx, r.Region, []int{gatewayPublicPort})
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
	recipe, script, recipeErr := b.imageRecipe(r.Driver)
	img, haveImage := imageSettings(b.settings, r.Driver, r.Region)
	force := j.forceImage
	b.mu.Unlock()
	if recipeErr != nil {
		fail("image", recipeErr)
		return
	}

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
 * syncGateways 按实例 ID 向云查导入的 gateway, 更新地址和带宽上限, 忘掉实例已经没了的和过期没用的导入命令,
 * 再把 gleaner 比 brain 旧的原地升级。
 */
func (b *Brain) syncGateways(ctx context.Context) {
	type regionIDs struct {
		driver, region string
		ids            []string
	}

	b.mu.Lock()
	now := time.Now().UTC()
	byRegion := map[string]*regionIDs{}
	for _, g := range b.imported {
		if g.EnrolledAt == nil {
			if now.Sub(g.CreatedAt) > importTokenTTL {
				b.forgetGateway(ctx, g, "its install command expired before the gateway enrolled")
			}
			continue
		}
		rk := optimizer.RegionKey(g.Driver, g.Region)
		if byRegion[rk] == nil {
			byRegion[rk] = &regionIDs{driver: g.Driver, region: g.Region}
		}
		byRegion[rk].ids = append(byRegion[rk].ids, g.InstanceID)
	}
	b.mu.Unlock()

	for _, rk := range slices.Sorted(maps.Keys(byRegion)) {
		r := byRegion[rk]
		manager, ok := b.providers[r.driver].(cloud.InstanceManager)
		if !ok {
			continue
		}
		live, err := manager.Describe(ctx, r.region, r.ids)
		if err != nil {
			log.Printf("[Warning] brain: describe gateways in %s: %v", rk, err)
			continue
		}

		byInstance := map[string]cloud.Instance{}
		for _, ci := range live {
			byInstance[ci.ID] = ci
		}

		b.mu.Lock()
		var upgrade []*importedGateway
		current := b.binaries[builderPlatform].sha256
		for _, g := range b.imported {
			if g.Driver != r.driver || g.Region != r.region || g.EnrolledAt == nil {
				continue
			}

			ci, alive := byInstance[g.InstanceID]
			if !alive {
				b.forgetGateway(ctx, g, "its instance is gone, it was released or expired")
				continue
			}

			if ci.PrivateIP != g.PrivateIP || ci.PublicIP != g.PublicIP || ci.PublicBandwidthMbps != g.PublicBandwidthMbps {
				g.PrivateIP = ci.PrivateIP
				g.PublicIP = ci.PublicIP
				g.PublicBandwidthMbps = ci.PublicBandwidthMbps
				err = b.store.saveGateway(ctx, *g)
				if err != nil {
					log.Printf("[Error] brain: %v", err)
				}
			}

			if g.BinarySHA256 != current && now.Sub(g.maintainedAt) > 10*time.Minute {
				g.maintainedAt = now
				upgrade = append(upgrade, g)
			}
		}
		b.mu.Unlock()

		for _, g := range upgrade {
			b.reinstallGateway(ctx, g, "its gleaner is older than the brain's")
		}
	}
}

/**
 * gatewayServiceScript 装 gleaner 并把它装成 gleaner-gateway 服务: 没有 join.json 时按 join 写一份,
 * 导入和原地升级共用。join.EnrollToken 为空时只用来给 managed 时期的 gateway 补 join.json, 那时身份已经在了。
 */
func (b *Brain) gatewayServiceScript(join wire.GatewayJoin) (string, error) {
	install, err := b.binaryInstallScript()
	if err != nil {
		return "", err
	}
	raw, err := json.Marshal(join)
	if err != nil {
		return "", err
	}

	sb := strings.Builder{}
	sb.WriteString(install)
	sb.WriteString("mkdir -p /var/lib/gleaner\nchmod 700 /var/lib/gleaner\n")
	sb.WriteString("if [ ! -f /var/lib/gleaner/join.json ]; then\n")
	fmt.Fprintf(&sb, "cat > /var/lib/gleaner/join.json <<'JOIN'\n%s\nJOIN\n", raw)
	sb.WriteString("chmod 600 /var/lib/gleaner/join.json\nfi\n\n")
	// managed 时期 brain 开的 gateway 由 gleaner-node 按 UserData 跑, 换成 gleaner-gateway
	sb.WriteString("if [ -f /etc/systemd/system/gleaner-node.service ]; then\nsystemctl disable --now gleaner-node\nrm /etc/systemd/system/gleaner-node.service\nfi\n")
	sb.WriteString("cat > /etc/systemd/system/gleaner-gateway.service <<'UNIT'\n")
	sb.WriteString("[Unit]\nDescription=Gleaner gateway\nAfter=network-online.target\nWants=network-online.target\n\n")
	sb.WriteString("[Service]\nExecStart=/usr/local/bin/gleaner gateway -state-dir /var/lib/gleaner\nRestart=on-failure\nRestartSec=2\nLimitNOFILE=1048576\n\n")
	sb.WriteString("[Install]\nWantedBy=multi-user.target\nUNIT\n")
	sb.WriteString("systemctl daemon-reload\nsystemctl enable gleaner-gateway\nsystemctl restart gleaner-gateway\n")
	return sb.String(), nil
}

/**
 * gatewayJoin 是写进安装脚本的报到信息。
 */
func (b *Brain) gatewayJoin(driver, token string) (wire.GatewayJoin, error) {
	join := wire.GatewayJoin{Brain: b.cfg.PublicURL, Driver: driver, EnrollToken: token}
	if b.cfg.TLS != nil {
		fingerprint, err := certs.FileFingerprint(b.cfg.TLS.CertFile)
		if err != nil {
			return join, err
		}
		join.BrainCertSHA256 = fingerprint
	}
	return join, nil
}

/**
 * reinstallGateway 原地重装 brain 发的 gleaner 并重启 gateway, 用来升级, 机器和 IP 不变。
 */
func (b *Brain) reinstallGateway(ctx context.Context, g *importedGateway, reason string) {
	b.mu.Lock()
	join, err := b.gatewayJoin(g.Driver, "")
	script := ""
	if err == nil {
		script, err = b.gatewayServiceScript(join)
	}
	sha := b.binaries[builderPlatform].sha256
	b.mu.Unlock()
	if err != nil {
		log.Printf("[Error] brain: reinstall gateway %s: %v", g.ID, err)
		return
	}

	manager := b.providers[g.Driver].(cloud.InstanceManager)
	started := time.Now()
	_, err = manager.RunScript(ctx, g.Region, g.InstanceID, script)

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
	err = b.store.saveGateway(ctx, *g)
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
 * imageInUse 判断镜像还是地域的当前镜像, 或者还有实例是用它开的, 调用方要持有 mu。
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
	return false
}

/**
 * forgetGateway 删掉 gateway 的记录和心跳状态, 调用方要持有 mu。
 */
func (b *Brain) forgetGateway(ctx context.Context, g *importedGateway, reason string) {
	delete(b.imported, g.ID)
	delete(b.gateways, g.ID)
	b.clearAlert("gateway-maintenance:" + g.ID)
	b.clearGatewayAlerts(g.ID)

	// worker 的启动数据里写死了这台 gateway 的地址, 换了 gateway 就连不上, 下一轮释放后按计划重开
	for _, t := range b.instances {
		if t.GatewayID == g.ID && !t.terminating {
			t.terminateRetry = "gateway_gone"
		}
	}

	err := b.store.deleteGateway(ctx, g.ID)
	if err != nil {
		log.Printf("[Error] brain: %v", err)
	}

	b.emit(Event{
		Type:      "gateway.removed",
		Severity:  "warning",
		Region:    g.Region,
		GatewayID: g.ID,
		Message:   fmt.Sprintf("Gateway %s (%s) is removed: %s.", g.ID, g.InstanceID, reason),
		Data:      mustJSON(map[string]string{"instance_id": g.InstanceID, "reason": reason}),
	})
}

/**
 * gatewaySecret 是这台 gateway 校验 worker token 用的密钥, 配置文件起的 gateway 用共享密钥, 调用方要持有 mu。
 */
func (b *Brain) gatewaySecret(id string) string {
	g, ok := b.imported[id]
	if ok && g.Secret != "" {
		return g.Secret
	}
	return b.cfg.GatewaySecret
}

/**
 * importGateway 生成一台待导入的 gateway 和它的安装脚本, 使用者在自己开的机器上以 root 跑这个脚本。
 */
func (b *Brain) importGateway(ctx context.Context, driver, region string) (GatewayImport, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	token := wire.NewToken(b.cfg.GatewaySecret)
	nonce, _ := wire.VerifyToken(b.cfg.GatewaySecret, token)
	join, err := b.gatewayJoin(driver, token)
	if err != nil {
		return GatewayImport{}, err
	}
	script, err := b.gatewayServiceScript(join)
	if err != nil {
		return GatewayImport{}, err
	}

	g := &importedGateway{
		ID:          region + "-" + strings.ToLower(rand.Text()[:6]),
		Driver:      driver,
		Region:      region,
		EnrollNonce: nonce,
		CreatedAt:   time.Now().UTC(),
	}
	err = b.store.saveGateway(ctx, *g)
	if err != nil {
		return GatewayImport{}, err
	}
	b.imported[g.ID] = g

	b.emit(Event{
		Type:      "gateway.import_created",
		Region:    region,
		GatewayID: g.ID,
		Message:   fmt.Sprintf("Created the install command for gateway %s in %s/%s, valid for %s.", g.ID, driver, region, importTokenTTL),
	})

	out := GatewayImport{
		ID:            g.ID,
		Driver:        driver,
		Region:        region,
		InstallScript: "#!/bin/bash\n" + script,
		ExpiresAt:     g.CreatedAt.Add(importTokenTTL),
		PublicPort:    gatewayPublicPort,
		PrivatePort:   gatewayPrivatePort,
	}
	return out, nil
}

/**
 * enrollGateway 用一次性 token 给导入的 gateway 发身份和密钥, 地址和带宽从云 API 读。
 */
func (b *Brain) enrollGateway(ctx context.Context, req wire.EnrollRequest) (wire.EnrollResponse, int, error) {
	nonce, ok := wire.VerifyToken(b.cfg.GatewaySecret, req.EnrollToken)
	if !ok {
		return wire.EnrollResponse{}, 401, fmt.Errorf("bad enroll token")
	}

	b.mu.Lock()
	var g *importedGateway
	for _, candidate := range b.imported {
		if candidate.EnrollNonce != "" && candidate.EnrollNonce == nonce {
			g = candidate
		}
	}
	b.mu.Unlock()
	if g == nil {
		return wire.EnrollResponse{}, 401, fmt.Errorf("enroll token is unknown, already used or expired")
	}

	manager, ok := b.providers[g.Driver].(cloud.InstanceManager)
	if !ok {
		return wire.EnrollResponse{}, 403, fmt.Errorf("driver %s cannot look up instances", g.Driver)
	}
	live, err := manager.Describe(ctx, g.Region, []string{req.InstanceID})
	if err != nil {
		return wire.EnrollResponse{}, 503, err
	}
	if len(live) == 0 {
		return wire.EnrollResponse{}, 403, fmt.Errorf("instance %s is not in %s/%s, import it into the region it runs in", req.InstanceID, g.Driver, g.Region)
	}
	ci := live[0]
	if ci.PublicIP == "" {
		return wire.EnrollResponse{}, 403, fmt.Errorf("instance %s has no public IP, clients could not reach it", req.InstanceID)
	}
	if ci.PrivateIP != req.PrivateIP {
		return wire.EnrollResponse{}, 403, fmt.Errorf("instance %s reports private IP %s but the cloud says %s", req.InstanceID, req.PrivateIP, ci.PrivateIP)
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	// 查云的时候可能已经被别的请求用掉了
	if g.EnrollNonce != nonce {
		return wire.EnrollResponse{}, 401, fmt.Errorf("enroll token is already used")
	}
	for _, other := range b.imported {
		if other.ID != g.ID && other.InstanceID == ci.ID {
			return wire.EnrollResponse{}, 403, fmt.Errorf("instance %s is already gateway %s, remove that one first", ci.ID, other.ID)
		}
	}

	now := time.Now().UTC()
	g.InstanceID = ci.ID
	g.PrivateIP = ci.PrivateIP
	g.PublicIP = ci.PublicIP
	g.PublicBandwidthMbps = ci.PublicBandwidthMbps
	g.Secret = rand.Text()
	g.EnrollNonce = ""
	g.EnrolledAt = &now
	g.BinarySHA256 = b.binaries[builderPlatform].sha256
	err = b.store.saveGateway(ctx, *g)
	if err != nil {
		return wire.EnrollResponse{}, 500, err
	}

	b.emit(Event{
		Type:      "gateway.enrolled",
		Region:    g.Region,
		GatewayID: g.ID,
		Message:   fmt.Sprintf("Gateway %s enrolled on %s (%s, public bandwidth %d Mbps).", g.ID, ci.ID, ci.InstanceType, ci.PublicBandwidthMbps),
		Data:      mustJSON(map[string]any{"instance_id": ci.ID, "instance_type": ci.InstanceType, "public_bandwidth_mbps": ci.PublicBandwidthMbps}),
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
func (b *Brain) regionViews(ctx context.Context) []RegionStatus {
	b.mu.Lock()
	regions := slices.Clone(b.settings.Regions)
	b.mu.Unlock()

	// 网络要问云, 不能拿着锁
	networks := map[string]*RegionNetwork{}
	for _, r := range regions {
		provisioner, ok := b.providers[r.Driver].(cloud.NetworkProvisioner)
		if !ok {
			continue
		}
		n, found, err := provisioner.NetworkOf(ctx, r.Region)
		if err != nil {
			log.Printf("[Warning] brain: network of %s/%s: %v", r.Driver, r.Region, err)
			continue
		}
		if found {
			networks[optimizer.RegionKey(r.Driver, r.Region)] = &RegionNetwork{SecurityGroupID: n.SecurityGroupID, Subnets: n.Subnets}
		}
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	views := []RegionStatus{}
	for _, r := range regions {
		rk := optimizer.RegionKey(r.Driver, r.Region)
		j := b.job(rk)

		v := RegionStatus{
			Driver:       r.Driver,
			Region:       r.Region,
			Enabled:      r.Enabled,
			Provisioning: j.running,
			Stage:        j.stage,
			LastError:    j.lastError,
			NetworkReady: j.networkReady,
			Network:      networks[rk],
			Gateways:     []string{},
		}

		img, ok := imageSettings(b.settings, r.Driver, r.Region)
		if ok {
			recipe, _, err := b.imageRecipe(r.Driver)
			v.Image = &RegionImage{
				ImageID: img.ImageID,
				Version: img.Version,
				Current: err == nil && recipe == recipeOf(img.Version),
			}
		}

		for _, gw := range b.gateways {
			if gw.Driver == r.Driver && gw.Region == r.Region {
				v.Gateways = append(v.Gateways, gw.ID)
			}
		}
		for _, g := range b.imported {
			if g.Driver == r.Driver && g.Region == r.Region && !slices.Contains(v.Gateways, g.ID) {
				v.Gateways = append(v.Gateways, g.ID)
			}
		}
		slices.Sort(v.Gateways)

		views = append(views, v)
	}
	return views
}
