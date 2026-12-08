package brain

import (
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Alhamdulillah-R/gleaner/cloud"
	"github.com/Alhamdulillah-R/gleaner/optimizer"
	"github.com/Alhamdulillah-R/gleaner/wire"
)

/**
 * routes 挂上对外 API 和给 gateway 的内部接口。
 */
func (b *Brain) routes() http.Handler {
	api := http.NewServeMux()
	api.HandleFunc("GET /overview", b.handleOverview)
	api.HandleFunc("GET /gateways", b.handleListGateways)
	api.HandleFunc("POST /gateways", b.handleImportGateway)
	api.HandleFunc("GET /gateways/{id}", b.handleGetGateway)
	api.HandleFunc("DELETE /gateways/{id}", b.handleRemoveGateway)
	api.HandleFunc("POST /gateways/{id}/drain", b.handleDrainGateway)
	api.HandleFunc("POST /gateways/{id}/resume", b.handleResumeGateway)
	api.HandleFunc("GET /instances", b.handleListInstances)
	api.HandleFunc("GET /instances/{id}", b.handleGetInstance)
	api.HandleFunc("POST /instances/{id}/drain", b.handleDrainInstance)
	api.HandleFunc("POST /instances/{id}/terminate", b.handleTerminateInstance)
	api.HandleFunc("GET /instances/{id}/logs", b.handleInstanceLogs)
	api.HandleFunc("GET /instances/{id}/logs/stream", b.handleStreamLogs)
	api.HandleFunc("GET /workloads", b.handleListWorkloads)
	api.HandleFunc("POST /workloads/{name}/redeploy", b.handleRedeploy)
	api.HandleFunc("GET /workloads/{name}/deploys", b.handleListDeploys)
	api.HandleFunc("GET /deploys/{id}/output", b.handleDeployOutput)
	api.HandleFunc("GET /artifacts", b.handleListArtifacts)
	api.HandleFunc("PUT /artifacts/{name}", b.handlePutArtifact)
	api.HandleFunc("DELETE /artifacts/{name}", b.handleDeleteArtifact)
	api.HandleFunc("POST /artifacts/{name}/import", b.handleImportArtifact)
	api.HandleFunc("GET /artifacts/imports", b.handleListImports)
	api.HandleFunc("GET /placement/candidates", b.handleListCandidates)
	api.HandleFunc("GET /placement/plan", b.handleGetPlan)
	api.HandleFunc("POST /placement/preview", b.handlePreviewPlan)
	api.HandleFunc("POST /placement/sizing", b.handleSizing)
	api.HandleFunc("GET /events", b.handleListEvents)
	api.HandleFunc("GET /events/stream", b.handleStreamEvents)
	api.HandleFunc("GET /cost", b.handleGetCost)
	api.HandleFunc("GET /metrics", b.handleGetMetric)
	api.HandleFunc("GET /settings", b.handleGetSettings)
	api.HandleFunc("PUT /settings", b.handlePutSettings)
	api.HandleFunc("GET /settings/history", b.handleSettingsHistory)
	api.HandleFunc("GET /tokens", b.handleListTokens)
	api.HandleFunc("POST /tokens", b.handleCreateToken)
	api.HandleFunc("DELETE /tokens/{id}", b.handleRevokeToken)
	api.HandleFunc("GET /control", b.handleGetControl)
	api.HandleFunc("POST /control/pause", b.handlePause)
	api.HandleFunc("POST /control/resume", b.handleResume)
	api.HandleFunc("POST /control/drain-all", b.handleDrainAll)
	api.HandleFunc("POST /control/terminate-all", b.handleTerminateAll)
	api.HandleFunc("GET /drivers", b.handleListDrivers)
	api.HandleFunc("GET /drivers/{driver}/regions/{region}/offerings", b.handleListOfferings)
	api.HandleFunc("GET /drivers/{driver}/price-comparison", b.handlePriceComparison)
	api.HandleFunc("GET /regions", b.handleListRegions)
	api.HandleFunc("POST /notifications/webhooks/{name}/test", b.handleTestWebhook)
	api.HandleFunc("POST /drivers/{driver}/regions/{region}/rebuild-image", b.handleRebuildImage)
	api.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		writeError(w, http.StatusNotFound, "not_found", "no such endpoint")
	})

	root := http.NewServeMux()
	root.Handle("/api/v1/", b.withCORS(b.requireAdmin(http.StripPrefix("/api/v1", api))))
	root.HandleFunc("POST /internal/v1/heartbeat", b.handleHeartbeat)
	root.HandleFunc("POST /internal/v1/gateways/enroll", b.handleEnroll)
	root.HandleFunc("GET /internal/v1/binaries/{os}/{arch}", b.handleBinary)
	root.HandleFunc("GET /internal/v1/artifacts/{sha256}", b.handleArtifactBlob)
	root.HandleFunc("POST /internal/v1/deploys", b.handleInternalDeploy)
	root.HandleFunc("POST /internal/v1/logs", b.handleInternalLogs)
	return root
}

func (b *Brain) withCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := r.Header.Get("Origin")
		if origin != "" && slices.Contains(b.cfg.CORSOrigins, origin) {
			h := w.Header()
			h.Set("Access-Control-Allow-Origin", origin)
			h.Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
			h.Set("Access-Control-Allow-Headers", "Authorization, Content-Type, Last-Event-ID")
			h.Set("Access-Control-Max-Age", "600")
			h.Add("Vary", "Origin")
		}
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (b *Brain) requireAdmin(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		// EventSource 带不了 header, SSE 接口都认 ?token=
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/stream") && token == "" {
			token = r.URL.Query().Get("token")
		}
		if subtle.ConstantTimeCompare([]byte(token), []byte(b.cfg.AdminToken)) != 1 {
			writeError(w, http.StatusUnauthorized, "unauthorized", "missing or wrong admin token")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (b *Brain) handleHeartbeat(w http.ResponseWriter, r *http.Request) {
	var hb wire.GatewayHeartbeat
	if !decodeJSON(w, r, &hb, false) {
		return
	}
	if hb.ID == "" || hb.Driver == "" || hb.Region == "" {
		writeError(w, http.StatusBadRequest, "invalid_argument", "id, driver and region are required")
		return
	}

	// brain 开的 gateway 用自己的密钥, 自己部署的 gateway 用共享密钥
	token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	b.mu.Lock()
	secret := b.gatewaySecret(hb.ID)
	b.mu.Unlock()
	if subtle.ConstantTimeCompare([]byte(token), []byte(secret)) != 1 {
		writeError(w, http.StatusUnauthorized, "unauthorized", "missing or wrong gateway secret")
		return
	}

	keys, err := b.store.tokenHashes(r.Context())
	if err != nil {
		writeInternal(w, err)
		return
	}

	resp, terminates := b.heartbeat(hb)
	resp.ClientKeys = keys
	resp.Keep = b.cachedBlobs()
	if len(terminates) > 0 {
		go func() {
			for _, a := range terminates {
				b.terminate(context.Background(), a)
			}
		}()
	}
	writeJSON(w, http.StatusOK, resp)
}

func (b *Brain) handleEnroll(w http.ResponseWriter, r *http.Request) {
	var req wire.EnrollRequest
	if !decodeJSON(w, r, &req, false) {
		return
	}

	resp, status, err := b.enrollGateway(r.Context(), req)
	switch status {
	case http.StatusOK:
		writeJSON(w, http.StatusOK, resp)
	case http.StatusUnauthorized:
		writeError(w, status, "unauthorized", err.Error())
	case http.StatusForbidden:
		writeError(w, status, "forbidden", err.Error())
	case http.StatusServiceUnavailable:
		writeError(w, status, "unavailable", err.Error())
	default:
		writeInternal(w, err)
	}
}

/**
 * handleBinary 把 gleaner 发给做镜像的临时机, 它按脚本里的 sha256 校验。
 */
func (b *Brain) handleBinary(w http.ResponseWriter, r *http.Request) {
	platform := r.PathValue("os") + "/" + r.PathValue("arch")
	bin, ok := b.binaries[platform]
	if !ok {
		writeError(w, http.StatusNotFound, "not_found", fmt.Sprintf("no binary for %s", platform))
		return
	}

	w.Header().Set("Content-Type", "application/octet-stream")
	http.ServeFile(w, r, bin.path)
}

func (b *Brain) handleListRegions(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"items": b.regionViews(r.Context())})
}

func (b *Brain) handleRebuildImage(w http.ResponseWriter, r *http.Request) {
	driver := r.PathValue("driver")
	region := r.PathValue("region")

	b.mu.Lock()
	defer b.mu.Unlock()

	found := false
	for _, rs := range b.settings.Regions {
		if rs.Driver == driver && rs.Region == region {
			found = true
		}
	}
	if !found || !slices.Contains(b.managedDrivers(), driver) {
		writeError(w, http.StatusNotFound, "not_found", fmt.Sprintf("%s/%s is not a region the brain builds images for", driver, region))
		return
	}

	j := b.job(optimizer.RegionKey(driver, region))
	j.forceImage = true
	j.failedRecipe = ""
	writeJSON(w, http.StatusAccepted, map[string]bool{"accepted": true})
}

func (b *Brain) handleOverview(w http.ResponseWriter, r *http.Request) {
	ov, err := b.overview(r.Context())
	if err != nil {
		writeInternal(w, err)
		return
	}
	writeJSON(w, http.StatusOK, ov)
}

func (b *Brain) handleListGateways(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"items": b.gatewayViews(r.URL.Query().Get("region"))})
}

func (b *Brain) handleGetGateway(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	for _, gw := range b.gatewayViews("") {
		if gw.ID == id {
			writeJSON(w, http.StatusOK, gw)
			return
		}
	}
	writeError(w, http.StatusNotFound, "not_found", fmt.Sprintf("gateway %q not found", id))
}

/**
 * handleImportGateway 生成导入一台 gateway 的安装脚本, 机器由使用者自己开在地域的网络里。
 */
func (b *Brain) handleImportGateway(w http.ResponseWriter, r *http.Request) {
	var req ImportGatewayRequest
	if !decodeJSON(w, r, &req, true) {
		return
	}

	if !slices.Contains(b.managedDrivers(), req.Driver) {
		writeError(w, http.StatusBadRequest, "invalid_argument", fmt.Sprintf("driver %q cannot look up instances, gateways can be imported for %v", req.Driver, b.managedDrivers()))
		return
	}
	b.mu.Lock()
	_, ok := regionSettings(b.settings, req.Driver, req.Region)
	b.mu.Unlock()
	if !ok {
		writeError(w, http.StatusBadRequest, "invalid_argument", fmt.Sprintf("%s/%s is not in settings.regions", req.Driver, req.Region))
		return
	}

	out, err := b.importGateway(r.Context(), req.Driver, req.Region)
	if err != nil {
		writeInternal(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, out)
}

/**
 * handleDrainGateway 开始换下一台 gateway: 不再给它开 worker, 它上面的 worker 换到同地域别的 gateway。
 */
func (b *Brain) handleDrainGateway(w http.ResponseWriter, r *http.Request) {
	b.setGatewayDraining(w, r, true)
}

/**
 * handleResumeGateway 取消换下, 这台 gateway 重新可以接新 worker。
 */
func (b *Brain) handleResumeGateway(w http.ResponseWriter, r *http.Request) {
	b.setGatewayDraining(w, r, false)
}

func (b *Brain) setGatewayDraining(w http.ResponseWriter, r *http.Request, draining bool) {
	id := r.PathValue("id")

	b.mu.Lock()
	defer b.mu.Unlock()

	_, live := b.gateways[id]
	_, imported := b.imported[id]
	if !live && !imported {
		writeError(w, http.StatusNotFound, "not_found", fmt.Sprintf("gateway %q not found", id))
		return
	}

	err := b.saveDraining(r.Context(), id, draining)
	if err != nil {
		writeInternal(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"draining": draining})
}

/**
 * handleRemoveGateway 删掉一台 gateway 的记录, 上面还有 worker 时拒绝, 先换下再删。机器本身由使用者释放。
 */
func (b *Brain) handleRemoveGateway(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")

	b.mu.Lock()
	defer b.mu.Unlock()

	g, imported := b.imported[id]
	gw, live := b.gateways[id]
	if !live && !imported {
		writeError(w, http.StatusNotFound, "not_found", fmt.Sprintf("gateway %q not found", id))
		return
	}

	n := 0
	for _, t := range b.instances {
		if t.GatewayID == id {
			n++
		}
	}
	if n > 0 {
		writeError(w, http.StatusConflict, "in_use", fmt.Sprintf("%d instances still run on gateway %s, drain it first and wait until they moved", n, id))
		return
	}
	// 配置文件起的 gateway 没有记录, 还在跑的话下一次心跳又会出现
	if !imported && gw.Status == "online" {
		writeError(w, http.StatusConflict, "in_use", fmt.Sprintf("gateway %s runs from a config file and is still online, stop it first", id))
		return
	}

	err := b.saveDraining(r.Context(), id, false)
	if err != nil {
		writeInternal(w, err)
		return
	}
	delete(b.drainedAnnounced, id)
	if imported {
		b.forgetGateway(r.Context(), g, "removed from the console")
	} else {
		delete(b.gateways, id)
		b.clearGatewayAlerts(id)
	}
	w.WriteHeader(http.StatusNoContent)
}

func (b *Brain) handleListInstances(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	state := q.Get("state")

	var list []Instance
	if state == string(StateTerminated) {
		var err error
		list, err = b.store.instancesTerminated(r.Context(), 500)
		if err != nil {
			writeInternal(w, err)
			return
		}
	} else {
		b.mu.Lock()
		for _, t := range b.instances {
			list = append(list, t.Instance)
		}
		b.mu.Unlock()
		slices.SortFunc(list, func(x, y Instance) int {
			return cmp.Or(y.LaunchedAt.Compare(x.LaunchedAt), cmp.Compare(x.ID, y.ID))
		})
	}

	items := []Instance{}
	for _, inst := range list {
		if state != "" && string(inst.State) != state {
			continue
		}
		if v := q.Get("region"); v != "" && inst.Region != v {
			continue
		}
		if v := q.Get("workload"); v != "" && inst.Workload != v {
			continue
		}
		if v := q.Get("gateway_id"); v != "" && inst.GatewayID != v {
			continue
		}
		items = append(items, inst)
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (b *Brain) handleGetInstance(w http.ResponseWriter, r *http.Request) {
	inst, ok, err := b.findInstance(r.Context(), r.PathValue("id"))
	if err != nil {
		writeInternal(w, err)
		return
	}
	if !ok {
		writeError(w, http.StatusNotFound, "not_found", fmt.Sprintf("instance %q not found", r.PathValue("id")))
		return
	}
	writeJSON(w, http.StatusOK, inst)
}

/**
 * findInstance 先查内存里活着的, 再查库里已释放的。
 */
func (b *Brain) findInstance(ctx context.Context, id string) (Instance, bool, error) {
	b.mu.Lock()
	t, ok := b.instances[id]
	var inst Instance
	if ok {
		inst = t.Instance
	}
	b.mu.Unlock()

	if ok {
		return inst, true, nil
	}
	return b.store.instance(ctx, id)
}

func (b *Brain) handleDrainInstance(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")

	b.mu.Lock()
	t, ok := b.instances[id]
	if !ok {
		b.mu.Unlock()
		writeError(w, http.StatusNotFound, "not_found", fmt.Sprintf("instance %q is not running", id))
		return
	}

	var terminates []terminateAction
	if !t.terminating && !t.drainRequested && t.State != StateDraining {
		b.retire(t, "manual", &terminates)
	}
	inst := t.Instance
	b.mu.Unlock()

	for _, a := range terminates {
		b.terminate(r.Context(), a)
	}
	writeJSON(w, http.StatusAccepted, inst)
}

func (b *Brain) handleTerminateInstance(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")

	b.mu.Lock()
	t, ok := b.instances[id]
	if !ok {
		b.mu.Unlock()
		writeError(w, http.StatusNotFound, "not_found", fmt.Sprintf("instance %q is not running", id))
		return
	}
	alreadyTerminating := t.terminating
	t.terminating = true
	driver := t.Driver
	b.mu.Unlock()

	if !alreadyTerminating {
		b.terminate(r.Context(), terminateAction{id: id, driver: driver, reason: "manual"})
	}

	inst, _, err := b.findInstance(r.Context(), id)
	if err != nil {
		writeInternal(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, inst)
}

func (b *Brain) handleListWorkloads(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"items": b.workloadViews()})
}

/**
 * handleRedeploy 把服务的 generation 加一, 所有 worker 一台一台重新跑部署脚本。
 */
func (b *Brain) handleRedeploy(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")

	b.mu.Lock()
	defer b.mu.Unlock()

	body := b.settings.SettingsBody
	body.Workloads = slices.Clone(body.Workloads)
	i := slices.IndexFunc(body.Workloads, func(ws WorkloadSettings) bool {
		return ws.Name == name
	})
	if i < 0 {
		writeError(w, http.StatusNotFound, "not_found", fmt.Sprintf("no workload named %s", name))
		return
	}
	body.Workloads[i].Generation++

	saved, err := b.commitSettings(r.Context(), body, "redeploy")
	if err != nil {
		writeInternal(w, err)
		return
	}
	writeJSON(w, http.StatusOK, saved)
}

func (b *Brain) handleListCandidates(w http.ResponseWriter, r *http.Request) {
	b.mu.Lock()
	currency := b.settings.Budget.Currency
	items := b.candidateViews(b.settings)
	b.mu.Unlock()

	writeJSON(w, http.StatusOK, map[string]any{"currency": currency, "items": items})
}

func (b *Brain) handleGetPlan(w http.ResponseWriter, r *http.Request) {
	b.mu.Lock()
	view := b.planView(b.settings, b.plan, b.planAt)
	b.mu.Unlock()

	writeJSON(w, http.StatusOK, view)
}

func (b *Brain) handlePreviewPlan(w http.ResponseWriter, r *http.Request) {
	var body SettingsBody
	if !decodeJSON(w, r, &body, true) {
		return
	}

	err := validateSettings(body, b.driverNames())
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_argument", err.Error())
		return
	}

	opt, err := optimizer.Open(body.Placement.Optimizer)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_argument", err.Error())
		return
	}

	b.mu.Lock()
	draft := Settings{SettingsBody: body, Version: b.settings.Version}
	state := b.optimizerState(draft)
	b.mu.Unlock()

	plan, err := opt.Plan(r.Context(), state, demands(draft))
	if err != nil {
		writeInternal(w, err)
		return
	}

	b.mu.Lock()
	view := b.planView(draft, plan, time.Now().UTC())
	b.mu.Unlock()

	writeJSON(w, http.StatusOK, view)
}

func (b *Brain) handleSizing(w http.ResponseWriter, r *http.Request) {
	var req SizingRequest
	if !decodeJSON(w, r, &req, true) {
		return
	}

	p, ok := b.providers[req.Driver]
	if !ok {
		writeError(w, http.StatusBadRequest, "invalid_argument", fmt.Sprintf("driver %q is not configured", req.Driver))
		return
	}
	if req.CPUPerSlot <= 0 || req.MemoryGiBPerSlot <= 0 || req.Slots < 1 || req.MaxInstances < 2 {
		writeError(w, http.StatusBadRequest, "invalid_argument", "cpu_per_slot and memory_gib_per_slot must be above 0, slots at least 1 and max_instances at least 2")
		return
	}
	if req.RegionBalance < 0 || req.RegionBalance > 1 {
		writeError(w, http.StatusBadRequest, "invalid_argument", "region_balance must be between 0 and 1")
		return
	}
	if req.Machines != nil {
		err := errors.Join(validateMachines(*req.Machines)...)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid_argument", err.Error())
			return
		}
	}

	available, err := p.Regions(r.Context())
	if err != nil {
		writeError(w, http.StatusBadGateway, "driver_error", err.Error())
		return
	}
	for _, region := range req.Regions {
		if !slices.Contains(available, region) {
			writeError(w, http.StatusBadRequest, "invalid_argument", fmt.Sprintf("region %q is not one of %s's regions", region, req.Driver))
			return
		}
	}

	b.mu.Lock()
	s := b.settings
	b.mu.Unlock()

	opt, err := optimizer.Open(s.Placement.Optimizer)
	if err != nil {
		writeInternal(w, err)
		return
	}

	policy := s.Machines
	if req.Machines != nil {
		policy = *req.Machines
	}
	// 风险系数按这次试算的选机规则算
	s.Machines = policy
	regions := req.Regions
	if len(regions) == 0 {
		for _, rs := range s.Regions {
			if rs.Driver == req.Driver {
				regions = append(regions, rs.Region)
			}
		}
	}
	demand := optimizer.Demand{
		Workload:          "sizing",
		TargetConcurrency: req.Slots,
		CPUPerSlot:        req.CPUPerSlot,
		MemoryGiBPerSlot:  req.MemoryGiBPerSlot,
		ReservedMemoryGiB: s.Placement.ReservedMemoryGiB,
	}

	resp := Sizing{
		Driver:  req.Driver,
		Regions: []RegionSizing{},
	}
	// 所有地域合起来再算一次, 就是 brain 真正会怎么分
	combined := optimizer.State{
		MaxInstances:    map[string]int{},
		StabilityWeight: s.Placement.StabilityWeight,
	}
	offerings := map[string][]cloud.Offering{}
	for _, region := range regions {
		b.mu.Lock()
		view := b.marketOf(req.Driver, region, func(off cloud.Offering) bool {
			return off.Launchable && policy.rejects(off) == ""
		}, false)
		state := b.sizingState(s, req.Driver, region, req.MaxInstances, view.offerings)
		b.mu.Unlock()

		offerings[region] = view.offerings
		combined.Candidates = append(combined.Candidates, state.Candidates...)
		maps.Copy(combined.MaxInstances, state.MaxInstances)

		resp.Refreshing = resp.Refreshing || view.refreshing || view.pending > 0
		resp.PendingPrices += view.pending

		rs := RegionSizing{
			Region:   region,
			Machines: []SizedMachine{},
			Error:    view.err,
		}
		plan, err := opt.Plan(r.Context(), state, []optimizer.Demand{demand})
		if err != nil {
			writeInternal(w, err)
			return
		}

		rs.Feasible = plan.Feasible && len(plan.Items) > 0
		rs.Reason = plan.InfeasibleReason
		if len(plan.Items) == 0 && rs.Reason == "" {
			rs.Reason = "no priced offering passes the machines policy"
		}
		for _, item := range plan.Items {
			m, currency := sizedMachine(s, item, view.offerings)
			rs.Machines = append(rs.Machines, m)
			rs.Slots += item.Count * item.Slots
			rs.CostPerHour += item.CostPerHour
			rs.Currency = currency
		}
		rs.CostPerSlotHour = rs.CostPerHour / float64(req.Slots)
		resp.Regions = append(resp.Regions, rs)
	}

	spread := demand
	spread.SpreadRegions = req.SpreadRegions
	spread.RegionBalance = req.RegionBalance
	plan, err := opt.Plan(r.Context(), combined, []optimizer.Demand{spread})
	if err != nil {
		writeInternal(w, err)
		return
	}
	resp.Combined = SizingPlan{
		Feasible: plan.Feasible && len(plan.Items) > 0,
		Reason:   plan.InfeasibleReason,
		Machines: []SizedMachine{},
	}
	if len(plan.Items) == 0 && resp.Combined.Reason == "" {
		resp.Combined.Reason = "no priced offering passes the machines policy"
	}
	for _, item := range plan.Items {
		m, currency := sizedMachine(s, item, offerings[item.Region])
		resp.Combined.Machines = append(resp.Combined.Machines, m)
		resp.Combined.Slots += item.Count * item.Slots
		resp.Combined.CostPerHour += item.CostPerHour
		resp.Combined.Currency = currency
	}
	resp.Combined.CostPerSlotHour = resp.Combined.CostPerHour / float64(req.Slots)

	slices.SortFunc(resp.Regions, func(x, y RegionSizing) int {
		if x.Feasible != y.Feasible {
			if x.Feasible {
				return -1
			}
			return 1
		}
		return cmp.Or(cmp.Compare(x.CostPerHour, y.CostPerHour), cmp.Compare(x.Region, y.Region))
	})
	writeJSON(w, http.StatusOK, resp)
}

/**
 * sizedMachine 把方案里的一行配上这个机型调度会挑的可用区的报价, 同时返回币种。
 */
func sizedMachine(s Settings, item optimizer.Item, offerings []cloud.Offering) (SizedMachine, string) {
	off := cheapestIn(s, offerings, item.InstanceType)
	m := SizedMachine{
		Region:           item.Region,
		InstanceType:     item.InstanceType,
		Zone:             off.Zone,
		CPU:              off.CPU,
		MemoryGiB:        off.MemoryGiB,
		Count:            item.Count,
		Slots:            item.Slots,
		PricePerHour:     off.PricePerHour,
		InterruptionRate: off.InterruptionRate,
		MachineClass:     machineClass(off),
	}
	return m, off.Currency
}

func (b *Brain) handleListEvents(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()

	limit := 100
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 500 {
			writeError(w, http.StatusBadRequest, "invalid_argument", "limit must be between 1 and 500")
			return
		}
		limit = n
	}

	var types []string
	if v := q.Get("type"); v != "" {
		types = strings.Split(v, ",")
	}

	var since, until time.Time
	if v := q.Get("since"); v != "" {
		t, err := time.Parse(time.RFC3339, v)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid_argument", "since must be an RFC 3339 time")
			return
		}
		since = t
	}
	if v := q.Get("until"); v != "" {
		t, err := time.Parse(time.RFC3339, v)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid_argument", "until must be an RFC 3339 time")
			return
		}
		until = t
	}

	events, err := b.store.listEvents(r.Context(), eventFilter{
		Region:     q.Get("region"),
		Workload:   q.Get("workload"),
		Types:      types,
		InstanceID: q.Get("instance_id"),
		Before:     q.Get("before"),
		Since:      since,
		Until:      until,
		Limit:      limit,
	})
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_argument", err.Error())
		return
	}

	var nextBefore *string
	if len(events) == limit {
		last := events[len(events)-1].ID
		nextBefore = &last
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": events, "next_before": nextBefore})
}

/**
 * handleStreamEvents 先订阅再补发 Last-Event-ID 之后的事件, 按 ID 去重。
 */
func (b *Brain) handleStreamEvents(w http.ResponseWriter, r *http.Request) {
	rc := http.NewResponseController(w)

	live, cancel := b.subscribe()
	defer cancel()

	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	lastSent := r.Header.Get("Last-Event-ID")
	send := func(e Event) bool {
		if lastSent != "" && e.ID <= lastSent {
			return true
		}
		data, err := json.Marshal(e)
		if err != nil {
			log.Printf("[Error] brain: encode event %s: %v", e.ID, err)
			return true
		}

		// 不写 event 字段, 浏览器统一当 message 收, 新类型不用重新注册
		_, err = fmt.Fprintf(w, "id: %s\ndata: %s\n\n", e.ID, data)
		if err != nil {
			return false
		}
		lastSent = e.ID
		return rc.Flush() == nil
	}

	// 补发断线期间的事件
	for lastSent != "" {
		missed, err := b.store.listEvents(r.Context(), eventFilter{After: lastSent, Limit: 500})
		if err != nil {
			log.Printf("[Warning] brain: replay events: %v", err)
			return
		}
		for _, e := range missed {
			if !send(e) {
				return
			}
		}
		if len(missed) < 500 {
			break
		}
	}

	_, err := io.WriteString(w, ": connected\n\n")
	if err != nil || rc.Flush() != nil {
		return
	}

	ping := time.NewTicker(15 * time.Second)
	defer ping.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-ping.C:
			_, err := io.WriteString(w, ": ping\n\n")
			if err != nil || rc.Flush() != nil {
				return
			}
		case e, ok := <-live:
			if !ok {
				return
			}
			if !send(e) {
				return
			}
		}
	}
}

func (b *Brain) handleGetCost(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	from, to, ok := parseRange(w, q.Get("from"), q.Get("to"))
	if !ok {
		return
	}

	groupBy := q.Get("group_by")
	if !slices.Contains([]string{"day", "region", "instance_type", "workload"}, groupBy) {
		writeError(w, http.StatusBadRequest, "invalid_argument", "group_by must be one of day, region, instance_type, workload")
		return
	}

	report, err := b.costReport(r.Context(), from, to, groupBy)
	if err != nil {
		writeInternal(w, err)
		return
	}
	writeJSON(w, http.StatusOK, report)
}

func (b *Brain) handleGetMetric(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	from, to, ok := parseRange(w, q.Get("from"), q.Get("to"))
	if !ok {
		return
	}

	step := 60
	if v := q.Get("step"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 10 {
			writeError(w, http.StatusBadRequest, "invalid_argument", "step must be an integer of at least 10")
			return
		}
		step = n
	}

	groupBy := q.Get("group_by")
	if groupBy != "" && !slices.Contains([]string{"region", "instance_type", "workload", "gateway", "instance"}, groupBy) {
		writeError(w, http.StatusBadRequest, "invalid_argument", "group_by must be one of region, instance_type, workload, gateway, instance")
		return
	}

	series, err := b.metric(r.Context(), q.Get("name"), from, to, step, groupBy, q.Get("region"), q.Get("workload"), q.Get("gateway"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_argument", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, series)
}

func (b *Brain) handleGetSettings(w http.ResponseWriter, r *http.Request) {
	b.mu.Lock()
	s := b.settings
	b.mu.Unlock()

	writeJSON(w, http.StatusOK, s)
}

func (b *Brain) handlePutSettings(w http.ResponseWriter, r *http.Request) {
	var next Settings
	if !decodeJSON(w, r, &next, true) {
		return
	}
	fillEmpty(&next.SettingsBody)

	err := validateSettings(next.SettingsBody, b.driverNames())
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_argument", err.Error())
		return
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	if next.Version != b.settings.Version {
		writeError(w, http.StatusConflict, "version_conflict", fmt.Sprintf("settings are at version %d, not %d", b.settings.Version, next.Version))
		return
	}
	for _, ws := range next.Workloads {
		for _, name := range ws.Artifacts {
			_, ok := b.artifacts[name]
			if !ok {
				writeError(w, http.StatusBadRequest, "invalid_argument", fmt.Sprintf("workload %s uses artifact %s, which has not been uploaded", ws.Name, name))
				return
			}
		}
	}

	saved, err := b.commitSettings(r.Context(), next.SettingsBody, "admin")
	if err != nil {
		writeInternal(w, err)
		return
	}
	writeJSON(w, http.StatusOK, saved)
}

/**
 * commitSettings 保存新一版设置并发事件, 服务或镜像版本变了就开始换代, 调用方要持有 mu。
 */
func (b *Brain) commitSettings(ctx context.Context, body SettingsBody, changedBy string) (Settings, error) {
	prev := b.settings

	changes, err := diffSettings(prev.SettingsBody, body)
	if err != nil {
		return prev, err
	}
	if len(changes) == 0 {
		return prev, nil
	}

	next := Settings{SettingsBody: body, Version: prev.Version + 1}
	err = b.store.saveSettings(ctx, next, changedBy, changes)
	if err != nil {
		return prev, err
	}
	b.settings = next

	b.emit(Event{
		Type:    "settings.changed",
		Message: fmt.Sprintf("Settings changed to version %d by %s (%d changes).", next.Version, changedBy, len(changes)),
		Data:    mustJSON(map[string]any{"version": next.Version, "changes": changes}),
	})

	if b.versionsChanged(prev.SettingsBody, next.SettingsBody) {
		b.rollout = true
		b.emit(Event{
			Type:    "rollout.started",
			Message: fmt.Sprintf("Settings version %d changes a workload or image version, updating outdated instances.", next.Version),
		})
	}
	return next, nil
}

/**
 * versionsChanged 判断服务版本或镜像版本有没有变, 调用方要持有 mu。
 */
func (b *Brain) versionsChanged(prev, next SettingsBody) bool {
	versions := func(s SettingsBody) map[string]string {
		m := map[string]string{}
		for _, w := range s.Workloads {
			m["w/"+w.Name] = b.workloadSpec(s, w).Revision
		}
		for _, img := range s.Images {
			m["i/"+optimizer.RegionKey(img.Driver, img.Region)] = img.Version
		}
		return m
	}

	before := versions(prev)
	for k, v := range versions(next) {
		if old, ok := before[k]; ok && old != v {
			return true
		}
	}
	return false
}

func (b *Brain) handleSettingsHistory(w http.ResponseWriter, r *http.Request) {
	limit := 50
	if v := r.URL.Query().Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 200 {
			writeError(w, http.StatusBadRequest, "invalid_argument", "limit must be between 1 and 200")
			return
		}
		limit = n
	}

	items, err := b.store.settingsHistory(r.Context(), limit)
	if err != nil {
		writeInternal(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (b *Brain) handleListTokens(w http.ResponseWriter, r *http.Request) {
	items, err := b.store.listTokens(r.Context())
	if err != nil {
		writeInternal(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (b *Brain) handleCreateToken(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Name string `json:"name"`
	}
	if !decodeJSON(w, r, &body, true) {
		return
	}
	if body.Name == "" || len(body.Name) > 64 {
		writeError(w, http.StatusBadRequest, "invalid_argument", "name must be 1 to 64 characters")
		return
	}

	secret := "glc_" + rand.Text()
	hash := sha256.Sum256([]byte(secret))
	created := TokenCreated{
		Token: Token{
			ID:        "tok_" + strings.ToLower(rand.Text()[:12]),
			Name:      body.Name,
			Prefix:    secret[:8],
			CreatedAt: time.Now().UTC(),
		},
		Secret: secret,
	}

	err := b.store.createToken(r.Context(), created.Token, hex.EncodeToString(hash[:]))
	if err != nil {
		writeInternal(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, created)
}

func (b *Brain) handleRevokeToken(w http.ResponseWriter, r *http.Request) {
	found, err := b.store.revokeToken(r.Context(), r.PathValue("id"))
	if err != nil {
		writeInternal(w, err)
		return
	}
	if !found {
		writeError(w, http.StatusNotFound, "not_found", fmt.Sprintf("token %q not found", r.PathValue("id")))
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (b *Brain) handleGetControl(w http.ResponseWriter, r *http.Request) {
	b.mu.Lock()
	state := b.control
	b.mu.Unlock()

	writeJSON(w, http.StatusOK, state)
}

func (b *Brain) handlePause(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Reason string `json:"reason"`
	}
	if r.ContentLength != 0 && !decodeJSON(w, r, &body, true) {
		return
	}

	state, err := b.setPaused(r.Context(), true, body.Reason)
	if err != nil {
		writeInternal(w, err)
		return
	}
	writeJSON(w, http.StatusOK, state)
}

func (b *Brain) handleResume(w http.ResponseWriter, r *http.Request) {
	state, err := b.setPaused(r.Context(), false, "")
	if err != nil {
		writeInternal(w, err)
		return
	}
	writeJSON(w, http.StatusOK, state)
}

func (b *Brain) handleDrainAll(w http.ResponseWriter, r *http.Request) {
	if !requireConfirm(w, r, "drain-all") {
		return
	}

	state, err := b.setPaused(r.Context(), true, "drain-all")
	if err != nil {
		writeInternal(w, err)
		return
	}

	b.mu.Lock()
	var terminates []terminateAction
	for _, t := range b.instances {
		if !t.terminating && !t.drainRequested && t.State != StateDraining {
			b.retire(t, "manual", &terminates)
		}
	}
	b.mu.Unlock()

	go b.execute(context.Background(), nil, terminates)
	writeJSON(w, http.StatusAccepted, state)
}

func (b *Brain) handleTerminateAll(w http.ResponseWriter, r *http.Request) {
	if !requireConfirm(w, r, "terminate-all") {
		return
	}

	state, err := b.setPaused(r.Context(), true, "terminate-all")
	if err != nil {
		writeInternal(w, err)
		return
	}

	b.mu.Lock()
	var terminates []terminateAction
	for _, t := range b.instances {
		if !t.terminating {
			t.terminating = true
			terminates = append(terminates, terminateAction{id: t.ID, driver: t.Driver, reason: "manual"})
		}
	}
	b.mu.Unlock()

	go b.execute(context.Background(), nil, terminates)
	writeJSON(w, http.StatusAccepted, state)
}

/**
 * setPaused 切换暂停状态并落库, 状态没变时不发事件。
 */
func (b *Brain) setPaused(ctx context.Context, paused bool, reason string) (ControlState, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.control.Paused == paused {
		return b.control, nil
	}

	next := ControlState{Paused: paused}
	if paused {
		now := time.Now().UTC()
		next.PausedAt = &now
		next.PausedReason = reason
	}

	raw, err := json.Marshal(next)
	if err != nil {
		return ControlState{}, fmt.Errorf("brain: encode control state: %w", err)
	}
	err = b.store.setKV(ctx, "control", string(raw))
	if err != nil {
		return ControlState{}, err
	}
	b.control = next

	if paused {
		b.emit(Event{
			Type:     "control.paused",
			Severity: "warning",
			Message:  "Automatic scaling paused: " + cmp.Or(reason, "no reason given") + ".",
		})
	} else {
		b.emit(Event{
			Type:    "control.resumed",
			Message: "Automatic scaling resumed.",
		})
	}
	return next, nil
}

func (b *Brain) handleListDrivers(w http.ResponseWriter, r *http.Request) {
	items := []Driver{}
	for _, name := range b.driverNames() {
		regions, err := b.providers[name].Regions(r.Context())
		if err != nil {
			writeError(w, http.StatusBadGateway, "driver_error", fmt.Sprintf("%s: %v", name, err))
			return
		}
		items = append(items, Driver{
			Name:           name,
			Regions:        regions,
			ManagedRegions: slices.Contains(b.managedDrivers(), name),
		})
	}
	slices.SortFunc(items, func(x, y Driver) int {
		return cmp.Compare(x.Name, y.Name)
	})
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (b *Brain) handleListOfferings(w http.ResponseWriter, r *http.Request) {
	driver := r.PathValue("driver")
	region := r.PathValue("region")
	if _, ok := b.providers[driver]; !ok {
		writeError(w, http.StatusNotFound, "not_found", fmt.Sprintf("driver %q is not configured", driver))
		return
	}

	b.mu.Lock()
	policy := b.settings.Machines
	b.mu.Unlock()
	filter, ok := parsePriceFilter(w, r, policy)
	if !ok {
		return
	}

	b.mu.Lock()
	view := b.marketOf(driver, region, filter.match, false)
	b.mu.Unlock()

	if view.err != "" {
		writeError(w, http.StatusBadGateway, "driver_error", view.err)
		return
	}

	resp := OfferingList{
		Items:         []Offering{},
		Refreshing:    view.refreshing || view.pending > 0,
		PendingPrices: view.pending,
	}
	for _, off := range view.offerings {
		reason := notLaunchable(policy, off)
		resp.Items = append(resp.Items, Offering{
			Region:              off.Region,
			Zone:                off.Zone,
			InstanceType:        off.InstanceType,
			CPU:                 off.CPU,
			MemoryGiB:           off.MemoryGiB,
			Arch:                off.Arch,
			PricePerHour:        off.PricePerHour,
			Currency:            off.Currency,
			InterruptionRate:    off.InterruptionRate,
			Launchable:          reason == "",
			NotLaunchableReason: reason,
			MachineClass:        machineClass(off),
		})
	}
	writeJSON(w, http.StatusOK, resp)
}

/**
 * parsePriceFilter 读比价和机型列表的筛选参数, 没给的用选机规则的条件, 参数不对时已经写好 400。
 */
func parsePriceFilter(w http.ResponseWriter, r *http.Request, policy MachinePolicy) (priceFilter, bool) {
	q := r.URL.Query()
	filter := priceFilter{
		familyLevels:        policy.FamilyLevels,
		arch:                policy.Arch,
		minCPU:              policy.MinCPU,
		maxCPU:              policy.MaxCPU,
		maxInterruptionRate: policy.MaxInterruptionRate,
	}

	if v := q.Get("instance_types"); v != "" {
		filter.instanceTypes = strings.Split(v, ",")
	}
	if q.Has("family_levels") {
		filter.familyLevels = nil
		if v := q.Get("family_levels"); v != "" {
			filter.familyLevels = strings.Split(v, ",")
		}
		for _, level := range filter.familyLevels {
			if !slices.Contains(familyLevels, level) {
				writeError(w, http.StatusBadRequest, "invalid_argument", "family_levels must be a comma-separated list of entry, enterprise and credit_entry, or empty for any")
				return priceFilter{}, false
			}
		}
	}
	if q.Has("arch") {
		filter.arch = q.Get("arch")
		if filter.arch != "" && filter.arch != "amd64" && filter.arch != "arm64" {
			writeError(w, http.StatusBadRequest, "invalid_argument", "arch must be amd64, arm64 or empty for any")
			return priceFilter{}, false
		}
	}
	for _, p := range []struct {
		name string
		dst  *int
	}{{"min_cpu", &filter.minCPU}, {"max_cpu", &filter.maxCPU}} {
		if !q.Has(p.name) {
			continue
		}
		n, err := strconv.Atoi(q.Get(p.name))
		if err != nil || n < 0 {
			writeError(w, http.StatusBadRequest, "invalid_argument", p.name+" must be a non-negative integer, 0 meaning no limit")
			return priceFilter{}, false
		}
		*p.dst = n
	}
	if q.Has("max_interruption_rate") {
		filter.maxInterruptionRate = nil
		if v := q.Get("max_interruption_rate"); v != "" {
			rate, err := strconv.ParseFloat(v, 64)
			if err != nil || rate < 0 || rate > 1 {
				writeError(w, http.StatusBadRequest, "invalid_argument", "max_interruption_rate must be between 0 and 1, or empty for no limit")
				return priceFilter{}, false
			}
			filter.maxInterruptionRate = &rate
		}
	}
	return filter, true
}

func (b *Brain) handlePriceComparison(w http.ResponseWriter, r *http.Request) {
	driver := r.PathValue("driver")
	if _, ok := b.providers[driver]; !ok {
		writeError(w, http.StatusNotFound, "not_found", fmt.Sprintf("driver %q is not configured", driver))
		return
	}

	b.mu.Lock()
	policy := b.settings.Machines
	b.mu.Unlock()
	filter, ok := parsePriceFilter(w, r, policy)
	if !ok {
		return
	}

	q := r.URL.Query()
	available, err := b.providers[driver].Regions(r.Context())
	if err != nil {
		writeError(w, http.StatusBadGateway, "driver_error", err.Error())
		return
	}

	limit := 10
	if q.Has("limit") {
		limit, err = strconv.Atoi(q.Get("limit"))
		if err != nil || limit < 1 || limit > 200 {
			writeError(w, http.StatusBadRequest, "invalid_argument", "limit must be 1 to 200")
			return
		}
	}

	var regions []string
	if v := q.Get("regions"); v != "" {
		regions = strings.Split(v, ",")
		for _, region := range regions {
			if !slices.Contains(available, region) {
				writeError(w, http.StatusBadRequest, "invalid_argument", fmt.Sprintf("region %q is not one of %s's regions", region, driver))
				return
			}
		}
	}

	b.mu.Lock()
	enabled := map[string]bool{}
	for _, rs := range b.settings.Regions {
		if rs.Driver != driver {
			continue
		}
		enabled[rs.Region] = rs.Enabled
		if q.Get("regions") == "" {
			regions = append(regions, rs.Region)
		}
	}

	resp := PriceComparison{
		Driver:  driver,
		Regions: []RegionPrice{},
	}
	var oldest time.Time
	for _, region := range regions {
		view := b.marketOf(driver, region, filter.match, false)
		resp.Regions = append(resp.Regions, comparePrices(policy, region, enabled[region], view, limit))
		resp.Refreshing = resp.Refreshing || view.refreshing || view.pending > 0
		resp.PendingPrices += view.pending
		if !view.asOf.IsZero() && (oldest.IsZero() || view.asOf.Before(oldest)) {
			oldest = view.asOf
		}
	}
	b.mu.Unlock()

	sortRegionPrices(resp.Regions)
	if !oldest.IsZero() {
		at := oldest.UTC()
		resp.AsOf = &at
	}

	writeJSON(w, http.StatusOK, resp)
}

func requireConfirm(w http.ResponseWriter, r *http.Request, action string) bool {
	var body struct {
		Confirm string `json:"confirm"`
	}
	if !decodeJSON(w, r, &body, true) {
		return false
	}
	if body.Confirm != action {
		writeError(w, http.StatusBadRequest, "confirm_required", fmt.Sprintf("set confirm to %q to run this action", action))
		return false
	}
	return true
}

func parseRange(w http.ResponseWriter, fromRaw, toRaw string) (time.Time, time.Time, bool) {
	from, err := time.Parse(time.RFC3339, fromRaw)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_argument", "from must be an RFC 3339 time")
		return time.Time{}, time.Time{}, false
	}
	to, err := time.Parse(time.RFC3339, toRaw)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_argument", "to must be an RFC 3339 time")
		return time.Time{}, time.Time{}, false
	}
	if !to.After(from) {
		writeError(w, http.StatusBadRequest, "invalid_argument", "to must be after from")
		return time.Time{}, time.Time{}, false
	}
	return from.UTC(), to.UTC(), true
}

/**
 * decodeJSON 读请求体, strict 时拒绝未知字段, 失败时已写好错误响应。
 */
func decodeJSON(w http.ResponseWriter, r *http.Request, v any, strict bool) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	if strict {
		dec.DisallowUnknownFields()
	}

	err := dec.Decode(v)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_argument", "bad JSON body: "+err.Error())
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	err := json.NewEncoder(w).Encode(v)
	if err != nil && !errors.Is(err, http.ErrHandlerTimeout) {
		log.Printf("[Warning] brain: write response: %v", err)
	}
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]any{
		"error": map[string]string{
			"code":    code,
			"message": message,
		},
	})
}

func writeInternal(w http.ResponseWriter, err error) {
	log.Printf("[Error] brain: %v", err)
	writeError(w, http.StatusInternalServerError, "internal", err.Error())
}
