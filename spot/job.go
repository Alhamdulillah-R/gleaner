package spot

import (
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/crypto/ssh"
)

// ==========================================================================
// job 的状态记在它持久盘的 tag 上, gleaner 重启后照着接着管
const jobTag = "gleaner-job"
const jobSpecTag = "gleaner-job-spec"
const jobDeadlineTag = "gleaner-job-deadline"
const jobBudgetTag = "gleaner-job-budget"
const jobSpentTag = "gleaner-job-spent"
const jobRotationsTag = "gleaner-job-rotations"
const jobNotifyTag = "gleaner-job-notify"
const jobReasonTag = "gleaner-job-reason"
const jobAvoidTag = "gleaner-job-avoid"
const jobHibernateTag = "gleaner-job-hibernate"
const jobServicesTag = "gleaner-job-services"

// 盘上放 job 脚本、状态和日志的目录
const jobDir = "/work/.gleaner"

// ==========================================================================

/**
 * JobRequest 是开一个 job 的参数。
 */
type JobRequest struct {
	// job 名, 也是它的持久盘名
	Name string
	// 盘还不存在时新建的大小
	VolumeGiB int
	Region    string
	// 只决定新盘建在哪个可用区, 已有的盘锁在它自己的可用区
	Zone         string
	CPU          int
	MemoryGiB    float64
	Arch         string
	InstanceType string
	// 不带保护期时不主动换机, 只靠回收预警收尾
	Protect bool
	// 中断率上限 (0~1), 0 表示不限
	MaxInterruptionRate float64
	// linux (默认) 跑 bash 脚本, windows 跑 PowerShell 脚本, 盘只能挂回格式化它的系统
	OS  string
	GPU bool
	// 停下时 (不管做完没有) 把盘转成快照, 下次 start_job 从快照恢复到地域里最便宜的可用区
	Hibernate bool
	// 都为空表示沿用盘上已有的脚本
	Run        string
	Checkpoint string
	// 从开始算起多少分钟后收尾停下
	DeadlineMinutes int
	// 所有 slot 合计花到这么多就收尾停下
	Budget float64
	// 开 job 的会话的 coin namespace, 发敲敲用
	Notify string
	Owner  string
	// 每台 slot 都接通的服务, 同 CreateRequest.Services
	Services []string
}

/**
 * JobView 是返回给调用方的一个 job。
 */
type JobView struct {
	Name string `json:"name"`
	// drilling 开跑后先演练一次收尾换机, running, 以下是停下的: stalled 开不出机器, done, failed, stopped, deadline, over_budget
	Phase     string    `json:"phase"`
	Reason    string    `json:"reason,omitempty"`
	Region    string    `json:"region"`
	OS        string    `json:"os"`
	Hibernate bool      `json:"hibernate"`
	Slot      string    `json:"slot,omitempty"`
	Deadline  time.Time `json:"deadline"`
	Budget    float64   `json:"budget"`
	Spent     float64   `json:"spent"`
	Rotations int       `json:"rotations"`
	Notify    string    `json:"notify"`
	Services  []string  `json:"services,omitempty"`
	// 本次 gleaner 进程里记下的经过, 重启后清空
	Events []string `json:"events,omitempty"`
	// run.sh 输出的最后几十行, 只在 job_status 且 slot 活着时有
	Log string `json:"log,omitempty"`
}

type job struct {
	mu     sync.Mutex
	name   string
	region string
	diskID string
	spec   QuoteRequest

	deadline  time.Time
	budget    float64
	spent     float64
	rotations int
	notify    string
	hibernate bool
	services  []string
	phase     string
	reason    string
	slot      string
	// 非空时下一轮就让 slot 收尾, 值是停下后的 phase
	stopping string
	// 这个 job 里被回收过的机型和时间
	reclaimed map[string]time.Time
	events    []string
}

// 一台 slot 上这一段的结局
type jobEnd struct {
	// exited run.sh 自己退出, checkpointed 收尾完成, lost 机器没了或连不上, broken 看门狗没在跑
	kind   string
	code   int
	reason string
	detail string
}

func (j *job) active() bool {
	return j.phase == "drilling" || j.phase == "running"
}

func (j *job) host() jobHost {
	return hostFor(j.spec.OS)
}

func (j *job) event(format string, args ...any) {
	line := time.Now().UTC().Format("15:04:05 ") + fmt.Sprintf(format, args...)
	log.Printf("[Info] job %s: %s", j.name, line[9:])

	j.mu.Lock()
	defer j.mu.Unlock()
	j.events = append(j.events, line)
	if len(j.events) > 40 {
		j.events = j.events[len(j.events)-40:]
	}
}

/**
 * avoidTypes 返回一小时内在这个 job 里被回收过的机型, 换机时不再选。
 */
func (j *job) avoidTypes() []string {
	j.mu.Lock()
	defer j.mu.Unlock()

	var types []string
	for t, at := range j.reclaimed {
		if time.Since(at) < time.Hour {
			types = append(types, t)
		}
	}
	return types
}

func (j *job) view() JobView {
	j.mu.Lock()
	defer j.mu.Unlock()

	return JobView{
		Name:      j.name,
		Phase:     j.phase,
		Reason:    j.reason,
		Region:    j.region,
		OS:        j.spec.OS,
		Hibernate: j.hibernate,
		Slot:      j.slot,
		Deadline:  j.deadline,
		Budget:    j.budget,
		Spent:     j.spent,
		Rotations: j.rotations,
		Notify:    j.notify,
		Services:  j.services,
		Events:    slices.Clone(j.events),
	}
}

/**
 * StartJob 开一台 slot 挂上 job 的盘, 放好脚本、起看门狗, 之后由 gleaner 在后台换机直到跑完、到点或超预算。
 */
func (s *Service) StartJob(ctx context.Context, req JobRequest) (JobView, error) {
	// 开机要一两分钟, 调用方断开了也要开完, 之后从 job_status 看
	ctx = context.WithoutCancel(ctx)

	if s.cfg.Board == nil {
		return JobView{}, errors.New("jobs are not enabled, set board in the config so they can notify the session")
	}
	if req.Name == "" || req.Notify == "" {
		return JobView{}, errors.New("name and notify are required")
	}
	if (req.Run == "") != (req.Checkpoint == "") {
		return JobView{}, errors.New("pass run and checkpoint together, or neither to reuse the scripts already on the volume")
	}
	if req.Budget <= 0 {
		return JobView{}, errors.New("budget (CNY for the whole job) is required")
	}
	deadline := req.DeadlineMinutes
	if deadline == 0 {
		deadline = 360
	}
	if deadline < 10 || deadline > 10080 {
		return JobView{}, errors.New("deadline_minutes must be between 10 and 10080")
	}
	region, err := s.region(req.Region)
	if err != nil {
		return JobView{}, err
	}
	osName := req.OS
	if osName == "" {
		osName = "linux"
	}
	if osName != "linux" && osName != "windows" {
		return JobView{}, fmt.Errorf("os must be linux or windows, got %q", req.OS)
	}

	j := &job{
		name:   req.Name,
		region: region,
		spec: QuoteRequest{
			Region:       region,
			Zone:         req.Zone,
			CPU:          req.CPU,
			MemoryGiB:    req.MemoryGiB,
			Arch:         req.Arch,
			InstanceType: req.InstanceType,
			OS:           osName,
			GPU:          req.GPU,
			Protect:      req.Protect,

			MaxInterruptionRate: req.MaxInterruptionRate,
		},
		deadline:  time.Now().Add(time.Duration(deadline) * time.Minute),
		budget:    req.Budget,
		notify:    req.Notify,
		hibernate: req.Hibernate,
		services:  req.Services,
		phase:     "running",
		reclaimed: map[string]time.Time{},
	}
	// 新脚本没验证过能不能续上, 先演练一次收尾换机
	if req.Run != "" {
		j.phase = "drilling"
	}

	s.mu.Lock()
	old, ok := s.jobs[req.Name]
	if ok && old.active() {
		s.mu.Unlock()
		return JobView{}, fmt.Errorf("job %s is %s; stop it first", req.Name, old.phase)
	}
	s.jobs[req.Name] = j
	s.mu.Unlock()

	host := j.host()
	run, checkpoint := host.script("run"), host.script("checkpoint")
	prepare := func(client *ssh.Client) error {
		if req.Run == "" {
			if !host.hasScripts(client) {
				return fmt.Errorf("volume %s has no %s and %s from an earlier job, pass run and checkpoint", req.Name, run, checkpoint)
			}
			return nil
		}

		err := host.writeFile(client, run, req.Run)
		if err != nil {
			return fmt.Errorf("write %s: %w", run, err)
		}
		err = host.writeFile(client, checkpoint, req.Checkpoint)
		if err != nil {
			return fmt.Errorf("write %s: %w", checkpoint, err)
		}
		return nil
	}

	slot, err := s.launchJobSlot(ctx, j, req.VolumeGiB, req.Owner, prepare)
	if err != nil {
		s.mu.Lock()
		if s.jobs[req.Name] == j {
			delete(s.jobs, req.Name)
		}
		s.mu.Unlock()
		return JobView{}, err
	}
	j.event("started on %s (%s in %s)", slot.Name, slot.InstanceType, slot.Zone)

	go s.superviseJob(j, slot)
	return j.view(), nil
}

/**
 * launchJobSlot 开一台挂着 job 盘的 slot, 跑 prepare, 写好 job 的 tag 后起看门狗; 中途失败就删掉机器。
 */
func (s *Service) launchJobSlot(ctx context.Context, j *job, volumeGiB int, owner string, prepare func(*ssh.Client) error) (SlotView, error) {
	spec := j.spec
	// 点名了机型就只有它可选, 避开它等于开不出机器
	if spec.InstanceType == "" {
		spec.ExcludeTypes = j.avoidTypes()
	}
	if owner == "" {
		owner = "job:" + j.name
	}

	slot, err := s.Create(ctx, CreateRequest{
		QuoteRequest: spec,
		TTLMinutes:   120,
		Volume:       j.name,
		VolumeGiB:    volumeGiB,
		Owner:        owner,
		Services:     j.services,
	})
	if err != nil {
		return SlotView{}, err
	}

	err = s.startWatchdog(ctx, j, slot, prepare)
	if err != nil {
		dropErr := s.Drop(ctx, slot.Name)
		if dropErr != nil {
			log.Printf("[Error] job %s: drop %s after a failed start: %v", j.name, slot.Name, dropErr)
		}
		return SlotView{}, fmt.Errorf("job %s on %s: %w", j.name, slot.Name, err)
	}

	j.mu.Lock()
	j.slot = slot.Name
	j.mu.Unlock()
	return slot, nil
}

/**
 * startWatchdog 登录 slot, 跑 prepare, 写好看门狗脚本和盘上的 tag, 用 systemd 把看门狗挂到后台。
 */
func (s *Service) startWatchdog(ctx context.Context, j *job, slot SlotView, prepare func(*ssh.Client) error) error {
	client, err := s.dialSlot(slot)
	if err != nil {
		return fmt.Errorf("ssh: %w", err)
	}
	defer closeConn(client, "ssh to "+slot.Name)

	if prepare != nil {
		err = prepare(client)
		if err != nil {
			return err
		}
	}

	err = s.saveJob(ctx, j)
	if err != nil {
		return err
	}
	return j.host().startWatchdog(client)
}

/**
 * saveJob 把 job 的状态写到它的盘的 tag 上。
 */
func (s *Service) saveJob(ctx context.Context, j *job) error {
	if j.diskID == "" {
		disks, err := s.cloud.ListDisks(ctx, j.region, map[string]string{kindTag: "volume", volumeTag: j.name}, nil)
		if err != nil {
			return err
		}
		if len(disks) != 1 {
			return fmt.Errorf("volume %s has %d disks, expected one", j.name, len(disks))
		}
		j.diskID = disks[0].ID
	}

	j.mu.Lock()
	spec := fmt.Sprintf("cpu=%d;mem=%g;arch=%s;type=%s;zone=%s;protect=%d;irate=%g;os=%s;gpu=%t", j.spec.CPU, j.spec.MemoryGiB, j.spec.Arch, j.spec.InstanceType, j.spec.Zone, spotDuration(j.spec.Protect), j.spec.MaxInterruptionRate, j.spec.OS, j.spec.GPU)
	reason := j.reason
	if len(reason) > 120 {
		reason = reason[:120]
	}
	// 只留一小时内的, 新的在前; tag 值最长 128, 放不下的旧记录丢掉
	var recent []string
	for t, at := range j.reclaimed {
		if time.Since(at) < time.Hour {
			recent = append(recent, t+"@"+strconv.FormatInt(at.Unix(), 10))
		}
	}
	slices.SortFunc(recent, func(a, b string) int {
		_, ta, _ := strings.Cut(a, "@")
		_, tb, _ := strings.Cut(b, "@")
		return strings.Compare(tb, ta)
	})
	avoid := ""
	for _, entry := range recent {
		if len(avoid)+len(entry)+1 > 128 {
			break
		}
		if avoid != "" {
			avoid += ","
		}
		avoid += entry
	}
	tags := map[string]string{
		jobTag:          j.phase,
		jobSpecTag:      spec,
		jobDeadlineTag:  j.deadline.UTC().Format(time.RFC3339),
		jobBudgetTag:    strconv.FormatFloat(j.budget, 'f', -1, 64),
		jobSpentTag:     strconv.FormatFloat(j.spent, 'f', 4, 64),
		jobRotationsTag: strconv.Itoa(j.rotations),
		jobNotifyTag:    j.notify,
		jobReasonTag:    reason,
		jobAvoidTag:     avoid,
		jobHibernateTag: strconv.FormatBool(j.hibernate),
		jobServicesTag:  strings.Join(j.services, ","),
	}
	j.mu.Unlock()

	return s.cloud.TagDisk(ctx, j.region, j.diskID, tags)
}

/**
 * superviseJob 盯着 job 的 slot, 收尾完成就换一台接着跑, 直到 job 停下。slot 为空时先开一台。
 */
func (s *Service) superviseJob(j *job, slot SlotView) {
	ctx := context.Background()
	for {
		if slot.Name == "" {
			next, err := s.relaunchJob(ctx, j)
			if err != nil {
				s.finishJob(ctx, j, SlotView{}, "stalled", err.Error())
				return
			}
			slot = next
		}

		end := s.watchJobSlot(ctx, j, slot)
		j.mu.Lock()
		j.spent += slot.PricePerHour * time.Since(slot.CreatedAt).Hours()
		stopping := j.stopping
		j.mu.Unlock()

		switch end.kind {
		case "exited":
			if end.code == 0 {
				s.finishJob(ctx, j, slot, "done", "")
			} else {
				s.finishJob(ctx, j, slot, "failed", fmt.Sprintf("%s exited %d on %s", j.host().script("run"), end.code, slot.Name))
			}
			return
		case "broken":
			s.finishJob(ctx, j, slot, "failed", end.detail)
			return
		case "checkpointed":
			if end.code != 0 {
				s.finishJob(ctx, j, slot, "failed", fmt.Sprintf("%s exited %d on %s (%s)", j.host().script("checkpoint"), end.code, slot.Name, end.reason))
				return
			}
			j.event("checkpointed on %s for %s in %s s", slot.Name, end.reason, end.detail)
		case "lost":
			j.event("lost %s without a checkpoint: %s", slot.Name, end.detail)
		}
		if end.kind == "lost" || end.reason == "reclaim" {
			j.mu.Lock()
			j.reclaimed[slot.InstanceType] = time.Now()
			j.mu.Unlock()
		}
		if stopping != "" {
			s.finishJob(ctx, j, slot, stopping, "")
			return
		}

		err := s.Drop(ctx, slot.Name)
		if err != nil {
			log.Printf("[Warning] job %s: drop %s: %v", j.name, slot.Name, err)
		}
		j.mu.Lock()
		j.rotations++
		j.slot = ""
		j.mu.Unlock()
		slot = SlotView{}

		if end.reason == "drill" {
			next, err := s.relaunchJob(ctx, j)
			if err != nil {
				s.finishJob(ctx, j, SlotView{}, "stalled", err.Error())
				return
			}
			slot = next
			j.mu.Lock()
			j.phase = "running"
			j.mu.Unlock()
			j.event("drill passed: checkpoint took %s s, resumed on %s", end.detail, slot.Name)
			err = s.saveJob(ctx, j)
			if err != nil {
				log.Printf("[Warning] job %s: save state: %v", j.name, err)
			}
		}
	}
}

/**
 * relaunchJob 换一台 slot 挂上 job 的盘接着跑, 盘还在原可用区就只能开在那里; 试三次都不行就交给会话。
 */
func (s *Service) relaunchJob(ctx context.Context, j *job) (SlotView, error) {
	// 被回收的机器上的盘要过一会儿才卸下来
	if j.diskID != "" {
		err := s.waitDisk(ctx, j.region, j.diskID, "Available")
		if err != nil {
			return SlotView{}, err
		}
	}

	var lastErr error
	for attempt := 1; attempt <= 3; attempt++ {
		slot, err := s.launchJobSlot(ctx, j, 0, "", nil)
		if err == nil {
			j.event("resumed on %s (%s in %s)", slot.Name, slot.InstanceType, slot.Zone)
			return slot, nil
		}
		lastErr = err
		j.event("relaunch attempt %d failed: %v", attempt, err)
		time.Sleep(20 * time.Second)
	}
	return SlotView{}, lastErr
}

/**
 * watchJobSlot 每 5 秒读一次看门狗的状态, 到该收尾的时候发请求, 直到这台 slot 上的这一段结束。
 */
func (s *Service) watchJobSlot(ctx context.Context, j *job, slot SlotView) jobEnd {
	var client *ssh.Client
	defer func() {
		if client != nil {
			closeConn(client, "ssh to "+slot.Name)
		}
	}()

	host := j.host()
	requested := ""
	var failingSince, idleSince, runStarted time.Time
	for {
		time.Sleep(5 * time.Second)

		var status string
		var alive bool
		var err error
		if client == nil {
			client, err = s.dialSlot(slot)
		}
		if err == nil {
			status, alive, err = host.status(client)
		}
		if err != nil {
			if client != nil {
				closeConn(client, "ssh to "+slot.Name)
				client = nil
			}
			if failingSince.IsZero() {
				failingSince = time.Now()
			}
			_, findErr := s.find(ctx, slot.Name)
			if findErr != nil {
				return jobEnd{kind: "lost", detail: "the slot is gone (" + err.Error() + ")"}
			}
			if time.Since(failingSince) > 3*time.Minute {
				return jobEnd{kind: "lost", detail: "ssh failing for 3 minutes: " + err.Error()}
			}
			continue
		}
		failingSince = time.Time{}

		// 不带保护期的 slot 不会主动换, 开机时定的释放时间一到云就直接删机, 来不及收尾
		if time.Until(slot.ReleaseAt) < time.Hour {
			extended, err := s.Extend(ctx, slot.Name, 120)
			if err != nil {
				log.Printf("[Warning] job %s: extend %s: %v", j.name, slot.Name, err)
			} else {
				slot.ReleaseAt = extended.ReleaseAt
				j.event("extended %s until %s", slot.Name, extended.ReleaseAt.UTC().Format("15:04"))
			}
		}

		// 看门狗写的是 running <开始时间>, exited <退出码>, checkpointed <退出码> <原因> <秒数>
		fields := append(strings.Fields(status), "", "", "", "")
		switch fields[0] {
		case "exited":
			code, err := strconv.Atoi(fields[1])
			if err == nil {
				return jobEnd{kind: "exited", code: code}
			}
		case "checkpointed":
			code, err := strconv.Atoi(fields[1])
			if err == nil && fields[3] != "" {
				return jobEnd{kind: "checkpointed", code: code, reason: fields[2], detail: fields[3]}
			}
		case "running":
			unix, err := strconv.ParseInt(fields[1], 10, 64)
			if err == nil {
				runStarted = time.Unix(unix, 0)
			}
		}

		// 还没写出结局, 看门狗却不在跑了
		if !alive {
			if idleSince.IsZero() {
				idleSince = time.Now()
			}
			if time.Since(idleSince) > 30*time.Second {
				return jobEnd{kind: "broken", detail: fmt.Sprintf("watchdog on %s stopped without a result (status %q)", slot.Name, status)}
			}
		} else {
			idleSince = time.Time{}
		}

		if requested != "" {
			continue
		}
		reason := s.checkpointReason(j, slot, runStarted)
		if reason == "" {
			continue
		}
		err = host.requestCheckpoint(client, reason)
		if err != nil {
			log.Printf("[Warning] job %s: request checkpoint on %s: %v", j.name, slot.Name, err)
			continue
		}
		requested = reason
		j.event("asked %s to checkpoint for %s", slot.Name, reason)
	}
}

/**
 * checkpointReason 判断这台 slot 现在该不该收尾, 返回原因, 不该时为空。
 */
func (s *Service) checkpointReason(j *job, slot SlotView, runStarted time.Time) string {
	j.mu.Lock()
	defer j.mu.Unlock()

	if j.stopping == "" && time.Now().After(j.deadline) {
		j.stopping = "deadline"
	}
	current := slot.PricePerHour * time.Since(slot.CreatedAt).Hours()
	if j.stopping == "" && j.spent+current >= j.budget {
		j.stopping = "over_budget"
	}
	if j.stopping != "" {
		return j.stopping
	}

	if j.phase == "drilling" && !runStarted.IsZero() && time.Since(runStarted) >= 90*time.Second {
		return "drill"
	}
	// 保护期快到时主动换, 不等回收
	if !slot.ProtectedUntil.IsZero() && time.Until(slot.ProtectedUntil) < 10*time.Minute {
		return "rotate"
	}
	return ""
}

/**
 * finishJob 让 job 停在 phase: 读出最后的日志, 删掉 slot, 记到盘的 tag 上, 发敲敲通知会话。
 */
func (s *Service) finishJob(ctx context.Context, j *job, slot SlotView, phase, reason string) {
	logTail := ""
	if slot.Name != "" {
		logTail = s.jobLog(slot)
		err := s.Drop(ctx, slot.Name)
		if err != nil {
			log.Printf("[Error] job %s: drop %s: %v", j.name, slot.Name, err)
		}
	}

	j.mu.Lock()
	j.phase = phase
	j.reason = reason
	j.slot = ""
	j.mu.Unlock()
	j.event("%s %s", phase, reason)

	err := s.saveJob(ctx, j)
	if err != nil {
		log.Printf("[Error] job %s: save state: %v", j.name, err)
	}

	// 冬眠后云盘连同 job 的 tag 一起删掉, 这个 job 只在敲敲的帖子里留下记录
	hibernated := false
	if j.hibernate {
		_, err = s.Hibernate(ctx, j.name)
		if err != nil {
			log.Printf("[Error] job %s: hibernate the volume: %v", j.name, err)
			j.event("hibernate failed: %v", err)
		} else {
			hibernated = true
			j.event("volume hibernating")
		}
	}

	view := j.view()
	summary := fmt.Sprintf("gleaner job %s is %s after %d rotations, spent %.4f CNY", j.name, phase, view.Rotations, view.Spent)
	if reason != "" {
		summary += ": " + reason
	}
	switch {
	case hibernated:
		summary += ". The volume is hibernating into a snapshot; start_job again (without run to reuse the scripts) restores it in the cheapest zone of " + j.region + "."
	case phase == "stalled":
		summary += ". The volume stays in its zone; move it or start_job again without run to resume."
	}
	if len(summary) > 480 {
		summary = summary[:480]
	}
	body := "events:\n" + strings.Join(view.Events, "\n")
	if logTail != "" {
		body += "\n\nlast lines of run.log:\n" + logTail
	}

	err = s.postBoard(ctx, j.notify, summary, body)
	if err != nil {
		log.Printf("[Error] job %s: notify %s: %v", j.name, j.notify, err)
	}
}

/**
 * jobLog 读 slot 上 run.log 的最后 40 行, 读不到时为空。
 */
func (s *Service) jobLog(slot SlotView) string {
	client, err := s.dialSlot(slot)
	if err != nil {
		log.Printf("[Warning] read job log on %s: %v", slot.Name, err)
		return ""
	}
	defer closeConn(client, "ssh to "+slot.Name)

	out, err := hostFor(slot.OS).logTail(client)
	if err != nil {
		log.Printf("[Warning] read job log on %s: %v", slot.Name, err)
		return ""
	}
	// 脚本可能把被清零的文件原样打进日志, 带 NUL 的正文发不上敲敲
	return strings.ReplaceAll(strings.ToValidUTF8(out, "?"), "\x00", "")
}

/**
 * StopJob 让 job 收尾后停下; 已经停着 (比如 stalled) 的直接记成 stopped。
 */
func (s *Service) StopJob(ctx context.Context, name string) (JobView, error) {
	s.mu.Lock()
	j, ok := s.jobs[name]
	s.mu.Unlock()
	if !ok {
		return JobView{}, fmt.Errorf("job %s is not known to this gleaner", name)
	}

	j.mu.Lock()
	active := j.active()
	if active {
		j.stopping = "stopped"
	} else {
		j.phase = "stopped"
	}
	j.mu.Unlock()

	if active {
		j.event("stop requested")
		return j.view(), nil
	}
	err := s.saveJob(ctx, j)
	return j.view(), err
}

/**
 * ListJobs 列出所有带 job 状态的盘, 当前进程里管着的用内存里的状态。
 */
func (s *Service) ListJobs(ctx context.Context) ([]JobView, error) {
	views := map[string]JobView{}
	for _, region := range s.cfg.Regions {
		disks, err := s.cloud.ListDisks(ctx, region, map[string]string{kindTag: "volume"}, nil)
		if err != nil {
			return nil, err
		}
		for _, disk := range disks {
			if disk.Tags[jobTag] == "" {
				continue
			}
			views[disk.Tags[volumeTag]] = jobFromDisk(region, disk.ID, disk.Tags).view()
		}
	}

	s.mu.Lock()
	for name, j := range s.jobs {
		views[name] = j.view()
	}
	s.mu.Unlock()

	list := []JobView{}
	for _, name := range slices.Sorted(maps.Keys(views)) {
		list = append(list, views[name])
	}
	return list, nil
}

/**
 * JobStatus 返回一个 job, slot 活着时带上 run.log 的最后几十行。
 */
func (s *Service) JobStatus(ctx context.Context, name string) (JobView, error) {
	jobs, err := s.ListJobs(ctx)
	if err != nil {
		return JobView{}, err
	}
	idx := slices.IndexFunc(jobs, func(v JobView) bool { return v.Name == name })
	if idx < 0 {
		return JobView{}, fmt.Errorf("job %s not found", name)
	}
	view := jobs[idx]

	if view.Slot != "" {
		slot, err := s.find(ctx, view.Slot)
		if err == nil {
			view.Log = s.jobLog(toView(slot))
		}
	}
	return view, nil
}

/**
 * ResumeJobs 在 gleaner 启动时接着管上次没停下的 job。
 */
func (s *Service) ResumeJobs(ctx context.Context) {
	for _, region := range s.cfg.Regions {
		disks, err := s.cloud.ListDisks(ctx, region, map[string]string{kindTag: "volume"}, nil)
		if err != nil {
			log.Printf("[Error] resume jobs in %s: %v", region, err)
			continue
		}
		for _, disk := range disks {
			j := jobFromDisk(region, disk.ID, disk.Tags)
			if !j.active() {
				continue
			}

			slots, err := s.cloud.ListSlots(ctx, region, map[string]string{kindTag: "slot", volumeTag: j.name})
			if err != nil {
				log.Printf("[Error] resume job %s: %v", j.name, err)
				continue
			}
			slot := SlotView{}
			if len(slots) > 0 {
				slot = toView(slots[0])
				j.slot = slot.Name
			}

			s.mu.Lock()
			s.jobs[j.name] = j
			s.mu.Unlock()
			j.event("resumed supervision after a gleaner restart, slot %q", slot.Name)
			go s.superviseJob(j, slot)
		}
	}
}

/**
 * jobFromDisk 从盘的 tag 还原 job。
 */
func jobFromDisk(region, diskID string, tags map[string]string) *job {
	j := &job{
		name:      tags[volumeTag],
		region:    region,
		diskID:    diskID,
		phase:     tags[jobTag],
		reason:    tags[jobReasonTag],
		notify:    tags[jobNotifyTag],
		reclaimed: map[string]time.Time{},
		spec:      QuoteRequest{Region: region, Protect: true},
	}
	// tag 都是 saveJob 写的, 解析不了就是零值
	j.deadline, _ = time.Parse(time.RFC3339, tags[jobDeadlineTag])
	j.budget, _ = strconv.ParseFloat(tags[jobBudgetTag], 64)
	j.spent, _ = strconv.ParseFloat(tags[jobSpentTag], 64)
	j.rotations, _ = strconv.Atoi(tags[jobRotationsTag])

	for _, field := range strings.Split(tags[jobSpecTag], ";") {
		key, value, _ := strings.Cut(field, "=")
		switch key {
		case "cpu":
			j.spec.CPU, _ = strconv.Atoi(value)
		case "mem":
			j.spec.MemoryGiB, _ = strconv.ParseFloat(value, 64)
		case "arch":
			j.spec.Arch = value
		case "type":
			j.spec.InstanceType = value
		case "zone":
			j.spec.Zone = value
		// 早先的 job 没有这一项, 都是带保护期的
		case "protect":
			j.spec.Protect = value != "0"
		case "irate":
			j.spec.MaxInterruptionRate, _ = strconv.ParseFloat(value, 64)
		case "os":
			j.spec.OS = value
		case "gpu":
			j.spec.GPU = value == "true"
		}
	}
	// 早先的 job 都是 Linux
	if j.spec.OS == "" {
		j.spec.OS = "linux"
	}
	j.hibernate = tags[jobHibernateTag] == "true"
	if tags[jobServicesTag] != "" {
		j.services = strings.Split(tags[jobServicesTag], ",")
	}
	for _, entry := range strings.Split(tags[jobAvoidTag], ",") {
		instanceType, at, ok := strings.Cut(entry, "@")
		if !ok {
			continue
		}
		unix, _ := strconv.ParseInt(at, 10, 64)
		j.reclaimed[instanceType] = time.Unix(unix, 0)
	}
	return j
}

// 看门狗跑在 slot 上: 跑 run.sh, 收到回收通知或 gleaner 的收尾请求时先跑 checkpoint.sh 再杀掉 run.sh
const watchdogScript = `#!/bin/bash
dir=/work/.gleaner
cd /work
printf '\n== %s %s\n' "$(hostname)" "$(date -u +%FT%TZ)" >> $dir/run.log
echo "running $(date +%s)" > $dir/status
# 后台起的命令 SIGINT/SIGQUIT 被 bash 设成忽略, SIGPIPE 被 systemd 设成忽略, 会一路继承到 make; 恢复默认, checkpoint.sh 才打断得了
env --default-signal setsid bash $dir/run.sh >> $dir/run.log 2>&1 < /dev/null &
pid=$!

reason=""
while kill -0 $pid 2>/dev/null; do
  token=$(curl -sf -m 2 -X PUT -H 'X-aliyun-ecs-metadata-token-ttl-seconds: 60' http://100.100.100.200/latest/api/token)
  if curl -sf -m 2 -H "X-aliyun-ecs-metadata-token: $token" http://100.100.100.200/latest/meta-data/instance/spot/termination-time >/dev/null; then
    reason=reclaim
    break
  fi
  if [ -f $dir/checkpoint.request ]; then
    reason=$(cat $dir/checkpoint.request)
    break
  fi
  sleep 2
done

if [ -z "$reason" ]; then
  wait $pid
  code=$?
  sync
  echo "exited $code" > $dir/status
  sync
  exit 0
fi

echo "checkpointing $reason" > $dir/status
start=$(date +%s)
printf '\n== %s checkpoint for %s %s\n' "$(hostname)" "$reason" "$(date -u +%FT%TZ)" >> $dir/checkpoint.log
timeout 170 bash $dir/checkpoint.sh >> $dir/checkpoint.log 2>&1 < /dev/null
code=$?
kill -TERM -- -$pid 2>/dev/null
sleep 3
kill -KILL -- -$pid 2>/dev/null
sync
echo "checkpointed $code $reason $(( $(date +%s) - start ))" > $dir/status
sync
`
