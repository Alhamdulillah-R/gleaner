package spot

import (
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/Alhamdulillah-R/gleaner/cloud/alicloud"
)

/**
 * VolumeView 是返回给调用方的一块持久盘。
 */
type VolumeView struct {
	Name   string `json:"name"`
	Region string `json:"region"`
	// attached 挂在 slot 上, idle 闲置的云盘, hibernating 正在转快照, hibernated 只剩快照, moving 快照正在复制到 moving_to
	State    string `json:"state"`
	MovingTo string `json:"moving_to,omitempty"`
	// 格式化它的系统: linux 是 ext4 挂在 /work, windows 是 NTFS 挂在 W:, 只能挂回同一种系统
	OS      string `json:"os"`
	Zone    string `json:"zone,omitempty"`
	SizeGiB int    `json:"size_gib"`
	DiskID  string `json:"disk_id,omitempty"`
	// 当前挂着它的 slot 实例
	InstanceID string `json:"instance_id,omitempty"`
	SnapshotID string `json:"snapshot_id,omitempty"`
	// 快照进度 0~100, 只在 hibernating 时有意义
	Progress    int       `json:"progress,omitempty"`
	IdleSince   time.Time `json:"idle_since,omitzero"`
	HibernateAt time.Time `json:"hibernate_at,omitzero"`
}

// 一块持久盘在一个地域里的云盘和快照
type volume struct {
	name      string
	region    string
	disks     []alicloud.Disk
	snapshots []alicloud.Snapshot
	// 正在复制到 movingTo 地域的快照, 做完以后才算这个地域的
	moving   *alicloud.Snapshot
	movingTo string
}

func (s *Service) volumeLock(name string) *sync.Mutex {
	s.mu.Lock()
	defer s.mu.Unlock()

	lock, ok := s.volumeLocks[name]
	if !ok {
		lock = &sync.Mutex{}
		s.volumeLocks[name] = lock
	}
	return lock
}

/**
 * volumes 按名字汇总所有地域里带 volume tag 的云盘和快照。
 */
func (s *Service) volumes(ctx context.Context) (map[string]*volume, error) {
	vols := map[string]*volume{}
	get := func(name, region string) (*volume, error) {
		v, ok := vols[name]
		if !ok {
			v = &volume{name: name, region: region}
			vols[name] = v
		}
		if v.region != region {
			return nil, fmt.Errorf("volume %s exists in both %s and %s", name, v.region, region)
		}
		return v, nil
	}

	for _, region := range s.cfg.Regions {
		disks, err := s.cloud.ListDisks(ctx, region, map[string]string{kindTag: "volume"}, nil)
		if err != nil {
			return nil, err
		}
		for _, disk := range disks {
			v, err := get(disk.Tags[volumeTag], region)
			if err != nil {
				return nil, err
			}
			v.disks = append(v.disks, disk)
		}

		snaps, err := s.cloud.ListSnapshots(ctx, region, map[string]string{kindTag: "volume"})
		if err != nil {
			return nil, err
		}
		for _, snap := range snaps {
			v, err := get(snap.Tags[volumeTag], region)
			if err != nil {
				return nil, err
			}
			v.snapshots = append(v.snapshots, snap)
		}
	}

	// 复制中的快照另记, 源地域的快照还在, 不能算成两个地域都有
	for _, region := range s.cfg.Regions {
		snaps, err := s.cloud.ListSnapshots(ctx, region, map[string]string{kindTag: "volume-move"})
		if err != nil {
			return nil, err
		}
		for _, snap := range snaps {
			name := snap.Tags[volumeTag]
			v, ok := vols[name]
			if !ok {
				v = &volume{name: name, region: region}
				vols[name] = v
			}
			if v.moving != nil {
				return nil, fmt.Errorf("volume %s is moving to both %s and %s", name, v.movingTo, region)
			}
			v.moving = &snap
			v.movingTo = region
		}
	}

	for _, v := range vols {
		if len(v.disks) > 1 {
			return nil, fmt.Errorf("volume %s has %d disks, expected at most one", v.name, len(v.disks))
		}
		slices.SortFunc(v.snapshots, func(a, b alicloud.Snapshot) int {
			return b.CreatedAt.Compare(a.CreatedAt)
		})
	}
	return vols, nil
}

/**
 * latestSnapshot 返回持久盘最新一份做完的快照。
 */
func (v *volume) latestSnapshot() (alicloud.Snapshot, bool) {
	for _, snap := range v.snapshots {
		if snap.Status == "accomplished" {
			return snap, true
		}
	}
	return alicloud.Snapshot{}, false
}

/**
 * os 返回格式化这块盘的系统, 早于 Windows 支持建的盘没有 tag, 都是 linux。
 */
func (v *volume) os() string {
	tags := map[string]string{}
	if len(v.disks) > 0 {
		tags = v.disks[0].Tags
	} else if len(v.snapshots) > 0 {
		tags = v.snapshots[0].Tags
	} else if v.moving != nil {
		tags = v.moving.Tags
	}

	if tags[osTag] == "windows" {
		return "windows"
	}
	return "linux"
}

/**
 * view 算出持久盘当前的状态。
 */
func (s *Service) view(v *volume) VolumeView {
	view := VolumeView{Name: v.name, Region: v.region, OS: v.os()}

	if v.moving != nil {
		view.State = "moving"
		view.MovingTo = v.movingTo
		view.SnapshotID = v.moving.ID
		view.SizeGiB = v.moving.SourceGiB
		view.Progress = v.moving.Progress
		return view
	}

	if len(v.disks) == 0 {
		snap, _ := v.latestSnapshot()
		view.State = "hibernated"
		view.SnapshotID = snap.ID
		view.SizeGiB = snap.SourceGiB
		return view
	}

	disk := v.disks[0]
	view.Zone = disk.Zone
	view.SizeGiB = disk.SizeGiB
	view.DiskID = disk.ID
	view.InstanceID = disk.InstanceID
	if disk.Status != "Available" {
		view.State = "attached"
		return view
	}

	view.State = "idle"
	view.IdleSince = idleSince(disk)
	view.HibernateAt = view.IdleSince.Add(time.Duration(s.cfg.HibernateAfterHours) * time.Hour)
	for _, snap := range v.snapshots {
		if snap.SourceDiskID == disk.ID && snap.Status == "progressing" {
			view.State = "hibernating"
			view.SnapshotID = snap.ID
			view.Progress = snap.Progress
		}
	}
	return view
}

func idleSince(disk alicloud.Disk) time.Time {
	if disk.DetachedAt.IsZero() {
		return disk.CreatedAt
	}
	return disk.DetachedAt
}

/**
 * ListVolumes 列出所有持久盘。
 */
func (s *Service) ListVolumes(ctx context.Context) ([]VolumeView, error) {
	vols, err := s.volumes(ctx)
	if err != nil {
		return nil, err
	}

	views := []VolumeView{}
	for _, name := range slices.Sorted(maps.Keys(vols)) {
		views = append(views, s.view(vols[name]))
	}
	return views, nil
}

/**
 * prepareVolume 给要挂盘的 slot 选机型和可用区, 盘不在云盘形态时新建或从快照恢复, 返回报价和盘 ID。
 */
func (s *Service) prepareVolume(ctx context.Context, name string, req CreateRequest) (Quote, string, error) {
	vols, err := s.volumes(ctx)
	if err != nil {
		return Quote{}, "", err
	}

	qr := req.QuoteRequest
	qr.Volume = true

	v, exists := vols[req.Volume]
	if exists && v.moving != nil {
		return Quote{}, "", fmt.Errorf("volume %s is still moving to %s (%d%%)", req.Volume, v.movingTo, v.moving.Progress)
	}
	if exists && v.region != req.Region {
		return Quote{}, "", fmt.Errorf("volume %s lives in %s, not %s", req.Volume, v.region, req.Region)
	}
	osName := req.OS
	if osName == "" {
		osName = "linux"
	}
	if exists && v.os() != osName {
		return Quote{}, "", fmt.Errorf("volume %s was formatted by %s, open it with os=%s", req.Volume, v.os(), v.os())
	}

	// 云盘还在: 只能开在它的可用区
	if exists && len(v.disks) > 0 {
		disk := v.disks[0]
		if disk.Status != "Available" {
			return Quote{}, "", fmt.Errorf("volume %s is %s on instance %s; drop that slot first", req.Volume, disk.Status, disk.InstanceID)
		}

		if req.Zone != "" && req.Zone != disk.Zone {
			return Quote{}, "", fmt.Errorf("volume %s is a disk in %s; hibernate it to launch in %s", req.Volume, disk.Zone, req.Zone)
		}
		qr.Zone = disk.Zone
		quotes, err := s.Quote(ctx, qr)
		if err != nil {
			return Quote{}, "", fmt.Errorf("volume %s is in %s: %w", req.Volume, disk.Zone, err)
		}
		return quotes[0], disk.ID, nil
	}

	// 冬眠或新建: 先挑最便宜的可用区, 再在那里建盘
	snapshotID := ""
	size := req.VolumeGiB
	if exists {
		snap, ok := v.latestSnapshot()
		if !ok {
			return Quote{}, "", fmt.Errorf("volume %s has no disk and no finished snapshot", req.Volume)
		}
		snapshotID = snap.ID
		size = snap.SourceGiB
	}
	if !exists && size < 20 {
		return Quote{}, "", fmt.Errorf("volume %s does not exist; pass volume_gib (at least 20) to create it", req.Volume)
	}

	quotes, err := s.Quote(ctx, qr)
	if err != nil {
		return Quote{}, "", err
	}
	quote := quotes[0]

	tags := map[string]string{kindTag: "volume", volumeTag: req.Volume, osTag: osName}
	diskID, err := s.cloud.CreateDisk(ctx, req.Region, quote.Zone, s.cfg.VolumeCategory, size, snapshotID, req.Volume, tags)
	if err != nil {
		return Quote{}, "", err
	}
	log.Printf("[Info] volume %s: disk %s created in %s for %s (snapshot %q, %d GiB)", req.Volume, diskID, quote.Zone, name, snapshotID, size)

	err = s.waitDisk(ctx, req.Region, diskID, "Available")
	if err != nil {
		return Quote{}, "", err
	}
	return quote, diskID, nil
}

/**
 * waitDisk 等云盘进入某个状态。
 */
func (s *Service) waitDisk(ctx context.Context, region, diskID, status string) error {
	err := poll(ctx, 3*time.Second, 5*time.Minute, func() (bool, error) {
		disks, err := s.cloud.ListDisks(ctx, region, nil, []string{diskID})
		if err != nil {
			return false, err
		}
		if len(disks) == 0 {
			return false, fmt.Errorf("disk %s disappeared", diskID)
		}
		return disks[0].Status == status, nil
	})
	if err != nil {
		return fmt.Errorf("wait disk %s %s: %w", diskID, status, err)
	}
	return nil
}

/**
 * DeleteVolume 删掉持久盘的云盘和所有快照, 挂着的不删。
 */
func (s *Service) DeleteVolume(ctx context.Context, name string) error {
	lock := s.volumeLock(name)
	lock.Lock()
	defer lock.Unlock()

	vols, err := s.volumes(ctx)
	if err != nil {
		return err
	}
	v, ok := vols[name]
	if !ok {
		return fmt.Errorf("volume %s not found", name)
	}

	for _, disk := range v.disks {
		if disk.Status != "Available" {
			return fmt.Errorf("volume %s is %s on instance %s; drop that slot first", name, disk.Status, disk.InstanceID)
		}
	}

	var errs []error
	for _, disk := range v.disks {
		errs = append(errs, s.cloud.DeleteDisk(ctx, v.region, disk.ID))
	}
	for _, snap := range v.snapshots {
		errs = append(errs, s.cloud.DeleteSnapshot(ctx, v.region, snap.ID))
	}
	if v.moving != nil {
		errs = append(errs, s.cloud.DeleteSnapshot(ctx, v.movingTo, v.moving.ID))
	}
	err = errors.Join(errs...)
	if err != nil {
		return err
	}
	log.Printf("[Info] volume %s deleted", name)
	return nil
}

/**
 * Hibernate 立刻让一块闲置的持久盘开始转快照, 快照做完后由后台删掉云盘。
 */
func (s *Service) Hibernate(ctx context.Context, name string) (VolumeView, error) {
	lock := s.volumeLock(name)
	lock.Lock()
	defer lock.Unlock()

	vols, err := s.volumes(ctx)
	if err != nil {
		return VolumeView{}, err
	}
	v, ok := vols[name]
	if !ok {
		return VolumeView{}, fmt.Errorf("volume %s not found", name)
	}

	err = s.stepHibernate(ctx, v, true)
	if err != nil {
		return VolumeView{}, err
	}

	vols, err = s.volumes(ctx)
	if err != nil {
		return VolumeView{}, err
	}
	v, ok = vols[name]
	if !ok {
		return VolumeView{}, fmt.Errorf("volume %s disappeared", name)
	}
	return s.view(v), nil
}

/**
 * RunHibernator 每 2 分钟检查一遍, 把闲置太久的持久盘转成快照, 收尾做完的跨地域复制。
 */
func (s *Service) RunHibernator(ctx context.Context) {
	for {
		vols, err := s.volumes(ctx)
		if err != nil {
			log.Printf("[Error] hibernator: %v", err)
		}

		for _, name := range slices.Sorted(maps.Keys(vols)) {
			lock := s.volumeLock(name)
			lock.Lock()
			err = s.stepHibernate(ctx, vols[name], false)
			if err == nil {
				err = s.stepMove(ctx, vols[name])
			}
			lock.Unlock()
			if err != nil {
				log.Printf("[Error] hibernator: volume %s: %v", name, err)
			}
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * time.Minute):
		}
	}
}

/**
 * stepHibernate 往冬眠推进一步: 没快照就打快照, 快照做完就删云盘和旧快照; force 时不看闲置多久。
 */
func (s *Service) stepHibernate(ctx context.Context, v *volume, force bool) error {
	if len(v.disks) == 0 {
		return nil
	}

	// 拿锁前列出来的状态可能已经过时, 盘和快照都重新查
	disks, err := s.cloud.ListDisks(ctx, v.region, nil, []string{v.disks[0].ID})
	if err != nil {
		return err
	}
	if len(disks) == 0 {
		return nil
	}
	disk := disks[0]
	if disk.Status != "Available" {
		if force {
			return fmt.Errorf("volume %s is %s on instance %s; drop that slot first", v.name, disk.Status, disk.InstanceID)
		}
		return nil
	}

	since := idleSince(disk)
	snaps, err := s.cloud.ListSnapshots(ctx, v.region, map[string]string{kindTag: "volume", volumeTag: v.name})
	if err != nil {
		return err
	}

	// 只认这次闲置以后打的快照
	var current *alicloud.Snapshot
	for i, snap := range snaps {
		if snap.SourceDiskID == disk.ID && !snap.CreatedAt.Before(since) {
			current = &snaps[i]
			break
		}
	}

	// 闲置够久才开始打快照; 调用方要求冬眠时已经打上的, 不管闲置多久都接着收尾
	if current == nil {
		if !force && time.Since(since) < time.Duration(s.cfg.HibernateAfterHours)*time.Hour {
			return nil
		}
		id, err := s.cloud.CreateSnapshot(ctx, v.region, disk.ID, v.name, map[string]string{kindTag: "volume", volumeTag: v.name, osTag: v.os()})
		if err != nil {
			return err
		}
		log.Printf("[Info] volume %s: hibernating, snapshot %s of %s started", v.name, id, disk.ID)
		return nil
	}

	switch current.Status {
	case "progressing":
		return nil
	case "failed":
		log.Printf("[Warning] volume %s: snapshot %s failed, deleting it to retry", v.name, current.ID)
		return s.cloud.DeleteSnapshot(ctx, v.region, current.ID)
	}

	err = s.cloud.DeleteDisk(ctx, v.region, disk.ID)
	if err != nil {
		return err
	}
	for _, snap := range snaps {
		if snap.ID == current.ID {
			continue
		}
		err = s.cloud.DeleteSnapshot(ctx, v.region, snap.ID)
		if err != nil {
			return err
		}
	}
	log.Printf("[Info] volume %s: hibernated into snapshot %s, disk %s deleted", v.name, current.ID, disk.ID)
	return nil
}

/**
 * MoveVolume 把冬眠的持久盘的快照复制到另一个地域, 复制完由后台改归属并删掉源地域的快照。
 */
func (s *Service) MoveVolume(ctx context.Context, name, region string) (VolumeView, error) {
	region, err := s.region(region)
	if err != nil {
		return VolumeView{}, err
	}

	lock := s.volumeLock(name)
	lock.Lock()
	defer lock.Unlock()

	vols, err := s.volumes(ctx)
	if err != nil {
		return VolumeView{}, err
	}
	v, ok := vols[name]
	if !ok {
		return VolumeView{}, fmt.Errorf("volume %s not found", name)
	}
	if v.moving != nil {
		return VolumeView{}, fmt.Errorf("volume %s is already moving to %s", name, v.movingTo)
	}
	if v.region == region {
		return VolumeView{}, fmt.Errorf("volume %s is already in %s", name, region)
	}
	if len(v.disks) > 0 {
		return VolumeView{}, fmt.Errorf("volume %s is still a disk; hibernate it first", name)
	}
	snap, ok := v.latestSnapshot()
	if !ok {
		return VolumeView{}, fmt.Errorf("volume %s has no finished snapshot", name)
	}

	id, err := s.cloud.CopySnapshot(ctx, v.region, snap.ID, region, name, map[string]string{kindTag: "volume-move", volumeTag: name, osTag: v.os()})
	if err != nil {
		return VolumeView{}, err
	}
	log.Printf("[Info] volume %s: moving %s from %s to %s as %s", name, snap.ID, v.region, region, id)

	view := VolumeView{
		Name:       name,
		Region:     v.region,
		State:      "moving",
		MovingTo:   region,
		SnapshotID: id,
		SizeGiB:    snap.SourceGiB,
	}
	return view, nil
}

/**
 * stepMove 收尾跨地域复制: 复制完就删源地域的快照, 再把新快照改成这个地域的持久盘。
 */
func (s *Service) stepMove(ctx context.Context, v *volume) error {
	if v.moving == nil {
		return nil
	}

	switch v.moving.Status {
	case "progressing":
		return nil
	case "failed":
		log.Printf("[Warning] volume %s: copy %s to %s failed, deleting it", v.name, v.moving.ID, v.movingTo)
		return s.cloud.DeleteSnapshot(ctx, v.movingTo, v.moving.ID)
	}

	// 先删源再改 tag, 中途失败下一轮还认得出这是复制完没收尾的
	if v.region != v.movingTo {
		for _, snap := range v.snapshots {
			err := s.cloud.DeleteSnapshot(ctx, v.region, snap.ID)
			if err != nil {
				return err
			}
		}
	}

	err := s.cloud.TagSnapshot(ctx, v.movingTo, v.moving.ID, map[string]string{kindTag: "volume"})
	if err != nil {
		return err
	}
	log.Printf("[Info] volume %s: moved to %s as snapshot %s", v.name, v.movingTo, v.moving.ID)
	return nil
}
