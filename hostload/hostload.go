package hostload

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/Alhamdulillah-R/gleaner/wire"
)

/**
 * Meter 读 /proc 算两次采样之间的 CPU 占用、网卡收发速率和当前内存占用, 只能在 linux 上用。
 */
type Meter struct {
	busy  uint64
	total uint64
	rx    uint64
	tx    uint64
	at    time.Time
}

/**
 * Sample 返回上次调用以来的整机负载, 第一次调用只记基准, 返回 nil。
 */
func (m *Meter) Sample() (*wire.MachineLoad, error) {
	busy, total, err := readCPU()
	if err != nil {
		return nil, err
	}
	usedGiB, totalGiB, err := readMemory()
	if err != nil {
		return nil, err
	}
	rx, tx, err := readNet()
	if err != nil {
		return nil, err
	}
	now := time.Now()

	prevBusy, prevTotal, prevRx, prevTx, prevAt := m.busy, m.total, m.rx, m.tx, m.at
	m.busy, m.total, m.rx, m.tx, m.at = busy, total, rx, tx, now
	if prevTotal == 0 || total <= prevTotal {
		return nil, nil
	}

	load := &wire.MachineLoad{
		CPUPercent:     100 * float64(busy-prevBusy) / float64(total-prevTotal),
		MemoryUsedGiB:  usedGiB,
		MemoryTotalGiB: totalGiB,
	}
	// 网卡计数器重置 (比如网卡重建) 时这一段不报速率
	seconds := now.Sub(prevAt).Seconds()
	if seconds > 0 && rx >= prevRx && tx >= prevTx {
		load.NetRxMbps = float64(rx-prevRx) * 8 / seconds / 1e6
		load.NetTxMbps = float64(tx-prevTx) * 8 / seconds / 1e6
	}
	return load, nil
}

/**
 * readCPU 读 /proc/stat 第一行, 返回忙的和总的 jiffies。
 */
func readCPU() (uint64, uint64, error) {
	f, err := os.Open("/proc/stat")
	if err != nil {
		return 0, 0, fmt.Errorf("hostload: read cpu: %w", err)
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	if !sc.Scan() {
		return 0, 0, fmt.Errorf("hostload: /proc/stat is empty")
	}
	fields := strings.Fields(sc.Text())
	if len(fields) < 5 || fields[0] != "cpu" {
		return 0, 0, fmt.Errorf("hostload: unexpected /proc/stat line %q", sc.Text())
	}

	var total, idle uint64
	for i, f := range fields[1:] {
		v, err := strconv.ParseUint(f, 10, 64)
		if err != nil {
			return 0, 0, fmt.Errorf("hostload: parse /proc/stat: %w", err)
		}
		// guest 和 guest_nice 已经算在 user 和 nice 里
		if i >= 8 {
			break
		}
		total += v
		// idle 和 iowait
		if i == 3 || i == 4 {
			idle += v
		}
	}
	return total - idle, total, nil
}

/**
 * readMemory 读 /proc/meminfo, 已用 = MemTotal - MemAvailable。
 */
func readMemory() (float64, float64, error) {
	f, err := os.Open("/proc/meminfo")
	if err != nil {
		return 0, 0, fmt.Errorf("hostload: read memory: %w", err)
	}
	defer f.Close()

	values := map[string]float64{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) < 2 {
			continue
		}
		name := strings.TrimSuffix(fields[0], ":")
		if name != "MemTotal" && name != "MemAvailable" {
			continue
		}
		kib, err := strconv.ParseFloat(fields[1], 64)
		if err != nil {
			return 0, 0, fmt.Errorf("hostload: parse /proc/meminfo: %w", err)
		}
		values[name] = kib / (1 << 20)
	}

	total, ok1 := values["MemTotal"]
	available, ok2 := values["MemAvailable"]
	if !ok1 || !ok2 {
		return 0, 0, fmt.Errorf("hostload: /proc/meminfo has no MemTotal or MemAvailable")
	}
	return total - available, total, nil
}

/**
 * readNet 读 /proc/net/dev, 返回除 lo 以外所有网卡收发字节数的合计。
 */
func readNet() (uint64, uint64, error) {
	f, err := os.Open("/proc/net/dev")
	if err != nil {
		return 0, 0, fmt.Errorf("hostload: read network: %w", err)
	}
	defer f.Close()

	var rx, tx uint64
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		name, counters, found := strings.Cut(sc.Text(), ":")
		if !found {
			continue
		}
		if strings.TrimSpace(name) == "lo" {
			continue
		}
		// 收的第 1 列是字节数, 发的字节数是第 9 列
		fields := strings.Fields(counters)
		if len(fields) < 9 {
			return 0, 0, fmt.Errorf("hostload: unexpected /proc/net/dev line %q", sc.Text())
		}
		r, err := strconv.ParseUint(fields[0], 10, 64)
		if err != nil {
			return 0, 0, fmt.Errorf("hostload: parse /proc/net/dev: %w", err)
		}
		t, err := strconv.ParseUint(fields[8], 10, 64)
		if err != nil {
			return 0, 0, fmt.Errorf("hostload: parse /proc/net/dev: %w", err)
		}
		rx += r
		tx += t
	}
	return rx, tx, nil
}
