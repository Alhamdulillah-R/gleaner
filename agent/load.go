package agent

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/Alhamdulillah-R/gleaner/wire"
)

/**
 * loadMeter 读 /proc 算两次采样之间的 CPU 占用和当前内存占用。
 */
type loadMeter struct {
	busy  uint64
	total uint64
}

/**
 * sample 返回上次调用以来的整机负载, 第一次调用只记基准, 返回 nil。
 */
func (m *loadMeter) sample() (*wire.MachineLoad, error) {
	busy, total, err := readCPU()
	if err != nil {
		return nil, err
	}
	usedGiB, totalGiB, err := readMemory()
	if err != nil {
		return nil, err
	}

	prevBusy, prevTotal := m.busy, m.total
	m.busy, m.total = busy, total
	if prevTotal == 0 || total <= prevTotal {
		return nil, nil
	}

	return &wire.MachineLoad{
		CPUPercent:     100 * float64(busy-prevBusy) / float64(total-prevTotal),
		MemoryUsedGiB:  usedGiB,
		MemoryTotalGiB: totalGiB,
	}, nil
}

/**
 * readCPU 读 /proc/stat 第一行, 返回忙的和总的 jiffies。
 */
func readCPU() (uint64, uint64, error) {
	f, err := os.Open("/proc/stat")
	if err != nil {
		return 0, 0, fmt.Errorf("agent: read cpu: %w", err)
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	if !sc.Scan() {
		return 0, 0, fmt.Errorf("agent: /proc/stat is empty")
	}
	fields := strings.Fields(sc.Text())
	if len(fields) < 5 || fields[0] != "cpu" {
		return 0, 0, fmt.Errorf("agent: unexpected /proc/stat line %q", sc.Text())
	}

	var total, idle uint64
	for i, f := range fields[1:] {
		v, err := strconv.ParseUint(f, 10, 64)
		if err != nil {
			return 0, 0, fmt.Errorf("agent: parse /proc/stat: %w", err)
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
		return 0, 0, fmt.Errorf("agent: read memory: %w", err)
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
			return 0, 0, fmt.Errorf("agent: parse /proc/meminfo: %w", err)
		}
		values[name] = kib / (1 << 20)
	}

	total, ok1 := values["MemTotal"]
	available, ok2 := values["MemAvailable"]
	if !ok1 || !ok2 {
		return 0, 0, fmt.Errorf("agent: /proc/meminfo has no MemTotal or MemAvailable")
	}
	return total - available, total, nil
}
