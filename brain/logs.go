package brain

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/Alhamdulillah-R/gleaner/wire"
)

// 每台实例的运行日志分两段存, 当前段写满就换成上一段, 一台最多占 100MiB
const logSegmentBytes = 50 << 20

/**
 * instanceLog 是一台实例的运行日志状态。
 */
type instanceLog struct {
	// 当前段的大小
	size int64
	// 正在实时跟踪的连接
	subs map[chan logLines]struct{}
}

/**
 * logLines 是推给实时跟踪的一段日志。
 */
type logLines struct {
	At    time.Time `json:"at"`
	Lines []string  `json:"lines"`
}

/**
 * handleInternalLogs 收 gateway 转来的运行日志, 已经释放的实例丢掉。
 */
func (b *Brain) handleInternalLogs(w http.ResponseWriter, r *http.Request) {
	if !b.fromGateway(r) {
		writeError(w, http.StatusUnauthorized, "unauthorized", "missing or wrong gateway secret")
		return
	}

	var batch wire.LogBatch
	err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<20)).Decode(&batch)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_argument", "bad JSON body: "+err.Error())
		return
	}

	for _, c := range batch.Chunks {
		if c.Data == "" {
			continue
		}

		// 持着 mu 写, 释放实例时删掉的文件不会再被写出来
		b.mu.Lock()
		_, alive := b.instances[c.InstanceID]
		if alive {
			err = b.appendLog(c)
		}
		b.mu.Unlock()

		if err != nil {
			log.Printf("[Error] brain: %v", err)
		}
	}
	w.WriteHeader(http.StatusNoContent)
}

/**
 * appendLog 把一段日志写进实例的日志文件并推给实时跟踪, 调用方要持有 mu。
 */
func (b *Brain) appendLog(c wire.LogChunk) error {
	b.logMu.Lock()
	defer b.logMu.Unlock()

	il := b.instanceLog(c.InstanceID)
	if il.size+int64(len(c.Data)) > logSegmentBytes {
		// Windows 上 rename 不能覆盖
		err := os.Remove(b.logPath(c.InstanceID, 1))
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("brain: drop old log segment of %s: %w", c.InstanceID, err)
		}
		err = os.Rename(b.logPath(c.InstanceID, 0), b.logPath(c.InstanceID, 1))
		if err != nil {
			return fmt.Errorf("brain: rotate log of %s: %w", c.InstanceID, err)
		}
		il.size = 0
	}

	f, err := os.OpenFile(b.logPath(c.InstanceID, 0), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("brain: open log of %s: %w", c.InstanceID, err)
	}
	_, err = io.WriteString(f, c.Data)
	closeErr := f.Close()
	if err != nil {
		return fmt.Errorf("brain: write log of %s: %w", c.InstanceID, err)
	}
	if closeErr != nil {
		return fmt.Errorf("brain: close log of %s: %w", c.InstanceID, closeErr)
	}
	il.size += int64(len(c.Data))

	chunk := logLines{At: c.At, Lines: splitLines(c.Data)}
	for ch := range il.subs {
		select {
		case ch <- chunk:
		default:
			// 跟不上的连接断掉, 客户端重连时用 tail 补
			close(ch)
			delete(il.subs, ch)
		}
	}
	return nil
}

/**
 * instanceLog 取实例的日志状态, 第一次用时按已有文件算当前段大小, 调用方要持有 logMu。
 */
func (b *Brain) instanceLog(id string) *instanceLog {
	il, ok := b.logs[id]
	if ok {
		return il
	}

	il = &instanceLog{subs: map[chan logLines]struct{}{}}
	info, err := os.Stat(b.logPath(id, 0))
	if err == nil {
		il.size = info.Size()
	}
	b.logs[id] = il
	return il
}

/**
 * removeLogs 删掉实例的运行日志并断开实时跟踪, 调用方要持有 mu。
 */
func (b *Brain) removeLogs(id string) {
	b.logMu.Lock()
	defer b.logMu.Unlock()

	il, ok := b.logs[id]
	if ok {
		for ch := range il.subs {
			close(ch)
		}
		delete(b.logs, id)
	}

	for segment := range 2 {
		err := os.Remove(b.logPath(id, segment))
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			log.Printf("[Warning] brain: remove log of %s: %v", id, err)
		}
	}
}

/**
 * removeOrphanLogs 删掉已经不在的实例留下的日志文件, 启动时调用, 调用方要持有 mu。
 */
func (b *Brain) removeOrphanLogs() error {
	entries, err := os.ReadDir(b.logDir)
	if err != nil {
		return fmt.Errorf("brain: read log dir: %w", err)
	}

	for _, e := range entries {
		id, _, _ := strings.Cut(e.Name(), ".log")
		if _, alive := b.instances[id]; alive {
			continue
		}
		err = os.Remove(filepath.Join(b.logDir, e.Name()))
		if err != nil {
			log.Printf("[Warning] brain: remove orphan log %s: %v", e.Name(), err)
		}
	}
	return nil
}

func (b *Brain) logPath(id string, segment int) string {
	if segment == 0 {
		return filepath.Join(b.logDir, id+".log")
	}
	return filepath.Join(b.logDir, id+".log."+strconv.Itoa(segment))
}

/**
 * handleInstanceLogs 返回实例运行日志的最后 tail 行。
 */
func (b *Brain) handleInstanceLogs(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	n, ok := tailParam(w, r)
	if !ok || !b.knownInstance(w, id) {
		return
	}

	lines, err := b.tailLog(id, n)
	if err != nil {
		writeInternal(w, err)
		return
	}

	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	for _, line := range lines {
		_, err = io.WriteString(w, line+"\n")
		if err != nil {
			return
		}
	}
}

/**
 * handleStreamLogs 先推最后 tail 行, 之后每来一段推一段, 实例释放时发 end 事件后断开。
 */
func (b *Brain) handleStreamLogs(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	n, ok := tailParam(w, r)
	if !ok || !b.knownInstance(w, id) {
		return
	}

	// 先订阅再读最后几行, 中间写进来的不会漏, 可能重复一两行
	ch := make(chan logLines, 64)
	b.logMu.Lock()
	b.instanceLog(id).subs[ch] = struct{}{}
	b.logMu.Unlock()

	defer func() {
		b.logMu.Lock()
		defer b.logMu.Unlock()
		if il, ok := b.logs[id]; ok {
			if _, subscribed := il.subs[ch]; subscribed {
				delete(il.subs, ch)
				close(ch)
			}
		}
	}()

	lines, err := b.tailLog(id, n)
	if err != nil {
		writeInternal(w, err)
		return
	}

	rc := http.NewResponseController(w)
	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	send := func(chunk logLines) bool {
		data, err := json.Marshal(chunk)
		if err != nil {
			log.Printf("[Error] brain: encode log lines: %v", err)
			return true
		}
		_, err = fmt.Fprintf(w, "data: %s\n\n", data)
		return err == nil && rc.Flush() == nil
	}

	if !send(logLines{At: time.Now().UTC(), Lines: lines}) {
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
		case chunk, open := <-ch:
			if !open {
				// 实例释放了, 或者这个连接跟不上被断开
				_, err := io.WriteString(w, "event: end\ndata: {}\n\n")
				if err == nil {
					err = rc.Flush()
				}
				if err != nil {
					log.Printf("[Warning] brain: end log stream of %s: %v", id, err)
				}
				return
			}
			if !send(chunk) {
				return
			}
		}
	}
}

/**
 * tailLog 读实例运行日志的最后 n 行, 当前段不够时从上一段补。
 */
func (b *Brain) tailLog(id string, n int) ([]string, error) {
	b.logMu.Lock()
	defer b.logMu.Unlock()

	lines, err := tailFile(b.logPath(id, 0), n)
	if err != nil {
		return nil, err
	}
	if len(lines) >= n {
		return lines, nil
	}

	older, err := tailFile(b.logPath(id, 1), n-len(lines))
	if err != nil {
		return nil, err
	}
	return append(older, lines...), nil
}

/**
 * tailFile 从文件末尾往前读最后 n 行, 最多读 8MiB, 文件不在就是空的。
 */
func tailFile(path string, n int) ([]string, error) {
	f, err := os.Open(path)
	if errors.Is(err, fs.ErrNotExist) {
		return []string{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("brain: open %s: %w", path, err)
	}
	defer func() {
		closeErr := f.Close()
		if closeErr != nil {
			log.Printf("[Warning] brain: close %s: %v", path, closeErr)
		}
	}()

	info, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("brain: stat %s: %w", path, err)
	}

	// 从末尾按块往前读, 读到 n 个换行就够了, 末尾那个换行不算
	end := info.Size()
	start := end
	var buf []byte
	newlines := 0
	for start > 0 && end-start < 8<<20 && newlines <= n {
		step := min(int64(64<<10), start)
		start -= step
		block := make([]byte, step)
		_, err = f.ReadAt(block, start)
		if err != nil {
			return nil, fmt.Errorf("brain: read %s: %w", path, err)
		}
		newlines += strings.Count(string(block), "\n")
		buf = append(block, buf...)
	}

	lines := splitLines(string(buf))
	// 没从文件开头读起时第一行可能只有半截
	if start > 0 && len(lines) > 0 {
		lines = lines[1:]
	}
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return lines, nil
}

func splitLines(data string) []string {
	data = strings.TrimSuffix(data, "\n")
	if data == "" {
		return []string{}
	}
	return strings.Split(data, "\n")
}

/**
 * tailParam 读 ?tail=, 默认 200, 最多 5000。
 */
func tailParam(w http.ResponseWriter, r *http.Request) (int, bool) {
	v := r.URL.Query().Get("tail")
	if v == "" {
		return 200, true
	}

	n, err := strconv.Atoi(v)
	if err != nil || n < 0 || n > 5000 {
		writeError(w, http.StatusBadRequest, "invalid_argument", "tail must be between 0 and 5000")
		return 0, false
	}
	return n, true
}

/**
 * knownInstance 只认还没释放的实例, 释放后日志已经删了。
 */
func (b *Brain) knownInstance(w http.ResponseWriter, id string) bool {
	b.mu.Lock()
	_, alive := b.instances[id]
	b.mu.Unlock()

	if !alive {
		writeError(w, http.StatusNotFound, "not_found", fmt.Sprintf("no live instance %s, logs are deleted when an instance is released", id))
		return false
	}
	return true
}
