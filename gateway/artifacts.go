package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sync"
	"time"

	"github.com/Alhamdulillah-R/gleaner/wire"
)

var sha256Pattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

/**
 * handleArtifact 把上传文件发给本地域的 worker, 本机没有时先从 brain 拉一份缓存下来。
 */
func (g *Gateway) handleArtifact(w http.ResponseWriter, r *http.Request) {
	g.serveBlob(w, r, "/internal/v1/artifacts/"+r.PathValue("sha256"))
}

/**
 * handleGleaner 把 brain 当前的 gleaner 发给开机的 worker, 和上传文件一样缓存。
 */
func (g *Gateway) handleGleaner(w http.ResponseWriter, r *http.Request) {
	g.serveBlob(w, r, "/internal/v1/binaries/linux/amd64")
}

/**
 * serveBlob 按路径里的 sha256 发缓存的文件, 没有就先从 brain 的 from 拉。
 */
func (g *Gateway) serveBlob(w http.ResponseWriter, r *http.Request, from string) {
	_, ok := wire.VerifyToken(g.cfg.Secret, r.Header.Get("X-Gleaner-Token"))
	if !ok {
		http.Error(w, "bad token", http.StatusForbidden)
		return
	}

	sum := r.PathValue("sha256")
	if !sha256Pattern.MatchString(sum) {
		http.Error(w, "not a sha256", http.StatusBadRequest)
		return
	}

	path, err := g.cacheArtifact(r.Context(), sum, from)
	if err != nil {
		log.Printf("[Error] gateway: %v", err)
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}

	w.Header().Set("Content-Type", "application/octet-stream")
	http.ServeFile(w, r, path)
}

/**
 * pruneCache 删掉缓存里 brain 不再要的文件, 刚拉下来 10 分钟内的不删。
 */
func (g *Gateway) pruneCache(keep []string) {
	entries, err := os.ReadDir(g.cfg.ArtifactDir)
	if errors.Is(err, os.ErrNotExist) {
		return
	}
	if err != nil {
		log.Printf("[Warning] gateway: read artifact cache: %v", err)
		return
	}

	for _, e := range entries {
		sum := e.Name()
		if !sha256Pattern.MatchString(sum) || slices.Contains(keep, sum) {
			continue
		}
		info, err := e.Info()
		if err != nil || time.Since(info.ModTime()) < 10*time.Minute {
			continue
		}

		err = os.Remove(filepath.Join(g.cfg.ArtifactDir, sum))
		if err != nil {
			log.Printf("[Warning] gateway: remove cached %s: %v", sum, err)
			continue
		}
		log.Printf("[Info] gateway: removed cached %s (%d bytes), the brain no longer has it", sum, info.Size())
	}
}

/**
 * cacheArtifact 返回缓存里这个文件的路径, 没有就从 brain 的 from 拉, 同一个文件同时只拉一次。
 */
func (g *Gateway) cacheArtifact(ctx context.Context, sum, from string) (string, error) {
	path := filepath.Join(g.cfg.ArtifactDir, sum)

	g.mu.Lock()
	lock, ok := g.fetching[sum]
	if !ok {
		lock = &sync.Mutex{}
		g.fetching[sum] = lock
	}
	g.mu.Unlock()

	lock.Lock()
	defer lock.Unlock()

	_, err := os.Stat(path)
	if err == nil {
		return path, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return "", fmt.Errorf("gateway: stat artifact %s: %w", sum, err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, g.cfg.Brain+from, nil)
	if err != nil {
		return "", fmt.Errorf("gateway: build artifact request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+g.cfg.Secret)
	req.Header.Set("X-Gleaner-Gateway", g.cfg.ID)

	resp, err := g.artifactClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("gateway: fetch artifact %s from brain: %w", sum, err)
	}
	defer func() {
		closeErr := resp.Body.Close()
		if closeErr != nil {
			log.Printf("[Warning] gateway: close artifact body: %v", closeErr)
		}
	}()

	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return "", fmt.Errorf("gateway: fetch artifact %s from brain: %d %s", sum, resp.StatusCode, msg)
	}

	err = os.MkdirAll(g.cfg.ArtifactDir, 0o755)
	if err != nil {
		return "", fmt.Errorf("gateway: create artifact dir: %w", err)
	}
	tmp, err := os.CreateTemp(g.cfg.ArtifactDir, "fetch-*")
	if err != nil {
		return "", fmt.Errorf("gateway: create artifact file: %w", err)
	}
	defer func() {
		removeErr := os.Remove(tmp.Name())
		if removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
			log.Printf("[Warning] gateway: remove %s: %v", tmp.Name(), removeErr)
		}
	}()

	hash := sha256.New()
	size, err := io.Copy(io.MultiWriter(tmp, hash), resp.Body)
	closeErr := tmp.Close()
	if err != nil {
		return "", fmt.Errorf("gateway: download artifact %s: %w", sum, err)
	}
	if closeErr != nil {
		return "", fmt.Errorf("gateway: close artifact file: %w", closeErr)
	}

	got := hex.EncodeToString(hash.Sum(nil))
	if got != sum {
		return "", fmt.Errorf("gateway: artifact from brain has sha256 %s, want %s", got, sum)
	}

	err = os.Rename(tmp.Name(), path)
	if err != nil {
		return "", fmt.Errorf("gateway: store artifact %s: %w", sum, err)
	}

	log.Printf("[Info] gateway: cached artifact %s (%d bytes) from brain", sum, size)
	return path, nil
}
