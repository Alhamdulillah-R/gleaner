package brain

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
)

var artifactName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

/**
 * loadArtifacts 读已上传文件的清单, 文件按 sha256 存在 artifact_dir 下。
 */
func (b *Brain) loadArtifacts(ctx context.Context) error {
	err := os.MkdirAll(b.artifactDir, 0o755)
	if err != nil {
		return fmt.Errorf("brain: create artifact dir: %w", err)
	}

	raw, found, err := b.store.getKV(ctx, "artifacts")
	if err != nil || !found {
		return err
	}
	err = json.Unmarshal([]byte(raw), &b.artifacts)
	if err != nil {
		return fmt.Errorf("brain: decode artifacts: %w", err)
	}
	return nil
}

func (b *Brain) handleListArtifacts(w http.ResponseWriter, r *http.Request) {
	b.mu.Lock()
	items := []Artifact{}
	for _, a := range b.artifacts {
		items = append(items, a)
	}
	b.mu.Unlock()

	slices.SortFunc(items, func(x, y Artifact) int {
		return strings.Compare(x.Name, y.Name)
	})

	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

/**
 * handlePutArtifact 收一个上传的文件, 同名的直接替换, 用到它的服务会按新内容重新部署。
 */
func (b *Brain) handlePutArtifact(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if !artifactName.MatchString(name) {
		writeError(w, http.StatusBadRequest, "invalid_argument", fmt.Sprintf("artifact name must match %s", artifactName))
		return
	}

	tmp, err := os.CreateTemp(b.artifactDir, "upload-*")
	if err != nil {
		writeInternal(w, fmt.Errorf("brain: create upload file: %w", err))
		return
	}
	defer func() {
		removeErr := os.Remove(tmp.Name())
		if removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
			log.Printf("[Warning] brain: remove %s: %v", tmp.Name(), removeErr)
		}
	}()

	hash := sha256.New()
	size, err := io.Copy(io.MultiWriter(tmp, hash), http.MaxBytesReader(w, r.Body, 8<<30))
	closeErr := tmp.Close()
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_argument", "read upload: "+err.Error())
		return
	}
	if closeErr != nil {
		writeInternal(w, fmt.Errorf("brain: close upload file: %w", closeErr))
		return
	}
	if size == 0 {
		writeError(w, http.StatusBadRequest, "invalid_argument", "the upload is empty")
		return
	}

	a := Artifact{
		Name:   name,
		SHA256: hex.EncodeToString(hash.Sum(nil)),
		Size:   size,
	}
	a, err = b.storeArtifact(r.Context(), tmp.Name(), a, fmt.Sprintf("Uploaded %s (%d bytes, sha256 %s).", name, size, a.SHA256[:12]))
	if err != nil {
		writeInternal(w, err)
		return
	}
	writeJSON(w, http.StatusOK, a)
}

/**
 * storeArtifact 把临时文件按 sha256 收进 artifact_dir 并登记, 同名的直接替换, 内容变了用到它的服务会重新部署。
 */
func (b *Brain) storeArtifact(ctx context.Context, tmpPath string, a Artifact, message string) (Artifact, error) {
	err := os.Rename(tmpPath, filepath.Join(b.artifactDir, a.SHA256))
	if err != nil {
		return a, fmt.Errorf("brain: store artifact %s: %w", a.Name, err)
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	a.UploadedAt = time.Now().UTC()
	prev, replaced := b.artifacts[a.Name]
	b.artifacts[a.Name] = a

	err = b.saveArtifacts(ctx)
	if err != nil {
		return a, err
	}
	if replaced && prev.SHA256 != a.SHA256 {
		b.removeBlob(prev.SHA256)
	}

	users := b.artifactUsers(a.Name)
	b.emit(Event{
		Type:    "artifact.uploaded",
		Message: message,
		Data:    mustJSON(a),
	})
	if replaced && prev.SHA256 != a.SHA256 && len(users) > 0 {
		b.rollout = true
		b.emit(Event{
			Type:    "rollout.started",
			Message: fmt.Sprintf("New content of %s changes %s, updating outdated instances.", a.Name, strings.Join(users, ", ")),
		})
	}
	return a, nil
}

/**
 * handleDeleteArtifact 删一个上传的文件, 还有服务在用时拒绝。
 */
func (b *Brain) handleDeleteArtifact(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")

	b.mu.Lock()
	defer b.mu.Unlock()

	a, ok := b.artifacts[name]
	if !ok {
		writeError(w, http.StatusNotFound, "not_found", fmt.Sprintf("no artifact named %s", name))
		return
	}
	users := b.artifactUsers(name)
	if len(users) > 0 {
		writeError(w, http.StatusConflict, "in_use", fmt.Sprintf("%s is used by %s", name, strings.Join(users, ", ")))
		return
	}

	delete(b.artifacts, name)
	err := b.saveArtifacts(r.Context())
	if err != nil {
		writeInternal(w, err)
		return
	}
	b.removeBlob(a.SHA256)

	w.WriteHeader(http.StatusNoContent)
}

/**
 * handleArtifactBlob 按 sha256 把文件发给 gateway, gateway 缓存后再发给本地域的 worker。
 */
func (b *Brain) handleArtifactBlob(w http.ResponseWriter, r *http.Request) {
	token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	sum := r.PathValue("sha256")

	b.mu.Lock()
	secret := b.gatewaySecret(r.Header.Get("X-Gleaner-Gateway"))
	known := false
	for _, a := range b.artifacts {
		if a.SHA256 == sum {
			known = true
		}
	}
	b.mu.Unlock()

	if subtle.ConstantTimeCompare([]byte(token), []byte(secret)) != 1 {
		writeError(w, http.StatusUnauthorized, "unauthorized", "missing or wrong gateway secret")
		return
	}
	if !known {
		writeError(w, http.StatusNotFound, "not_found", fmt.Sprintf("no artifact with sha256 %s", sum))
		return
	}

	w.Header().Set("Content-Type", "application/octet-stream")
	http.ServeFile(w, r, filepath.Join(b.artifactDir, sum))
}

/**
 * artifactUsers 列出用到这个文件的服务, 调用方要持有 mu。
 */
func (b *Brain) artifactUsers(name string) []string {
	var users []string
	for _, w := range b.settings.Workloads {
		if slices.Contains(w.Artifacts, name) {
			users = append(users, w.Name)
		}
	}
	return users
}

/**
 * saveArtifacts 把清单写进数据库, 调用方要持有 mu。
 */
func (b *Brain) saveArtifacts(ctx context.Context) error {
	raw, err := json.Marshal(b.artifacts)
	if err != nil {
		return fmt.Errorf("brain: encode artifacts: %w", err)
	}
	return b.store.setKV(ctx, "artifacts", string(raw))
}

/**
 * cachedBlobs 是 gateway 缓存里还要留着的文件: 现有的上传文件和发给 worker 的 gleaner。
 */
func (b *Brain) cachedBlobs() []string {
	b.mu.Lock()
	defer b.mu.Unlock()

	keep := []string{}
	for _, a := range b.artifacts {
		keep = append(keep, a.SHA256)
	}
	for _, bin := range b.binaries {
		keep = append(keep, bin.sha256)
	}
	return keep
}

/**
 * removeBlob 删掉没有名字再指向的文件, 调用方要持有 mu。
 */
func (b *Brain) removeBlob(sum string) {
	for _, a := range b.artifacts {
		if a.SHA256 == sum {
			return
		}
	}

	err := os.Remove(filepath.Join(b.artifactDir, sum))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		log.Printf("[Warning] brain: remove artifact blob %s: %v", sum, err)
	}
}
