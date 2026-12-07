package brain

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
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/tarball"
)

/**
 * ImportRequest 是从镜像仓库导入一个镜像, 账号只用这一次, 不保存。
 */
type ImportRequest struct {
	// 例如 registry.cn-hangzhou.aliyuncs.com/team/turnstile:v3
	Image    string `json:"image"`
	Username string `json:"username"`
	Password string `json:"password"`
}

/**
 * importJob 是内存里一次导入的状态, written 在下载时更新。
 */
type importJob struct {
	ImportJob
	written atomic.Int64
}

/**
 * handleImportArtifact 在后台把仓库里的镜像拉下来, 存成 docker save 格式的上传文件。
 */
func (b *Brain) handleImportArtifact(w http.ResponseWriter, r *http.Request) {
	fileName := r.PathValue("name")
	if !artifactName.MatchString(fileName) {
		writeError(w, http.StatusBadRequest, "invalid_argument", fmt.Sprintf("artifact name must match %s", artifactName))
		return
	}

	var req ImportRequest
	if !decodeJSON(w, r, &req, true) {
		return
	}
	ref, err := name.ParseReference(strings.TrimSpace(req.Image))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_argument", "image: "+err.Error())
		return
	}
	repository := ref.Context().Name()

	b.mu.Lock()
	defer b.mu.Unlock()

	// 同一个仓库路径只留一份, 再导入就是换成最新的
	for _, a := range b.artifacts {
		if a.Source == repository && a.Name != fileName {
			writeError(w, http.StatusConflict, "already_imported", fmt.Sprintf("%s is already imported as %s, import into that name to update it", repository, a.Name))
			return
		}
	}
	for _, job := range b.imports {
		if job.State != "importing" {
			continue
		}
		if job.Name == fileName {
			writeError(w, http.StatusConflict, "import_running", fmt.Sprintf("%s is already being imported", fileName))
			return
		}
		other, _ := name.ParseReference(job.Image)
		if other != nil && other.Context().Name() == repository {
			writeError(w, http.StatusConflict, "import_running", fmt.Sprintf("%s is already being imported as %s", repository, job.Name))
			return
		}
	}

	job := &importJob{ImportJob: ImportJob{
		Name:      fileName,
		Image:     ref.String(),
		State:     "importing",
		StartedAt: time.Now().UTC(),
	}}
	b.imports[fileName] = job

	auth := authn.Anonymous
	if req.Username != "" || req.Password != "" {
		auth = &authn.Basic{Username: req.Username, Password: req.Password}
	}
	go b.runImport(job, ref, auth)

	writeJSON(w, http.StatusAccepted, b.importView(job))
}

/**
 * handleListImports 列出每个文件名最近一次导入, 新的在前。
 */
func (b *Brain) handleListImports(w http.ResponseWriter, r *http.Request) {
	b.mu.Lock()
	items := []ImportJob{}
	for _, job := range b.imports {
		items = append(items, b.importView(job))
	}
	b.mu.Unlock()

	slices.SortFunc(items, func(x, y ImportJob) int {
		return y.StartedAt.Compare(x.StartedAt)
	})
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

/**
 * importView 取导入状态的快照, 调用方要持有 mu。
 */
func (b *Brain) importView(job *importJob) ImportJob {
	view := job.ImportJob
	view.Bytes = job.written.Load()
	return view
}

/**
 * runImport 拉镜像、写成 docker load 能读的 tar 并登记, 结果记在 job 上。
 */
func (b *Brain) runImport(job *importJob, ref name.Reference, auth authn.Authenticator) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
	defer cancel()

	_, err := b.pullImage(ctx, job, ref, auth)

	b.mu.Lock()
	defer b.mu.Unlock()

	now := time.Now().UTC()
	job.FinishedAt = &now
	if err == nil {
		job.State = "done"
		return
	}

	job.State = "failed"
	job.Error = err.Error()
	log.Printf("[Warning] brain: import %s from %s: %v", job.Name, job.Image, err)
	b.emit(Event{
		Type:     "artifact.import_failed",
		Severity: "warning",
		Message:  fmt.Sprintf("Importing %s from %s failed: %v", job.Name, job.Image, err),
		Data:     mustJSON(map[string]string{"name": job.Name, "image": job.Image, "error": err.Error()}),
	})
}

/**
 * pullImage 按 worker 的平台拉镜像, 打上原来的 tag 和 :latest 写成 tar, 再像上传一样登记。
 */
func (b *Brain) pullImage(ctx context.Context, job *importJob, ref name.Reference, auth authn.Authenticator) (Artifact, error) {
	osName, arch, _ := strings.Cut(builderPlatform, "/")
	img, err := remote.Image(ref, remote.WithContext(ctx), remote.WithAuth(auth), remote.WithPlatform(v1.Platform{OS: osName, Architecture: arch}))
	if err != nil {
		return Artifact{}, fmt.Errorf("pull: %w", err)
	}

	digest, err := img.Digest()
	if err != nil {
		return Artifact{}, fmt.Errorf("digest: %w", err)
	}
	manifest, err := img.Manifest()
	if err != nil {
		return Artifact{}, fmt.Errorf("manifest: %w", err)
	}
	total := manifest.Config.Size
	for _, l := range manifest.Layers {
		total += l.Size
	}
	b.mu.Lock()
	job.Total = total
	b.mu.Unlock()

	// 部署脚本永远用 <仓库>:latest, 不管导入的是哪个 tag
	refs := map[name.Reference]v1.Image{ref.Context().Tag("latest"): img}
	tag, ok := ref.(name.Tag)
	if ok && tag.TagStr() != "latest" {
		refs[tag] = img
	}

	tmp, err := os.CreateTemp(b.artifactDir, "import-*")
	if err != nil {
		return Artifact{}, fmt.Errorf("create import file: %w", err)
	}
	defer func() {
		removeErr := os.Remove(tmp.Name())
		if removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
			log.Printf("[Warning] brain: remove %s: %v", tmp.Name(), removeErr)
		}
	}()

	hash := sha256.New()
	counter := &countingWriter{n: &job.written}
	err = tarball.MultiRefWrite(refs, io.MultiWriter(tmp, hash, counter))
	closeErr := tmp.Close()
	if err != nil {
		return Artifact{}, fmt.Errorf("download: %w", err)
	}
	if closeErr != nil {
		return Artifact{}, fmt.Errorf("close import file: %w", closeErr)
	}

	a := Artifact{
		Name:         job.Name,
		SHA256:       hex.EncodeToString(hash.Sum(nil)),
		Size:         job.written.Load(),
		Source:       ref.Context().Name(),
		SourceImage:  ref.String(),
		SourceDigest: digest.String(),
	}
	message := fmt.Sprintf("Imported %s from %s (%s, %d bytes).", a.Name, a.SourceImage, digest.String()[:19], a.Size)
	return b.storeArtifact(ctx, tmp.Name(), a, message)
}

/**
 * countingWriter 只数写过的字节。
 */
type countingWriter struct {
	n *atomic.Int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	c.n.Add(int64(len(p)))
	return len(p), nil
}
