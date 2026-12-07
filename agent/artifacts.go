package agent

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
	"slices"
	"time"

	"github.com/Alhamdulillah-R/gleaner/workload"
)

/**
 * fetchArtifacts 把服务要的上传文件从 gateway 下到 dir, 已有且 sha256 对得上的不再下, 不再用的删掉。
 */
func fetchArtifacts(ctx context.Context, gateway, token string, spec workload.Spec, dir string) error {
	err := os.MkdirAll(dir, 0o755)
	if err != nil {
		return fmt.Errorf("agent: create %s: %w", dir, err)
	}

	ctx, cancel := context.WithTimeout(ctx, time.Duration(spec.DeployTimeoutSeconds)*time.Second)
	defer cancel()

	names := []string{}
	for _, a := range spec.Artifacts {
		names = append(names, a.Name)
		path := filepath.Join(dir, a.Name)

		have, err := fileSHA256(path)
		if err != nil {
			return err
		}
		if have == a.SHA256 {
			continue
		}

		start := time.Now()
		err = download(ctx, "http://"+gateway+"/agent/v1/artifacts/"+a.SHA256, token, a.SHA256, path)
		if err != nil {
			return fmt.Errorf("agent: download %s: %w", a.Name, err)
		}
		log.Printf("[Info] agent: downloaded %s (%d bytes) in %s", a.Name, a.Size, time.Since(start).Round(time.Millisecond))
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("agent: list %s: %w", dir, err)
	}
	for _, e := range entries {
		if slices.Contains(names, e.Name()) {
			continue
		}
		err := os.RemoveAll(filepath.Join(dir, e.Name()))
		if err != nil {
			return fmt.Errorf("agent: remove old artifact %s: %w", e.Name(), err)
		}
	}
	return nil
}

/**
 * fileSHA256 算文件的 sha256, 文件不在时返回空串。
 */
func fileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("agent: open %s: %w", path, err)
	}
	defer func() {
		closeErr := f.Close()
		if closeErr != nil {
			log.Printf("[Warning] agent: close %s: %v", path, closeErr)
		}
	}()

	hash := sha256.New()
	_, err = io.Copy(hash, f)
	if err != nil {
		return "", fmt.Errorf("agent: read %s: %w", path, err)
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

/**
 * download 下载到临时文件, sha256 对上了才换到 path。
 */
func download(ctx context.Context, url, token, sum, path string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	req.Header.Set("X-Gleaner-Token", token)

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer func() {
		closeErr := resp.Body.Close()
		if closeErr != nil {
			log.Printf("[Warning] agent: close download body: %v", closeErr)
		}
	}()

	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("%d %s", resp.StatusCode, msg)
	}

	tmp, err := os.CreateTemp(filepath.Dir(path), ".download-*")
	if err != nil {
		return err
	}
	defer func() {
		removeErr := os.Remove(tmp.Name())
		if removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
			log.Printf("[Warning] agent: remove %s: %v", tmp.Name(), removeErr)
		}
	}()

	hash := sha256.New()
	_, err = io.Copy(io.MultiWriter(tmp, hash), resp.Body)
	closeErr := tmp.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}

	got := hex.EncodeToString(hash.Sum(nil))
	if got != sum {
		return fmt.Errorf("got sha256 %s, want %s", got, sum)
	}
	return os.Rename(tmp.Name(), path)
}
