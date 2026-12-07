package brain

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"
)

// 一次推送的超时, 失败后按这个间隔再推, 都失败就放弃这条
const webhookTimeout = 10 * time.Second

var webhookRetries = []time.Duration{2 * time.Second, 10 * time.Second, time.Minute}

// 同时在推的上限, 一个 webhook 卡住时别的事件照样推
const webhookParallel = 8

var webhookName = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)

/**
 * matches 判断 webhook 要不要这条事件: events 里写完整类型, 或者 gateway.* 这样的前缀, * 表示全部。
 */
func (h Webhook) matches(eventType string) bool {
	for _, p := range h.Events {
		if p == "*" || p == eventType {
			return true
		}
		prefix, ok := strings.CutSuffix(p, "*")
		if ok && strings.HasPrefix(eventType, prefix) {
			return true
		}
	}
	return false
}

/**
 * notify 把新事件推给订阅了它的 webhook, 跟不上被断开订阅时从库里补齐, ctx 结束时退出。
 */
func (b *Brain) notify(ctx context.Context) {
	slots := make(chan struct{}, webhookParallel)
	last := ""

	for ctx.Err() == nil {
		events, cancel := b.subscribe()

		// 重新订阅前漏掉的
		if last != "" {
			missed, err := b.store.listEvents(ctx, eventFilter{After: last, Limit: 500})
			if err != nil {
				log.Printf("[Error] brain: notifications: %v", err)
			}
			for _, e := range missed {
				b.dispatch(ctx, slots, e)
				last = e.ID
			}
		}

	stream:
		for {
			select {
			case <-ctx.Done():
				break stream
			case e, ok := <-events:
				if !ok {
					break stream
				}
				if last != "" && e.ID <= last {
					continue
				}
				b.dispatch(ctx, slots, e)
				last = e.ID
			}
		}
		cancel()
	}
}

/**
 * dispatch 按当前设置找出要这条事件的 webhook, 各起一个 goroutine 推。
 */
func (b *Brain) dispatch(ctx context.Context, slots chan struct{}, e Event) {
	b.mu.Lock()
	hooks := slices.Clone(b.settings.Notifications.Webhooks)
	b.mu.Unlock()

	for _, h := range hooks {
		if !h.matches(e.Type) {
			continue
		}
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			return
		}
		go func() {
			defer func() { <-slots }()
			b.deliver(ctx, h, e)
		}()
	}
}

/**
 * deliver 推一条事件, 失败按 webhookRetries 重试; 最后还是失败就挂告警, 下次推成功时撤掉。
 */
func (b *Brain) deliver(ctx context.Context, h Webhook, e Event) {
	var err error
	for attempt := 0; ; attempt++ {
		err = postWebhook(ctx, h, e)
		if err == nil || attempt == len(webhookRetries) {
			break
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(webhookRetries[attempt]):
		}
	}

	id := "notify:" + h.Name
	b.mu.Lock()
	defer b.mu.Unlock()

	if err == nil {
		b.clearAlert(id)
		return
	}
	log.Printf("[Warning] brain: webhook %s dropped event %s %s: %v", h.Name, e.ID, e.Type, err)
	b.raiseAlert(Alert{
		ID:       id,
		Severity: "warning",
		Kind:     "notification_failed",
		Message:  fmt.Sprintf("Webhook %s could not take event %s (%s) after %d tries: %v", h.Name, e.ID, e.Type, len(webhookRetries)+1, err),
	})
}

/**
 * postWebhook 把事件按 JSON POST 过去, 2xx 算成功; 设了 secret 时带 HMAC-SHA256 签名。
 */
func postWebhook(ctx context.Context, h Webhook, e Event) error {
	body, err := json.Marshal(e)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(ctx, webhookTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.URL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "gleaner-brain")
	req.Header.Set("X-Gleaner-Event", e.Type)
	req.Header.Set("X-Gleaner-Event-Id", e.ID)
	if h.Secret != "" {
		mac := hmac.New(sha256.New, []byte(h.Secret))
		mac.Write(body)
		req.Header.Set("X-Gleaner-Signature", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode/100 != 2 {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 300))
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(snippet)))
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
	return nil
}

/**
 * validateWebhooks 检查 notifications 设置。
 */
func validateWebhooks(n NotificationSettings, bad func(string, ...any)) {
	names := map[string]bool{}
	for i, h := range n.Webhooks {
		p := fmt.Sprintf("notifications.webhooks[%d]", i)
		if !webhookName.MatchString(h.Name) {
			bad("%s.name %q must match %s", p, h.Name, webhookName)
		}
		if names[h.Name] {
			bad("%s.name %q is used twice", p, h.Name)
		}
		names[h.Name] = true

		u, err := url.Parse(h.URL)
		if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
			bad("%s.url must be an http or https URL", p)
		}
		if len(h.Events) == 0 {
			bad("%s.events is empty; list event types, prefixes like gateway.*, or *", p)
		}
		for _, ev := range h.Events {
			if ev == "" || strings.Contains(strings.TrimSuffix(ev, "*"), "*") {
				bad("%s.events: %q must be an event type, a prefix ending in *, or *", p, ev)
			}
		}
	}
}

/**
 * handleTestWebhook 给一个 webhook 推一条 notification.test, 不走重试, 把结果直接返回。
 */
func (b *Brain) handleTestWebhook(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	b.mu.Lock()
	i := slices.IndexFunc(b.settings.Notifications.Webhooks, func(h Webhook) bool { return h.Name == name })
	var h Webhook
	if i >= 0 {
		h = b.settings.Notifications.Webhooks[i]
	}
	b.mu.Unlock()
	if i < 0 {
		writeError(w, http.StatusNotFound, "not_found", fmt.Sprintf("no webhook %q in notifications.webhooks", name))
		return
	}

	e := Event{
		ID:       "test",
		At:       time.Now().UTC(),
		Type:     "notification.test",
		Severity: "info",
		Message:  fmt.Sprintf("Test notification for webhook %s.", name),
		Data:     json.RawMessage("{}"),
	}
	err := postWebhook(r.Context(), h, e)
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]any{"delivered": false, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"delivered": true, "error": ""})
}
