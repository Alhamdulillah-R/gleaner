package brain

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strconv"
	"strings"
	"time"

	"github.com/Alhamdulillah-R/gleaner/wire"
	_ "modernc.org/sqlite"
)

/**
 * store 是 brain 的持久化层, 一个 SQLite 文件。
 */
type store struct {
	db *sql.DB
}

func openStore(path string) (*store, error) {
	db, err := sql.Open("sqlite", path+"?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)")
	if err != nil {
		return nil, fmt.Errorf("store: open %s: %w", path, err)
	}
	// SQLite 只允许一个写者
	db.SetMaxOpenConns(1)

	_, err = db.Exec(`
CREATE TABLE IF NOT EXISTS settings (
	version    INTEGER PRIMARY KEY,
	at         INTEGER NOT NULL,
	changed_by TEXT NOT NULL,
	body       TEXT NOT NULL,
	changes    TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS events (
	id          INTEGER PRIMARY KEY AUTOINCREMENT,
	at          INTEGER NOT NULL,
	type        TEXT NOT NULL,
	severity    TEXT NOT NULL,
	region      TEXT NOT NULL,
	workload    TEXT NOT NULL,
	instance_id TEXT NOT NULL,
	gateway_id  TEXT NOT NULL,
	message     TEXT NOT NULL,
	data        TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS events_type_at ON events (type, at);
CREATE TABLE IF NOT EXISTS instances (
	id            TEXT PRIMARY KEY,
	state         TEXT NOT NULL,
	launched_at   INTEGER NOT NULL,
	terminated_at INTEGER,
	body          TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS instances_state ON instances (state);
CREATE TABLE IF NOT EXISTS tokens (
	id           TEXT PRIMARY KEY,
	name         TEXT NOT NULL,
	prefix       TEXT NOT NULL,
	secret_hash  TEXT NOT NULL,
	created_at   INTEGER NOT NULL,
	last_used_at INTEGER,
	revoked_at   INTEGER
);
CREATE TABLE IF NOT EXISTS kv (
	key   TEXT PRIMARY KEY,
	value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS samples (
	at     INTEGER NOT NULL,
	name   TEXT NOT NULL,
	labels TEXT NOT NULL,
	value  REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS samples_name_at ON samples (name, at);
CREATE TABLE IF NOT EXISTS managed_gateways (
	id   TEXT PRIMARY KEY,
	body TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS built_images (
	id   TEXT PRIMARY KEY,
	body TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS deploys (
	id          INTEGER PRIMARY KEY AUTOINCREMENT,
	workload    TEXT NOT NULL,
	instance_id TEXT NOT NULL,
	revision    TEXT NOT NULL,
	started_at  INTEGER NOT NULL,
	finished_at INTEGER NOT NULL,
	exit_code   INTEGER NOT NULL,
	timed_out   INTEGER NOT NULL,
	output      TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS deploys_workload ON deploys (workload, id);
CREATE INDEX IF NOT EXISTS deploys_finished_at ON deploys (finished_at);
`)
	if err != nil {
		return nil, fmt.Errorf("store: migrate: %w", err)
	}
	return &store{db: db}, nil
}

func (s *store) close() error {
	return s.db.Close()
}

/**
 * latestSettings 读最新一版设置, 库里还没有时 found 为 false。
 */
func (s *store) latestSettings(ctx context.Context) (settings Settings, found bool, err error) {
	var body string
	var version int
	err = s.db.QueryRowContext(ctx, `SELECT version, body FROM settings ORDER BY version DESC LIMIT 1`).Scan(&version, &body)
	if errors.Is(err, sql.ErrNoRows) {
		return Settings{}, false, nil
	}
	if err != nil {
		return Settings{}, false, fmt.Errorf("store: read settings: %w", err)
	}

	err = json.Unmarshal([]byte(body), &settings.SettingsBody)
	if err != nil {
		return Settings{}, false, fmt.Errorf("store: decode settings v%d: %w", version, err)
	}
	settings.Version = version
	return settings, true, nil
}

func (s *store) saveSettings(ctx context.Context, settings Settings, changedBy string, changes []SettingsChange) error {
	body, err := json.Marshal(settings.SettingsBody)
	if err != nil {
		return fmt.Errorf("store: encode settings: %w", err)
	}
	changesJSON, err := json.Marshal(changes)
	if err != nil {
		return fmt.Errorf("store: encode settings changes: %w", err)
	}

	_, err = s.db.ExecContext(
		ctx,
		`INSERT INTO settings (version, at, changed_by, body, changes) VALUES (?, ?, ?, ?, ?)`,
		settings.Version,
		time.Now().UnixMilli(),
		changedBy,
		string(body),
		string(changesJSON),
	)
	if err != nil {
		return fmt.Errorf("store: save settings v%d: %w", settings.Version, err)
	}
	return nil
}

func (s *store) settingsHistory(ctx context.Context, limit int) ([]SettingsRevision, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT version, at, changed_by, changes FROM settings ORDER BY version DESC LIMIT ?`, limit)
	if err != nil {
		return nil, fmt.Errorf("store: read settings history: %w", err)
	}
	defer closeRows(rows)

	revisions := []SettingsRevision{}
	for rows.Next() {
		var rev SettingsRevision
		var at int64
		var changes string
		err = rows.Scan(&rev.Version, &at, &rev.ChangedBy, &changes)
		if err != nil {
			return nil, fmt.Errorf("store: scan settings history: %w", err)
		}

		rev.At = time.UnixMilli(at).UTC()
		err = json.Unmarshal([]byte(changes), &rev.Changes)
		if err != nil {
			return nil, fmt.Errorf("store: decode changes of v%d: %w", rev.Version, err)
		}
		revisions = append(revisions, rev)
	}
	return revisions, rows.Err()
}

/**
 * insertEvent 写入事件并回填 ID。
 */
func (s *store) insertEvent(ctx context.Context, e *Event) error {
	res, err := s.db.ExecContext(
		ctx,
		`INSERT INTO events (at, type, severity, region, workload, instance_id, gateway_id, message, data) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		e.At.UnixMilli(),
		e.Type,
		e.Severity,
		e.Region,
		e.Workload,
		e.InstanceID,
		e.GatewayID,
		e.Message,
		string(e.Data),
	)
	if err != nil {
		return fmt.Errorf("store: insert event %s: %w", e.Type, err)
	}

	id, err := res.LastInsertId()
	if err != nil {
		return fmt.Errorf("store: event id: %w", err)
	}
	e.ID = formatEventID(id)
	return nil
}

/**
 * eventFilter 是查事件的条件, 空字段不过滤。
 */
type eventFilter struct {
	Region     string
	Workload   string
	Types      []string
	InstanceID string
	// 只要比这个 ID 旧的
	Before string
	// 只要比这个 ID 新的, 按时间正序返回
	After string
	Since time.Time
	// 只要早于这个时间的
	Until time.Time
	Limit int
}

func (s *store) listEvents(ctx context.Context, f eventFilter) ([]Event, error) {
	var where []string
	var args []any

	if f.Region != "" {
		where = append(where, "region = ?")
		args = append(args, f.Region)
	}
	if f.Workload != "" {
		where = append(where, "workload = ?")
		args = append(args, f.Workload)
	}
	if f.InstanceID != "" {
		where = append(where, "instance_id = ?")
		args = append(args, f.InstanceID)
	}
	if len(f.Types) > 0 {
		where = append(where, "type IN ("+strings.TrimSuffix(strings.Repeat("?,", len(f.Types)), ",")+")")
		for _, t := range f.Types {
			args = append(args, t)
		}
	}
	if !f.Since.IsZero() {
		where = append(where, "at >= ?")
		args = append(args, f.Since.UnixMilli())
	}
	if !f.Until.IsZero() {
		where = append(where, "at < ?")
		args = append(args, f.Until.UnixMilli())
	}

	order := "DESC"
	if f.Before != "" {
		id, err := parseEventID(f.Before)
		if err != nil {
			return nil, err
		}
		where = append(where, "id < ?")
		args = append(args, id)
	}
	if f.After != "" {
		id, err := parseEventID(f.After)
		if err != nil {
			return nil, err
		}
		where = append(where, "id > ?")
		args = append(args, id)
		order = "ASC"
	}

	query := `SELECT id, at, type, severity, region, workload, instance_id, gateway_id, message, data FROM events`
	if len(where) > 0 {
		query += " WHERE " + strings.Join(where, " AND ")
	}
	query += " ORDER BY id " + order
	if f.Limit > 0 {
		query += " LIMIT " + strconv.Itoa(f.Limit)
	}

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("store: list events: %w", err)
	}
	defer closeRows(rows)

	events := []Event{}
	for rows.Next() {
		var e Event
		var id, at int64
		var data string
		err = rows.Scan(&id, &at, &e.Type, &e.Severity, &e.Region, &e.Workload, &e.InstanceID, &e.GatewayID, &e.Message, &data)
		if err != nil {
			return nil, fmt.Errorf("store: scan event: %w", err)
		}
		e.ID = formatEventID(id)
		e.At = time.UnixMilli(at).UTC()
		e.Data = json.RawMessage(data)
		events = append(events, e)
	}
	return events, rows.Err()
}

func (s *store) saveInstance(ctx context.Context, inst Instance) error {
	body, err := json.Marshal(inst)
	if err != nil {
		return fmt.Errorf("store: encode instance %s: %w", inst.ID, err)
	}

	var terminatedAt any
	if inst.TerminatedAt != nil {
		terminatedAt = inst.TerminatedAt.UnixMilli()
	}

	_, err = s.db.ExecContext(
		ctx,
		`INSERT INTO instances (id, state, launched_at, terminated_at, body) VALUES (?, ?, ?, ?, ?)
		 ON CONFLICT (id) DO UPDATE SET state = excluded.state, terminated_at = excluded.terminated_at, body = excluded.body`,
		inst.ID,
		string(inst.State),
		inst.LaunchedAt.UnixMilli(),
		terminatedAt,
		string(body),
	)
	if err != nil {
		return fmt.Errorf("store: save instance %s: %w", inst.ID, err)
	}
	return nil
}

/**
 * instancesAlive 读所有没释放的实例, 启动时恢复内存状态用。
 */
func (s *store) instancesAlive(ctx context.Context) ([]Instance, error) {
	return s.queryInstances(ctx, `SELECT body FROM instances WHERE state != ?`, string(StateTerminated))
}

/**
 * instancesOverlapping 读在 [from, to) 里活过的实例, 算花费用。
 */
func (s *store) instancesOverlapping(ctx context.Context, from, to time.Time) ([]Instance, error) {
	return s.queryInstances(
		ctx,
		`SELECT body FROM instances WHERE launched_at < ? AND (terminated_at IS NULL OR terminated_at > ?)`,
		to.UnixMilli(),
		from.UnixMilli(),
	)
}

/**
 * instance 按 ID 读一台, 包括已释放的。
 */
func (s *store) instance(ctx context.Context, id string) (Instance, bool, error) {
	list, err := s.queryInstances(ctx, `SELECT body FROM instances WHERE id = ?`, id)
	if err != nil || len(list) == 0 {
		return Instance{}, false, err
	}
	return list[0], true, nil
}

/**
 * instancesTerminated 读已释放的实例, 新的在前。
 */
func (s *store) instancesTerminated(ctx context.Context, limit int) ([]Instance, error) {
	return s.queryInstances(
		ctx,
		`SELECT body FROM instances WHERE state = ? ORDER BY terminated_at DESC LIMIT ?`,
		string(StateTerminated),
		limit,
	)
}

func (s *store) queryInstances(ctx context.Context, query string, args ...any) ([]Instance, error) {
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("store: query instances: %w", err)
	}
	defer closeRows(rows)

	instances := []Instance{}
	for rows.Next() {
		var body string
		err = rows.Scan(&body)
		if err != nil {
			return nil, fmt.Errorf("store: scan instance: %w", err)
		}

		var inst Instance
		err = json.Unmarshal([]byte(body), &inst)
		if err != nil {
			return nil, fmt.Errorf("store: decode instance: %w", err)
		}
		instances = append(instances, inst)
	}
	return instances, rows.Err()
}

func (s *store) createToken(ctx context.Context, t Token, secretHash string) error {
	_, err := s.db.ExecContext(
		ctx,
		`INSERT INTO tokens (id, name, prefix, secret_hash, created_at) VALUES (?, ?, ?, ?, ?)`,
		t.ID,
		t.Name,
		t.Prefix,
		secretHash,
		t.CreatedAt.UnixMilli(),
	)
	if err != nil {
		return fmt.Errorf("store: create token: %w", err)
	}
	return nil
}

/**
 * tokenHashes 返回没吊销的客户端 token 的 SHA-256, 下发给 gateway。
 */
func (s *store) tokenHashes(ctx context.Context) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT secret_hash FROM tokens WHERE revoked_at IS NULL`)
	if err != nil {
		return nil, fmt.Errorf("store: list token hashes: %w", err)
	}
	defer closeRows(rows)

	hashes := []string{}
	for rows.Next() {
		var h string
		err = rows.Scan(&h)
		if err != nil {
			return nil, fmt.Errorf("store: scan token hash: %w", err)
		}
		hashes = append(hashes, h)
	}
	return hashes, rows.Err()
}

func (s *store) listTokens(ctx context.Context) ([]Token, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id, name, prefix, created_at, last_used_at FROM tokens WHERE revoked_at IS NULL ORDER BY created_at`)
	if err != nil {
		return nil, fmt.Errorf("store: list tokens: %w", err)
	}
	defer closeRows(rows)

	tokens := []Token{}
	for rows.Next() {
		var t Token
		var createdAt int64
		var lastUsedAt sql.NullInt64
		err = rows.Scan(&t.ID, &t.Name, &t.Prefix, &createdAt, &lastUsedAt)
		if err != nil {
			return nil, fmt.Errorf("store: scan token: %w", err)
		}

		t.CreatedAt = time.UnixMilli(createdAt).UTC()
		if lastUsedAt.Valid {
			used := time.UnixMilli(lastUsedAt.Int64).UTC()
			t.LastUsedAt = &used
		}
		tokens = append(tokens, t)
	}
	return tokens, rows.Err()
}

/**
 * revokeToken 吊销 token, 不存在或已吊销时 found 为 false。
 */
func (s *store) revokeToken(ctx context.Context, id string) (found bool, err error) {
	res, err := s.db.ExecContext(ctx, `UPDATE tokens SET revoked_at = ? WHERE id = ? AND revoked_at IS NULL`, time.Now().UnixMilli(), id)
	if err != nil {
		return false, fmt.Errorf("store: revoke token: %w", err)
	}

	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("store: revoke token: %w", err)
	}
	return n > 0, nil
}

func (s *store) getKV(ctx context.Context, key string) (string, bool, error) {
	var value string
	err := s.db.QueryRowContext(ctx, `SELECT value FROM kv WHERE key = ?`, key).Scan(&value)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("store: read %s: %w", key, err)
	}
	return value, true, nil
}

func (s *store) setKV(ctx context.Context, key, value string) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO kv (key, value) VALUES (?, ?) ON CONFLICT (key) DO UPDATE SET value = excluded.value`, key, value)
	if err != nil {
		return fmt.Errorf("store: write %s: %w", key, err)
	}
	return nil
}

func (s *store) saveManagedGateway(ctx context.Context, g managedGateway) error {
	body, err := json.Marshal(g)
	if err != nil {
		return err
	}

	_, err = s.db.ExecContext(ctx, `INSERT INTO managed_gateways (id, body) VALUES (?, ?) ON CONFLICT (id) DO UPDATE SET body = excluded.body`, g.ID, string(body))
	if err != nil {
		return fmt.Errorf("store: save managed gateway %s: %w", g.ID, err)
	}
	return nil
}

func (s *store) deleteManagedGateway(ctx context.Context, id string) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM managed_gateways WHERE id = ?`, id)
	if err != nil {
		return fmt.Errorf("store: delete managed gateway %s: %w", id, err)
	}
	return nil
}

func (s *store) managedGateways(ctx context.Context) ([]managedGateway, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT body FROM managed_gateways`)
	if err != nil {
		return nil, fmt.Errorf("store: list managed gateways: %w", err)
	}
	defer closeRows(rows)

	var list []managedGateway
	for rows.Next() {
		var body string
		err = rows.Scan(&body)
		if err != nil {
			return nil, fmt.Errorf("store: scan managed gateway: %w", err)
		}

		var g managedGateway
		err = json.Unmarshal([]byte(body), &g)
		if err != nil {
			return nil, fmt.Errorf("store: decode managed gateway: %w", err)
		}
		list = append(list, g)
	}
	return list, rows.Err()
}

func (s *store) saveBuiltImage(ctx context.Context, img ImageSettings) error {
	body, err := json.Marshal(img)
	if err != nil {
		return err
	}

	_, err = s.db.ExecContext(ctx, `INSERT INTO built_images (id, body) VALUES (?, ?) ON CONFLICT (id) DO UPDATE SET body = excluded.body`, img.ImageID, string(body))
	if err != nil {
		return fmt.Errorf("store: save built image %s: %w", img.ImageID, err)
	}
	return nil
}

func (s *store) deleteBuiltImage(ctx context.Context, id string) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM built_images WHERE id = ?`, id)
	if err != nil {
		return fmt.Errorf("store: delete built image %s: %w", id, err)
	}
	return nil
}

func (s *store) builtImages(ctx context.Context) ([]ImageSettings, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT body FROM built_images`)
	if err != nil {
		return nil, fmt.Errorf("store: list built images: %w", err)
	}
	defer closeRows(rows)

	var list []ImageSettings
	for rows.Next() {
		var body string
		err = rows.Scan(&body)
		if err != nil {
			return nil, fmt.Errorf("store: scan built image: %w", err)
		}

		var img ImageSettings
		err = json.Unmarshal([]byte(body), &img)
		if err != nil {
			return nil, fmt.Errorf("store: decode built image: %w", err)
		}
		list = append(list, img)
	}
	return list, rows.Err()
}

/**
 * sample 是一个时间点上的一个指标值。
 */
type sample struct {
	Name   string
	Labels map[string]string
	Value  float64
}

func (s *store) insertSamples(ctx context.Context, at time.Time, samples []sample) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store: begin samples: %w", err)
	}

	for _, smp := range samples {
		labels, err := json.Marshal(smp.Labels)
		if err != nil {
			return errors.Join(fmt.Errorf("store: encode labels: %w", err), tx.Rollback())
		}

		_, err = tx.ExecContext(ctx, `INSERT INTO samples (at, name, labels, value) VALUES (?, ?, ?, ?)`, at.UnixMilli(), smp.Name, string(labels), smp.Value)
		if err != nil {
			return errors.Join(fmt.Errorf("store: insert sample %s: %w", smp.Name, err), tx.Rollback())
		}
	}

	err = tx.Commit()
	if err != nil {
		return fmt.Errorf("store: commit samples: %w", err)
	}
	return nil
}

/**
 * series 按桶取指标: 同一时刻先按 groupBy 求和 (average 时求平均), 再在桶里取平均。
 */
func (s *store) series(ctx context.Context, name string, from, to time.Time, step int, groupBy string, filter map[string]string, average bool) (map[string][][2]any, error) {
	combine := "SUM(value)"
	if average {
		combine = "AVG(value)"
	}

	var args []any
	grp := "''"
	if groupBy != "" {
		grp = "COALESCE(json_extract(labels, ?), '')"
		args = append(args, "$."+groupBy)
	}

	where := []string{"name = ?", "at >= ?", "at < ?"}
	args = append(args, name, from.UnixMilli(), to.UnixMilli())
	for k, v := range filter {
		where = append(where, "json_extract(labels, ?) = ?")
		args = append(args, "$."+k, v)
	}

	query := `
SELECT bucket, grp, AVG(total) FROM (
	SELECT (at / 1000 / ` + strconv.Itoa(step) + `) * ` + strconv.Itoa(step) + ` AS bucket,
	       at,
	       ` + grp + ` AS grp,
	       ` + combine + ` AS total
	FROM samples
	WHERE ` + strings.Join(where, " AND ") + `
	GROUP BY at, grp
)
GROUP BY bucket, grp
ORDER BY bucket`

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("store: query series %s: %w", name, err)
	}
	defer closeRows(rows)

	result := map[string][][2]any{}
	for rows.Next() {
		var bucket int64
		var grp string
		var value float64
		err = rows.Scan(&bucket, &grp, &value)
		if err != nil {
			return nil, fmt.Errorf("store: scan series: %w", err)
		}
		result[grp] = append(result[grp], [2]any{bucket, value})
	}
	return result, rows.Err()
}

func formatEventID(id int64) string {
	return fmt.Sprintf("%012d", id)
}

func parseEventID(id string) (int64, error) {
	n, err := strconv.ParseInt(id, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid event id %q", id)
	}
	return n, nil
}

/**
 * insertDeploy 存一条部署记录, 返回它的 ID。
 */
func (s *store) insertDeploy(ctx context.Context, workload string, r wire.DeployRecord) (string, error) {
	res, err := s.db.ExecContext(
		ctx,
		`INSERT INTO deploys (workload, instance_id, revision, started_at, finished_at, exit_code, timed_out, output) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		workload,
		r.InstanceID,
		r.Revision,
		r.StartedAt.UnixMilli(),
		r.FinishedAt.UnixMilli(),
		r.ExitCode,
		r.TimedOut,
		r.Output,
	)
	if err != nil {
		return "", fmt.Errorf("store: insert deploy of %s: %w", r.InstanceID, err)
	}

	id, err := res.LastInsertId()
	if err != nil {
		return "", fmt.Errorf("store: deploy id: %w", err)
	}
	return strconv.FormatInt(id, 10), nil
}

/**
 * listDeploys 按时间倒序列出一个服务的部署记录, instanceID 为空时不按实例过滤。
 */
func (s *store) listDeploys(ctx context.Context, workload, instanceID string, limit int) ([]Deploy, error) {
	query := `SELECT id, workload, instance_id, revision, started_at, finished_at, exit_code, timed_out, length(CAST(output AS BLOB)) FROM deploys WHERE workload = ?`
	args := []any{workload}
	if instanceID != "" {
		query += ` AND instance_id = ?`
		args = append(args, instanceID)
	}
	query += ` ORDER BY id DESC LIMIT ?`
	args = append(args, limit)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("store: query deploys: %w", err)
	}
	defer closeRows(rows)

	deploys := []Deploy{}
	for rows.Next() {
		var d Deploy
		var id, started, finished int64
		err = rows.Scan(&id, &d.Workload, &d.InstanceID, &d.Revision, &started, &finished, &d.ExitCode, &d.TimedOut, &d.Size)
		if err != nil {
			return nil, fmt.Errorf("store: scan deploy: %w", err)
		}
		d.ID = strconv.FormatInt(id, 10)
		d.StartedAt = time.UnixMilli(started).UTC()
		d.FinishedAt = time.UnixMilli(finished).UTC()
		deploys = append(deploys, d)
	}
	return deploys, rows.Err()
}

/**
 * deployOutput 取一次部署的输出全文。
 */
func (s *store) deployOutput(ctx context.Context, id string) (string, bool, error) {
	var output string
	err := s.db.QueryRowContext(ctx, `SELECT output FROM deploys WHERE id = ?`, id).Scan(&output)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("store: query deploy %s: %w", id, err)
	}
	return output, true, nil
}

/**
 * latestDeploy 找一台实例部署某个版本的最近一条记录。
 */
func (s *store) latestDeploy(ctx context.Context, instanceID, revision string) (string, bool, error) {
	var id int64
	err := s.db.QueryRowContext(ctx, `SELECT id FROM deploys WHERE instance_id = ? AND revision = ? ORDER BY id DESC LIMIT 1`, instanceID, revision).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("store: query deploy of %s: %w", instanceID, err)
	}
	return strconv.FormatInt(id, 10), true, nil
}

/**
 * purgeDeploys 删掉 before 之前结束的部署记录。
 */
func (s *store) purgeDeploys(ctx context.Context, before time.Time) (int64, error) {
	res, err := s.db.ExecContext(ctx, `DELETE FROM deploys WHERE finished_at < ?`, before.UnixMilli())
	if err != nil {
		return 0, fmt.Errorf("store: purge deploys: %w", err)
	}
	return res.RowsAffected()
}

func closeRows(rows *sql.Rows) {
	err := rows.Close()
	if err != nil {
		log.Printf("[Warning] store: close rows: %v", err)
	}
}
