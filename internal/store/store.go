package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	_ "modernc.org/sqlite"

	"github.com/QuakeWang/forkeep/internal/protocol"
	"github.com/QuakeWang/forkeep/internal/workspace"
)

var (
	ErrNotFound   = errors.New("not found")
	ErrLeaseBusy  = errors.New("workspace lease busy")
	ErrNameExists = errors.New("task name already exists")
)

type Store struct {
	db *sql.DB
}

const currentSchemaVersion = 1

const schemaSQL = `
CREATE TABLE IF NOT EXISTS tasks (
	id TEXT PRIMARY KEY,
	name TEXT NOT NULL DEFAULT '',
	repo_root TEXT NOT NULL,
	title TEXT NOT NULL,
	mode TEXT NOT NULL,
	placement TEXT NOT NULL,
	worktree_path TEXT NOT NULL,
	branch_name TEXT NOT NULL DEFAULT '',
	base_commit TEXT NOT NULL DEFAULT '',
	status TEXT NOT NULL,
	active_dispatch_id TEXT NOT NULL DEFAULT '',
	session_agent_id TEXT NOT NULL DEFAULT '',
	provider_session_id TEXT NOT NULL DEFAULT '',
	last_head_sha TEXT NOT NULL DEFAULT '',
	last_dirty_hash TEXT NOT NULL DEFAULT '',
	created_at INTEGER NOT NULL,
	updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS dispatches (
	id TEXT PRIMARY KEY,
	task_id TEXT NOT NULL REFERENCES tasks(id),
	seq_no INTEGER NOT NULL,
	kind TEXT NOT NULL,
	depth INTEGER NOT NULL DEFAULT 0,
	agent_id TEXT NOT NULL,
	resolved_model TEXT NOT NULL DEFAULT '',
	resolved_effort TEXT NOT NULL DEFAULT '',
	resolved_service_tier TEXT NOT NULL DEFAULT '',
	effective_wall_timeout_sec INTEGER,
	effective_idle_timeout_sec INTEGER,
	sandbox_policy TEXT NOT NULL,
	provider_session_id TEXT NOT NULL DEFAULT '',
	pid INTEGER NOT NULL DEFAULT 0,
	pgid INTEGER NOT NULL DEFAULT 0,
	exec_status TEXT NOT NULL,
	work_outcome TEXT NOT NULL DEFAULT 'unreported',
	delta_injected INTEGER NOT NULL DEFAULT 0,
	artifact_dir TEXT NOT NULL,
	report_json TEXT NOT NULL DEFAULT '',
	exit_code INTEGER,
	error_message TEXT NOT NULL DEFAULT '',
	last_activity_at INTEGER NOT NULL,
	started_at INTEGER NOT NULL,
	ended_at INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_dispatches_task ON dispatches(task_id, seq_no);
CREATE INDEX IF NOT EXISTS idx_tasks_worktree_status ON tasks(worktree_path, status);
CREATE INDEX IF NOT EXISTS idx_tasks_status_updated ON tasks(status, updated_at);
CREATE UNIQUE INDEX IF NOT EXISTS idx_tasks_repo_name ON tasks(repo_root, name) WHERE name != '' AND status != 'closed';
`

func sqliteDSN(dbPath string, extra ...string) string {
	q := url.Values{"_pragma": {"synchronous(NORMAL)", "busy_timeout(5000)", "foreign_keys(ON)"}}
	for _, option := range extra {
		key, value, _ := strings.Cut(option, "=")
		q.Add(key, value)
	}
	u := url.URL{Scheme: "file", Path: dbPath, OmitHost: !filepath.IsAbs(dbPath), RawQuery: q.Encode()}
	return u.String()
}

// OpenReadOnly opens an existing database without migrating it or checkpointing its WAL.
func OpenReadOnly(dbPath string) (*Store, error) {
	db, err := sql.Open("sqlite", sqliteDSN(dbPath, "mode=ro", "_pragma=query_only(ON)"))
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if _, err := schemaVersion(db); err != nil {
		_ = db.Close()
		return nil, err
	}
	return &Store{db: db}, nil
}

func Open(dbPath string) (*Store, error) {
	// SQLite locates the WAL beside the physical database, even for symlinked files.
	path := dbPath
	if real, err := filepath.EvalSymlinks(dbPath); err == nil {
		path = real
	}
	// Closing a read-write connection can checkpoint an existing WAL, while a
	// read-only connection can leave an empty WAL behind. Probe only pending WALs.
	if _, err := os.Stat(path + "-wal"); err == nil {
		probe, err := OpenReadOnly(dbPath)
		if err != nil {
			return nil, err
		}
		_ = probe.Close()
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	db, err := sql.Open("sqlite", sqliteDSN(dbPath))
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if err := ensureSchema(db); err != nil {
		_ = db.Close()
		return nil, err
	}
	return &Store{db: db}, nil
}

func schemaVersion(db interface{ QueryRow(string, ...any) *sql.Row }) (int, error) {
	var userVersion int
	if err := db.QueryRow("PRAGMA user_version").Scan(&userVersion); err != nil {
		return 0, err
	}
	if userVersion > currentSchemaVersion {
		return 0, fmt.Errorf("incompatible state database schema version %d (supported: %d); upgrade forkeep", userVersion, currentSchemaVersion)
	}
	return userVersion, nil
}

func ensureSchema(db *sql.DB) error {
	if _, err := schemaVersion(db); err != nil {
		return err
	}
	// WAL persists in the database header, so enable it only for supported schemas.
	if _, err := db.Exec("PRAGMA journal_mode = WAL"); err != nil {
		return err
	}
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// Base the migration and version stamp on the same snapshot.
	userVersion, err := schemaVersion(tx)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(schemaSQL); err != nil {
		return err
	}
	// Legacy builds may already have a service tier. Unknown timeouts stay NULL.
	for _, col := range []struct{ name, definition string }{
		{"resolved_service_tier", "TEXT NOT NULL DEFAULT ''"},
		{"effective_wall_timeout_sec", "INTEGER"},
		{"effective_idle_timeout_sec", "INTEGER"},
	} {
		var exists bool
		if err := tx.QueryRow(`SELECT EXISTS(SELECT 1 FROM pragma_table_info('dispatches') WHERE name = ?)`, col.name).Scan(&exists); err != nil {
			return err
		}
		if !exists {
			if _, err := tx.Exec("ALTER TABLE dispatches ADD COLUMN " + col.name + " " + col.definition); err != nil {
				return fmt.Errorf("add dispatches.%s: %w", col.name, err)
			}
		}
	}
	if _, err := tx.Exec("SELECT " + taskColumns + " FROM tasks LIMIT 0"); err != nil {
		return fmt.Errorf("incompatible state database, use a fresh FORKEEP_HOME: %w", err)
	}
	if _, err := tx.Exec("SELECT " + dispatchColumns + " FROM dispatches LIMIT 0"); err != nil {
		return fmt.Errorf("incompatible state database, use a fresh FORKEEP_HOME: %w", err)
	}
	if userVersion < currentSchemaVersion {
		if _, err := tx.Exec(fmt.Sprintf("PRAGMA user_version = %d", currentSchemaVersion)); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *Store) Close() error {
	return s.db.Close()
}

func (s *Store) withTx(ctx context.Context, fn func(*sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

const taskColumns = `id, name, repo_root, title, mode, placement, worktree_path, branch_name, base_commit,
	status, active_dispatch_id, session_agent_id, provider_session_id, last_head_sha, last_dirty_hash, created_at, updated_at`

const dispatchColumns = `id, task_id, seq_no, kind, depth, agent_id, resolved_model, resolved_effort, resolved_service_tier, sandbox_policy,
	provider_session_id, pid, pgid, exec_status, work_outcome, delta_injected, artifact_dir, report_json, exit_code,
	error_message, last_activity_at, started_at, ended_at, effective_wall_timeout_sec, effective_idle_timeout_sec`

type scanner interface{ Scan(...any) error }

func scanTask(row scanner, extra ...any) (protocol.Task, error) {
	var t protocol.Task
	dest := []any{&t.ID, &t.Name, &t.RepoRoot, &t.Title, &t.Mode, &t.Placement, &t.WorktreePath, &t.BranchName, &t.BaseCommit,
		&t.Status, &t.ActiveDispatchID, &t.SessionAgentID, &t.ProviderSessionID, &t.LastHeadSHA, &t.LastDirtyHash, &t.CreatedAt, &t.UpdatedAt}
	err := row.Scan(append(dest, extra...)...)
	if errors.Is(err, sql.ErrNoRows) {
		err = ErrNotFound
	}
	return t, err
}

func scanDispatch(row scanner) (protocol.Dispatch, error) {
	var d protocol.Dispatch
	var report string
	err := row.Scan(&d.ID, &d.TaskID, &d.SeqNo, &d.Kind, &d.Depth, &d.AgentID, &d.ResolvedModel, &d.ResolvedEffort, &d.ResolvedServiceTier, &d.SandboxPolicy,
		&d.ProviderSessionID, &d.PID, &d.PGID, &d.ExecStatus, &d.WorkOutcome, &d.DeltaInjected, &d.ArtifactDir, &report, &d.ExitCode,
		&d.ErrorMessage, &d.LastActivityAt, &d.StartedAt, &d.EndedAt, &d.EffectiveWallTimeoutSec, &d.EffectiveIdleTimeoutSec)
	if errors.Is(err, sql.ErrNoRows) {
		err = ErrNotFound
	}
	if err == nil && report != "" {
		err = json.Unmarshal([]byte(report), &d.Report)
	}
	d.FailureKind, d.Retryable = protocol.ClassifyFailure(d.ExecStatus, d.AgentID, d.ErrorMessage)
	return d, err
}

func (s *Store) GetTask(ctx context.Context, id string) (protocol.Task, error) {
	return scanTask(s.db.QueryRowContext(ctx, "SELECT "+taskColumns+" FROM tasks WHERE id = ?", id))
}

func (s *Store) FindOpenTaskByName(ctx context.Context, repoRoot, name string) (protocol.Task, error) {
	return scanTask(s.db.QueryRowContext(ctx,
		"SELECT "+taskColumns+" FROM tasks WHERE repo_root = ? AND name = ? AND status != 'closed' LIMIT 1",
		repoRoot, name))
}

func (s *Store) FindOpenTasksByName(ctx context.Context, name string) ([]protocol.Task, error) {
	return s.listTasks(ctx, "WHERE name = ? AND status != 'closed' ORDER BY updated_at DESC", name)
}

func (s *Store) GetDispatch(ctx context.Context, id string) (protocol.Dispatch, error) {
	return scanDispatch(s.db.QueryRowContext(ctx, "SELECT "+dispatchColumns+" FROM dispatches WHERE id = ?", id))
}

func (s *Store) SessionServiceTier(ctx context.Context, taskID, agentID, providerSessionID string) (string, error) {
	var tier string
	err := s.db.QueryRowContext(ctx, `SELECT resolved_service_tier FROM dispatches
		WHERE task_id = ? AND agent_id = ? AND provider_session_id = ? AND kind != 'followup'
		ORDER BY seq_no DESC LIMIT 1`, taskID, agentID, providerSessionID).Scan(&tier)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return tier, err
}

// PreviousSessionUsage scans back to the latest earlier usage for the same task,
// agent and provider session, returning nil, false, nil if none was recorded.
// Skipping turns interrupted or crashed before reporting lets the next settled
// turn account for the missing increment exactly once in the session sum.
func (s *Store) PreviousSessionUsage(ctx context.Context, dispatchID string) (prev *protocol.TokenUsage, legacy bool, err error) {
	var d protocol.Dispatch
	err = s.db.QueryRowContext(ctx, `SELECT task_id, seq_no, kind, agent_id, provider_session_id
		FROM dispatches WHERE id = ?`, dispatchID).Scan(&d.TaskID, &d.SeqNo, &d.Kind, &d.AgentID, &d.ProviderSessionID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, ErrNotFound
	}
	if err != nil {
		return nil, false, err
	}
	if d.ProviderSessionID == "" {
		if d.Kind == protocol.DispatchFollowup {
			return nil, false, fmt.Errorf("followup dispatch %s has no provider session ID", dispatchID)
		}
		return nil, false, nil
	}

	rows, err := s.db.QueryContext(ctx, `SELECT report_json FROM dispatches
		WHERE task_id = ? AND agent_id = ? AND provider_session_id = ? AND seq_no < ? AND report_json != ''
		ORDER BY seq_no DESC`, d.TaskID, d.AgentID, d.ProviderSessionID, d.SeqNo)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, false, err
		}
		var rep protocol.WorkerReport
		if err := json.Unmarshal(raw, &rep); err != nil {
			return nil, false, err
		}
		if rep.UsageTotal != nil {
			return rep.UsageTotal, false, nil
		}
		if rep.Usage != nil {
			return rep.Usage, true, nil
		}
	}
	return nil, false, rows.Err()
}

func (s *Store) FindActiveEditTask(ctx context.Context, worktreePath string) (*protocol.Task, error) {
	tasks, err := s.listTasks(ctx, "WHERE mode = 'edit' AND status = 'running'")
	if err != nil {
		return nil, err
	}
	for i := range tasks {
		if workspace.PathsOverlap(tasks[i].WorktreePath, worktreePath) {
			return &tasks[i], nil
		}
	}
	return nil, nil
}

func checkLease(ctx context.Context, tx *sql.Tx, path string, exclusive bool) error {
	query := "SELECT worktree_path FROM tasks WHERE mode = 'edit' AND status = 'running'"
	if !exclusive {
		// Shared edits may coexist only with workers that are still executing.
		query += " AND EXISTS (SELECT 1 FROM dispatches WHERE id = tasks.active_dispatch_id AND exec_status != 'running')"
	}
	rows, err := tx.QueryContext(ctx, query)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var existing string
		if err := rows.Scan(&existing); err != nil {
			return err
		}
		if workspace.PathsOverlap(existing, path) {
			return ErrLeaseBusy
		}
	}
	return rows.Err()
}

func (s *Store) CreateTaskAndDispatch(ctx context.Context, t protocol.Task, d protocol.Dispatch, acquireLease bool) error {
	return s.withTx(ctx, func(tx *sql.Tx) error {
		if acquireLease || t.Mode == protocol.ModeEdit {
			if err := checkLease(ctx, tx, t.WorktreePath, acquireLease); err != nil {
				return err
			}
		}
		_, err := tx.ExecContext(ctx, "INSERT INTO tasks("+taskColumns+") VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
			t.ID, t.Name, t.RepoRoot, t.Title, t.Mode, t.Placement, t.WorktreePath, t.BranchName, t.BaseCommit,
			t.Status, t.ActiveDispatchID, t.SessionAgentID, t.ProviderSessionID, t.LastHeadSHA, t.LastDirtyHash, t.CreatedAt, t.UpdatedAt)
		if err != nil {
			if strings.Contains(err.Error(), "UNIQUE constraint failed") && t.Name != "" {
				return ErrNameExists
			}
			return err
		}
		return insertDispatchTx(ctx, tx, d)
	})
}

func (s *Store) StartFollowupOrRetryDispatch(ctx context.Context, taskID string, d protocol.Dispatch, clearSession, acquireLease, promoteToEdit bool) (protocol.Task, error) {
	var updated protocol.Task
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		t, err := scanTask(tx.QueryRowContext(ctx, "SELECT "+taskColumns+" FROM tasks WHERE id = ?", taskID))
		if err != nil {
			return err
		}
		if promoteToEdit && t.Mode == protocol.ModeReadonly {
			t.Mode = protocol.ModeEdit
		}
		if acquireLease || t.Mode == protocol.ModeEdit {
			if err := checkLease(ctx, tx, t.WorktreePath, acquireLease); err != nil {
				return err
			}
		}
		if t.Status != protocol.TaskDormant {
			return fmt.Errorf("task %s is %s", taskID, t.Status)
		}
		if err := tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(seq_no), 0) + 1 FROM dispatches WHERE task_id = ?", taskID).Scan(&d.SeqNo); err != nil {
			return err
		}
		if err := insertDispatchTx(ctx, tx, d); err != nil {
			return err
		}
		if clearSession {
			t.ProviderSessionID = ""
		}
		t.Status, t.ActiveDispatchID, t.SessionAgentID, t.UpdatedAt = protocol.TaskRunning, d.ID, d.AgentID, d.StartedAt
		_, err = tx.ExecContext(ctx, `UPDATE tasks SET mode = ?, status = ?, active_dispatch_id = ?, session_agent_id = ?, provider_session_id = ?, updated_at = ?
			WHERE id = ?`, t.Mode, t.Status, t.ActiveDispatchID, t.SessionAgentID, t.ProviderSessionID, t.UpdatedAt, t.ID)
		updated = t
		return err
	})
	return updated, err
}

func insertDispatchTx(ctx context.Context, tx *sql.Tx, d protocol.Dispatch) error {
	_, err := tx.ExecContext(ctx, "INSERT INTO dispatches("+dispatchColumns+") VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
		d.ID, d.TaskID, d.SeqNo, d.Kind, d.Depth, d.AgentID, d.ResolvedModel, d.ResolvedEffort, d.ResolvedServiceTier, d.SandboxPolicy,
		d.ProviderSessionID, d.PID, d.PGID, d.ExecStatus, d.WorkOutcome, d.DeltaInjected, d.ArtifactDir, "", d.ExitCode,
		d.ErrorMessage, d.LastActivityAt, d.StartedAt, d.EndedAt, d.EffectiveWallTimeoutSec, d.EffectiveIdleTimeoutSec)
	return err
}

func (s *Store) UpdateDispatchProcess(ctx context.Context, id string, pid, pgid int) error {
	res, err := s.db.ExecContext(ctx, "UPDATE dispatches SET pid = ?, pgid = ? WHERE id = ? AND exec_status = 'running'", pid, pgid, id)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil || n > 0 {
		return err
	}
	// Stop can win before OnStarted. Persist identity while the lease is still held.
	res, err = s.db.ExecContext(ctx, `UPDATE dispatches SET pid=?, pgid=? WHERE id=? AND exec_status='stopped'
 AND EXISTS(SELECT 1 FROM tasks WHERE active_dispatch_id=?)`, pid, pgid, id, id)
	if err != nil {
		return err
	}
	n, err = res.RowsAffected()
	if err == nil && n == 0 {
		return ErrNotFound
	}
	return err
}

func (s *Store) BindDispatchSession(ctx context.Context, dispatchID, taskID, sessionID string) error {
	if sessionID == "" {
		return nil
	}
	return s.withTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, "UPDATE dispatches SET provider_session_id = ? WHERE id = ? AND task_id = ? AND exec_status = 'running'", sessionID, dispatchID, taskID)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil || n == 0 {
			return err
		}
		_, err = tx.ExecContext(ctx, "UPDATE tasks SET provider_session_id = ?, updated_at = ? WHERE id = ? AND active_dispatch_id = ?", sessionID, time.Now().Unix(), taskID, dispatchID)
		return err
	})
}

func (s *Store) SettleDispatch(ctx context.Context, id string, status protocol.ExecStatus, report *protocol.WorkerReport, exitCode *int, errMsg, headSHA, dirtyHash string, lastActivityAt int64) (bool, error) {
	return s.SettleDispatchWithExit(ctx, id, status, report, exitCode, errMsg, headSHA, dirtyHash, lastActivityAt, true)
}

func (s *Store) SettleDispatchWithExit(ctx context.Context, id string, status protocol.ExecStatus, report *protocol.WorkerReport, exitCode *int, errMsg, headSHA, dirtyHash string, lastActivityAt int64, confirmed bool) (bool, error) {
	outcome := protocol.OutcomeUnreported
	var reportJSON string
	if report != nil {
		b, err := json.Marshal(report)
		if err != nil {
			return false, err
		}
		reportJSON, outcome = string(b), report.Outcome
	}
	var settled bool
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		now := time.Now().Unix()
		res, err := tx.ExecContext(ctx, `UPDATE dispatches SET exec_status = ?, work_outcome = ?, report_json = ?, exit_code = ?, error_message = ?, ended_at = ?,
			last_activity_at = CASE WHEN ? > 0 THEN MAX(last_activity_at, ?) ELSE last_activity_at END
			WHERE id = ? AND exec_status = 'running'`, status, outcome, reportJSON, exitCode, errMsg, now, lastActivityAt, lastActivityAt, id)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil || n == 0 {
			return err
		}
		_, err = tx.ExecContext(ctx, `UPDATE tasks SET
 status = CASE WHEN ? THEN 'dormant' ELSE status END,
 active_dispatch_id = CASE WHEN ? THEN '' ELSE active_dispatch_id END, updated_at = ?,
 last_head_sha = COALESCE(NULLIF(?, ''), last_head_sha), last_dirty_hash = COALESCE(NULLIF(?, ''), last_dirty_hash)
			WHERE id = (SELECT task_id FROM dispatches WHERE id = ?) AND active_dispatch_id = ?`, confirmed, confirmed, now, headSHA, dirtyHash, id, id)
		settled = true
		return err
	})
	return settled && err == nil, err
}

// Only the caller that wins the transition may signal the process group.
// Task lease release happens separately via ReleaseTaskDispatch once process exit is confirmed.
func (s *Store) StopDispatch(ctx context.Context, id, reason string, lastActivityAt int64) (protocol.Dispatch, bool, error) {
	var d protocol.Dispatch
	var stopped bool
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		now := time.Now().Unix()
		res, err := tx.ExecContext(ctx, `UPDATE dispatches SET exec_status = 'stopped', error_message = ?, ended_at = ?,
			last_activity_at = CASE WHEN ? > 0 THEN MAX(last_activity_at, ?) ELSE last_activity_at END
			WHERE id = ? AND exec_status = 'running'`, reason, now, lastActivityAt, lastActivityAt, id)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		d, err = scanDispatch(tx.QueryRowContext(ctx, "SELECT "+dispatchColumns+" FROM dispatches WHERE id = ?", id))
		if err != nil || n == 0 {
			return err
		}
		stopped = true
		return nil
	})
	return d, stopped && err == nil, err
}

func (s *Store) ReleaseTaskDispatch(ctx context.Context, taskID, dispatchID string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE tasks SET status = 'dormant', active_dispatch_id = '', updated_at = ?
		WHERE id = ? AND active_dispatch_id = ?`, time.Now().Unix(), taskID, dispatchID)
	return err
}

func (s *Store) ListRunningTasks(ctx context.Context) ([]protocol.Task, error) {
	return s.listTasks(ctx, "WHERE status = 'running'")
}

func (s *Store) CountDormantTasks(ctx context.Context) (int, error) {
	var count int
	err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM tasks WHERE status = 'dormant'").Scan(&count)
	return count, err
}

type DormantFilter struct {
	RepoRoot          string
	ReadonlyOnly      bool
	UpdatedBeforeUnix int64
}

type DormantTask struct {
	Task        protocol.Task
	LatestSeqNo int
}

type DormantCloseTarget struct {
	ID          string
	UpdatedAt   int64
	LatestSeqNo int
}

const latestSeqNoSQL = `COALESCE((SELECT MAX(d.seq_no) FROM dispatches d WHERE d.task_id = tasks.id), 0)`

func (f DormantFilter) predicate() (string, []any) {
	where := `placement = 'current' AND status = 'dormant' AND active_dispatch_id = ''
		AND NOT EXISTS (
			SELECT 1 FROM dispatches d WHERE d.task_id = tasks.id AND d.exec_status = 'running'
		)`
	var args []any
	if f.RepoRoot != "" {
		where += " AND repo_root = ?"
		args = append(args, f.RepoRoot)
	}
	if f.ReadonlyOnly {
		where += " AND mode = 'readonly'"
	}
	if f.UpdatedBeforeUnix > 0 {
		where += " AND updated_at > 0 AND updated_at <= ?"
		args = append(args, f.UpdatedBeforeUnix)
	}
	return where, args
}

func (s *Store) ListDormantCurrentTasks(ctx context.Context, filter DormantFilter) ([]DormantTask, error) {
	where, args := filter.predicate()
	rows, err := s.db.QueryContext(ctx, "SELECT "+taskColumns+", "+latestSeqNoSQL+
		" FROM tasks WHERE "+where+" ORDER BY updated_at ASC, id ASC", args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []DormantTask
	for rows.Next() {
		var seq int
		task, err := scanTask(rows, &seq)
		if err != nil {
			return nil, err
		}
		out = append(out, DormantTask{Task: task, LatestSeqNo: seq})
	}
	return out, rows.Err()
}

func (s *Store) CloseDormantTasksIfIdle(ctx context.Context, targets []DormantCloseTarget, filter DormantFilter) (map[string]bool, error) {
	closed := make(map[string]bool, len(targets))
	if len(targets) == 0 {
		return closed, nil
	}
	where, args := filter.predicate()
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		// Preserve updated_at so archival does not push recent tasks out of ps.
		stmt, err := tx.PrepareContext(ctx, "UPDATE tasks SET status = 'closed' WHERE id = ? AND updated_at = ? AND "+
			latestSeqNoSQL+" = ? AND "+where)
		if err != nil {
			return err
		}
		defer stmt.Close()
		params := append([]any{nil, nil, nil}, args...)
		for _, target := range targets {
			params[0], params[1], params[2] = target.ID, target.UpdatedAt, target.LatestSeqNo
			res, err := stmt.ExecContext(ctx, params...)
			if err != nil {
				return err
			}
			n, err := res.RowsAffected()
			if err != nil {
				return err
			}
			if n > 0 {
				closed[target.ID] = true
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return closed, nil
}

func (s *Store) UpdateTaskStatus(ctx context.Context, id string, status protocol.TaskStatus) error {
	_, err := s.db.ExecContext(ctx, "UPDATE tasks SET status = ?, updated_at = ? WHERE id = ?", status, time.Now().Unix(), id)
	return err
}

func (s *Store) ListRunningDispatches(ctx context.Context) ([]protocol.Dispatch, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT "+dispatchColumns+" FROM dispatches WHERE exec_status = 'running'")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []protocol.Dispatch
	for rows.Next() {
		d, err := scanDispatch(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

func (s *Store) listTasks(ctx context.Context, suffix string, args ...any) ([]protocol.Task, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT "+taskColumns+" FROM tasks "+suffix, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []protocol.Task
	for rows.Next() {
		t, err := scanTask(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

func (s *Store) LatestDispatch(ctx context.Context, taskID string) (protocol.Dispatch, error) {
	return scanDispatch(s.db.QueryRowContext(ctx, "SELECT "+dispatchColumns+" FROM dispatches WHERE task_id = ? ORDER BY seq_no DESC LIMIT 1", taskID))
}

type RecentDispatchOutcome struct {
	ExecStatus   protocol.ExecStatus
	AgentID      string
	ErrorMessage string
}

func (s *Store) RecentDispatchStatuses(ctx context.Context, taskID string, limit int) ([]RecentDispatchOutcome, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT exec_status, agent_id, error_message FROM dispatches WHERE task_id = ? ORDER BY seq_no DESC LIMIT ?", taskID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []RecentDispatchOutcome
	for rows.Next() {
		var st RecentDispatchOutcome
		if err := rows.Scan(&st.ExecStatus, &st.AgentID, &st.ErrorMessage); err != nil {
			return nil, err
		}
		out = append(out, st)
	}
	return out, rows.Err()
}

func (s *Store) ListTasksWithLatestDispatch(ctx context.Context, repoRoot string, openOnly bool, limit int) ([]protocol.PSTaskSummary, int, error) {
	if limit < 0 {
		return nil, 0, fmt.Errorf("invalid limit %d: must be >= 0", limit)
	}
	var (
		clauses []string
		args    []any
	)
	if repoRoot != "" {
		clauses = append(clauses, "repo_root = ?")
		args = append(args, repoRoot)
	}
	if openOnly {
		clauses = append(clauses, "status != 'closed'")
	}
	where := ""
	if len(clauses) > 0 {
		where = " WHERE " + strings.Join(clauses, " AND ")
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = tx.Rollback() }()

	var total int
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM tasks"+where, args...).Scan(&total); err != nil {
		return nil, 0, err
	}
	query := "SELECT " + taskColumns + " FROM tasks" + where + " ORDER BY updated_at DESC"
	if limit > 0 {
		query += " LIMIT ?"
		args = append(args, limit)
	}
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, 0, err
	}
	var tasks []protocol.Task
	for rows.Next() {
		t, err := scanTask(rows)
		if err != nil {
			_ = rows.Close()
			return nil, 0, err
		}
		tasks = append(tasks, t)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, 0, err
	}
	_ = rows.Close()

	out := make([]protocol.PSTaskSummary, 0, len(tasks))
	for _, t := range tasks {
		d, err := scanDispatch(tx.QueryRowContext(ctx, "SELECT "+dispatchColumns+" FROM dispatches WHERE task_id = ? ORDER BY seq_no DESC LIMIT 1", t.ID))
		if errors.Is(err, ErrNotFound) {
			out = append(out, protocol.PSTaskSummary{Task: t})
			continue
		}
		if err != nil {
			return nil, 0, err
		}
		out = append(out, protocol.PSTaskSummary{Task: t, LatestDispatch: &d})
	}
	return out, total, nil
}

func (s *Store) ListGCTargetTasks(ctx context.Context, olderThanUnix int64) ([]protocol.Task, error) {
	tasks, err := s.listTasks(ctx, "WHERE placement = 'new_worktree' AND status IN ('dormant', 'closed') AND updated_at <= ? ORDER BY updated_at ASC", olderThanUnix)
	if err != nil || len(tasks) == 0 {
		return tasks, err
	}

	// A long-running task can settle before GC checks for active users again.
	rows, err := s.db.QueryContext(ctx, `SELECT worktree_path FROM tasks WHERE worktree_path != ''
		GROUP BY worktree_path
		HAVING MAX(updated_at) > ? OR MAX(CASE WHEN status = 'running' THEN 1 ELSE 0 END) = 1`, olderThanUnix)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var paths []string
	for rows.Next() {
		var path string
		if err := rows.Scan(&path); err != nil {
			return nil, err
		}
		paths = append(paths, path)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(paths) == 0 {
		return tasks, nil
	}

	// Resolve symlinks after releasing the store's single database connection.
	recent := make(map[string]bool, len(paths))
	var recentInfos []os.FileInfo
	for _, path := range paths {
		norm := gcWorktreePath(path)
		if norm == "" || recent[norm] {
			continue
		}
		recent[norm] = true
		if info, err := os.Stat(norm); err == nil && info.IsDir() {
			recentInfos = append(recentInfos, info)
		}
	}
	return slices.DeleteFunc(tasks, func(t protocol.Task) bool {
		norm := gcWorktreePath(t.WorktreePath)
		if recent[norm] {
			return true
		}
		// Case-insensitive volumes can give one directory multiple canonical paths.
		if len(recentInfos) == 0 {
			return false
		}
		info, err := os.Stat(norm)
		if err != nil || !info.IsDir() {
			return false
		}
		return slices.ContainsFunc(recentInfos, func(other os.FileInfo) bool {
			return os.SameFile(info, other)
		})
	}), nil
}

func gcWorktreePath(path string) string {
	if strings.TrimSpace(path) == "" {
		return ""
	}
	if canonical, err := workspace.CanonicalPath(path); err == nil {
		return canonical
	}
	return filepath.Clean(path)
}

type GCArtifactCandidate struct {
	DispatchID  string
	TaskID      string
	ArtifactDir string
}

func (s *Store) ListGCArtifactCandidates(ctx context.Context, olderThanUnix *int64) ([]GCArtifactCandidate, error) {
	const timestamps = `NULLIF(d.ended_at, 0), NULLIF(d.last_activity_at, 0), NULLIF(d.started_at, 0), NULLIF(t.updated_at, 0)`
	query := `SELECT d.id, d.task_id, d.artifact_dir
		FROM dispatches d JOIN tasks t ON t.id = d.task_id
		WHERE t.status = 'closed' AND t.active_dispatch_id = ''
		AND d.exec_status IN ('completed', 'start_failed', 'timed_out', 'stopped', 'crashed')`
	var args []any
	if olderThanUnix != nil {
		const effective = "COALESCE(" + timestamps + ")"
		query += " AND " + effective + " > 0 AND " + effective + " <= ?"
		args = append(args, *olderThanUnix)
	}
	query += " ORDER BY COALESCE(" + timestamps + ", 0) ASC, d.id ASC"
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var candidates []GCArtifactCandidate
	for rows.Next() {
		var c GCArtifactCandidate
		if err := rows.Scan(&c.DispatchID, &c.TaskID, &c.ArtifactDir); err != nil {
			return nil, err
		}
		candidates = append(candidates, c)
	}
	return candidates, rows.Err()
}
