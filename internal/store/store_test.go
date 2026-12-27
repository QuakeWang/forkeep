package store

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/QuakeWang/forkeep/internal/protocol"
)

func TestOpenSchemaVersion(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.db")
	checkState := func(db *sql.DB, version int, mode string) {
		t.Helper()
		var v int
		if err := db.QueryRow("PRAGMA user_version").Scan(&v); err != nil || v != version {
			t.Fatalf("user_version = %d, %v, want %d", v, err, version)
		}
		var journal string
		if err := db.QueryRow("PRAGMA journal_mode").Scan(&journal); err != nil || journal != mode {
			t.Fatalf("journal_mode = %q, %v, want %q", journal, err, mode)
		}
	}
	openV1 := func() *Store {
		t.Helper()
		s, err := Open(path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		checkState(s.db, 1, "wal")
		return s
	}
	prepareForReopen := func(s *Store, version int) {
		t.Helper()
		if _, err := s.db.Exec(fmt.Sprintf("PRAGMA journal_mode = DELETE; PRAGMA user_version = %d", version)); err != nil {
			t.Fatal(err)
		}
		checkState(s.db, version, "delete")
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}

	fresh := openV1()
	ctx := context.Background()
	task := protocol.Task{ID: "task_1", Name: "legacy", RepoRoot: "/repo"}
	dispatch := protocol.Dispatch{ID: "disp_1", TaskID: task.ID, SeqNo: 1}
	if err := fresh.CreateTaskAndDispatch(ctx, task, dispatch, false); err != nil {
		t.Fatal(err)
	}
	prepareForReopen(fresh, 0)

	upgraded := openV1()
	rows, _, err := upgraded.ListTasksWithLatestDispatch(ctx, "", false, 0)
	if err != nil || !reflect.DeepEqual(rows, []protocol.PSTaskSummary{{Task: task, LatestDispatch: &dispatch}}) {
		t.Fatalf("upgraded rows = %+v, %v", rows, err)
	}
	prepareForReopen(upgraded, 2)

	checkFuture := func() {
		t.Helper()
		before, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		const want = "incompatible state database schema version 2 (supported: 1); upgrade forkeep"
		if got, err := Open(path); got != nil || err == nil || err.Error() != want {
			t.Fatalf("opening future schema = %v, %v", got, err)
		}
		if after, err := os.ReadFile(path); err != nil || !bytes.Equal(before, after) {
			t.Fatalf("future database changed: %v", err)
		}
		for _, suffix := range []string{"-wal", "-shm"} {
			if _, err := os.Stat(path + suffix); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("unexpected %s file: %v", suffix, err)
			}
		}
	}
	checkFuture()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	checkState(db, 2, "delete")
	if _, err := db.Exec("PRAGMA journal_mode = WAL"); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	checkFuture()
}

func TestRejectFutureSchemaWithPendingWAL(t *testing.T) {
	dir := t.TempDir()
	source := filepath.Join(dir, "source.db")
	db, err := sql.Open("sqlite", source)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec("PRAGMA journal_mode = WAL; PRAGMA user_version = 2"); err != nil {
		t.Fatal(err)
	}
	// Simulate a database left with a committed, uncheckpointed version change.
	path := filepath.Join(dir, "state.db")
	for _, suffix := range []string{"", "-wal"} {
		data, err := os.ReadFile(source + suffix)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path+suffix, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	alias := filepath.Join(dir, "alias.db")
	if err := os.Symlink(path, alias); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{path, alias} {
		if got, err := Open(name); got != nil || err == nil || err.Error() != "incompatible state database schema version 2 (supported: 1); upgrade forkeep" {
			t.Fatalf("opening future WAL database %s = %v, %v", name, got, err)
		}
	}
	for _, suffix := range []string{"", "-wal"} {
		before, err := os.ReadFile(source + suffix)
		if err != nil {
			t.Fatal(err)
		}
		if after, err := os.ReadFile(path + suffix); err != nil || !bytes.Equal(before, after) {
			t.Errorf("changed %s: %v", path+suffix, err)
		}
	}
}

func TestUpgradeLegacyDispatches(t *testing.T) {
	ctx := context.Background()
	for _, tier := range []string{"", "fast"} {
		t.Run("tier="+tier, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "state.db")
			s, err := Open(path)
			if err != nil {
				t.Fatal(err)
			}
			legacy := protocol.Dispatch{ID: "old", TaskID: "task", ResolvedServiceTier: tier}
			if err := s.CreateTaskAndDispatch(ctx, protocol.Task{ID: legacy.TaskID}, legacy, false); err != nil {
				t.Fatal(err)
			}
			ddl := `ALTER TABLE dispatches DROP COLUMN effective_wall_timeout_sec;
				ALTER TABLE dispatches DROP COLUMN effective_idle_timeout_sec;
				PRAGMA user_version = 0;`
			if tier == "" {
				ddl += "ALTER TABLE dispatches DROP COLUMN resolved_service_tier"
			}
			if _, err := s.db.Exec(ddl); err != nil {
				t.Fatal(err)
			}
			if tier != "" {
				// Keep the committed changes in the WAL during the upgrade.
				defer s.Close()
			} else if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				s, err := Open(path)
				if err != nil {
					t.Fatal(err)
				}
				var v int
				if err := s.db.QueryRow("PRAGMA user_version").Scan(&v); err != nil || v != 1 {
					t.Fatalf("user_version = %d, %v", v, err)
				}
				got, err := s.GetDispatch(ctx, legacy.ID)
				if err != nil || !reflect.DeepEqual(got, legacy) {
					t.Fatalf("legacy dispatch = %+v, %v, want %+v", got, err, legacy)
				}
				if err := s.Close(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestDispatchServiceTier(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.db")
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	s, err := Open(path)
	check(err)
	legacy := protocol.Dispatch{ID: "old", TaskID: "old", ResolvedEffort: "high"}
	check(s.CreateTaskAndDispatch(ctx, protocol.Task{ID: legacy.TaskID}, legacy, false))
	_, err = s.db.Exec("ALTER TABLE dispatches DROP COLUMN resolved_service_tier")
	check(err)
	check(s.Close())

	s, err = Open(path)
	check(err)
	task := protocol.Task{ID: "task", Status: protocol.TaskDormant, SessionAgentID: "codex", ProviderSessionID: "s1"}
	first := protocol.Dispatch{ID: "first", TaskID: task.ID, SeqNo: 1, Kind: protocol.DispatchInitial,
		AgentID: "codex", ProviderSessionID: "s1", ResolvedServiceTier: "fast", ExecStatus: protocol.ExecCompleted}
	check(s.CreateTaskAndDispatch(ctx, task, first, false))
	for _, next := range []protocol.Dispatch{
		{ID: "send", Kind: protocol.DispatchFollowup, ProviderSessionID: "s1"},
		{ID: "retry", Kind: protocol.DispatchRetry, ProviderSessionID: "s2", ResolvedServiceTier: "default"},
	} {
		next.TaskID, next.AgentID, next.ExecStatus = task.ID, "codex", protocol.ExecRunning
		_, err = s.StartFollowupOrRetryDispatch(ctx, task.ID, next, next.Kind == protocol.DispatchRetry, false, false)
		check(err)
		_, err = s.SettleDispatch(ctx, next.ID, protocol.ExecCompleted, nil, nil, "", "", "", 0)
		check(err)
	}
	check(s.Close())

	s, err = Open(path)
	check(err)
	defer s.Close()
	for id, want := range map[string]string{"old": "", "first": "fast", "send": "", "retry": "default"} {
		got, err := s.GetDispatch(ctx, id)
		if err != nil || got.ResolvedServiceTier != want || (id == "old" && got.ResolvedEffort != "high") {
			t.Errorf("dispatch %s: got %+v, %v, want tier %q", id, got, err, want)
		}
	}
	for session, want := range map[string]string{"s1": "fast", "s2": "default", "missing": ""} {
		if got, err := s.SessionServiceTier(ctx, task.ID, "codex", session); err != nil || got != want {
			t.Errorf("session %s: got %q, %v, want %q", session, got, err, want)
		}
	}
}

func TestListGCTargetTasksSharedPaths(t *testing.T) {
	ctx := context.Background()
	s, err := Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	dir := t.TempDir()
	link := filepath.Join(t.TempDir(), "alias")
	if err := os.Symlink(dir, link); err != nil {
		t.Fatal(err)
	}
	for _, task := range []protocol.Task{
		{ID: "owner", WorktreePath: dir, Placement: protocol.PlacementNewWorktree, Status: protocol.TaskDormant, UpdatedAt: 1},
		{ID: "other", WorktreePath: dir + "-other", Placement: protocol.PlacementNewWorktree, Status: protocol.TaskClosed, UpdatedAt: 2},
		{ID: "reuse", WorktreePath: dir + "/", Placement: protocol.PlacementCurrent, Status: protocol.TaskDormant, UpdatedAt: 10},
		{ID: "alias", WorktreePath: link, Placement: protocol.PlacementCurrent, Status: protocol.TaskClosed, UpdatedAt: 20},
		{ID: "nested", WorktreePath: filepath.Join(dir, "child"), Placement: protocol.PlacementCurrent, Status: protocol.TaskRunning, UpdatedAt: 30},
	} {
		if err := s.CreateTaskAndDispatch(ctx, task, protocol.Dispatch{ID: "disp_" + task.ID, TaskID: task.ID}, false); err != nil {
			t.Fatal(err)
		}
	}
	for _, cutoff := range []int64{2, 10, 19, 20} {
		got, err := s.ListGCTargetTasks(ctx, cutoff)
		if err != nil {
			t.Fatal(err)
		}
		ids := make(map[string]bool)
		for _, task := range got {
			ids[task.ID] = true
		}
		if !ids["other"] || ids["owner"] != (cutoff >= 20) || len(ids) > 2 {
			t.Errorf("cutoff %d: unexpected targets %v", cutoff, ids)
		}
	}
}

func TestListGCArtifactCandidates(t *testing.T) {
	ctx := context.Background()
	s, err := Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for _, id := range []string{"b", "a", "activity", "start", "task", "zero", "negative", "recent", "dormant", "running", "active", "live", "empty", "unknown"} {
		task := protocol.Task{ID: "task_" + id, RepoRoot: "/repo", Placement: protocol.PlacementCurrent, Status: protocol.TaskClosed, UpdatedAt: 99}
		d := protocol.Dispatch{ID: id, TaskID: task.ID, ExecStatus: protocol.ExecCompleted, ArtifactDir: "/logs/" + id, EndedAt: 10}
		switch id {
		case "b":
			task.RepoRoot, task.Placement = "/other", protocol.PlacementNewWorktree
			d.ExecStatus = protocol.ExecStartFailed
		case "activity":
			d.ExecStatus, d.EndedAt, d.LastActivityAt, d.StartedAt = protocol.ExecTimedOut, 0, 3, 2
		case "start":
			d.ExecStatus, d.EndedAt, d.StartedAt = protocol.ExecStopped, 0, 4
		case "task":
			d.ExecStatus, d.EndedAt, task.UpdatedAt = protocol.ExecCrashed, 0, 5
		case "zero":
			d.EndedAt, task.UpdatedAt = 0, 0
		case "negative":
			d.EndedAt, d.LastActivityAt = -1, 5
		case "recent":
			d.EndedAt, d.LastActivityAt = 11, 1
		case "dormant":
			task.Status = protocol.TaskDormant
		case "running":
			task.Status = protocol.TaskRunning
		case "active":
			task.ActiveDispatchID = "other"
		case "live":
			d.ExecStatus = protocol.ExecRunning
		case "empty":
			d.ExecStatus = ""
		case "unknown":
			d.ExecStatus = "future_status"
		}
		if err := s.CreateTaskAndDispatch(ctx, task, d, false); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.db.Exec("UPDATE dispatches SET report_json = '{' WHERE id = 'a'"); err != nil {
		t.Fatal(err)
	}
	check := func(cutoff *int64, want string) {
		t.Helper()
		rows, err := s.ListGCArtifactCandidates(ctx, cutoff)
		if err != nil {
			t.Fatal(err)
		}
		var ids []string
		for _, c := range rows {
			if c.TaskID != "task_"+c.DispatchID || c.ArtifactDir != "/logs/"+c.DispatchID {
				t.Errorf("unexpected candidate: %+v", c)
			}
			ids = append(ids, c.DispatchID)
		}
		if fmt.Sprint(ids) != want {
			t.Fatalf("got %v, want %s", ids, want)
		}
	}
	cutoff := int64(10)
	check(&cutoff, "[activity start task a b]")
	check(nil, "[negative zero activity start task a b recent]")
}

func TestDormantCurrentTasks(t *testing.T) {
	ctx := context.Background()
	s, err := Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if got, err := s.CloseDormantTasksIfIdle(ctx, nil, DormantFilter{}); err != nil || got == nil || len(got) != 0 {
		t.Fatalf("empty batch = %v, %v", got, err)
	}

	ids := []string{"b", "a", "older", "zero", "recent", "edit", "other", "worktree", "running", "closed", "active", "anomaly"}
	var targets []DormantCloseTarget
	for _, id := range ids {
		task := protocol.Task{ID: id, RepoRoot: "/repo", Placement: protocol.PlacementCurrent, Mode: protocol.ModeReadonly, Status: protocol.TaskDormant, UpdatedAt: 10}
		d := protocol.Dispatch{ID: "disp_" + id, TaskID: id, ExecStatus: protocol.ExecCompleted}
		switch id {
		case "older":
			task.UpdatedAt = 5
		case "zero":
			task.UpdatedAt = 0
		case "recent":
			task.UpdatedAt = 11
		case "edit":
			task.Mode = protocol.ModeEdit
		case "other":
			task.RepoRoot = "/other"
		case "worktree":
			task.Placement = protocol.PlacementNewWorktree
		case "running":
			task.Status = protocol.TaskRunning
		case "closed":
			task.Status = protocol.TaskClosed
		case "active":
			task.ActiveDispatchID = d.ID
		case "anomaly":
			d.ExecStatus = protocol.ExecRunning
		}
		if err := s.CreateTaskAndDispatch(ctx, task, d, false); err != nil {
			t.Fatal(err)
		}
		targets = append(targets, DormantCloseTarget{ID: id, UpdatedAt: task.UpdatedAt, LatestSeqNo: d.SeqNo})
	}
	check := func(filter DormantFilter, want string) {
		t.Helper()
		tasks, err := s.ListDormantCurrentTasks(ctx, filter)
		var got []string
		for _, task := range tasks {
			got = append(got, task.Task.ID)
		}
		if err != nil || fmt.Sprint(got) != want {
			t.Fatalf("filter %+v: got %v, %v, want %s", filter, got, err, want)
		}
	}
	check(DormantFilter{}, "[zero older a b edit other recent]")
	filter := DormantFilter{RepoRoot: "/repo", ReadonlyOnly: true, UpdatedBeforeUnix: 10}
	check(filter, "[older a b]")

	// Fail the second update to prove earlier changes roll back with it.
	if _, err := s.db.Exec(`CREATE TRIGGER fail_close BEFORE UPDATE ON tasks WHEN OLD.id = 'a'
		BEGIN SELECT RAISE(ABORT, 'test rollback'); END`); err != nil {
		t.Fatal(err)
	}
	if closed, err := s.CloseDormantTasksIfIdle(ctx, targets, filter); err == nil || len(closed) != 0 {
		t.Fatalf("failed batch = %v, %v", closed, err)
	}
	check(filter, "[older a b]")
	if _, err := s.db.Exec("DROP TRIGGER fail_close"); err != nil {
		t.Fatal(err)
	}
	// A dispatch started after listing must prevent the conditional update.
	d := protocol.Dispatch{ID: "next", TaskID: "b", ExecStatus: protocol.ExecRunning, StartedAt: 10}
	if _, err := s.StartFollowupOrRetryDispatch(ctx, "b", d, false, false, false); err != nil {
		t.Fatal(err)
	}
	closed, err := s.CloseDormantTasksIfIdle(ctx, targets, filter)
	if err != nil || !reflect.DeepEqual(closed, map[string]bool{"older": true, "a": true}) {
		t.Fatalf("closed = %v, %v", closed, err)
	}
	rows, _, err := s.ListTasksWithLatestDispatch(ctx, "", false, protocol.DefaultPSLimit)
	if err != nil || len(rows) != len(ids) || rows[0].Task.ID != "recent" {
		t.Fatalf("unexpected ps order: %v, %v", rows, err)
	}
	for _, row := range rows {
		task := row.Task
		if closed[task.ID] && (task.Status != protocol.TaskClosed || task.UpdatedAt != map[string]int64{"older": 5, "a": 10}[task.ID]) {
			t.Errorf("unexpected archived task: %+v", task)
		}
	}
	// Same-second completed follow-up advances seq_no and must block stale-snapshot close.
	sameSec := protocol.Dispatch{ID: "same_sec", TaskID: "recent", Kind: protocol.DispatchFollowup, SeqNo: 2, ExecStatus: protocol.ExecCompleted}
	if err := s.withTx(ctx, func(tx *sql.Tx) error { return insertDispatchTx(ctx, tx, sameSec) }); err != nil {
		t.Fatal(err)
	}
	staleTarget := DormantCloseTarget{ID: "recent", UpdatedAt: 11, LatestSeqNo: 1}
	if got, err := s.CloseDormantTasksIfIdle(ctx, []DormantCloseTarget{staleTarget}, DormantFilter{}); err != nil || len(got) != 0 {
		t.Fatalf("stale seq_no target closed: %v, %v", got, err)
	}
}

func newDispatchStore(t *testing.T) *Store {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func TestDispatchLastActivity(t *testing.T) {
	ctx, s := context.Background(), newDispatchStore(t)
	for _, op := range []string{"settle", "stop"} {
		for _, tc := range []struct{ last, want int64 }{{-1, 100}, {0, 100}, {90, 100}, {120, 120}} {
			id := fmt.Sprintf("%s_%d", op, tc.last)
			d := protocol.Dispatch{ID: id, TaskID: "task_" + id, ExecStatus: protocol.ExecRunning, LastActivityAt: 100}
			err := s.CreateTaskAndDispatch(ctx, protocol.Task{ID: d.TaskID, Status: protocol.TaskRunning, ActiveDispatchID: id}, d, false)
			if err != nil {
				t.Fatal(err)
			}
			var ok bool
			if op == "settle" {
				ok, err = s.SettleDispatch(ctx, id, protocol.ExecCompleted, nil, nil, "", "", "", tc.last)
			} else {
				_, ok, err = s.StopDispatch(ctx, id, "stop", tc.last)
			}
			got, readErr := s.GetDispatch(ctx, id)
			if err != nil || !ok || readErr != nil || got.LastActivityAt != tc.want || got.EndedAt <= tc.want {
				t.Errorf("%s: got %+v, want activity %d, errors: %v, %v", id, got, tc.want, err, readErr)
			}
		}
	}
}

func TestDispatchFailureClassification(t *testing.T) {
	ctx, s := context.Background(), newDispatchStore(t)
	yes, no := true, false
	const denied = "agy headless permission denied: command"
	const timeout = "worker exceeded wall timeout after provider error: "
	for i, tc := range []struct {
		status         protocol.ExecStatus
		agent, message string
		kind           protocol.FailureKind
		retry          *bool
	}{
		{protocol.ExecCompleted, "agy", denied, "", nil},
		{protocol.ExecStartFailed, "codex", "violates our usage policy", protocol.FailureStartFailed, &yes},
		{protocol.ExecCrashed, "codex", denied, protocol.FailureProcessCrashed, &yes},
		{protocol.ExecTimedOut, "agy", "worker exceeded idle timeout", protocol.FailureTimedOut, &yes},
		{protocol.ExecTimedOut, "agy", timeout + denied, protocol.FailurePermissionDenied, &no},
		{protocol.ExecCrashed, "codex", "Flagged for possible cybersecurity risk", protocol.FailureSafetyPolicy, &no},
		{protocol.ExecTimedOut, "codex", timeout + "SAFETY POLICY REJECTED: details", protocol.FailureSafetyPolicy, &no},
		{protocol.ExecCrashed, "codex", "a draft mentions safety policy rejected: details", protocol.FailureProcessCrashed, &yes},
	} {
		id := fmt.Sprintf("disp_%d", i)
		d := protocol.Dispatch{ID: id, TaskID: "task_" + id, AgentID: tc.agent, ExecStatus: tc.status, ErrorMessage: tc.message}
		if err := s.CreateTaskAndDispatch(ctx, protocol.Task{ID: d.TaskID}, d, false); err != nil {
			t.Fatal(err)
		}
		if got, err := s.LatestDispatch(ctx, d.TaskID); err != nil || got.FailureKind != tc.kind || !reflect.DeepEqual(got.Retryable, tc.retry) {
			t.Errorf("case %+v: got %+v, %v", tc, got, err)
		}
	}
}

func TestPreviousSessionUsage(t *testing.T) {
	ctx := context.Background()
	s, err := Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	old := &protocol.TokenUsage{InputTokens: 10}
	total := &protocol.TokenUsage{InputTokens: 15, OutputTokens: 4, ReasoningOutputTokens: 2}
	latest := &protocol.TokenUsage{InputTokens: 3}
	for _, tc := range []struct {
		id, agent, session string
		kind               protocol.DispatchKind
		report             *protocol.WorkerReport
		want               *protocol.TokenUsage
		legacy             bool
	}{
		{"first", "codex", "s1", protocol.DispatchInitial, &protocol.WorkerReport{Usage: old}, nil, false},
		{"transition", "codex", "s1", protocol.DispatchFollowup, &protocol.WorkerReport{Usage: &protocol.TokenUsage{InputTokens: 5}, UsageTotal: total}, old, true},
		{"no-usage", "codex", "s1", protocol.DispatchFollowup, &protocol.WorkerReport{Summary: "no usage"}, total, false},
		{"no-report", "codex", "s1", protocol.DispatchFollowup, nil, total, false},
		{"reset", "codex", "s1", protocol.DispatchFollowup, &protocol.WorkerReport{UsageTotal: latest}, total, false},
		{"after-reset", "codex", "s1", protocol.DispatchFollowup, nil, latest, false},
		{"new-session", "codex", "s2", protocol.DispatchRetry, nil, nil, false},
		{"new-agent", "other", "s1", protocol.DispatchRetry, nil, nil, false},
		{"unbound-retry", "codex", "", protocol.DispatchRetry, nil, nil, false},
	} {
		d := protocol.Dispatch{ID: tc.id, TaskID: "task", SeqNo: 1, Kind: tc.kind, AgentID: tc.agent, ProviderSessionID: tc.session, ExecStatus: protocol.ExecRunning}
		if d.Kind == protocol.DispatchInitial {
			task := protocol.Task{ID: d.TaskID, Status: protocol.TaskRunning, ActiveDispatchID: d.ID}
			if err := s.CreateTaskAndDispatch(ctx, task, d, false); err != nil {
				t.Fatal(err)
			}
		} else if _, err := s.StartFollowupOrRetryDispatch(ctx, d.TaskID, d, d.Kind == protocol.DispatchRetry, false, false); err != nil {
			t.Fatal(err)
		}
		if ok, err := s.SettleDispatch(ctx, d.ID, protocol.ExecCompleted, tc.report, nil, "", "", "", 0); err != nil || !ok {
			t.Fatalf("settle %s: %v, %v", d.ID, ok, err)
		}
		got, legacy, err := s.PreviousSessionUsage(ctx, d.ID)
		if err != nil || !reflect.DeepEqual(got, tc.want) || legacy != tc.legacy {
			t.Fatalf("%s: got (%+v, %t, %v), want (%+v, %t, nil)", d.ID, got, legacy, err, tc.want, tc.legacy)
		}
	}
	missing := protocol.Dispatch{ID: "missing", TaskID: "task", Kind: protocol.DispatchFollowup, AgentID: "codex"}
	if _, err := s.StartFollowupOrRetryDispatch(ctx, missing.TaskID, missing, false, false, false); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.PreviousSessionUsage(ctx, missing.ID); err == nil {
		t.Fatal("expected error for followup without a session ID")
	}
	if _, _, err := s.PreviousSessionUsage(ctx, "unknown"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
	if _, err := s.db.ExecContext(ctx, "UPDATE dispatches SET report_json = '{' WHERE id = 'reset'"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.PreviousSessionUsage(ctx, "after-reset"); err == nil {
		t.Fatal("expected error for invalid baseline JSON")
	}
}

func TestListTasksWithLatestDispatchLimit(t *testing.T) {
	ctx := context.Background()
	s, err := Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for i := 0; i < 52; i++ {
		task := protocol.Task{ID: fmt.Sprintf("task_%d", i), RepoRoot: "/repoA", Status: protocol.TaskDormant, UpdatedAt: int64(i)}
		switch i {
		case 0:
			task.RepoRoot = "/repoB"
		case 1:
			task.Status = protocol.TaskClosed
		}
		d := protocol.Dispatch{ID: "disp_" + task.ID, TaskID: task.ID, ExecStatus: protocol.ExecCompleted}
		if err := s.CreateTaskAndDispatch(ctx, task, d, false); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct{ limit, want int }{{50, 50}, {52, 52}, {0, 52}, {10, 10}} {
		rows, total, err := s.ListTasksWithLatestDispatch(ctx, "", false, tc.limit)
		if err != nil || len(rows) != tc.want || total != 52 {
			t.Fatalf("limit %d: got %d rows, total=%d, err=%v", tc.limit, len(rows), total, err)
		}
		for i, row := range rows {
			if row.Task.UpdatedAt != int64(51-i) {
				t.Fatalf("limit %d: row %d has updated_at=%d", tc.limit, i, row.Task.UpdatedAt)
			}
		}
	}
	if _, _, err := s.ListTasksWithLatestDispatch(ctx, "", false, -1); err == nil {
		t.Fatal("negative limit accepted")
	}
	if _, err := s.db.ExecContext(ctx, "DELETE FROM dispatches WHERE task_id = 'task_51'"); err != nil {
		t.Fatal(err)
	}
	rows, total, err := s.ListTasksWithLatestDispatch(ctx, "/repoA", true, 1)
	if err != nil || total != 50 || len(rows) != 1 || rows[0].Task.ID != "task_51" || rows[0].LatestDispatch != nil {
		t.Fatalf("filtered rows=%+v, total=%d, err=%v", rows, total, err)
	}
	rows, total, err = s.ListTasksWithLatestDispatch(ctx, "/missing", true, 0)
	if err != nil || total != 0 || rows == nil || len(rows) != 0 {
		t.Fatalf("empty rows=%#v, total=%d, err=%v", rows, total, err)
	}
}

func TestListTasksWithMissingDispatch(t *testing.T) {
	ctx := context.Background()
	s, err := Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for i, id := range []string{"complete", "missing"} {
		task := protocol.Task{ID: id, Status: protocol.TaskDormant, UpdatedAt: int64(i)}
		d := protocol.Dispatch{ID: "disp_" + id, TaskID: id, ExecStatus: protocol.ExecCompleted}
		if err := s.CreateTaskAndDispatch(ctx, task, d, false); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.db.ExecContext(ctx, "DELETE FROM dispatches WHERE task_id = 'missing'"); err != nil {
		t.Fatal(err)
	}
	rows, total, err := s.ListTasksWithLatestDispatch(ctx, "", false, 10)
	if err != nil || total != 2 || len(rows) != 2 || rows[0].Task.ID != "missing" || rows[0].LatestDispatch != nil ||
		rows[1].LatestDispatch == nil || rows[1].LatestDispatch.ID != "disp_complete" {
		t.Fatalf("unexpected summaries: %+v, err=%v", rows, err)
	}
}

func TestTaskNamePartialUniquenessFiltersAndStopFencing(t *testing.T) {
	ctx := context.Background()
	s, err := Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Create open named tasks across repos; duplicate in same repo must fail with ErrNameExists.
	t1 := protocol.Task{ID: "task_a1", Name: "coder", RepoRoot: "/repoA", Status: protocol.TaskDormant, SessionAgentID: "codex", UpdatedAt: 10}
	d1 := protocol.Dispatch{ID: "disp_a1", TaskID: "task_a1", SeqNo: 1, ExecStatus: protocol.ExecCrashed}
	if err := s.CreateTaskAndDispatch(ctx, t1, d1, false); err != nil {
		t.Fatal(err)
	}
	tDup := protocol.Task{ID: "task_a2", Name: "coder", RepoRoot: "/repoA", Status: protocol.TaskDormant, SessionAgentID: "codex", UpdatedAt: 11}
	if err := s.CreateTaskAndDispatch(ctx, tDup, protocol.Dispatch{ID: "disp_a2", TaskID: "task_a2", SeqNo: 1, ExecStatus: protocol.ExecRunning}, false); !errors.Is(err, ErrNameExists) {
		t.Fatalf("expected ErrNameExists, got %v", err)
	}
	tOther := protocol.Task{ID: "task_b1", Name: "coder", RepoRoot: "/repoB", Status: protocol.TaskDormant, SessionAgentID: "codex", UpdatedAt: 12}
	if err := s.CreateTaskAndDispatch(ctx, tOther, protocol.Dispatch{ID: "disp_b1", TaskID: "task_b1", SeqNo: 1, ExecStatus: protocol.ExecCompleted}, false); err != nil {
		t.Fatalf("same name in another repo should succeed: %v", err)
	}

	// Closing task_a1 frees the name "coder" in /repoA.
	if err := s.UpdateTaskStatus(ctx, "task_a1", protocol.TaskClosed); err != nil {
		t.Fatal(err)
	}
	if err := s.CreateTaskAndDispatch(ctx, tDup, protocol.Dispatch{ID: "disp_a2", TaskID: "task_a2", SeqNo: 1, ExecStatus: protocol.ExecCompleted}, false); err != nil {
		t.Fatalf("reusing name after close failed: %v", err)
	}

	// Repo-filtered listing only returns /repoB rows; openOnly hides closed task_a1 in /repoA.
	rowsB, total, err := s.ListTasksWithLatestDispatch(ctx, "/repoB", false, 10)
	if err != nil || total != 1 || len(rowsB) != 1 || rowsB[0].Task.ID != "task_b1" {
		t.Fatalf("filtered list = %+v err=%v", rowsB, err)
	}
	rowsAOpen, total, err := s.ListTasksWithLatestDispatch(ctx, "/repoA", true, 10)
	if err != nil || total != 1 || len(rowsAOpen) != 1 || rowsAOpen[0].Task.ID != "task_a2" {
		t.Fatalf("openOnly /repoA = %+v err=%v", rowsAOpen, err)
	}

	// RecentDispatchStatuses returns newest-first statuses.
	if _, err := s.StartFollowupOrRetryDispatch(ctx, "task_a2", protocol.Dispatch{ID: "disp_a2_2", TaskID: "task_a2", ExecStatus: protocol.ExecRunning}, true, false, false); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SettleDispatch(ctx, "disp_a2_2", protocol.ExecTimedOut, nil, nil, "timeout", "", "", 0); err != nil {
		t.Fatal(err)
	}
	if _, err := s.StartFollowupOrRetryDispatch(ctx, "task_a2", protocol.Dispatch{ID: "disp_a2_3", TaskID: "task_a2", ExecStatus: protocol.ExecRunning}, true, false, false); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SettleDispatch(ctx, "disp_a2_3", protocol.ExecCrashed, nil, nil, "crash", "", "", 0); err != nil {
		t.Fatal(err)
	}
	gotStatuses, err := s.RecentDispatchStatuses(ctx, "task_a2", 3)
	wantStatuses := []RecentDispatchOutcome{
		{ExecStatus: protocol.ExecCrashed, ErrorMessage: "crash"},
		{ExecStatus: protocol.ExecTimedOut, ErrorMessage: "timeout"},
		{ExecStatus: protocol.ExecCompleted},
	}
	if err != nil || !reflect.DeepEqual(gotStatuses, wantStatuses) {
		t.Fatalf("RecentDispatchStatuses = %v, want %v (err=%v)", gotStatuses, wantStatuses, err)
	}

	// StopDispatch fences the dispatch as stopped without releasing the task lease until ReleaseTaskDispatch runs.
	if _, err := s.StartFollowupOrRetryDispatch(ctx, "task_a2", protocol.Dispatch{ID: "disp_a2_4", TaskID: "task_a2", ExecStatus: protocol.ExecRunning}, false, false, false); err != nil {
		t.Fatal(err)
	}
	if _, stopped, err := s.StopDispatch(ctx, "disp_a2_4", "test_stop", 0); err != nil || !stopped {
		t.Fatalf("StopDispatch: stopped=%v err=%v", stopped, err)
	}
	// Late BindDispatchSession after StopDispatch must not update tasks.provider_session_id out of sync.
	if err := s.BindDispatchSession(ctx, "disp_a2_4", "task_a2", "late-sess"); err != nil {
		t.Fatal(err)
	}
	tk, err := s.GetTask(ctx, "task_a2")
	if err != nil || tk.Status != protocol.TaskRunning || tk.ProviderSessionID == "late-sess" {
		t.Fatalf("expected task running without late session after StopDispatch, got %+v err=%v", tk, err)
	}
	if err := s.ReleaseTaskDispatch(ctx, "task_a2", "disp_a2_4"); err != nil {
		t.Fatal(err)
	}
	tk, err = s.GetTask(ctx, "task_a2")
	if err != nil || tk.Status != protocol.TaskDormant || tk.ActiveDispatchID != "" {
		t.Fatalf("expected task dormant after ReleaseTaskDispatch, got %+v err=%v", tk, err)
	}
}
