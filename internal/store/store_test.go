package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/QuakeWang/forkeep/internal/protocol"
)

func TestDispatchServiceTier(t *testing.T) {
	ctx := context.Background()
	s, err := Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	task := protocol.Task{ID: "task", Status: protocol.TaskDormant, SessionAgentID: "codex", ProviderSessionID: "s1"}
	first := protocol.Dispatch{
		ID: "first", TaskID: task.ID, SeqNo: 1, AgentID: "codex", Kind: protocol.DispatchInitial, ProviderSessionID: "s1",
		ResolvedEffort: "high", ResolvedServiceTier: "fast", SandboxPolicy: protocol.SandboxReadonly, ExecStatus: protocol.ExecCompleted,
	}
	if err := s.CreateTaskAndDispatch(ctx, task, first, false); err != nil {
		t.Fatal(err)
	}
	retry := first
	retry.ID, retry.Kind, retry.ResolvedServiceTier, retry.ExecStatus = "retry", protocol.DispatchRetry, "default", protocol.ExecRunning
	if _, err := s.StartFollowupOrRetryDispatch(ctx, task.ID, retry, true, false, false); err != nil {
		t.Fatal(err)
	}
	retry.SeqNo = 2
	for _, want := range []protocol.Dispatch{first, retry} {
		if got, err := s.GetDispatch(ctx, want.ID); err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("read %s: got %+v, %v, want %+v", want.ID, got, err, want)
		}
	}
	for _, tc := range []struct{ task, agent, session, want string }{
		{"task", "codex", "s1", "default"},
		{"other", "codex", "s1", ""},
		{"task", "claude", "s1", ""},
		{"task", "codex", "s2", ""},
	} {
		if got, err := s.SessionServiceTier(ctx, tc.task, tc.agent, tc.session); err != nil || got != tc.want {
			t.Errorf("session tier for %+v: got %q, %v", tc, got, err)
		}
	}
}

func TestOpenMigratesDispatchServiceTier(t *testing.T) {
	path := filepath.Join(t.TempDir(), "legacy.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	legacy := strings.Replace(schemaSQL, "resolved_service_tier TEXT NOT NULL DEFAULT '',", "", 1)
	if legacy == schemaSQL {
		t.Fatal("legacy schema still contains the service tier column")
	}
	_, err = db.Exec(legacy + `
		INSERT INTO tasks(id, repo_root, title, mode, placement, worktree_path, status, created_at, updated_at)
			VALUES('task', '/repo', 'old', 'readonly', 'current', '/repo', 'dormant', 1, 2);
		INSERT INTO dispatches(id, task_id, seq_no, kind, agent_id, resolved_effort, sandbox_policy, exec_status, artifact_dir, last_activity_at, started_at)
			VALUES('old', 'task', 1, 'initial', 'codex', 'high', 'readonly', 'completed', '/logs', 2, 1);`)
	if closeErr := db.Close(); err != nil || closeErr != nil {
		t.Fatalf("create legacy database: %v, close: %v", err, closeErr)
	}
	ctx := context.Background()
	for i := 0; i < 2; i++ {
		s, err := Open(path)
		if err != nil {
			t.Fatal(err)
		}
		d, err := s.GetDispatch(ctx, "old")
		if err != nil || d.ResolvedServiceTier != "" || d.ResolvedEffort != "high" || d.SandboxPolicy != protocol.SandboxReadonly || d.TaskID != "task" {
			t.Fatalf("legacy dispatch after open %d: %+v, %v", i, d, err)
		}
		if i == 0 {
			d.ID, d.Kind, d.ResolvedServiceTier = "new", protocol.DispatchRetry, "flex"
			if _, err := s.StartFollowupOrRetryDispatch(ctx, d.TaskID, d, true, false, false); err != nil {
				t.Fatal(err)
			}
		}
		if got, err := s.LatestDispatch(ctx, "task"); err != nil || got.ResolvedServiceTier != "flex" {
			t.Fatalf("latest dispatch after open %d: %+v, %v", i, got, err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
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
		if ok, err := s.SettleDispatch(ctx, d.ID, protocol.ExecCompleted, tc.report, nil, "", "", ""); err != nil || !ok {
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
	if _, err := s.SettleDispatch(ctx, "disp_a2_2", protocol.ExecTimedOut, nil, nil, "timeout", "", ""); err != nil {
		t.Fatal(err)
	}
	if _, err := s.StartFollowupOrRetryDispatch(ctx, "task_a2", protocol.Dispatch{ID: "disp_a2_3", TaskID: "task_a2", ExecStatus: protocol.ExecRunning}, true, false, false); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SettleDispatch(ctx, "disp_a2_3", protocol.ExecCrashed, nil, nil, "crash", "", ""); err != nil {
		t.Fatal(err)
	}
	gotStatuses, err := s.RecentDispatchStatuses(ctx, "task_a2", 3)
	wantStatuses := []protocol.ExecStatus{protocol.ExecCrashed, protocol.ExecTimedOut, protocol.ExecCompleted}
	if err != nil || !reflect.DeepEqual(gotStatuses, wantStatuses) {
		t.Fatalf("RecentDispatchStatuses = %v, want %v (err=%v)", gotStatuses, wantStatuses, err)
	}

	// StopDispatch fences the dispatch as stopped without releasing the task lease until ReleaseTaskDispatch runs.
	if _, err := s.StartFollowupOrRetryDispatch(ctx, "task_a2", protocol.Dispatch{ID: "disp_a2_4", TaskID: "task_a2", ExecStatus: protocol.ExecRunning}, false, false, false); err != nil {
		t.Fatal(err)
	}
	if _, stopped, err := s.StopDispatch(ctx, "disp_a2_4", "test_stop"); err != nil || !stopped {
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
