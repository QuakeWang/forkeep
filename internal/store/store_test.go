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
	"slices"
	"strings"
	"testing"

	"github.com/QuakeWang/forkeep/internal/protocol"
)

func openV1(t *testing.T, path string) *Store {
	t.Helper()
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	var version int
	if err := s.db.QueryRow("PRAGMA user_version").Scan(&version); err != nil || version != 1 {
		t.Fatalf("user_version = %d, %v, want 1", version, err)
	}
	var journal string
	if err := s.db.QueryRow("PRAGMA journal_mode").Scan(&journal); err != nil || journal != "wal" {
		t.Fatalf("journal_mode = %q, %v, want wal", journal, err)
	}
	return s
}

func TestOpenSchemaVersion(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.db")
	s := openV1(t, path)
	// Reject user_version = 2 without mutating DB header or creating WAL sidecars.
	if _, err := s.db.Exec("PRAGMA journal_mode = DELETE; PRAGMA user_version = 2"); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	const want = "incompatible state database schema version 2 (supported: 1); upgrade forkeep"
	if s, err := Open(path); s != nil || err == nil || err.Error() != want {
		t.Fatalf("opening future schema = %v, %v", s, err)
	}
	if after, err := os.ReadFile(path); err != nil || !bytes.Equal(before, after) {
		t.Fatalf("future database changed: %v", err)
	}
	if _, err := os.Stat(path + "-wal"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected -wal file: %v", err)
	}

	// Reject future schema with pending WAL (including URI-sensitive '#' path) without checkpointing.
	source := filepath.Join(t.TempDir(), "source.db")
	db, err := sql.Open("sqlite", source)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec("PRAGMA journal_mode = WAL; PRAGMA user_version = 2"); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "home#dir")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	walPath := filepath.Join(dir, "state.db")
	beforeWAL := make(map[string][]byte, 2)
	for _, suffix := range []string{"", "-wal"} {
		data, err := os.ReadFile(source + suffix)
		if err != nil || len(data) == 0 {
			t.Fatalf("reading %s: %d bytes, %v", source+suffix, len(data), err)
		}
		beforeWAL[suffix] = data
		if err := os.WriteFile(walPath+suffix, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if s, err := Open(walPath); s != nil || err == nil || !strings.Contains(err.Error(), "schema version 2") {
		t.Fatalf("opening future WAL schema = %v, %v", s, err)
	}
	for _, suffix := range []string{"", "-wal"} {
		if after, err := os.ReadFile(walPath + suffix); err != nil || !bytes.Equal(beforeWAL[suffix], after) {
			t.Fatalf("future %s changed: %v", suffix, err)
		}
	}
}

func TestDispatchServiceTier(t *testing.T) {
	ctx, path := context.Background(), filepath.Join(t.TempDir(), "state.db")
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	s := openV1(t, path)
	task := protocol.Task{ID: "task", Status: protocol.TaskDormant, SessionAgentID: "codex", ProviderSessionID: "s1"}
	first := protocol.Dispatch{ID: "first", TaskID: task.ID, SeqNo: 1, Kind: protocol.DispatchInitial,
		AgentID: "codex", ProviderSessionID: "s1", ResolvedServiceTier: "fast", ExecStatus: protocol.ExecCompleted}
	check(s.CreateTaskAndDispatch(ctx, task, first, false))
	for _, next := range []protocol.Dispatch{
		{ID: "send", Kind: protocol.DispatchFollowup, ProviderSessionID: "s1"},
		{ID: "retry", Kind: protocol.DispatchRetry, ProviderSessionID: "s2", ResolvedServiceTier: "default"},
	} {
		next.TaskID, next.AgentID, next.ExecStatus = task.ID, "codex", protocol.ExecRunning
		check(s.StartFollowupOrRetryDispatch(ctx, task.ID, next, next.Kind == protocol.DispatchRetry, false, false))
		_, err := s.SettleDispatch(ctx, next.ID, protocol.ExecCompleted, nil, nil, "", "", "", 0)
		check(err)
	}
	check(s.Close())

	s, err := Open(path)
	check(err)
	defer s.Close()
	for id, want := range map[string]string{"first": "fast", "send": "", "retry": "default"} {
		got, err := s.GetDispatch(ctx, id)
		if err != nil || got.ResolvedServiceTier != want {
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
	s := newDispatchStore(t)
	dir, target, busy := t.TempDir(), t.TempDir(), t.TempDir()
	parent := t.TempDir()
	link := filepath.Join(parent, "alias")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	tasks := []protocol.Task{
		{ID: "owner", WorktreePath: dir, Placement: protocol.PlacementNewWorktree, Status: protocol.TaskDormant, UpdatedAt: 1},
		{ID: "alias-owner", WorktreePath: target, Placement: protocol.PlacementNewWorktree, Status: protocol.TaskClosed, UpdatedAt: 3},
		{ID: "reuse", WorktreePath: dir + "/", Placement: protocol.PlacementCurrent, Status: protocol.TaskDormant, UpdatedAt: 10},
		{ID: "alias", WorktreePath: link, Placement: protocol.PlacementCurrent, Status: protocol.TaskClosed, UpdatedAt: 20},
		{ID: "nested", WorktreePath: filepath.Join(dir, "child"), Placement: protocol.PlacementCurrent, Status: protocol.TaskRunning, UpdatedAt: 30},
		{ID: "busy-owner", WorktreePath: busy, Placement: protocol.PlacementNewWorktree, Status: protocol.TaskDormant, UpdatedAt: 1},
		{ID: "running", WorktreePath: busy, Placement: protocol.PlacementCurrent, Status: protocol.TaskRunning, UpdatedAt: 2},
	}
	wantAt10 := []string{"owner"}
	caseDir, variant := filepath.Join(parent, "Worktree"), filepath.Join(parent, "worktree")
	if err := os.Mkdir(caseDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(variant); err == nil {
		tasks = append(tasks,
			protocol.Task{ID: "case-owner", WorktreePath: caseDir, Placement: protocol.PlacementNewWorktree, Status: protocol.TaskDormant, UpdatedAt: 2},
			protocol.Task{ID: "case-reuse", WorktreePath: variant, Placement: protocol.PlacementCurrent, Status: protocol.TaskDormant, UpdatedAt: 10},
		)
		wantAt10 = append(wantAt10, "case-owner")
	} else if !os.IsNotExist(err) {
		t.Fatal(err)
	}
	for _, task := range tasks {
		if err := s.CreateTaskAndDispatch(ctx, task, protocol.Dispatch{ID: "disp_" + task.ID, TaskID: task.ID}, false); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		cutoff int64
		want   []string
	}{
		{9, nil},
		{10, wantAt10},
		{20, append(wantAt10, "alias-owner")},
	} {
		got, err := s.ListGCTargetTasks(ctx, tc.cutoff)
		if err != nil {
			t.Fatal(err)
		}
		var ids []string
		for _, task := range got {
			ids = append(ids, task.ID)
		}
		if !slices.Equal(ids, tc.want) {
			t.Errorf("cutoff %d: targets %v, want %v", tc.cutoff, ids, tc.want)
		}
	}
}

func TestListGCArtifactCandidates(t *testing.T) {
	ctx, s := context.Background(), newDispatchStore(t)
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
	ctx, s := context.Background(), newDispatchStore(t)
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
	if err := s.StartFollowupOrRetryDispatch(ctx, "b", d, false, false, false); err != nil {
		t.Fatal(err)
	}
	closed, err := s.CloseDormantTasksIfIdle(ctx, targets, filter)
	if err != nil || !reflect.DeepEqual(closed, map[string]bool{"older": true, "a": true}) {
		t.Fatalf("closed = %v, %v", closed, err)
	}
	rows, _, err := s.ListTasksWithLatestDispatch(ctx, "", false, true, protocol.DefaultPSLimit)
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
	ctx, s := context.Background(), newDispatchStore(t)

	total := &protocol.TokenUsage{InputTokens: 15, OutputTokens: 4, ReasoningOutputTokens: 2}
	latest := &protocol.TokenUsage{InputTokens: 3}
	for _, tc := range []struct {
		id, agent, session string
		kind               protocol.DispatchKind
		report             *protocol.WorkerReport
		want               *protocol.TokenUsage
	}{
		{"first", "codex", "s1", protocol.DispatchInitial, &protocol.WorkerReport{UsageTotal: total}, nil},
		{"no-usage", "codex", "s1", protocol.DispatchFollowup, &protocol.WorkerReport{Summary: "no usage"}, total},
		{"no-report", "codex", "s1", protocol.DispatchFollowup, nil, total},
		{"reset", "codex", "s1", protocol.DispatchFollowup, &protocol.WorkerReport{UsageTotal: latest}, total},
		{"after-reset", "codex", "s1", protocol.DispatchFollowup, nil, latest},
		{"new-session", "codex", "s2", protocol.DispatchRetry, nil, nil},
		{"new-agent", "other", "s1", protocol.DispatchRetry, nil, nil},
		{"unbound-retry", "codex", "", protocol.DispatchRetry, nil, nil},
	} {
		d := protocol.Dispatch{ID: tc.id, TaskID: "task", SeqNo: 1, Kind: tc.kind, AgentID: tc.agent, ProviderSessionID: tc.session, ExecStatus: protocol.ExecRunning}
		if d.Kind == protocol.DispatchInitial {
			task := protocol.Task{ID: d.TaskID, Status: protocol.TaskRunning, ActiveDispatchID: d.ID}
			if err := s.CreateTaskAndDispatch(ctx, task, d, false); err != nil {
				t.Fatal(err)
			}
		} else if err := s.StartFollowupOrRetryDispatch(ctx, d.TaskID, d, d.Kind == protocol.DispatchRetry, false, false); err != nil {
			t.Fatal(err)
		}
		if ok, err := s.SettleDispatch(ctx, d.ID, protocol.ExecCompleted, tc.report, nil, "", "", "", 0); err != nil || !ok {
			t.Fatalf("settle %s: %v, %v", d.ID, ok, err)
		}
		got, err := s.PreviousSessionUsage(ctx, d.ID)
		if err != nil || !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("%s: got (%+v, %v), want (%+v, nil)", d.ID, got, err, tc.want)
		}
	}
	missing := protocol.Dispatch{ID: "missing", TaskID: "task", Kind: protocol.DispatchFollowup, AgentID: "codex"}
	if err := s.StartFollowupOrRetryDispatch(ctx, missing.TaskID, missing, false, false, false); err != nil {
		t.Fatal(err)
	}
	if _, err := s.PreviousSessionUsage(ctx, missing.ID); err == nil {
		t.Fatal("expected error for followup without a session ID")
	}
	if _, err := s.PreviousSessionUsage(ctx, "unknown"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
	if _, err := s.db.ExecContext(ctx, "UPDATE dispatches SET report_json = '{' WHERE id = 'reset'"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.PreviousSessionUsage(ctx, "after-reset"); err == nil {
		t.Fatal("expected error for invalid baseline JSON")
	}

	// Legacy prior dispatch with Usage but no UsageTotal must fail closed with ErrMissingUsageBaseline
	// (including across an intervening dispatch without usage), until a later dispatch writes UsageTotal.
	legacyTask := protocol.Task{ID: "task_legacy", Status: protocol.TaskRunning, ActiveDispatchID: "legacy_1"}
	legacyFirst := protocol.Dispatch{ID: "legacy_1", TaskID: legacyTask.ID, SeqNo: 1, Kind: protocol.DispatchInitial, AgentID: "agy", ProviderSessionID: "s-legacy", ExecStatus: protocol.ExecRunning}
	if err := s.CreateTaskAndDispatch(ctx, legacyTask, legacyFirst, false); err != nil {
		t.Fatal(err)
	}
	if ok, err := s.SettleDispatch(ctx, legacyFirst.ID, protocol.ExecCompleted, &protocol.WorkerReport{Usage: total}, nil, "", "", "", 0); err != nil || !ok {
		t.Fatalf("settle legacy_1: %v, %v", ok, err)
	}
	for _, step := range []struct {
		id      string
		report  *protocol.WorkerReport
		want    *protocol.TokenUsage
		wantErr error
	}{
		{"legacy_2_no_usage", &protocol.WorkerReport{Summary: "interrupted"}, nil, ErrMissingUsageBaseline},
		{"legacy_3_reseed", &protocol.WorkerReport{UsageTotal: latest}, nil, ErrMissingUsageBaseline},
		{"legacy_4_after_reseed", nil, latest, nil},
	} {
		d := protocol.Dispatch{ID: step.id, TaskID: legacyTask.ID, Kind: protocol.DispatchFollowup, AgentID: "agy", ProviderSessionID: "s-legacy", ExecStatus: protocol.ExecRunning}
		if err := s.StartFollowupOrRetryDispatch(ctx, legacyTask.ID, d, false, false, false); err != nil {
			t.Fatal(err)
		}
		if ok, err := s.SettleDispatch(ctx, d.ID, protocol.ExecCompleted, step.report, nil, "", "", "", 0); err != nil || !ok {
			t.Fatalf("settle %s: %v, %v", d.ID, ok, err)
		}
		got, err := s.PreviousSessionUsage(ctx, d.ID)
		if !errors.Is(err, step.wantErr) || !reflect.DeepEqual(got, step.want) {
			t.Fatalf("%s: got (%+v, %v), want (%+v, %v)", step.id, got, err, step.want, step.wantErr)
		}
	}
}

func TestListTasksWithLatestDispatchLimit(t *testing.T) {
	ctx, s := context.Background(), newDispatchStore(t)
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
		rows, total, err := s.ListTasksWithLatestDispatch(ctx, "", false, true, tc.limit)
		if err != nil || len(rows) != tc.want || total != 52 {
			t.Fatalf("limit %d: got %d rows, total=%d, err=%v", tc.limit, len(rows), total, err)
		}
		for i, row := range rows {
			if row.Task.UpdatedAt != int64(51-i) {
				t.Fatalf("limit %d: row %d has updated_at=%d", tc.limit, i, row.Task.UpdatedAt)
			}
		}
	}
	if _, _, err := s.ListTasksWithLatestDispatch(ctx, "", false, true, -1); err == nil {
		t.Fatal("negative limit accepted")
	}
	if _, err := s.db.ExecContext(ctx, "DELETE FROM dispatches WHERE task_id = 'task_51'"); err != nil {
		t.Fatal(err)
	}
	rows, total, err := s.ListTasksWithLatestDispatch(ctx, "/repoA", true, true, 2)
	if err != nil || total != 50 || len(rows) != 2 || rows[0].Task.ID != "task_51" || rows[0].LatestDispatch != nil ||
		rows[1].LatestDispatch == nil || rows[1].LatestDispatch.ID != "disp_task_50" {
		t.Fatalf("filtered rows=%+v, total=%d, err=%v", rows, total, err)
	}
	rows, total, err = s.ListTasksWithLatestDispatch(ctx, "/missing", true, true, 0)
	if err != nil || total != 0 || rows == nil || len(rows) != 0 {
		t.Fatalf("empty rows=%#v, total=%d, err=%v", rows, total, err)
	}
}

func TestTaskNamePartialUniquenessFiltersAndStopFencing(t *testing.T) {
	ctx, s := context.Background(), newDispatchStore(t)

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
	rowsB, total, err := s.ListTasksWithLatestDispatch(ctx, "/repoB", false, true, 10)
	if err != nil || total != 1 || len(rowsB) != 1 || rowsB[0].Task.ID != "task_b1" {
		t.Fatalf("filtered list = %+v err=%v", rowsB, err)
	}
	rowsAOpen, total, err := s.ListTasksWithLatestDispatch(ctx, "/repoA", true, true, 10)
	if err != nil || total != 1 || len(rowsAOpen) != 1 || rowsAOpen[0].Task.ID != "task_a2" {
		t.Fatalf("openOnly /repoA = %+v err=%v", rowsAOpen, err)
	}

	// RecentDispatchStatuses returns newest-first statuses.
	if err := s.StartFollowupOrRetryDispatch(ctx, "task_a2", protocol.Dispatch{ID: "disp_a2_2", TaskID: "task_a2", ExecStatus: protocol.ExecRunning}, true, false, false); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SettleDispatch(ctx, "disp_a2_2", protocol.ExecTimedOut, nil, nil, "timeout", "", "", 0); err != nil {
		t.Fatal(err)
	}
	if err := s.StartFollowupOrRetryDispatch(ctx, "task_a2", protocol.Dispatch{ID: "disp_a2_3", TaskID: "task_a2", ExecStatus: protocol.ExecRunning}, true, false, false); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SettleDispatch(ctx, "disp_a2_3", protocol.ExecCrashed, nil, nil, "crash", "", "", 0); err != nil {
		t.Fatal(err)
	}
	gotStatuses, err := s.RecentDispatchStatuses(ctx, "task_a2", 3)
	wantStatuses := []RecentDispatchOutcome{
		{ID: "disp_a2_3", ExecStatus: protocol.ExecCrashed, ErrorMessage: "crash"},
		{ID: "disp_a2_2", ExecStatus: protocol.ExecTimedOut, ErrorMessage: "timeout"},
		{ID: "disp_a2", ExecStatus: protocol.ExecCompleted},
	}
	if err != nil || !reflect.DeepEqual(gotStatuses, wantStatuses) {
		t.Fatalf("RecentDispatchStatuses = %v, want %v (err=%v)", gotStatuses, wantStatuses, err)
	}

	// StopDispatch fences the dispatch as stopped without releasing the task lease until ReleaseTaskDispatch runs.
	if err := s.StartFollowupOrRetryDispatch(ctx, "task_a2", protocol.Dispatch{ID: "disp_a2_4", TaskID: "task_a2", ExecStatus: protocol.ExecRunning}, false, false, false); err != nil {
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

func TestListTasksWithLatestDispatchCompactSkipsReportDecode(t *testing.T) {
	ctx := context.Background()
	s := openV1(t, filepath.Join(t.TempDir(), "state.db"))
	defer s.Close()

	task := protocol.Task{ID: "task_compact", RepoRoot: "/repo", Status: protocol.TaskDormant, UpdatedAt: 100}
	d := protocol.Dispatch{ID: "disp_compact", TaskID: task.ID, SeqNo: 1, ExecStatus: protocol.ExecCompleted}
	if err := s.CreateTaskAndDispatch(ctx, task, d, false); err != nil {
		t.Fatal(err)
	}
	// Corrupt report_json directly in SQLite: compact mode must not scan or unmarshal it.
	if _, err := s.db.ExecContext(ctx, "UPDATE dispatches SET report_json = '{not valid json' WHERE id = ?", d.ID); err != nil {
		t.Fatal(err)
	}

	rows, total, err := s.ListTasksWithLatestDispatch(ctx, "", false, false, 10)
	if err != nil || total != 1 || len(rows) != 1 || rows[0].LatestDispatch == nil || rows[0].LatestDispatch.Report != nil {
		t.Fatalf("compact mode should skip report_json decoding: rows=%+v total=%d err=%v", rows, total, err)
	}
	if _, _, err := s.ListTasksWithLatestDispatch(ctx, "", false, true, 10); err == nil {
		t.Fatal("verbose mode expected to fail decoding corrupted report_json")
	}
}
