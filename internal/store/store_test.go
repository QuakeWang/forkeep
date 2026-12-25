package store

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/QuakeWang/forkeep/internal/protocol"
)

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
