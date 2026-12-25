package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/QuakeWang/forkeep/internal/protocol"
)

func seedArtifactDispatch(t *testing.T, e *Engine, id, dir string, ended int64) {
	t.Helper()
	task := protocol.Task{ID: "task_" + id, Status: protocol.TaskClosed, Placement: protocol.PlacementCurrent}
	d := protocol.Dispatch{ID: id, TaskID: task.ID, ArtifactDir: dir, ExecStatus: protocol.ExecCompleted, EndedAt: ended}
	if err := e.store.CreateTaskAndDispatch(context.Background(), task, d, false); err != nil {
		t.Fatal(err)
	}
}

func writeArtifact(t *testing.T, dir, name, data string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
}

func checkArtifact(t *testing.T, dir, name, want string) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil || string(data) != want {
		t.Fatalf("%s/%s = %q, %v, want %q", dir, name, data, err, want)
	}
}

func runArtifactGC(t *testing.T, e *Engine, req protocol.GCArtifactsRequest) protocol.GCArtifactsResponse {
	t.Helper()
	resp, err := e.GCArtifacts(context.Background(), req)
	if err != nil || resp.Items == nil || resp.DryRun != req.DryRun {
		t.Fatalf("GCArtifacts(%+v) = %+v, %v", req, resp, err)
	}
	return resp
}

func TestGCArtifacts(t *testing.T) {
	e, _, _ := setupEngineTest(t)
	e.cfg.WorktreeTTLHours = 1
	dir := filepath.Join(e.paths.DispatchesDir, "old")
	young := filepath.Join(e.paths.DispatchesDir, "young")
	seedArtifactDispatch(t, e, "old", dir, time.Now().Add(-25*time.Hour).Unix())
	seedArtifactDispatch(t, e, "young", young, time.Now().Add(-23*time.Hour).Unix())
	writeArtifact(t, young, "raw.stdout.log", "young")
	files := map[string]string{"raw.stdout.log": "abc", "raw.stderr.log": "", "events.ndjson": "{}\n",
		"final_message.md": "answer", "prompt.txt": "question", "other": "keep"}
	for name, data := range files {
		writeArtifact(t, dir, name, data)
	}
	logs := []string{"raw.stdout.log", "raw.stderr.log", "events.ndjson"}
	for _, action := range []string{"would_remove", "removed"} {
		dry := action == "would_remove"
		resp := runArtifactGC(t, e, protocol.GCArtifactsRequest{DryRun: dry})
		if len(resp.Items) != 1 || resp.ReclaimedBytes != 6 {
			t.Fatalf("unexpected cleanup: %+v", resp)
		}
		item := resp.Items[0]
		if item.DispatchID != "old" || item.TaskID != "task_old" || item.Action != action ||
			item.ReclaimedBytes != 6 || !slices.Equal(item.Files, logs) || item.Reason != "" {
			t.Fatalf("unexpected item: %+v", item)
		}
		for name, data := range files {
			if !dry && slices.Contains(logs, name) {
				if _, err := os.Lstat(filepath.Join(dir, name)); !errors.Is(err, os.ErrNotExist) {
					t.Errorf("%s not deleted: %v", name, err)
				}
			} else {
				checkArtifact(t, dir, name, data)
			}
		}
	}
	empty := runArtifactGC(t, e, protocol.GCArtifactsRequest{})
	if raw, err := json.Marshal(empty); err != nil || string(raw) != `{"items":[],"reclaimed_bytes":0}` {
		t.Fatalf("repeat cleanup: %s, %v", raw, err)
	}
	checkArtifact(t, young, "raw.stdout.log", "young")
	zero := int64(0)
	if resp := runArtifactGC(t, e, protocol.GCArtifactsRequest{OlderThanSec: &zero}); len(resp.Items) != 1 || resp.Items[0].DispatchID != "young" || resp.ReclaimedBytes != 5 {
		t.Fatalf("immediate cleanup: %+v", resp)
	}
}

func TestGCArtifactsLive(t *testing.T) {
	e, _, _ := setupEngineTest(t)
	for _, id := range []string{"active", "orphan", "running", "dormant"} {
		dir := filepath.Join(e.paths.DispatchesDir, id)
		seedArtifactDispatch(t, e, id, dir, 1)
		writeArtifact(t, dir, "raw.stdout.log", id)
		if id == "running" || id == "dormant" {
			if err := e.store.UpdateTaskStatus(context.Background(), "task_"+id, protocol.TaskStatus(id)); err != nil {
				t.Fatal(err)
			}
		}
	}
	e.active["active"] = &activeProcess{}
	e.orphans["orphan"] = "task_orphan"
	resp := runArtifactGC(t, e, protocol.GCArtifactsRequest{})
	if len(resp.Items) != 2 || resp.ReclaimedBytes != 0 {
		t.Fatalf("live dispatches: %+v", resp)
	}
	for i, id := range []string{"active", "orphan"} {
		item := resp.Items[i]
		if item.DispatchID != id || item.Action != "retained_active" || item.Reason == "" || len(item.Files) > 0 {
			t.Fatalf("unexpected retained item: %+v", item)
		}
	}
	for _, id := range []string{"active", "orphan", "running", "dormant"} {
		checkArtifact(t, filepath.Join(e.paths.DispatchesDir, id), "raw.stdout.log", id)
	}
}

func TestGCArtifactsStreamingLogs(t *testing.T) {
	e, _, _ := setupEngineTest(t)
	dir := filepath.Join(e.paths.DispatchesDir, "disp")
	seedArtifactDispatch(t, e, "disp", dir, 1)
	writeArtifact(t, dir, "events.ndjson", "{}\n")

	_, unsub := e.SubscribeLogs("disp")
	resp := runArtifactGC(t, e, protocol.GCArtifactsRequest{})
	if len(resp.Items) != 1 || resp.Items[0].Action != "retained_active" ||
		!strings.Contains(resp.Items[0].Reason, "streaming logs") || resp.ReclaimedBytes != 0 {
		t.Fatalf("cleanup during replay: %+v", resp)
	}
	checkArtifact(t, dir, "events.ndjson", "{}\n")
	unsub()
	resp = runArtifactGC(t, e, protocol.GCArtifactsRequest{})
	if len(resp.Items) != 1 || resp.Items[0].Action != "removed" || resp.ReclaimedBytes != 3 {
		t.Fatalf("cleanup after replay: %+v", resp)
	}
	if _, err := os.Stat(filepath.Join(dir, "events.ndjson")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("event log still present: %v", err)
	}
}

func TestGCArtifactsDeleteCoordinatesSubscribeLogs(t *testing.T) {
	e, _, _ := setupEngineTest(t)
	dir := filepath.Join(e.paths.DispatchesDir, "disp")
	seedArtifactDispatch(t, e, "disp", dir, 1)
	writeArtifact(t, dir, "raw.stdout.log", "out")
	writeArtifact(t, dir, "events.ndjson", strings.Repeat(`{"seq":1,"kind":"message","text":"ok"}`+"\n", 201))

	finish, ok := e.beginArtifactDelete("disp")
	if !ok {
		t.Fatal("expected beginArtifactDelete to succeed")
	}

	// Unrelated dispatches must not block on disp's deletion.
	_, unsubOther := e.SubscribeLogs("other")
	unsubOther()

	subscribed := make(chan func(), 1)
	go func() {
		_, unsub := e.SubscribeLogs("disp")
		subscribed <- unsub
	}()
	select {
	case unsub := <-subscribed:
		unsub()
		t.Fatal("SubscribeLogs bypassed in-flight artifact deletion")
	case <-time.After(25 * time.Millisecond):
	}

	// Complete deletion across stdout and events before releasing the guard.
	if err := os.Remove(filepath.Join(dir, "raw.stdout.log")); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, "events.ndjson")); err != nil {
		t.Fatal(err)
	}
	finish()

	select {
	case unsub := <-subscribed:
		defer unsub()
	case <-time.After(2 * time.Second):
		t.Fatal("SubscribeLogs did not unblock after deletion finished")
	}
	page, err := e.Logs(context.Background(), protocol.LogsRequest{DispatchID: "disp", Limit: 200})
	if err != nil || len(page.Events) != 0 || page.HasMore {
		t.Fatalf("expected clean empty replay after deletion, got %+v, %v", page, err)
	}
}

func TestGCArtifactsConcurrentLogReplay(t *testing.T) {
	e, _, _ := setupEngineTest(t)
	ctx := context.Background()
	const numDispatches = 16
	const numEvents = 201
	eventsPayload := strings.Repeat(`{"seq":1,"kind":"message","text":"ok"}`+"\n", numEvents)
	ids := make([]string, numDispatches)
	for i := range ids {
		id := fmt.Sprintf("disp_%02d", i)
		ids[i] = id
		dir := filepath.Join(e.paths.DispatchesDir, id)
		seedArtifactDispatch(t, e, id, dir, 1)
		writeArtifact(t, dir, "raw.stdout.log", strings.Repeat("x", 4096))
		writeArtifact(t, dir, "events.ndjson", eventsPayload)
	}

	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		if _, err := e.GCArtifacts(ctx, protocol.GCArtifactsRequest{}); err != nil {
			t.Errorf("GCArtifacts: %v", err)
		}
	}()
	for _, id := range ids {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			<-start
			_, unsub := e.SubscribeLogs(id)
			defer unsub()
			var cursor int64
			total := 0
			for {
				page, err := e.Logs(ctx, protocol.LogsRequest{DispatchID: id, Cursor: cursor, Limit: 200})
				if err != nil {
					t.Errorf("Logs(%s): %v", id, err)
					return
				}
				total += len(page.Events)
				cursor = page.NextCursor
				if !page.HasMore {
					break
				}
			}
			if total != 0 && total != numEvents {
				t.Errorf("Logs(%s) truncated mid-replay: got %d events, want 0 or %d", id, total, numEvents)
			}
		}(id)
	}
	close(start)
	wg.Wait()
}

func TestGCArtifactsRemoveFailed(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can remove files from a read-only directory")
	}
	e, _, _ := setupEngineTest(t)
	dir := filepath.Join(e.paths.DispatchesDir, "disp")
	seedArtifactDispatch(t, e, "disp", dir, 1)
	writeArtifact(t, dir, "raw.stdout.log", "out")
	writeArtifact(t, dir, "raw.stderr.log", "err")
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.Chmod(dir, 0o700); err != nil {
			t.Error(err)
		}
	})

	resp := runArtifactGC(t, e, protocol.GCArtifactsRequest{})
	if len(resp.Items) != 1 || resp.ReclaimedBytes != 0 {
		t.Fatalf("cleanup in read-only directory: %+v", resp)
	}
	item := resp.Items[0]
	if item.Action != "remove_failed" || item.Reason == "" || len(item.Files) != 0 || item.ReclaimedBytes != 0 {
		t.Fatalf("failed removal: %+v", item)
	}
	checkArtifact(t, dir, "raw.stdout.log", "out")
	checkArtifact(t, dir, "raw.stderr.log", "err")
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	resp = runArtifactGC(t, e, protocol.GCArtifactsRequest{})
	if len(resp.Items) != 1 || resp.Items[0].Action != "removed" || resp.ReclaimedBytes != 6 ||
		!slices.Equal(resp.Items[0].Files, []string{"raw.stdout.log", "raw.stderr.log"}) {
		t.Fatalf("retry after restoring permissions: %+v", resp)
	}
}

func TestGCArtifactsRoot(t *testing.T) {
	e, _, file := setupEngineTest(t)
	ctx := context.Background()
	for _, age := range []int64{-1, maxArtifactOlderThanSec + 1} {
		if resp, err := e.GCArtifacts(ctx, protocol.GCArtifactsRequest{OlderThanSec: &age}); !isErrorCode(err, "invalid_argument") || resp.Items == nil {
			t.Errorf("age %d: %+v, %v", age, resp, err)
		}
	}
	root := e.paths.DispatchesDir
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(root, link); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"relative", link, file} {
		e.paths.DispatchesDir = path
		if resp, err := e.GCArtifacts(ctx, protocol.GCArtifactsRequest{}); !isErrorCode(err, "unsafe_dispatches_dir") || resp.Items == nil {
			t.Errorf("root %q: %+v, %v", path, resp, err)
		}
	}
	e.paths.DispatchesDir = root
	if err := os.Remove(root); err != nil {
		t.Fatal(err)
	}
	if resp := runArtifactGC(t, e, protocol.GCArtifactsRequest{}); len(resp.Items) != 0 {
		t.Fatalf("missing root: %+v", resp)
	}
	dir := filepath.Join(root, "disp")
	seedArtifactDispatch(t, e, "disp", dir, 1)
	writeArtifact(t, dir, "raw.stdout.log", "test")
	home := filepath.Join(t.TempDir(), "home")
	if err := os.Symlink(e.paths.DataDir, home); err != nil {
		t.Fatal(err)
	}
	e.paths.DispatchesDir = filepath.Join(home, "dispatches")
	if resp := runArtifactGC(t, e, protocol.GCArtifactsRequest{}); len(resp.Items) != 1 || resp.Items[0].Action != "removed" || resp.ReclaimedBytes != 4 {
		t.Fatalf("recreated root with symlinked parent: %+v", resp)
	}
}

func TestGCArtifactsCaseVariantRoot(t *testing.T) {
	e, _, _ := setupEngineTest(t)
	root := e.paths.DispatchesDir
	info, err := os.Stat(root)
	if err != nil {
		t.Fatal(err)
	}
	variant := filepath.Join(filepath.Dir(root), strings.ToUpper(filepath.Base(root)))
	other, err := os.Stat(variant)
	if errors.Is(err, os.ErrNotExist) {
		t.Skip("case-sensitive filesystem")
	}
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(info, other) {
		t.Skip("case variants refer to different directories")
	}
	dir := filepath.Join(root, "disp")
	seedArtifactDispatch(t, e, "disp", dir, 1)
	writeArtifact(t, dir, "raw.stdout.log", "test")
	e.paths.DispatchesDir = variant
	resp := runArtifactGC(t, e, protocol.GCArtifactsRequest{})
	if len(resp.Items) != 1 || resp.Items[0].Action != "removed" || resp.ReclaimedBytes != 4 {
		t.Fatalf("case-variant root: %+v", resp)
	}
}

func TestGCArtifactsUnsafePaths(t *testing.T) {
	e, _, _ := setupEngineTest(t)
	root, outside := e.paths.DispatchesDir, t.TempDir()
	writeArtifact(t, outside, "raw.stdout.log", "external")
	seedArtifactDispatch(t, e, "migrated", filepath.Join(outside, "migrated"), 1)
	unsafeIDs := []string{"", ".", "..", "../outside", "a/b", "a\\b"}
	for _, id := range unsafeIDs {
		seedArtifactDispatch(t, e, id, outside, 1)
	}
	if err := os.Symlink(outside, filepath.Join(root, "link")); err != nil {
		t.Fatal(err)
	}
	seedArtifactDispatch(t, e, "link", filepath.Join(root, "link"), 1)
	paths := map[string]string{
		"mismatch": filepath.Join(outside, "mismatch"), "slash": root + "/slash/",
		"folded": root + "/sub/../folded", "relative": "relative", "empty": "",
		"wrong": root + "/different", "symlink": root + "/symlink", "directory": root + "/directory",
	}
	for id, recorded := range paths {
		dir := filepath.Join(root, id)
		seedArtifactDispatch(t, e, id, recorded, 1)
		writeArtifact(t, dir, "raw.stdout.log", id)
	}
	if err := os.Symlink(filepath.Join(outside, "raw.stdout.log"), filepath.Join(root, "symlink", "events.ndjson")); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(root, "directory", "raw.stderr.log"), 0o700); err != nil {
		t.Fatal(err)
	}
	resp := runArtifactGC(t, e, protocol.GCArtifactsRequest{})
	if len(resp.Items) != len(paths)+len(unsafeIDs)+1 || resp.ReclaimedBytes != 0 {
		t.Fatalf("unexpected cleanup: %+v", resp)
	}
	for _, item := range resp.Items {
		if item.DispatchID == "migrated" || item.Action != "retained_unsafe" || item.Reason == "" || len(item.Files) != 0 {
			t.Errorf("unexpected item: %+v", item)
		}
	}
	for id := range paths {
		checkArtifact(t, filepath.Join(root, id), "raw.stdout.log", id)
	}
	checkArtifact(t, outside, "raw.stdout.log", "external")
}

func TestGCArtifactsCancellation(t *testing.T) {
	e, _, _ := setupEngineTest(t)
	dir := filepath.Join(e.paths.DispatchesDir, "disp")
	seedArtifactDispatch(t, e, "disp", dir, 1)
	writeArtifact(t, dir, "raw.stdout.log", "keep")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if resp, err := e.GCArtifacts(ctx, protocol.GCArtifactsRequest{}); !errors.Is(err, context.Canceled) || resp.Items == nil {
		t.Fatalf("expected cancellation: %+v, %v", resp, err)
	}
	checkArtifact(t, dir, "raw.stdout.log", "keep")
}

func TestLogsMissingArtifacts(t *testing.T) {
	e, _, _ := setupEngineTest(t)
	ctx := context.Background()
	for _, id := range []string{"missing", "running", "empty"} {
		dir := filepath.Join(e.paths.DispatchesDir, id)
		task := protocol.Task{ID: "task_" + id, Status: protocol.TaskClosed}
		d := protocol.Dispatch{ID: id, TaskID: task.ID, ArtifactDir: dir, ExecStatus: protocol.ExecStartFailed}
		if id == "running" {
			task.Status, d.ExecStatus = protocol.TaskRunning, protocol.ExecRunning
		}
		if id == "empty" {
			writeArtifact(t, dir, "events.ndjson", "")
			writeArtifact(t, dir, "raw.stdout.log", "")
		}
		if err := e.store.CreateTaskAndDispatch(ctx, task, d, false); err != nil {
			t.Fatal(err)
		}
		for _, cursor := range []int64{-1, 0, 7} {
			for _, raw := range []bool{false, true} {
				req := protocol.LogsRequest{DispatchID: id, Raw: raw, Cursor: cursor}
				resp, err := e.Logs(ctx, req)
				if err != nil || resp.NextCursor != max(cursor, 0) || resp.HasMore || len(resp.RawLines)+len(resp.Events) != 0 {
					t.Fatalf("Logs(%+v) = %+v, %v", req, resp, err)
				}
				if id == "missing" {
					if !strings.Contains(resp.Note, "forkeep gc --artifacts") || !strings.Contains(resp.Note, "never written") {
						t.Errorf("missing diagnostic: %+v", resp)
					}
				} else if resp.Note != "" {
					t.Errorf("unexpected diagnostic: %+v", resp)
				}
			}
		}
	}
}
