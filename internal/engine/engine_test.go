package engine

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/iotest"
	"time"
	"unicode/utf8"

	"github.com/QuakeWang/forkeep/internal/config"
	"github.com/QuakeWang/forkeep/internal/driver"
	"github.com/QuakeWang/forkeep/internal/protocol"
	"github.com/QuakeWang/forkeep/internal/store"
	"github.com/QuakeWang/forkeep/internal/supervisor"
	"github.com/QuakeWang/forkeep/internal/version"
	"github.com/QuakeWang/forkeep/internal/workspace"
)

func isErrorCode(err error, code string) bool {
	var eb *protocol.ErrorBody
	return errors.As(err, &eb) && eb.Code == code
}

type fakeDriver struct {
	id         string
	script     string
	caps       driver.Capabilities
	models     []protocol.ModelInfo
	listHook   func()
	resumeHook func()
}

func (f fakeDriver) ID() string                        { return f.id }
func (f fakeDriver) BinaryName() string                { return "sh" }
func (f fakeDriver) Capabilities() driver.Capabilities { return f.caps }
func (f fakeDriver) ProbeHealth(context.Context) protocol.HealthReport {
	return protocol.HealthReport{AgentID: f.id, Installed: true, Binary: "/bin/sh"}
}
func (f fakeDriver) ListModels(context.Context) ([]protocol.ModelInfo, error) {
	if f.listHook != nil {
		f.listHook()
	}
	if f.models != nil {
		return f.models, nil
	}
	return []protocol.ModelInfo{{AgentID: f.id, ID: "test-model", DisplayName: "Test Model", SupportedEfforts: []string{"low", "high"}}}, nil
}
func (f fakeDriver) BuildCommand(spec driver.LaunchSpec) (driver.CommandSpec, error) {
	return driver.CommandSpec{Binary: "sh", Args: []string{"-c", f.script, "worker", spec.ResumeSessionID}, Stdin: spec.Prompt}, nil
}
func (f fakeDriver) ParseLine(line []byte) []protocol.NormalizedEvent {
	var m struct {
		Type, ID, Text, Phase string
		ExitCode              *int  `json:"exit_code"`
		Timestamp             int64 `json:"ts"`
	}
	if json.Unmarshal(line, &m) != nil {
		return nil
	}
	switch m.Type {
	case "session":
		return []protocol.NormalizedEvent{{Kind: protocol.EventSessionBound, ProviderSessionID: m.ID}}
	case "msg":
		return []protocol.NormalizedEvent{{Kind: protocol.EventMessage, Text: m.Text, Timestamp: m.Timestamp}}
	case "tool":
		return []protocol.NormalizedEvent{{Kind: protocol.EventToolCall, Text: m.Text, ToolID: m.ID, ToolPhase: m.Phase, ExitCode: m.ExitCode}}
	case "err":
		return []protocol.NormalizedEvent{{Kind: protocol.EventError, Text: m.Text}}
	case "usage":
		return []protocol.NormalizedEvent{{Kind: protocol.EventUsage, Usage: &protocol.TokenUsage{InputTokens: 1000, CachedInputTokens: 800, OutputTokens: 50}}}
	}
	return nil
}
func (f fakeDriver) ResumeHint(sessionID, workDir string) string {
	if f.resumeHook != nil {
		f.resumeHook()
	}
	if sessionID == "" {
		return ""
	}
	return "cd " + workDir + " && " + f.id + " -r " + sessionID
}

func initTestRepo(t *testing.T) string {
	t.Helper()
	repo, err := workspace.CanonicalPath(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{{"init", "-b", "main"}, {"config", "user.email", "t@e.com"}, {"config", "user.name", "T"}} {
		cmd := exec.Command("git", args...)
		cmd.Dir = repo
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v %s", args, err, out)
		}
	}
	_ = os.WriteFile(filepath.Join(repo, "app.txt"), []byte("v1\n"), 0o644)
	for _, args := range [][]string{{"add", "app.txt"}, {"commit", "-m", "init"}} {
		cmd := exec.Command("git", args...)
		cmd.Dir = repo
		_ = cmd.Run()
	}
	return repo
}

func setupEngineTest(t *testing.T, drvs ...driver.Driver) (*Engine, string, string) {
	t.Helper()
	home := t.TempDir()
	paths := config.Paths{
		DataDir: home, ConfigPath: filepath.Join(home, "config.json"), DBPath: filepath.Join(home, "state.db"),
		SocketPath: filepath.Join(home, "forkeep.sock"), LockPath: filepath.Join(home, "daemon.lock"),
		DispatchesDir: filepath.Join(home, "dispatches"), WorktreesDir: filepath.Join(home, "worktrees"),
	}
	if err := config.EnsureDirs(paths); err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(paths.DBPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	cfg := config.DefaultConfig()
	cfg.MaxDepth = 1
	repo := initTestRepo(t)
	brief := filepath.Join(t.TempDir(), "brief.md")
	_ = os.WriteFile(brief, []byte("Role preamble.\n\n## Fix timezone contract\nDetails.\n"), 0o644)
	return New(st, driver.NewRegistry(drvs...), cfg, paths), repo, brief
}

func waitBound(t *testing.T, eng *Engine, taskID string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if tk, err := eng.store.GetTask(context.Background(), taskID); err == nil && tk.ProviderSessionID != "" {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for session binding on %s", taskID)
}

type preparingDriver struct {
	fakeDriver
	prepare func(driver.LaunchSpec) error
	built   chan driver.LaunchSpec
	idHook  func()
}

func (d preparingDriver) ID() string {
	if d.idHook != nil {
		d.idHook()
	}
	return d.fakeDriver.ID()
}
func (d preparingDriver) Capabilities() driver.Capabilities {
	caps := d.fakeDriver.Capabilities()
	caps.WritableDirs = true
	return caps
}
func (d preparingDriver) PrepareLaunch(_ context.Context, spec driver.LaunchSpec) (driver.LaunchSpec, error) {
	spec.MCPPolicy = &driver.MCPPolicy{DisabledServers: []string{"test-server"}}
	return spec, d.prepare(spec)
}
func (d preparingDriver) BuildCommand(spec driver.LaunchSpec) (driver.CommandSpec, error) {
	if d.built != nil {
		d.built <- spec
	}
	return d.fakeDriver.BuildCommand(spec)
}

func TestResolveIdleTimeout(t *testing.T) {
	zero, fifteen, twoMinutes, fiveMinutes := 0, 15, 120, 300
	for _, tc := range []struct {
		name     string
		cfgSec   int
		effort   string
		override *int
		want     time.Duration
		disabled bool
		warn     time.Duration
	}{
		{"inherit default", 300, "", nil, 5 * time.Minute, false, 0},
		{"high", 300, "high", nil, 5 * time.Minute, false, 0},
		{"persistent", 300, "persistent", nil, 15 * time.Minute, false, 5 * time.Minute},
		{"case insensitive", 300, "Persistent", nil, 15 * time.Minute, false, 5 * time.Minute},
		{"disable", 300, "persistent", &zero, 0, true, 0},
		{"inherit disabled", 0, "persistent", nil, 0, true, 0},
		{"re-enable", 0, "", &fifteen, 15 * time.Second, false, 0},
		{"override", 300, "persistent", &twoMinutes, 2 * time.Minute, false, 0},
		{"explicit default", 300, "persistent", &fiveMinutes, 5 * time.Minute, false, 0},
		{"short config", 120, "persistent", nil, 2 * time.Minute, false, 0},
		{"long config", 1200, "persistent", nil, 20 * time.Minute, false, 0},
	} {
		got, disabled, warn := resolveIdleTimeout(tc.cfgSec, tc.effort, tc.override)
		if got != tc.want || disabled != tc.disabled || warn != tc.warn {
			t.Errorf("%s: got (%v, %t, %v), want (%v, %t, %v)", tc.name, got, disabled, warn, tc.want, tc.disabled, tc.warn)
		}
	}
}

func TestEffectiveDispatchTimeouts(t *testing.T) {
	ctx := context.Background()
	zero, override := 0, 300
	for _, tc := range []struct {
		name, effort       string
		idle               *int
		wall               int
		wantWall, wantIdle string
	}{
		{"default", "high", nil, 0, "2400", "300"},
		{"persistent", "persistent", nil, 0, "2400", "900"},
		{"override", "persistent", &override, 600, "600", "300"},
		{"disabled", "persistent", &zero, 0, "2400", "0"},
		{"legacy", "", nil, 0, "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			eng, repo, brief := setupEngineTest(t, fakeDriver{id: "fake", script: "cat >/dev/null"})
			id := "disp_task_legacy"
			if tc.name == "legacy" {
				seedDormantTask(t, eng, protocol.Task{ID: "task_legacy"})
			} else {
				sp, err := eng.Spawn(ctx, protocol.SpawnRequest{
					Agent: "fake", Cwd: repo, SpecFile: brief, Effort: tc.effort,
					WallTimeoutSec: tc.wall, IdleTimeoutSec: tc.idle,
				})
				if err != nil {
					t.Fatal(err)
				}
				id = sp.DispatchID
			}
			check := func(item any) {
				t.Helper()
				raw, err := json.Marshal(item)
				var fields map[string]json.RawMessage
				if err != nil || json.Unmarshal(raw, &fields) != nil ||
					string(fields["effective_wall_timeout_sec"]) != tc.wantWall || string(fields["effective_idle_timeout_sec"]) != tc.wantIdle {
					t.Fatalf("unexpected timeouts in %T: %s, %v", item, raw, err)
				}
			}
			d, err := eng.store.GetDispatch(ctx, id)
			if err != nil {
				t.Fatal(err)
			}
			check(d)
			w, err := eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{id}, BudgetSec: 5})
			if err != nil || !w.AllSettled || len(w.Dispatches) != 1 || w.Dispatches[0].ExecStatus != protocol.ExecCompleted {
				t.Fatalf("wait: %+v, %v", w, err)
			}
			check(w.Dispatches[0])
			ps, err := eng.PS(ctx, "", false, false, 0)
			if err != nil || len(ps.Tasks) != 1 || ps.Tasks[0].LatestDispatch == nil {
				t.Fatalf("ps: %+v, %v", ps, err)
			}
			check(ps.Tasks[0].LatestDispatch)
		})
	}
}

func TestDispatchIdleTimeout(t *testing.T) {
	const script = `echo '{"type":"session","id":"live"}'
		if ! grep -q fast-seed; then sleep 2; fi
		echo '{"type":"msg","text":"done"}'`
	for _, method := range []string{"spawn", "send", "retry", "reuse"} {
		for _, mode := range []string{"inherit", "disable"} {
			t.Run(method+"/"+mode, func(t *testing.T) {
				t.Parallel()
				ctx := context.Background()
				eng, repo, brief := setupEngineTest(t, fakeDriver{id: "fake", script: script})
				eng.cfg.IdleTimeoutSec = 1
				var idle *int
				if mode == "disable" {
					idle = new(int)
				}
				wait := func(id string) protocol.WaitResponse {
					t.Helper()
					w, err := eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{id}, BudgetSec: 6})
					if err != nil || !w.AllSettled || len(w.Dispatches) != 1 {
						t.Fatalf("wait: %+v, %v", w, err)
					}
					return w
				}
				var sp protocol.SpawnResponse
				var err error
				if method == "spawn" {
					sp, err = eng.Spawn(ctx, protocol.SpawnRequest{Agent: "fake", Cwd: repo, SpecFile: brief, IdleTimeoutSec: idle})
				} else {
					seed := filepath.Join(t.TempDir(), "seed")
					if err := os.WriteFile(seed, []byte("fast-seed"), 0o600); err != nil {
						t.Fatal(err)
					}
					name := ""
					if method == "reuse" {
						name = "idle-reuse"
					}
					sp, err = eng.Spawn(ctx, protocol.SpawnRequest{Agent: "fake", Name: name, Cwd: repo, SpecFile: seed})
					if err != nil || wait(sp.DispatchID).Dispatches[0].ExecStatus != protocol.ExecCompleted {
						t.Fatalf("seed: %+v, %v", sp, err)
					}
					switch method {
					case "send":
						sp, err = eng.Send(ctx, protocol.SendRequest{TaskID: sp.TaskID, BodyFile: brief, IdleTimeoutSec: idle})
					case "retry":
						sp, err = eng.Retry(ctx, protocol.RetryRequest{TaskID: sp.TaskID, SpecFile: brief, IdleTimeoutSec: idle})
					case "reuse":
						sp, err = eng.Spawn(ctx, protocol.SpawnRequest{Agent: "fake", Name: name, Reuse: true, Cwd: repo, SpecFile: brief, IdleTimeoutSec: idle})
					}
				}
				if err != nil {
					t.Fatalf("dispatch: %+v, %v", sp, err)
				}
				w := wait(sp.DispatchID)
				d := w.Dispatches[0]
				if idle == nil {
					steps := strings.Join(w.NextSteps, "\n")
					if d.ExecStatus != protocol.ExecTimedOut || d.ErrorMessage != "worker exceeded idle timeout" ||
						d.Report == nil || d.Report.ExitSignal != "SIGTERM" ||
						!strings.Contains(steps, "forkeep send --task "+sp.TaskID+" --body-file <file> --idle-timeout 0 --json") || strings.Contains(steps, "--wall-timeout") {
						t.Fatalf("expected idle timeout, SIGTERM signal, and recovery hint: %+v", w)
					}
				} else if d.ExecStatus != protocol.ExecCompleted || d.Report == nil || d.Report.Summary != "done" {
					t.Fatalf("expected silent worker to finish: %+v", w)
				}
			})
		}
	}
}

func TestInvalidTimeoutBeforeSideEffects(t *testing.T) {
	ctx := context.Background()
	eng, repo, brief := setupEngineTest(t, fakeDriver{id: "fake", script: `cat >/dev/null; echo '{"type":"session","id":"live"}'; exec sleep 30`})
	sp, err := eng.Spawn(ctx, protocol.SpawnRequest{Agent: "fake", Cwd: repo, SpecFile: brief, Name: "coder"})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Stop(ctx, protocol.StopRequest{DispatchID: sp.DispatchID})
	waitBound(t, eng, sp.TaskID)

	original, err := eng.store.GetDispatch(ctx, sp.DispatchID)
	if err != nil || original.PID <= 0 {
		t.Fatalf("original dispatch: %+v, %v", original, err)
	}
	idle := 5
	for _, tc := range []struct {
		name string
		wall int64
		idle *int
	}{
		{"negative wall", -1, nil},
		{"overflow wall", 9223372037, nil},
		{"short idle", 0, &idle},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wall := int(tc.wall)
			if int64(wall) != tc.wall {
				t.Skip("timeout exceeds platform int range")
			}
			check := func(op string, err error) {
				t.Helper()
				if !isErrorCode(err, "invalid_argument") {
					t.Errorf("%s: expected invalid_argument, got %v", op, err)
				}
			}
			_, err := eng.Spawn(ctx, protocol.SpawnRequest{Agent: "fake", Cwd: repo, SpecFile: brief,
				Name: "coder", Reuse: true, WallTimeoutSec: wall, IdleTimeoutSec: tc.idle})
			check("spawn --reuse", err)
			_, err = eng.Spawn(ctx, protocol.SpawnRequest{Agent: "fake", Cwd: repo, SpecFile: brief,
				Mode: protocol.ModeEdit, WallTimeoutSec: wall, IdleTimeoutSec: tc.idle})
			check("spawn --mode edit", err)
			_, err = eng.Retry(ctx, protocol.RetryRequest{TaskID: sp.TaskID, SpecFile: brief,
				WallTimeoutSec: wall, IdleTimeoutSec: tc.idle})
			check("retry", err)
			_, err = eng.Send(ctx, protocol.SendRequest{TaskID: sp.TaskID, BodyFile: brief,
				Interrupt: true, WallTimeoutSec: wall, IdleTimeoutSec: tc.idle})
			check("send --interrupt", err)
		})
	}
	if entries, err := os.ReadDir(eng.paths.WorktreesDir); err != nil || len(entries) != 0 {
		t.Errorf("unexpected worktrees: %v, %v", entries, err)
	}
	task, err := eng.store.GetTask(ctx, sp.TaskID)
	if err != nil || task.Status != protocol.TaskRunning || task.ActiveDispatchID != sp.DispatchID {
		t.Errorf("active task changed: %+v, %v", task, err)
	}
	d, err := eng.store.LatestDispatch(ctx, sp.TaskID)
	if err != nil || d.ID != sp.DispatchID || d.ExecStatus != protocol.ExecRunning ||
		d.PID != original.PID || syscall.Kill(original.PID, 0) != nil {
		t.Fatalf("original dispatch interrupted: %+v, %v", d, err)
	}
}

func TestRecentToolActions(t *testing.T) {
	ctx := context.Background()
	const script = `cat >/dev/null
		echo '{"type":"tool","id":"a","phase":"started","text":"bash: pwd"}'
		echo '{"type":"tool","id":"a","phase":"completed","text":"finished","exit_code":0}'
		echo '{"type":"tool","id":"b","phase":"started","text":"bash: grep pattern a.go"}'
		echo '{"type":"tool","id":"b","phase":"completed","text":"finished","exit_code":1}'
		echo '{"type":"tool","text":"file_change: a.go"}'
		echo '{"type":"session","id":"live"}'
		while [ ! -f "$FORKEEP_HOME/finish" ]; do sleep 0.02; done
		echo '{"type":"msg","text":"OUTCOME: done"}'`
	eng, repo, brief := setupEngineTest(t, fakeDriver{id: "fake", script: script})
	sp, err := eng.Spawn(ctx, protocol.SpawnRequest{Agent: "fake", Cwd: repo, SpecFile: brief})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Stop(ctx, protocol.StopRequest{DispatchID: sp.DispatchID})
	waitBound(t, eng, sp.TaskID)
	// RecentActions is only available while the dispatch is running.
	ps, err := eng.PS(ctx, repo, true, false, protocol.DefaultPSLimit)
	wantActions := []string{"bash: pwd", "bash: grep pattern a.go", "file_change: a.go"}
	if err != nil || len(ps.Tasks) != 1 || !slices.Equal(ps.Tasks[0].RecentActions, wantActions) {
		t.Fatalf("recent actions: %+v, %v", ps, err)
	}
	if err := os.WriteFile(filepath.Join(eng.paths.DataDir, "finish"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	w, err := eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{sp.DispatchID}, BudgetSec: 5})
	if err != nil || !w.AllSettled || len(w.Dispatches) != 1 || w.Dispatches[0].ExecStatus != protocol.ExecCompleted ||
		w.Dispatches[0].ExitCode == nil || *w.Dispatches[0].ExitCode != 0 {
		t.Fatalf("expected successful dispatch despite nonzero tool exit: %+v, %v", w, err)
	}
	logs, err := eng.Logs(ctx, protocol.LogsRequest{DispatchID: sp.DispatchID})
	if err != nil {
		t.Fatal(err)
	}
	codes := make(map[string]int)
	for _, ev := range logs.Events {
		if ev.Kind == protocol.EventToolCall && ev.ToolPhase == protocol.ToolPhaseCompleted && ev.ExitCode != nil {
			codes[ev.ToolID] = *ev.ExitCode
		}
	}
	if !reflect.DeepEqual(codes, map[string]int{"a": 0, "b": 1}) {
		t.Errorf("unexpected tool exit codes: %v", codes)
	}
}

func TestDispatchActivityOnSettleAndStop(t *testing.T) {
	ctx := context.Background()
	eng, repo, _ := setupEngineTest(t)
	// Keep synthetic event timestamps ahead of wall time so OnActivity(now) does not mask event ordering checks.
	base := time.Now().Unix() + 100
	high, low := base+30, base+20
	events := fmt.Sprintf("echo '{\"type\":\"msg\",\"text\":\"activity\",\"ts\":%d}'\necho '{\"type\":\"msg\",\"text\":\"late event\",\"ts\":%d}'", high, low)
	for _, op := range []string{"settle", "stop", "stop_all"} {
		task := protocol.Task{ID: "task_" + op, Status: protocol.TaskRunning, Mode: protocol.ModeReadonly, ActiveDispatchID: "disp_" + op, WorktreePath: repo}
		d := protocol.Dispatch{ID: task.ActiveDispatchID, TaskID: task.ID, ExecStatus: protocol.ExecRunning, StartedAt: base, LastActivityAt: base, ArtifactDir: t.TempDir()}
		if err := eng.store.CreateTaskAndDispatch(ctx, task, d, false); err != nil {
			t.Fatal(err)
		}
		script, want := events, protocol.ExecCompleted
		if op != "settle" {
			script, want = events+"; exec sleep 20", protocol.ExecStopped
		}
		logs, unsub := eng.SubscribeLogs(d.ID)
		t.Cleanup(unsub)
		eng.launchBackground(fakeDriver{id: "fake", script: script}, task, d, driver.LaunchSpec{}, 10*time.Second, 5*time.Minute, false, 0)
		// Wait for both events to reach OnEvent before taking the stop snapshot.
		for range 2 {
			select {
			case <-logs:
			case <-time.After(5 * time.Second):
				t.Fatalf("%s: missing activity", op)
			}
		}
		if snap, active := eng.activeSnapshot(d.ID); op != "settle" && (!active || snap.lastActivityAt != high) {
			t.Errorf("%s: activity regressed to %d (want %d)", op, snap.lastActivityAt, high)
		}
		var err error
		switch op {
		case "settle":
			_, err = eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{d.ID}, BudgetSec: 5})
		case "stop":
			_, err = eng.Stop(ctx, protocol.StopRequest{DispatchID: d.ID})
		case "stop_all":
			err = eng.StopAllActive(ctx, "shutdown")
		}
		got, readErr := eng.store.GetDispatch(ctx, d.ID)
		if err != nil || readErr != nil || got.ExecStatus != want || got.LastActivityAt != high {
			t.Fatalf("%s: dispatch=%+v errors=%v, %v (want last_activity_at=%d)", op, got, err, readErr, high)
		}
	}
}

func TestDispatchActivityTracksRawStreaming(t *testing.T) {
	ctx := context.Background()
	eng, repo, _ := setupEngineTest(t)
	now := time.Now().Unix()
	stale := now - 120
	artDir := t.TempDir()
	release := filepath.Join(artDir, "release")
	eventsPath := filepath.Join(artDir, "events.ndjson")

	task := protocol.Task{ID: "task_stream", RepoRoot: repo, Status: protocol.TaskRunning, Mode: protocol.ModeReadonly, ActiveDispatchID: "disp_stream", WorktreePath: repo}
	d := protocol.Dispatch{ID: task.ActiveDispatchID, TaskID: task.ID, ExecStatus: protocol.ExecRunning, StartedAt: stale, LastActivityAt: stale, ArtifactDir: artDir}
	if err := eng.store.CreateTaskAndDispatch(ctx, task, d, false); err != nil {
		t.Fatal(err)
	}
	script := fmt.Sprintf(`
printf '{"type":"stream","delta":"chunk"}\n'
while [ ! -f %q ]; do sleep 0.01; done
printf '{"type":"msg","text":"done","ts":%d}\n'
`, release, stale)
	eng.launchBackground(fakeDriver{id: "fake", script: script}, task, d, driver.LaunchSpec{}, 10*time.Second, 5*time.Minute, false, 0)
	t.Cleanup(func() {
		_ = os.WriteFile(release, []byte("cleanup"), 0o600)
		_, _ = eng.Stop(context.Background(), protocol.StopRequest{DispatchID: d.ID})
	})

	deadline := time.Now().Add(5 * time.Second)
	for {
		snap, active := eng.activeSnapshot(d.ID)
		if active && snap.lastActivityAt >= now-2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for raw stream activity update: active=%v lastActivityAt=%d (stale=%d)", active, snap.lastActivityAt, stale)
		}
		time.Sleep(10 * time.Millisecond)
	}

	if data, err := os.ReadFile(eventsPath); err != nil || len(data) != 0 {
		t.Fatalf("expected no events during raw streaming, got %q (err=%v)", data, err)
	}
	ps, err := eng.PS(ctx, repo, true, false, 0)
	if err != nil || len(ps.Tasks) != 1 || ps.Tasks[0].LatestDispatch == nil || ps.Tasks[0].LatestDispatch.LastActivityAt < now-2 {
		t.Fatalf("expected fresh ps LatestDispatch.LastActivityAt >= %d during raw streaming, got %+v (err=%v)", now-2, ps, err)
	}
	liveWait, _, err := eng.buildWaitResponse(ctx, []string{d.ID}, false)
	if err != nil || len(liveWait.Dispatches) != 1 || liveWait.Dispatches[0].LastActivityAgeSec >= 30 {
		t.Fatalf("expected fresh live wait last_activity_age_sec (<30s) during raw streaming, got %+v (err=%v)", liveWait, err)
	}

	if err := os.WriteFile(release, []byte("go"), 0o600); err != nil {
		t.Fatal(err)
	}
	w, err := eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{d.ID}, BudgetSec: 5})
	if err != nil || !w.AllSettled || len(w.Dispatches) != 1 || w.Dispatches[0].ExecStatus != protocol.ExecCompleted || w.Dispatches[0].LastActivityAgeSec >= 30 {
		t.Fatalf("expected fresh settled wait completion with last_activity_age_sec (<30s), got %+v (err=%v)", w, err)
	}
	got, err := eng.store.GetDispatch(ctx, d.ID)
	if err != nil || got.LastActivityAt < now-2 {
		t.Fatalf("expected persisted LastActivityAt >= %d, got %+v (err=%v)", now-2, got, err)
	}
	// Activity can precede parsing. Decode the entire file to rule out extra events.
	data, err := os.ReadFile(eventsPath)
	if err != nil {
		t.Fatal(err)
	}
	var ev protocol.NormalizedEvent
	if err := json.Unmarshal(data, &ev); err != nil || ev.Kind != protocol.EventMessage || ev.Text != "done" || ev.Timestamp != stale {
		t.Fatalf("expected only the final message, got %q (err=%v)", data, err)
	}
}

func TestWaitContracts(t *testing.T) {
	ctx := context.Background()
	during, cancel := context.WithCancel(ctx)
	defer cancel()
	drv := &fakeDriver{id: "fake", resumeHook: cancel}
	eng, repo, _ := setupEngineTest(t, drv)
	legacy := time.Now().Unix() - 60
	for _, d := range []protocol.Dispatch{
		{ID: "disp_run", ExecStatus: protocol.ExecRunning},
		{ID: "disp_done", ExecStatus: protocol.ExecCompleted, LastActivityAt: 120, EndedAt: 135, AgentID: "fake", ProviderSessionID: "s1"},
		{ID: "disp_skew", ExecStatus: protocol.ExecCompleted, LastActivityAt: 140, EndedAt: 135},
		{ID: "disp_legacy", ExecStatus: protocol.ExecCompleted, LastActivityAt: legacy},
	} {
		d.TaskID = "task_" + d.ID
		task := protocol.Task{ID: d.TaskID, Name: strings.TrimPrefix(d.ID, "disp_"), RepoRoot: repo, Status: protocol.TaskDormant}
		if d.ExecStatus == protocol.ExecRunning {
			task.Status, task.ActiveDispatchID = protocol.TaskRunning, d.ID
		}
		if err := eng.store.CreateTaskAndDispatch(ctx, task, d, false); err != nil {
			t.Fatal(err)
		}
	}
	// ResumeHint cancels the first response. Subsequent lookups start canceled.
	for _, tc := range []struct{ id, cwd string }{{"disp_done", ""}, {"disp_run", ""}, {"done", ""}, {"done", repo}} {
		req := protocol.WaitRequest{DispatchIDs: []string{tc.id}, Cwd: tc.cwd}
		if w, err := eng.Wait(during, req); !errors.Is(err, context.Canceled) || !reflect.DeepEqual(w, protocol.WaitResponse{}) {
			t.Fatalf("wait %+v: got %+v, %v", req, w, err)
		}
	}
	req := protocol.WaitRequest{DispatchIDs: []string{"disp_run"}, BudgetSec: 1}
	if w, err := eng.Wait(ctx, req); err != nil || w.AllSettled || w.WaitReason != protocol.WaitReasonBudgetExhausted || len(w.Dispatches) != 1 {
		t.Fatalf("budget: %+v, %v", w, err)
	}
	blocked, stop := context.WithTimeout(ctx, 50*time.Millisecond)
	defer stop()
	if _, err := eng.Wait(blocked, req); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waiting caller: %v", err)
	}
	if _, err := eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{"disp_missing"}}); !isErrorCode(err, "dispatch_not_found") {
		t.Fatalf("missing: %v", err)
	}
	// Settle after the first ID was read, without a notification. Only the budget refresh can see it.
	drv.resumeHook = sync.OnceFunc(func() {
		const msg = "worker exceeded wall timeout after provider error: request VIOLATES OUR USAGE POLICY"
		if _, err := eng.store.SettleDispatch(ctx, "disp_run", protocol.ExecTimedOut, nil, nil, msg, "", "", 0); err != nil {
			t.Fatal(err)
		}
	})
	req.DispatchIDs = append(req.DispatchIDs, "disp_done", "disp_skew", "disp_legacy")
	for _, anyMode := range []bool{false, true} {
		req.Any = anyMode
		w, err := eng.Wait(ctx, req)
		if err != nil || !w.AllSettled || w.WaitReason != protocol.WaitReasonAllSettled || len(w.Dispatches) != 4 ||
			w.Dispatches[1].LastActivityAgeSec != 15 || w.Dispatches[2].LastActivityAgeSec != 0 ||
			w.Dispatches[3].LastActivityAgeSec < 60 || w.Dispatches[3].LastActivityAgeSec > time.Now().Unix()-legacy {
			t.Fatalf("terminal activity (any=%t): %+v, %v", req.Any, w, err)
		}
		raw, err := json.Marshal(w)
		if err != nil || !strings.Contains(string(raw), `"wait_reason":"all_settled"`) ||
			!strings.Contains(string(raw), `"failure_kind":"safety_policy"`) || !strings.Contains(string(raw), `"retryable":false`) {
			t.Fatalf("wait JSON: %s, %v", raw, err)
		}
	}
	if err := eng.store.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := eng.Wait(ctx, req); err == nil || isErrorCode(err, "dispatch_not_found") {
		t.Fatalf("closed store: %v", err)
	}
}

func TestWaitFailureHints(t *testing.T) {
	ctx := context.Background()
	eng, repo, _ := setupEngineTest(t, driver.AgyDriver{}, fakeDriver{id: "fake"})
	seed := func(id, agent, session string, status protocol.ExecStatus, errMsg string) {
		t.Helper()
		task := protocol.Task{ID: "task_" + id, Status: protocol.TaskDormant, RepoRoot: repo, WorktreePath: repo,
			SessionAgentID: agent, ProviderSessionID: session}
		disp := protocol.Dispatch{ID: "disp_" + id, TaskID: task.ID, AgentID: agent, SeqNo: 1,
			ProviderSessionID: session, ExecStatus: status, ErrorMessage: errMsg}
		if err := eng.store.CreateTaskAndDispatch(ctx, task, disp, false); err != nil {
			t.Fatal(err)
		}
	}
	waitSteps := func(id string) string {
		t.Helper()
		w, err := eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{id}})
		if err != nil || !w.AllSettled {
			t.Fatalf("wait %s: %+v, %v", id, w, err)
		}
		return strings.Join(w.NextSteps, "\n")
	}

	for _, tc := range []struct {
		id, session, base string
		mode              protocol.TaskMode
		placement         protocol.Placement
		sandbox           protocol.SandboxPolicy
		want, forbid      []string
	}{
		{"ro_git", "s1", "abc123", protocol.ModeReadonly, protocol.PlacementCurrent, protocol.SandboxReadonly,
			[]string{"denied actions", "For readonly review", "forkeep send --task task_ro_git --body-file", "--promote-edit", "agy -r s1"}, []string{"writable_dirs"}},
		{"ro_unbound", "", "abc123", protocol.ModeReadonly, protocol.PlacementCurrent, protocol.SandboxReadonly,
			[]string{"--mode edit"}, []string{"For readonly review", "--promote-edit", "writable_dirs", "resume_command"}},
		{"ro_nogit", "s2", "", protocol.ModeReadonly, protocol.PlacementCurrent, protocol.SandboxReadonly,
			[]string{"For readonly review", "--allow-in-place-no-git", "resume_command"}, []string{"--promote-edit", "writable_dirs"}},
		{"ro_unborn", "", workspace.EmptyTreeSHA(ctx, repo), protocol.ModeReadonly, protocol.PlacementCurrent, protocol.SandboxReadonly,
			[]string{"--mode edit --worktree current"}, []string{"For readonly review", "--promote-edit", "--allow-in-place-no-git", "writable_dirs"}},
		{"edit_ww", "s3", "abc123", protocol.ModeEdit, protocol.PlacementCurrent, protocol.SandboxWorkspaceWrite,
			[]string{"writable_dirs", eng.paths.ConfigPath, "resume_command"}, []string{"--mode edit", "--promote-edit", "--setup-cmd"}},
		{"edit_ww_new_wt", "s4", "abc123", protocol.ModeEdit, protocol.PlacementNewWorktree, protocol.SandboxWorkspaceWrite,
			[]string{"writable_dirs", eng.paths.ConfigPath, "--worktree new", "--setup-cmd", ".git", "resume_command"}, []string{"--mode edit", "--promote-edit"}},
		{"edit_pinned_ro", "", "abc123", protocol.ModeEdit, protocol.PlacementCurrent, protocol.SandboxReadonly,
			[]string{"--mode edit"}, []string{"For readonly review", "--promote-edit", "writable_dirs"}},
		{"edit_pinned_ro_bound", "s5", "abc123", protocol.ModeEdit, protocol.PlacementCurrent, protocol.SandboxReadonly,
			[]string{"--mode edit", "resume_command"}, []string{"For readonly review", "--promote-edit", "writable_dirs"}},
	} {
		task := protocol.Task{ID: "task_" + tc.id, Status: protocol.TaskDormant, Mode: tc.mode, Placement: tc.placement,
			RepoRoot: repo, WorktreePath: repo, BaseCommit: tc.base, SessionAgentID: "agy", ProviderSessionID: tc.session}
		disp := protocol.Dispatch{ID: "disp_" + tc.id, TaskID: task.ID, AgentID: "agy", SeqNo: 1,
			SandboxPolicy: tc.sandbox, ProviderSessionID: tc.session, ExecStatus: protocol.ExecCrashed, ErrorMessage: "agy headless permission denied: run_command"}
		if err := eng.store.CreateTaskAndDispatch(ctx, task, disp, false); err != nil {
			t.Fatal(err)
		}
		steps := waitSteps(disp.ID)
		for _, w := range tc.want {
			if !strings.Contains(steps, w) {
				t.Errorf("%s: missing %q in %s", tc.id, w, steps)
			}
		}
		for _, f := range tc.forbid {
			if strings.Contains(steps, f) {
				t.Errorf("%s: unexpected %q in %s", tc.id, f, steps)
			}
		}
	}
	if err := eng.store.UpdateTaskStatus(ctx, "task_ro_git", protocol.TaskClosed); err != nil {
		t.Fatal(err)
	}
	if steps := waitSteps("disp_ro_git"); strings.Contains(steps, "--promote-edit") || strings.Contains(steps, "resume_command") {
		t.Fatalf("closed task should not emit recovery actions: %s", steps)
	}

	seed("teardown", "fake", "s2", protocol.ExecTimedOut, "worker exceeded teardown grace period without final message")
	if steps := waitSteps("disp_teardown"); !strings.Contains(steps, "forkeep logs disp_teardown") || !strings.Contains(steps, "forkeep send --task task_teardown --body-file <file> --json") || strings.Contains(steps, "-timeout") {
		t.Fatalf("teardown recovery: %s", steps)
	}

	seed("policy", "codex", "s3", protocol.ExecCrashed, "Request violates our usage policy")
	if steps := waitSteps("disp_policy"); !strings.Contains(steps, "forkeep logs disp_policy --json") || strings.Contains(steps, "forkeep send") || strings.Contains(steps, "forkeep retry") {
		t.Fatalf("unsafe policy guidance: %s", steps)
	}
}

func TestServiceTierLifecycle(t *testing.T) {
	ctx := context.Background()
	codex := preparingDriver{
		fakeDriver: fakeDriver{id: "codex", caps: driver.Capabilities{ServiceTier: true}, script: `cat >/dev/null; echo "$FAKE_CODEX_SESSION_EVENT"`},
		prepare:    func(driver.LaunchSpec) error { return nil },
		built:      make(chan driver.LaunchSpec, 1),
	}
	eng, repo, brief := setupEngineTest(t, codex, fakeDriver{id: "claude", script: `cat >/dev/null; echo '{"type":"session","id":"c1"}'`})
	check := func(sp protocol.SpawnResponse, err error, kind protocol.DispatchKind, tier string) {
		t.Helper()
		if err != nil || sp.ResolvedServiceTier != tier {
			t.Fatalf("expected %s tier %q: %+v, %v", kind, tier, sp, err)
		}
		w, err := eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{sp.DispatchID}, BudgetSec: 10})
		if err != nil || !w.AllSettled || len(w.Dispatches) != 1 ||
			w.Dispatches[0].ExecStatus != protocol.ExecCompleted || w.Dispatches[0].ResolvedServiceTier != tier {
			t.Fatalf("wait for %s tier %q: %+v, %v", kind, tier, w, err)
		}
		d, err := eng.store.GetDispatch(ctx, sp.DispatchID)
		if err != nil || d.Kind != kind || d.ResolvedServiceTier != tier {
			t.Fatalf("stored %s tier %q: %+v, %v", kind, tier, d, err)
		}
		if sp.AgentID == "codex" {
			spec := <-codex.built
			cmd, err := (driver.CodexDriver{}).BuildCommand(spec)
			if err != nil || spec.ServiceTier != tier || slices.Contains(cmd.Args, "--service-tier") != (tier != "") ||
				slices.Contains(cmd.Args, "resume") != (kind == protocol.DispatchFollowup) {
				t.Fatalf("unexpected %s launch: %q, %v", kind, cmd.Args, err)
			}
		}
	}

	t.Setenv("FAKE_CODEX_SESSION_EVENT", `{"type":"session","id":"s1"}`)
	for _, tier := range []string{"fast", "default"} {
		req := protocol.SpawnRequest{Agent: "codex", Cwd: repo, SpecFile: brief, Name: tier, ServiceTier: tier}
		sp, err := eng.Spawn(ctx, req)
		check(sp, err, protocol.DispatchInitial, tier)
		req.Reuse = true
		if _, err := eng.Spawn(ctx, req); !isErrorCode(err, "unsupported_service_tier") {
			t.Fatalf("reuse of bound session with tier %q: %v", tier, err)
		}
		sent, err := eng.Send(ctx, protocol.SendRequest{TaskID: sp.TaskID, BodyFile: brief})
		check(sent, err, protocol.DispatchFollowup, "")
		rt, err := eng.Retry(ctx, protocol.RetryRequest{TaskID: sp.TaskID, SpecFile: brief})
		check(rt, err, protocol.DispatchRetry, tier)
	}

	t.Setenv("FAKE_CODEX_SESSION_EVENT", "")
	req := protocol.SpawnRequest{Agent: "codex", Cwd: repo, SpecFile: brief, Name: "coder",
		ServiceTier: "fast", Model: "test-model", Effort: "low"}
	sp, err := eng.Spawn(ctx, req)
	check(sp, err, protocol.DispatchInitial, "fast")
	retry := protocol.RetryRequest{TaskID: sp.TaskID, SpecFile: brief, Agent: " Codex "}
	rt, err := eng.Retry(ctx, retry)
	check(rt, err, protocol.DispatchRetry, "fast")
	if rt.ResolvedModel != "test-model" || rt.ResolvedEffort != "low" {
		t.Fatalf("same-agent retry lost model or effort: %+v", rt)
	}
	retry.ServiceTier = "default"
	rt, err = eng.Retry(ctx, retry)
	check(rt, err, protocol.DispatchRetry, "default")
	req.Reuse, req.ServiceTier = true, "flex"
	rt, err = eng.Spawn(ctx, req)
	check(rt, err, protocol.DispatchRetry, "flex")
	if !rt.Reused || rt.TaskID != sp.TaskID {
		t.Fatalf("expected reuse of %s, got %+v", sp.TaskID, rt)
	}
	rt, err = eng.Retry(ctx, protocol.RetryRequest{TaskID: sp.TaskID, SpecFile: brief, Agent: "claude"})
	check(rt, err, protocol.DispatchRetry, "")
	if rt.AgentID != "claude" {
		t.Fatalf("retry did not switch agent: %+v", rt)
	}

	// Bound non-Codex reuse preserves syntax vs unsupported-agent errors and avoids misleading retry hints.
	reuseClaude := protocol.SpawnRequest{Agent: "claude", Cwd: repo, SpecFile: brief, Name: "coder", Reuse: true, ServiceTier: "two words"}
	if _, err := eng.Spawn(ctx, reuseClaude); !isErrorCode(err, "invalid_service_tier") {
		t.Fatalf("bound non-Codex invalid tier: %v", err)
	}
	reuseClaude.ServiceTier = "fast"
	_, err = eng.Spawn(ctx, reuseClaude)
	var eb *protocol.ErrorBody
	if !errors.As(err, &eb) || eb.Code != "unsupported_service_tier" ||
		!strings.Contains(eb.Message, "does not support --service-tier") ||
		strings.Contains(strings.Join(eb.NextSteps, "\n"), "forkeep retry") {
		t.Fatalf("bound non-Codex valid tier: %+v", err)
	}
}

func TestServiceTierRejectedBeforeWorktreeCreation(t *testing.T) {
	ctx := context.Background()
	eng, repo, brief := setupEngineTest(t, fakeDriver{id: "claude"}, fakeDriver{id: "codex", caps: driver.Capabilities{ServiceTier: true}})
	req := protocol.SpawnRequest{Agent: "claude", ServiceTier: "fast", Mode: protocol.ModeEdit, Cwd: repo, SpecFile: brief, SetupCmd: "exit 1"}
	if _, err := eng.Spawn(ctx, req); !isErrorCode(err, "unsupported_service_tier") {
		t.Fatalf("non-Codex tier: %v", err)
	}
	req.Agent, req.ServiceTier = "codex", "unknown"
	if _, err := eng.Spawn(ctx, req); !isErrorCode(err, "invalid_service_tier") {
		t.Fatalf("unknown tier: %v", err)
	}
	if entries, err := os.ReadDir(eng.paths.WorktreesDir); err != nil || len(entries) != 0 {
		t.Fatalf("unexpected worktrees: %v, %v", entries, err)
	}
}

func TestLaunchPreparationRollbackAndInterruptSafety(t *testing.T) {
	ctx := context.Background()
	var worktree string
	probeErr := &protocol.ErrorBody{Code: "mcp_probe_failed"}
	drv := preparingDriver{fakeDriver: fakeDriver{id: "fake", script: `cat >/dev/null; echo '{"type":"session","id":"live"}'; exec sleep 30`}}
	drv.prepare = func(spec driver.LaunchSpec) error {
		if spec.Sandbox == protocol.SandboxWorkspaceWrite {
			worktree = spec.WorkDir
			if _, err := os.Stat(filepath.Join(worktree, ".git")); err != nil {
				t.Fatal(err)
			}
			return os.ErrInvalid
		}
		if spec.ResumeSessionID == "live" {
			return probeErr
		}
		return nil
	}
	eng, repo, brief := setupEngineTest(t, drv)
	_, err := eng.Spawn(ctx, protocol.SpawnRequest{Agent: drv.ID(), Mode: protocol.ModeEdit, Cwd: repo, SpecFile: brief, SetupCmd: "git switch --detach"})
	if _, statErr := os.Stat(worktree); !isErrorCode(err, "launch_prepare_failed") || worktree == "" || !os.IsNotExist(statErr) {
		t.Fatalf("worktree %q: prepare=%v stat=%v", worktree, err, statErr)
	}
	if branches, err := exec.Command("git", "-C", repo, "branch", "--list", "forkeep/*").Output(); err != nil || len(branches) > 0 {
		t.Fatalf("remaining branches: %q, %v", branches, err)
	}

	sp, err := eng.Spawn(ctx, protocol.SpawnRequest{Agent: drv.ID(), Cwd: repo, SpecFile: brief})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Stop(ctx, protocol.StopRequest{DispatchID: sp.DispatchID})
	waitBound(t, eng, sp.TaskID)
	if _, err := eng.Send(ctx, protocol.SendRequest{TaskID: sp.TaskID, Interrupt: true, BodyFile: brief}); err != probeErr {
		t.Fatalf("expected original probe error, got %v", err)
	}
	disp, err := eng.store.GetDispatch(ctx, sp.DispatchID)
	if err != nil || disp.ExecStatus != protocol.ExecRunning || disp.PID <= 0 || syscall.Kill(disp.PID, 0) != nil {
		t.Fatalf("original dispatch interrupted: %+v, %v", disp, err)
	}
}

func TestReservationThroughLaunchPreparation(t *testing.T) {
	drv := &preparingDriver{fakeDriver: fakeDriver{id: "creator"}}
	eng, repo, brief := setupEngineTest(t, drv, fakeDriver{id: "writer"})
	var path string
	drv.prepare = func(spec driver.LaunchSpec) error {
		path = spec.WorkDir
		_, err := eng.Spawn(context.Background(), protocol.SpawnRequest{Agent: "writer", Cwd: path, SpecFile: brief, Mode: protocol.ModeEdit, Worktree: protocol.PlacementCurrent})
		if !isErrorCode(err, "workspace_busy") {
			t.Fatalf("writer: %v", err)
		}
		return os.ErrInvalid
	}
	_, err := eng.Spawn(context.Background(), protocol.SpawnRequest{Agent: "creator", Cwd: repo, SpecFile: brief, Mode: protocol.ModeEdit})
	if !isErrorCode(err, "launch_prepare_failed") {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); path == "" || !os.IsNotExist(err) {
		t.Fatalf("rollback: %s %v", path, err)
	}
}

func TestSpawnRechecksWorkspaceAfterPrepareLaunch(t *testing.T) {
	ctx := context.Background()
	cwd := t.TempDir()
	drv := preparingDriver{
		fakeDriver: fakeDriver{id: "fake"},
		prepare:    func(driver.LaunchSpec) error { return os.Remove(cwd) },
	}
	eng, _, brief := setupEngineTest(t, drv)
	_, err := eng.Spawn(ctx, protocol.SpawnRequest{Agent: drv.ID(), Cwd: cwd, SpecFile: brief, Mode: protocol.ModeReadonly})
	if !isErrorCode(err, "invalid_cwd") {
		t.Errorf("expected synchronous invalid_cwd, got %v", err)
	}
	if ps, err := eng.PS(ctx, "", false, false, 0); err != nil || len(ps.Tasks) != 0 {
		t.Fatalf("expected no persisted tasks, got %+v, %v", ps, err)
	}
}

func TestSpawnRechecksWritableDirsAfterLifecycleWait(t *testing.T) {
	ready := make(chan struct{})
	proceed := make(chan struct{})
	done := make(chan error, 1)
	var worktree string
	drv := preparingDriver{fakeDriver: fakeDriver{id: "fake"}, built: make(chan driver.LaunchSpec, 1)}
	drv.prepare = func(spec driver.LaunchSpec) error {
		worktree = spec.WorkDir
		// Spawn reads the agent ID when assembling the task after the first directory check.
		drv.idHook = sync.OnceFunc(func() { close(ready); <-proceed })
		return nil
	}
	eng, repo, brief := setupEngineTest(t, &drv)
	cache := t.TempDir()
	eng.cfg.WritableDirs = []string{cache}
	req := protocol.SpawnRequest{Agent: drv.ID(), Cwd: repo, SpecFile: brief, Mode: protocol.ModeEdit,
		Worktree: protocol.PlacementNewWorktree, SetupCmd: "git switch --detach"}
	go func() {
		_, err := eng.Spawn(context.Background(), req)
		done <- err
	}()
	select {
	case <-ready:
		eng.lifecycle.Lock()
		close(proceed)
	case err := <-done:
		t.Fatalf("spawn returned before admission: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for launch preparation")
	}
	err := os.Remove(cache)
	if err == nil {
		err = os.Symlink(eng.paths.DataDir, cache)
	}
	eng.lifecycle.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if err := <-done; !isErrorCode(err, "invalid_writable_dir") || len(drv.built) != 0 {
		t.Fatalf("spawn after swap: %v, commands built: %d", err, len(drv.built))
	}
	if _, err := os.Stat(worktree); worktree == "" || !os.IsNotExist(err) {
		t.Fatalf("worktree %q: %v", worktree, err)
	}
	if branches, err := exec.Command("git", "-C", repo, "branch", "--list", "forkeep/*").Output(); err != nil || len(branches) > 0 {
		t.Fatalf("remaining branches: %q, %v", branches, err)
	}
}

func TestLaunchPolicyWritableDirsAndPromote(t *testing.T) {
	ctx := context.Background()
	t.Setenv("HOME", t.TempDir())
	t.Setenv("CODEX_HOME", "")
	script := `cat >/dev/null; echo '{"type":"session","id":"s1"}'; echo '{"type":"msg","text":"ok"}'`
	drv := preparingDriver{fakeDriver: fakeDriver{id: "fake", script: script}, built: make(chan driver.LaunchSpec, 1)}
	missing := filepath.Join(t.TempDir(), "cache")
	var swapTo string
	drv.prepare = func(driver.LaunchSpec) error {
		if swapTo != "" {
			return os.Symlink(swapTo, missing)
		}
		return nil
	}
	eng, repo, brief := setupEngineTest(t, drv, fakeDriver{id: "plain", script: script})
	eng.cfg.WritableDirs = []string{missing, repo}
	check := func(sp protocol.SpawnResponse, err error, sandbox protocol.SandboxPolicy, resume string, dirs ...string) {
		t.Helper()
		if err != nil || sp.SandboxPolicy != sandbox {
			t.Fatalf("launch: %+v, %v", sp, err)
		}
		w, err := eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{sp.DispatchID}, BudgetSec: 10})
		if err != nil || !w.AllSettled || w.Dispatches[0].ExecStatus != protocol.ExecCompleted {
			t.Fatalf("wait: %+v, %v", w, err)
		}
		if sp.AgentID == drv.ID() {
			spec := <-drv.built
			if spec.Sandbox != sandbox || spec.ResumeSessionID != resume || !slices.Equal(spec.WritableDirs, dirs) ||
				spec.MCPPolicy == nil || !slices.Equal(spec.MCPPolicy.DisabledServers, []string{"test-server"}) {
				t.Fatalf("unexpected launch: %+v", spec)
			}
		}
	}
	req := protocol.SpawnRequest{Agent: drv.ID(), Cwd: repo, SpecFile: brief, Name: "worker"}
	sp, err := eng.Spawn(ctx, req)
	check(sp, err, protocol.SandboxReadonly, "")
	promoted, err := eng.Send(ctx, protocol.SendRequest{TaskID: sp.TaskID, BodyFile: brief, PromoteEdit: true})
	check(promoted, err, protocol.SandboxWorkspaceWrite, "s1", repo)
	retry, err := eng.Retry(ctx, protocol.RetryRequest{TaskID: sp.TaskID, SpecFile: brief})
	check(retry, err, protocol.SandboxWorkspaceWrite, "", repo)

	cache, err := workspace.CanonicalPath(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	eng.cfg.WritableDirs = []string{cache}
	req.Reuse = true
	reused, err := eng.Spawn(ctx, req)
	check(reused, err, protocol.SandboxWorkspaceWrite, "s1", cache)

	if err := os.Remove(cache); err != nil {
		t.Fatal(err)
	}
	followup := protocol.SendRequest{TaskID: sp.TaskID, BodyFile: brief}
	next, err := eng.Send(ctx, followup)
	check(next, err, protocol.SandboxWorkspaceWrite, "s1")
	eng.cfg.WritableDirs = nil
	next, err = eng.Send(ctx, followup)
	check(next, err, protocol.SandboxWorkspaceWrite, "s1")

	eng.cfg.WritableDirs = []string{missing}
	swapTo = eng.paths.DataDir
	edit := protocol.SpawnRequest{Agent: drv.ID(), Cwd: repo, SpecFile: brief, Mode: protocol.ModeEdit, Worktree: protocol.PlacementCurrent}
	if _, err := eng.Spawn(ctx, edit); !isErrorCode(err, "invalid_writable_dir") {
		t.Fatalf("expected rejection of swapped directory, got %v", err)
	}
	edit.Agent = "plain"
	plain, err := eng.Spawn(ctx, edit)
	check(plain, err, protocol.SandboxWorkspaceWrite, "")
}

func TestCoreLifecycleNamedReusePromoteDeltaAndDepth(t *testing.T) {
	ctx := context.Background()
	script := `cat > /dev/null; echo '{"type":"session","id":"sess-core"}'; printf '{"type":"msg","text":"resume=%s depth=%s"}\n' "$1" "$FORKEEP_DEPTH"`
	eng, repoA, brief := setupEngineTest(t, fakeDriver{id: "fake", script: script}, fakeDriver{id: "other", script: script})
	repoB := initTestRepo(t)

	// Spawn named readonly task; title prefers Markdown heading.
	sp1, err := eng.Spawn(ctx, protocol.SpawnRequest{Agent: "fake", Name: "coder", Mode: protocol.ModeReadonly, SpecFile: brief, Cwd: repoA})
	if err != nil || sp1.TaskName != "coder" || sp1.Reused {
		t.Fatalf("spawn1: %+v err=%v", sp1, err)
	}
	w1, err := eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{"coder"}, Cwd: repoA, BudgetSec: 10})
	if err != nil || !w1.AllSettled || w1.Dispatches[0].Report.Summary != "resume= depth=0" {
		t.Fatalf("wait1 by name: %+v err=%v", w1, err)
	}
	if tk, _ := eng.store.GetTask(ctx, sp1.TaskID); tk.Title != "Fix timezone contract" {
		t.Fatalf("expected markdown heading title, got %q", tk.Title)
	}

	// Nesting depth enforcement: depth 0 -> child depth 1 OK, depth 1 -> depth 2 rejected.
	d0, d1 := 0, 1
	if spC, err := eng.Spawn(ctx, protocol.SpawnRequest{Agent: "fake", Mode: protocol.ModeReadonly, SpecFile: brief, Cwd: repoB, CallerDepth: &d0}); err != nil {
		t.Fatalf("depth 1 spawn failed: %v", err)
	} else {
		_, _ = eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{spC.DispatchID}, BudgetSec: 10})
	}
	if _, err := eng.Spawn(ctx, protocol.SpawnRequest{Agent: "fake", Mode: protocol.ModeReadonly, SpecFile: brief, Cwd: repoB, CallerDepth: &d1}); !isErrorCode(err, "depth_limit_exceeded") {
		t.Fatalf("expected depth_limit_exceeded, got %v", err)
	}

	// Duplicate open name refused without --reuse; incompatible --reuse refused.
	if _, err := eng.Spawn(ctx, protocol.SpawnRequest{Agent: "fake", Name: "coder", SpecFile: brief, Cwd: repoA}); !isErrorCode(err, "task_name_exists") {
		t.Fatalf("expected task_name_exists, got %v", err)
	}
	if _, err := eng.Spawn(ctx, protocol.SpawnRequest{Agent: "other", Name: "coder", Reuse: true, SpecFile: brief, Cwd: repoA}); !isErrorCode(err, "reuse_conflict") {
		t.Fatalf("expected reuse_conflict, got %v", err)
	}

	// External workspace change triggers delta injection on --reuse / send.
	_ = os.WriteFile(filepath.Join(repoA, "app.txt"), []byte("external-v2\n"), 0o644)
	sp2, err := eng.Spawn(ctx, protocol.SpawnRequest{Agent: "fake", Name: "coder", Reuse: true, SpecFile: brief, Cwd: repoA})
	if err != nil || !sp2.Reused || !strings.Contains(strings.Join(sp2.Warnings, "\n"), "external_delta_injected") {
		t.Fatalf("reuse with delta: %+v err=%v", sp2, err)
	}
	w2, _ := eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{sp1.TaskID, "coder", sp2.DispatchID}, Cwd: repoA, BudgetSec: 10})
	if len(w2.Dispatches) != 1 || w2.Dispatches[0].TurnCount != 2 || w2.Dispatches[0].Report.Summary != "resume=sess-core depth=0" {
		t.Fatalf("dedup wait2: %+v", w2)
	}

	// --promote-edit upgrades readonly -> edit in the same session; non-git promote refused.
	spP, err := eng.Send(ctx, protocol.SendRequest{TaskID: "coder", Cwd: repoA, BodyFile: brief, PromoteEdit: true})
	if err != nil || spP.SandboxPolicy != protocol.SandboxWorkspaceWrite {
		t.Fatalf("promote-edit: %+v err=%v", spP, err)
	}
	_, _ = eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{spP.DispatchID}, BudgetSec: 10})
	if tk, _ := eng.store.GetTask(ctx, sp1.TaskID); tk.Mode != protocol.ModeEdit {
		t.Fatalf("expected task promoted to edit, got %+v", tk)
	}
	nonGit := t.TempDir()
	spNG, _ := eng.Spawn(ctx, protocol.SpawnRequest{Agent: "fake", Mode: protocol.ModeReadonly, SpecFile: brief, Cwd: nonGit})
	_, _ = eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{spNG.DispatchID}, BudgetSec: 10})
	if _, err := eng.Send(ctx, protocol.SendRequest{TaskID: spNG.TaskID, BodyFile: brief, PromoteEdit: true}); !isErrorCode(err, "non_git_edit_requires_opt_in") {
		t.Fatalf("expected non_git_edit_requires_opt_in, got %v", err)
	}

	// PS compact omits report, verbose includes it, close clears resume_command and hides from --open.
	psCompact, err := eng.PS(ctx, repoA, true, false, protocol.DefaultPSLimit)
	if err != nil || len(psCompact.Tasks) != 1 || psCompact.TotalTasks != 1 || psCompact.Truncated || psCompact.Tasks[0].LatestDispatch.Report != nil || psCompact.Tasks[0].ResumeCommand == "" {
		t.Fatalf("compact ps: %+v err=%v", psCompact, err)
	}
	if _, err := eng.PS(ctx, repoA, true, false, -1); !isErrorCode(err, "invalid_argument") {
		t.Fatalf("expected invalid_argument for negative limit, got %v", err)
	}
	psVerbose, _ := eng.PS(ctx, repoA, true, true, protocol.DefaultPSLimit)
	if len(psVerbose.Tasks) != 1 || psVerbose.Tasks[0].LatestDispatch.Report == nil {
		t.Fatalf("verbose ps missing report: %+v", psVerbose)
	}
	if _, err := eng.CloseTask(ctx, protocol.CloseRequest{TaskID: "coder", Cwd: repoA}); err != nil {
		t.Fatal(err)
	}
	if psOpen, _ := eng.PS(ctx, repoA, true, false, protocol.DefaultPSLimit); len(psOpen.Tasks) != 0 {
		t.Fatalf("expected closed task excluded from --open: %+v", psOpen)
	}
	if wClosed, _ := eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{spP.DispatchID}, BudgetSec: 2}); wClosed.Dispatches[0].ResumeCommand != "" {
		t.Fatalf("closed task should clear resume_command: %+v", wClosed)
	}
}

func TestWriteLeaseMutexSymlinkInterruptAndValidation(t *testing.T) {
	ctx := context.Background()
	slow := `cat > /dev/null; echo '{"type":"session","id":"sess-slow"}'; echo '{"type":"tool","text":"go test ./..."}'; sleep 10`
	quick := `cat > /dev/null; echo '{"type":"session","id":"sess-q"}'; printf '{"type":"msg","text":"resumed=%s\\nOUTCOME: done"}\n' "$1"`
	eng, repo, brief := setupEngineTest(t, fakeDriver{id: "slow", script: slow}, fakeDriver{id: "quick", script: quick})

	// Reject unknown sandbox, readonly+writable sandbox, and unknown placement.
	for _, req := range []protocol.SpawnRequest{
		{Agent: "quick", Mode: protocol.ModeReadonly, Sandbox: "read-only", SpecFile: brief, Cwd: repo},
		{Agent: "quick", Mode: protocol.ModeReadonly, Sandbox: protocol.SandboxWorkspaceWrite, SpecFile: brief, Cwd: repo},
		{Agent: "quick", Mode: protocol.ModeEdit, Worktree: protocol.Placement("new"), SpecFile: brief, Cwd: repo},
	} {
		if _, err := eng.Spawn(ctx, req); !isErrorCode(err, "invalid_argument") {
			t.Fatalf("expected invalid_argument for %+v, got %v", req, err)
		}
	}

	// Symlink + subdir single-writer lease mutex + live recent_actions in PS.
	linkRepo := filepath.Join(t.TempDir(), "repo-link")
	_ = os.Symlink(repo, linkRepo)
	subDir := filepath.Join(repo, "sub")
	_ = os.MkdirAll(subDir, 0o755)
	spW, err := eng.Spawn(ctx, protocol.SpawnRequest{Agent: "slow", Name: "writer", Mode: protocol.ModeEdit, Worktree: protocol.PlacementCurrent, SpecFile: brief, Cwd: repo})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Stop(ctx, protocol.StopRequest{DispatchID: spW.DispatchID})
	waitBound(t, eng, spW.TaskID)

	for _, alt := range []string{linkRepo, subDir} {
		if _, err := eng.Spawn(ctx, protocol.SpawnRequest{Agent: "quick", Mode: protocol.ModeEdit, Worktree: protocol.PlacementCurrent, SpecFile: brief, Cwd: alt}); !isErrorCode(err, "workspace_busy") {
			t.Fatalf("expected workspace_busy on %s, got %v", alt, err)
		}
	}
	// --allow-shared-edit permits concurrent in-place edit on disjoint scope; also works with --promote-edit.
	spRO, _ := eng.Spawn(ctx, protocol.SpawnRequest{Agent: "quick", Name: "ro", Mode: protocol.ModeReadonly, SpecFile: brief, Cwd: repo})
	_, _ = eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{spRO.DispatchID}, BudgetSec: 10})
	spShared, err := eng.Send(ctx, protocol.SendRequest{TaskID: "ro", Cwd: repo, BodyFile: brief, PromoteEdit: true, AllowSharedEdit: true})
	if err != nil {
		t.Fatalf("expected --promote-edit --allow-shared-edit to succeed alongside active writer, got %v", err)
	}
	wShared, err := eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{spShared.DispatchID}, BudgetSec: 10})
	if err != nil || !wShared.AllSettled || wShared.Dispatches[0].ExecStatus != protocol.ExecCompleted ||
		wShared.Dispatches[0].WorkOutcome != protocol.OutcomeDone || wShared.Dispatches[0].Report == nil ||
		!strings.Contains(wShared.Dispatches[0].Report.Summary, "resumed=sess-q") {
		t.Fatalf("unexpected shared edit wait result: %+v err=%v", wShared, err)
	}

	// Running readonly task: invalid --interrupt --allow-shared-edit or conflicting --interrupt --promote-edit MUST NOT kill it.
	spAud, _ := eng.Spawn(ctx, protocol.SpawnRequest{Agent: "slow", Name: "aud", Mode: protocol.ModeReadonly, SpecFile: brief, Cwd: repo})
	defer eng.Stop(ctx, protocol.StopRequest{DispatchID: spAud.DispatchID})
	waitBound(t, eng, spAud.TaskID)

	if _, err := eng.Send(ctx, protocol.SendRequest{TaskID: "aud", Cwd: repo, BodyFile: brief, Interrupt: true, AllowSharedEdit: true}); !isErrorCode(err, "invalid_argument") {
		t.Fatalf("expected invalid_argument, got %v", err)
	}
	if _, err := eng.Send(ctx, protocol.SendRequest{TaskID: "aud", Cwd: repo, BodyFile: brief, Interrupt: true, PromoteEdit: true}); !isErrorCode(err, "workspace_busy") {
		t.Fatalf("expected workspace_busy, got %v", err)
	}
	if tk, _ := eng.store.GetTask(ctx, spAud.TaskID); tk.Status != protocol.TaskRunning || tk.ActiveDispatchID != spAud.DispatchID {
		t.Fatalf("pre-stop validation failure must not kill running task: %+v", tk)
	}

	// Valid send --interrupt atomically stops running dispatch and resumes same session.
	spInt, err := eng.Send(ctx, protocol.SendRequest{TaskID: "writer", Cwd: repo, BodyFile: brief, Interrupt: true})
	if err != nil || spInt.DispatchID == spW.DispatchID {
		t.Fatalf("send --interrupt: %+v err=%v", spInt, err)
	}
	defer eng.Stop(ctx, protocol.StopRequest{DispatchID: spInt.DispatchID})
	if prev, _ := eng.store.GetDispatch(ctx, spW.DispatchID); prev.ExecStatus != protocol.ExecStopped {
		t.Fatalf("expected previous dispatch stopped, got %+v", prev)
	}
}

func TestRetryBreakerFailureWindows(t *testing.T) {
	ctx := context.Background()
	eng, repo, _ := setupEngineTest(t)
	outcomes := map[rune]struct {
		agent  string
		status protocol.ExecStatus
		errMsg string
	}{
		'I': {"infra", protocol.ExecCrashed, "exit status 1"},
		'P': {"codex", protocol.ExecCrashed, "Request violates our usage policy"},
		'T': {"codex", protocol.ExecTimedOut, "worker exceeded wall timeout after provider error: Request violates our usage policy"},
		'A': {"agy", protocol.ExecCrashed, "agy headless permission denied: command"},
		'W': {"agy", protocol.ExecTimedOut, "worker exceeded wall timeout after provider error: agy headless permission denied: command"},
	}
	for _, history := range []string{"IIPI", "PPPP", "PIII", "AAA", "IIA", "IIT", "IIW"} {
		taskID := "task_" + history
		for i, code := range history {
			o := outcomes[code]
			d := protocol.Dispatch{
				ID: fmt.Sprintf("disp_%s_%d", history, i+1), TaskID: taskID, SeqNo: i + 1,
				AgentID: o.agent, ExecStatus: protocol.ExecRunning,
			}
			if i == 0 {
				tk := protocol.Task{ID: taskID, RepoRoot: repo, Status: protocol.TaskRunning, ActiveDispatchID: d.ID}
				if err := eng.store.CreateTaskAndDispatch(ctx, tk, d, false); err != nil {
					t.Fatal(err)
				}
			} else if err := eng.store.StartFollowupOrRetryDispatch(ctx, taskID, d, true, false, false); err != nil {
				t.Fatal(err)
			}
			if _, err := eng.store.SettleDispatch(ctx, d.ID, o.status, nil, nil, o.errMsg, "", "", 0); err != nil {
				t.Fatal(err)
			}
		}
		err := eng.checkRetryBreaker(ctx, protocol.Task{ID: taskID})
		if open := history == "PIII"; isErrorCode(err, "retry_circuit_open") != open || (!open && err != nil) {
			t.Errorf("%s: want open=%t, got %v", history, open, err)
		}
	}
}

func TestParallelWaitAnyBreakerInheritanceAndHistoricalWait(t *testing.T) {
	ctx := context.Background()
	fast := `cat > /dev/null; echo '{"type":"session","id":"s-fast"}'; echo '{"type":"msg","text":"fast\nOUTCOME: done"}'`
	slow := `cat > /dev/null; echo '{"type":"session","id":"s-slow"}'; sleep 10`
	fail := `cat > /dev/null; exit 1`
	eng, repo, brief := setupEngineTest(t,
		fakeDriver{id: "fast", script: fast},
		fakeDriver{id: "slow", script: slow},
		fakeDriver{id: "fail", script: fail},
	)

	// wait --any settles immediately on first finished worker while slow worker keeps running.
	spS, _ := eng.Spawn(ctx, protocol.SpawnRequest{Agent: "slow", Mode: protocol.ModeReadonly, SpecFile: brief, Cwd: repo})
	defer eng.Stop(ctx, protocol.StopRequest{DispatchID: spS.DispatchID})
	spF, _ := eng.Spawn(ctx, protocol.SpawnRequest{Agent: "fast", Model: "Test Model High", Mode: protocol.ModeReadonly, SpecFile: brief, Cwd: repo})
	wAny, err := eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{spS.DispatchID, spF.DispatchID}, Any: true, BudgetSec: 10})
	if err != nil || wAny.AllSettled || wAny.WaitReason != protocol.WaitReasonAnySettled || wAny.Dispatches[1].ExecStatus != protocol.ExecCompleted {
		t.Fatalf("wait --any: %+v err=%v", wAny, err)
	}

	// Model & effort inheritance on follow-up send when omitted.
	spF2, err := eng.Send(ctx, protocol.SendRequest{TaskID: spF.TaskID, BodyFile: brief})
	if err != nil || spF2.ResolvedModel != "test-model" || spF2.ResolvedEffort != "high" {
		t.Fatalf("model/effort not inherited on send: %+v err=%v", spF2, err)
	}
	_, _ = eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{spF2.DispatchID}, BudgetSec: 10})

	// Stateless 3-failure retry circuit breaker + --force override.
	spFail, _ := eng.Spawn(ctx, protocol.SpawnRequest{Agent: "fail", Name: "flaky", Mode: protocol.ModeReadonly, SpecFile: brief, Cwd: repo})
	_, _ = eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{spFail.DispatchID}, BudgetSec: 10})
	for i := 0; i < 2; i++ {
		rt, err := eng.Retry(ctx, protocol.RetryRequest{TaskID: "flaky", Cwd: repo, SpecFile: brief})
		if err != nil {
			t.Fatalf("retry %d: %v", i, err)
		}
		_, _ = eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{rt.DispatchID}, BudgetSec: 10})
	}
	if _, err := eng.Retry(ctx, protocol.RetryRequest{TaskID: "flaky", Cwd: repo, SpecFile: brief}); !isErrorCode(err, "retry_circuit_open") {
		t.Fatalf("expected retry_circuit_open after 3 failures, got %v", err)
	}
	// Force retry with healthy agent succeeds, and historical wait on old failed dispatch must NOT borrow new session or suggest send.
	rtOK, err := eng.Retry(ctx, protocol.RetryRequest{TaskID: "flaky", Cwd: repo, SpecFile: brief, Agent: "fast", Force: true})
	if err != nil {
		t.Fatalf("forced retry failed: %v", err)
	}
	_, _ = eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{rtOK.DispatchID}, BudgetSec: 10})
	wHist, _ := eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{spFail.DispatchID}, BudgetSec: 5})
	if wHist.Dispatches[0].ResumeCommand != "" || strings.Contains(strings.Join(wHist.NextSteps, "\n"), "forkeep send") {
		t.Fatalf("historical failed wait leaked current session/send hint: %+v", wHist)
	}

	// Cross-repo duplicate partner names: wait next_steps must emit immutable task ID, never reusable name.
	// Closed timed-out task + reused name must NOT recommend send on old dispatch.
	tOut := `cat > /dev/null; echo '{"type":"session","id":"s-to"}'; echo '{"type":"msg","text":"Partial output"}'; sleep 10`
	engT, repoT, briefT := setupEngineTest(t, fakeDriver{id: "to", script: tOut}, fakeDriver{id: "fast", script: fast})
	repoOther := initTestRepo(t)
	spOther, err := engT.Spawn(ctx, protocol.SpawnRequest{Agent: "fast", Name: "coder", Mode: protocol.ModeReadonly, SpecFile: briefT, Cwd: repoOther})
	if err != nil {
		t.Fatal(err)
	}
	_, _ = engT.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{spOther.DispatchID}, BudgetSec: 10})
	spA, _ := engT.Spawn(ctx, protocol.SpawnRequest{Agent: "to", Name: "coder", Mode: protocol.ModeReadonly, SpecFile: briefT, Cwd: repoT, WallTimeoutSec: 1})
	wA, _ := engT.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{spA.DispatchID}, BudgetSec: 10})
	if steps := strings.Join(wA.NextSteps, "\n"); !strings.Contains(steps, "final_message.md") ||
		!strings.Contains(steps, "forkeep send --task "+spA.TaskID+" --body-file <file> --wall-timeout 3600 --json") ||
		strings.Contains(steps, "--idle-timeout") || strings.Contains(steps, "--task coder") {
		t.Fatalf("active dormant timeout must recommend immutable task id + final_message.md: %s", steps)
	}
	_, _ = engT.CloseTask(ctx, protocol.CloseRequest{TaskID: "coder", Cwd: repoT})
	spB, _ := engT.Spawn(ctx, protocol.SpawnRequest{Agent: "fast", Name: "coder", Mode: protocol.ModeReadonly, SpecFile: briefT, Cwd: repoT})
	_, _ = engT.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{spB.DispatchID}, BudgetSec: 10})
	wAOld, _ := engT.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{spA.DispatchID}, BudgetSec: 5})
	if strings.Contains(strings.Join(wAOld.NextSteps, "\n"), "forkeep send") {
		t.Fatalf("closed task historical wait must NOT recommend send to reused name: %+v", wAOld.NextSteps)
	}
}

func tokenUsage(input, cached, output, reasoning int64) *protocol.TokenUsage {
	return &protocol.TokenUsage{
		InputTokens: input, CachedInputTokens: cached, OutputTokens: output, ReasoningOutputTokens: reasoning,
	}
}

func TestResolveCumulativeUsage(t *testing.T) {
	prev := tokenUsage(100, 40, 20, 8)
	for _, tc := range []struct {
		name          string
		current, prev *protocol.TokenUsage
		want          *protocol.TokenUsage
	}{
		{"absent", nil, prev, nil},
		{"zero", tokenUsage(0, 0, 0, 0), nil, nil},
		{"first", prev, nil, prev},
		{"first clamped", tokenUsage(5, 10, 2, 4), nil, tokenUsage(5, 5, 2, 2)},
		{"increment", tokenUsage(120, 50, 30, 12), prev, tokenUsage(20, 10, 10, 4)},
		{"duplicate", prev, prev, nil},
		{"input reset", tokenUsage(99, 50, 30, 12), prev, nil},
		{"cache reset", tokenUsage(120, 39, 30, 12), prev, nil},
		{"output reset", tokenUsage(120, 50, 19, 12), prev, nil},
		{"reasoning reset", tokenUsage(120, 50, 30, 7), prev, nil},
		{"clamped", tokenUsage(105, 50, 22, 12), prev, tokenUsage(5, 5, 2, 2)},
		{"clamped to zero", tokenUsage(100, 50, 20, 12), prev, nil},
	} {
		delta, total := resolveCumulativeUsage(tc.current, tc.prev)
		if !reflect.DeepEqual(delta, tc.want) || !reflect.DeepEqual(total, tc.current) {
			t.Errorf("%s: got (%+v, %+v), want (%+v, %+v)", tc.name, delta, total, tc.want, tc.current)
		}
		if total != nil && (total == tc.current || total == delta) {
			t.Errorf("%s: total must be an independent snapshot", tc.name)
		}
	}
}

type cumulativeDriver struct{ fakeDriver }

func (cumulativeDriver) Capabilities() driver.Capabilities {
	return driver.Capabilities{CumulativeUsage: true}
}
func (cumulativeDriver) ParseLine(line []byte) []protocol.NormalizedEvent {
	return driver.CodexDriver{}.ParseLine(line)
}

func TestCumulativeUsageAcrossDispatches(t *testing.T) {
	ctx := context.Background()
	// Echo the brief's JSON lines through the actual Codex parser.
	eng, repo, brief := setupEngineTest(t, cumulativeDriver{fakeDriver{id: "fake", script: "cat"}})
	var taskID string
	turn := func(kind protocol.DispatchKind, session string, total, want *protocol.TokenUsage) {
		t.Helper()
		raw, err := json.Marshal(total)
		if err != nil {
			t.Fatal(err)
		}
		body := `{"type":"thread.started","thread_id":"` + session + `"}
{"type":"turn.completed","usage":` + string(raw) + `}`
		if err := os.WriteFile(brief, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		var sp protocol.SpawnResponse
		switch kind {
		case protocol.DispatchInitial:
			sp, err = eng.Spawn(ctx, protocol.SpawnRequest{Agent: "fake", Cwd: repo, SpecFile: brief, Mode: protocol.ModeReadonly})
			taskID = sp.TaskID
		case protocol.DispatchFollowup:
			sp, err = eng.Send(ctx, protocol.SendRequest{TaskID: taskID, BodyFile: brief})
		case protocol.DispatchRetry:
			sp, err = eng.Retry(ctx, protocol.RetryRequest{TaskID: taskID, SpecFile: brief})
		}
		if err != nil {
			t.Fatal(err)
		}
		w, err := eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{sp.DispatchID}, BudgetSec: 5})
		if err != nil || !w.AllSettled || len(w.Dispatches) != 1 || w.Dispatches[0].ExecStatus != protocol.ExecCompleted || w.Dispatches[0].Report == nil {
			t.Fatalf("wait: %+v, %v", w, err)
		}
		rep := w.Dispatches[0].Report
		if !reflect.DeepEqual(rep.Usage, want) || !reflect.DeepEqual(rep.UsageTotal, total) {
			t.Fatalf("got usage=%+v total=%+v, want usage=%+v total=%+v", rep.Usage, rep.UsageTotal, want, total)
		}
	}
	first := tokenUsage(100, 50, 20, 5)
	turn(protocol.DispatchInitial, "s1", first, first)
	turn(protocol.DispatchFollowup, "s1", tokenUsage(130, 60, 30, 8), tokenUsage(30, 10, 10, 3))
	turn(protocol.DispatchFollowup, "s1", tokenUsage(20, 10, 5, 2), nil)
	turn(protocol.DispatchFollowup, "s1", tokenUsage(45, 20, 12, 6), tokenUsage(25, 10, 7, 4))
	fresh := tokenUsage(10, 5, 4, 1)
	turn(protocol.DispatchRetry, "s2", fresh, fresh)
}

func TestCumulativeUsageAcrossInterrupts(t *testing.T) {
	ctx := context.Background()
	const script = `event=$(grep '^{"type":"turn.completed"')
		echo '{"type":"thread.started","thread_id":"s1"}'
		if [ -z "$event" ]; then exec sleep 30; fi
		[ "$1" = s1 ] || exit 1
		echo "$event"`
	eng, repo, brief := setupEngineTest(t, cumulativeDriver{fakeDriver{id: "fake", script: script}})
	sp, err := eng.Spawn(ctx, protocol.SpawnRequest{Agent: "fake", Cwd: repo, SpecFile: brief, Mode: protocol.ModeReadonly})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Stop(ctx, protocol.StopRequest{DispatchID: sp.DispatchID})
	waitBound(t, eng, sp.TaskID)

	send := func(total *protocol.TokenUsage, interrupt bool) string {
		t.Helper()
		body := "block"
		if total != nil {
			raw, err := json.Marshal(total)
			if err != nil {
				t.Fatal(err)
			}
			body = `{"type":"turn.completed","usage":` + string(raw) + `}`
		}
		if err := os.WriteFile(brief, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		next, err := eng.Send(ctx, protocol.SendRequest{TaskID: sp.TaskID, BodyFile: brief, Interrupt: interrupt})
		if err != nil {
			t.Fatal(err)
		}
		return next.DispatchID
	}
	checkStopped := func(id string) {
		t.Helper()
		d, err := eng.store.GetDispatch(ctx, id)
		if err != nil || d.ExecStatus != protocol.ExecStopped || (d.Report != nil && (d.Report.Usage != nil || d.Report.UsageTotal != nil)) {
			t.Fatalf("expected stopped dispatch without usage: %+v, %v", d, err)
		}
	}
	checkUsage := func(id string, delta, total *protocol.TokenUsage) {
		t.Helper()
		w, err := eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{id}, BudgetSec: 5})
		if err != nil || !w.AllSettled || len(w.Dispatches) != 1 || w.Dispatches[0].ExecStatus != protocol.ExecCompleted {
			t.Fatalf("wait: %+v, %v", w, err)
		}
		r := w.Dispatches[0].Report
		if r == nil || !reflect.DeepEqual(r.Usage, delta) || !reflect.DeepEqual(r.UsageTotal, total) {
			t.Fatalf("%s: report=%+v, want usage=%+v total=%+v", id, r, delta, total)
		}
	}

	t2 := tokenUsage(100, 40, 20, 5)
	second := send(t2, true)
	checkStopped(sp.DispatchID)
	checkUsage(second, t2, t2)

	third := send(nil, false)
	defer eng.Stop(ctx, protocol.StopRequest{DispatchID: third})
	// The task already has s1, so wait for this dispatch's own binding event.
	deadline := time.Now().Add(5 * time.Second)
	for {
		logs, err := eng.Logs(ctx, protocol.LogsRequest{DispatchID: third})
		if err != nil {
			t.Fatal(err)
		}
		if len(logs.Events) > 0 && logs.Events[0].ProviderSessionID == "s1" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for session binding on %s", third)
		}
		time.Sleep(20 * time.Millisecond)
	}
	t4 := tokenUsage(175, 70, 32, 9)
	fourth := send(t4, true)
	checkStopped(third)
	checkUsage(fourth, tokenUsage(75, 30, 12, 4), t4)

	t5 := tokenUsage(200, 80, 40, 12)
	checkUsage(send(t5, false), tokenUsage(25, 10, 8, 3), t5)
}

func TestCumulativeUsageMissingBaselineOnCrash(t *testing.T) {
	ctx := context.Background()
	drv := cumulativeDriver{fakeDriver{id: "fake", script: `echo '{"type":"turn.completed","usage":{"input_tokens":42}}'; exit 1`}}
	eng, repo, _ := setupEngineTest(t, drv)
	task := protocol.Task{ID: "task", WorktreePath: repo, Mode: protocol.ModeReadonly, Status: protocol.TaskRunning, ActiveDispatchID: "disp_followup"}
	d := protocol.Dispatch{ID: task.ActiveDispatchID, TaskID: task.ID, AgentID: drv.ID(), Kind: protocol.DispatchFollowup,
		ExecStatus: protocol.ExecRunning, ArtifactDir: t.TempDir()}
	if err := eng.store.CreateTaskAndDispatch(ctx, task, d, false); err != nil {
		t.Fatal(err)
	}
	eng.launchBackground(drv, task, d, driver.LaunchSpec{}, 5*time.Second, 5*time.Minute, false, 0)
	w, err := eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{d.ID}, BudgetSec: 5})
	if err != nil || !w.AllSettled || len(w.Dispatches) != 1 || w.Dispatches[0].ExecStatus != protocol.ExecCrashed {
		t.Fatalf("wait: %+v, %v", w, err)
	}
	if r := w.Dispatches[0].Report; r == nil || r.Usage != nil || !reflect.DeepEqual(r.UsageTotal, tokenUsage(42, 0, 0, 0)) {
		t.Fatalf("expected only the cumulative snapshot, got %+v", r)
	}
}

func TestCumulativeUsageSurvivesSlowWorkspaceScan(t *testing.T) {
	ctx := context.Background()
	eng, repo, brief := setupEngineTest(t, cumulativeDriver{fakeDriver{id: "fake", script: "cat"}})

	turn1Total := tokenUsage(100, 40, 20, 5)
	raw1, _ := json.Marshal(turn1Total)
	if err := os.WriteFile(brief, []byte(`{"type":"thread.started","thread_id":"s1"}`+"\n"+`{"type":"turn.completed","usage":`+string(raw1)+`}`), 0o600); err != nil {
		t.Fatal(err)
	}
	sp1, err := eng.Spawn(ctx, protocol.SpawnRequest{Agent: "fake", Cwd: repo, SpecFile: brief, Mode: protocol.ModeReadonly})
	if err != nil {
		t.Fatal(err)
	}
	if w1, err := eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{sp1.DispatchID}, BudgetSec: 5}); err != nil || !w1.AllSettled {
		t.Fatalf("turn1: %+v, %v", w1, err)
	}

	// Exhaust workspace scan immediately on turn 2; usage baseline lookup uses its own context budget.
	eng.settleWorkspaceTimeout = time.Nanosecond
	turn2Total := tokenUsage(130, 60, 30, 8)
	raw2, _ := json.Marshal(turn2Total)
	if err := os.WriteFile(brief, []byte(`{"type":"turn.completed","usage":`+string(raw2)+`}`), 0o600); err != nil {
		t.Fatal(err)
	}
	sp2, err := eng.Send(ctx, protocol.SendRequest{TaskID: sp1.TaskID, BodyFile: brief})
	if err != nil {
		t.Fatal(err)
	}
	w2, err := eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{sp2.DispatchID}, BudgetSec: 5})
	wantDelta := tokenUsage(30, 20, 10, 3)
	if err != nil || !w2.AllSettled || w2.Dispatches[0].ExecStatus != protocol.ExecCompleted ||
		w2.Dispatches[0].Report == nil || !reflect.DeepEqual(w2.Dispatches[0].Report.Usage, wantDelta) ||
		!reflect.DeepEqual(w2.Dispatches[0].Report.UsageTotal, turn2Total) {
		t.Fatalf("turn2: %+v, %v", w2, err)
	}
}

type agyScriptDriver struct {
	fakeDriver
	script string
}

func (agyScriptDriver) Capabilities() driver.Capabilities { return driver.AgyDriver{}.Capabilities() }
func (agyScriptDriver) ParseLine(line []byte) []protocol.NormalizedEvent {
	return driver.AgyDriver{}.ParseLine(line)
}
func (d agyScriptDriver) BuildCommand(spec driver.LaunchSpec) (driver.CommandSpec, error) {
	return driver.CommandSpec{Binary: "/bin/sh", Args: []string{"-c", d.script, "sh", spec.WorkDir, spec.ResumeSessionID}, Stdin: spec.Prompt}, nil
}

func TestAgyCumulativeUsageAndFileChanges(t *testing.T) {
	ctx := context.Background()
	outsideDir := t.TempDir()
	// Echo NDJSON lines from the brief through the real AgyDriver parser and capabilities.
	eng, repo, brief := setupEngineTest(t,
		agyScriptDriver{fakeDriver: fakeDriver{id: "agy"}, script: `grep '^{' || true`},
		agyScriptDriver{
			fakeDriver: fakeDriver{id: "agy_edit"},
			script: fmt.Sprintf(`cat >/dev/null
mkdir -p "$1/pkg" && echo "ok" > "$1/pkg/a.go" && echo "new" > "$1/pkg/b.go"
printf '{"event":"init","conversation_id":"c-edit"}\n'
printf '{"event":"step_update","step_update":{"step_index":2,"state":"ERROR","step_type":"tool","tool_name":"edit_file","tool_info":{"name":"edit_file","parameters":{"Path":"%%s/pkg/a.go"}}}}\n' "$1"
printf '{"event":"step_update","step_update":{"step_index":3,"state":"DONE","step_type":"tool","tool_name":"edit_file","tool_info":{"name":"edit_file","parameters":{"Path":"%%s/pkg/a.go"}}}}\n' "$1"
printf '{"event":"step_update","step_update":{"step_index":4,"state":"DONE","step_type":"tool","tool_name":"write_file","tool_info":{"name":"write_file","parameters":{"Path":"%%s/pkg/b.go"}}}}\n' "$1"
printf '{"event":"step_update","step_update":{"step_index":5,"state":"DONE","step_type":"tool","tool_name":"write_file","tool_info":{"name":"write_file","parameters":{"Path":"%%s"}}}}\n' %q
printf '{"event":"result","result":{"conversation_id":"c-edit","status":"SUCCESS","response":"Done\\nOUTCOME: done","usage":{"input_tokens":50,"cache_read_tokens":20,"output_tokens":10,"thinking_tokens":6}}}\n'
`, filepath.Join(outsideDir, "outside.go")),
		},
		agyScriptDriver{
			fakeDriver: fakeDriver{id: "agy_partial"},
			script: `cat >/dev/null
echo "dirty" > "$1/partial.go"
printf '%s\n' '{"event":"init","conversation_id":"c-partial"}'
printf '{"event":"step_update","step_update":{"step_index":2,"state":"ERROR","step_type":"tool","tool_name":"edit_file","tool_info":{"name":"edit_file","parameters":{"Path":"%s/partial.go"}}}}\n' "$1"
printf '%s\n' '{"event":"result","result":{"conversation_id":"c-partial","status":"SUCCESS","response":"Done\nOUTCOME: done"}}'`,
		},
	)

	// 1. Cumulative usage across crashed seq 1 (denied_actions) -> followup seq 2 -> retry seq 3.
	runAgyTurn := func(kind protocol.DispatchKind, taskID, payload string, wantExec protocol.ExecStatus, wantDelta, wantTotal *protocol.TokenUsage) string {
		t.Helper()
		if err := os.WriteFile(brief, []byte(payload), 0o600); err != nil {
			t.Fatal(err)
		}
		var (
			sp  protocol.SpawnResponse
			err error
		)
		switch kind {
		case protocol.DispatchInitial:
			sp, err = eng.Spawn(ctx, protocol.SpawnRequest{Agent: "agy", Cwd: repo, SpecFile: brief, Mode: protocol.ModeReadonly})
			taskID = sp.TaskID
		case protocol.DispatchFollowup:
			sp, err = eng.Send(ctx, protocol.SendRequest{TaskID: taskID, BodyFile: brief})
		case protocol.DispatchRetry:
			sp, err = eng.Retry(ctx, protocol.RetryRequest{TaskID: taskID, SpecFile: brief})
		}
		if err != nil {
			t.Fatalf("%s: %v", kind, err)
		}
		w, err := eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{sp.DispatchID}, BudgetSec: 5})
		if err != nil || !w.AllSettled || len(w.Dispatches) != 1 || w.Dispatches[0].ExecStatus != wantExec || w.Dispatches[0].Report == nil {
			t.Fatalf("%s wait: %+v err=%v", kind, w, err)
		}
		r := w.Dispatches[0].Report
		if !reflect.DeepEqual(r.Usage, wantDelta) || !reflect.DeepEqual(r.UsageTotal, wantTotal) {
			t.Fatalf("%s usage=%+v total=%+v, want usage=%+v total=%+v", kind, r.Usage, r.UsageTotal, wantDelta, wantTotal)
		}
		return taskID
	}

	taskID := runAgyTurn(
		protocol.DispatchInitial, "",
		`{"event":"init","conversation_id":"s-agy-1"}`+"\n"+
			`{"event":"result","result":{"conversation_id":"s-agy-1","status":"SUCCESS","response":"","denied_actions":[{"action":"read_file","display_name":"ReadFile"}],"usage":{"input_tokens":100,"cache_read_tokens":20,"output_tokens":10,"thinking_tokens":4}}}`,
		protocol.ExecCrashed,
		tokenUsage(120, 20, 10, 4),
		tokenUsage(120, 20, 10, 4),
	)
	runAgyTurn(
		protocol.DispatchFollowup, taskID,
		`{"event":"result","result":{"conversation_id":"s-agy-1","status":"SUCCESS","response":"Fixed\nOUTCOME: done","usage":{"input_tokens":250,"cache_read_tokens":120,"output_tokens":40,"thinking_tokens":19}}}`,
		protocol.ExecCompleted,
		tokenUsage(250, 100, 30, 15),
		tokenUsage(370, 120, 40, 19),
	)
	runAgyTurn(
		protocol.DispatchRetry, taskID,
		`{"event":"init","conversation_id":"s-agy-2"}`+"\n"+
			`{"event":"result","result":{"conversation_id":"s-agy-2","status":"SUCCESS","response":"Fresh\nOUTCOME: done","usage":{"input_tokens":30,"cache_read_tokens":10,"output_tokens":5,"thinking_tokens":2}}}`,
		protocol.ExecCompleted,
		tokenUsage(40, 10, 5, 2),
		tokenUsage(40, 10, 5, 2),
	)

	// 2. Legacy pre-upgrade dormant agy dispatch (Usage without UsageTotal) must fail closed on first
	// followup (Usage=nil, UsageTotal=snapshot) and resume exact delta accounting on subsequent turns.
	legacyTask := protocol.Task{
		ID: "task_agy_legacy", RepoRoot: repo, WorktreePath: repo, Mode: protocol.ModeReadonly,
		Placement: protocol.PlacementCurrent, Status: protocol.TaskRunning, ActiveDispatchID: "disp_agy_legacy_1",
		SessionAgentID: "agy", ProviderSessionID: "s-agy-legacy",
	}
	legacyDisp := protocol.Dispatch{
		ID: "disp_agy_legacy_1", TaskID: legacyTask.ID, SeqNo: 1, Kind: protocol.DispatchInitial,
		AgentID: "agy", ProviderSessionID: "s-agy-legacy", ExecStatus: protocol.ExecRunning,
	}
	if err := eng.store.CreateTaskAndDispatch(ctx, legacyTask, legacyDisp, false); err != nil {
		t.Fatal(err)
	}
	if ok, err := eng.store.SettleDispatch(ctx, legacyDisp.ID, protocol.ExecCompleted, &protocol.WorkerReport{
		Outcome: protocol.OutcomeDone, Summary: "pre-upgrade", Usage: tokenUsage(100, 40, 10, 0),
	}, nil, "", "", "", 0); err != nil || !ok {
		t.Fatalf("settle legacy dispatch: ok=%v err=%v", ok, err)
	}
	runAgyTurn(
		protocol.DispatchFollowup, legacyTask.ID,
		`{"event":"result","result":{"conversation_id":"s-agy-legacy","status":"SUCCESS","response":"Turn 2\nOUTCOME: done","usage":{"input_tokens":180,"cache_read_tokens":80,"output_tokens":30,"thinking_tokens":12}}}`,
		protocol.ExecCompleted,
		nil,
		tokenUsage(260, 80, 30, 12),
	)
	runAgyTurn(
		protocol.DispatchFollowup, legacyTask.ID,
		`{"event":"result","result":{"conversation_id":"s-agy-legacy","status":"SUCCESS","response":"Turn 3\nOUTCOME: done","usage":{"input_tokens":230,"cache_read_tokens":110,"output_tokens":45,"thinking_tokens":18}}}`,
		protocol.ExecCompleted,
		tokenUsage(80, 30, 15, 6),
		tokenUsage(340, 110, 45, 18),
	)

	// 3. Structured file changes separate worker edits from pre-existing dirty files and clear recovered errors.
	if err := os.WriteFile(filepath.Join(repo, "preexisting.txt"), []byte("dirty\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	spEdit, err := eng.Spawn(ctx, protocol.SpawnRequest{Agent: "agy_edit", Mode: protocol.ModeEdit, Worktree: protocol.PlacementCurrent, SpecFile: brief, Cwd: repo})
	if err != nil {
		t.Fatalf("agy_edit spawn: %v", err)
	}
	wEdit, err := eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{spEdit.DispatchID}, BudgetSec: 5})
	if err != nil || !wEdit.AllSettled || wEdit.Dispatches[0].ExecStatus != protocol.ExecCompleted ||
		wEdit.Dispatches[0].WorkOutcome != protocol.OutcomeDone || wEdit.Dispatches[0].Report == nil {
		t.Fatalf("agy_edit wait: %+v err=%v", wEdit, err)
	}
	rEdit := wEdit.Dispatches[0].Report
	if !slices.Equal(rEdit.ToolEditedFiles, []string{"pkg/a.go", "pkg/b.go"}) ||
		rEdit.EditEvidence != protocol.EditEvidenceProviderEvents ||
		!slices.Contains(rEdit.ChangedFiles, "preexisting.txt") ||
		!reflect.DeepEqual(rEdit.Usage, tokenUsage(70, 20, 10, 6)) {
		t.Fatalf("agy_edit report: %+v", rEdit)
	}

	// 4. Unrecovered edit_file error with dirty workspace degrades edit_evidence to partial.
	spPart, err := eng.Spawn(ctx, protocol.SpawnRequest{Agent: "agy_partial", Mode: protocol.ModeEdit, Worktree: protocol.PlacementCurrent, SpecFile: brief, Cwd: repo})
	if err != nil {
		t.Fatalf("agy_partial spawn: %v", err)
	}
	wPart, err := eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{spPart.DispatchID}, BudgetSec: 5})
	if err != nil || !wPart.AllSettled || wPart.Dispatches[0].ExecStatus != protocol.ExecCompleted ||
		wPart.Dispatches[0].WorkOutcome != protocol.OutcomeDone || wPart.Dispatches[0].Report == nil {
		t.Fatalf("agy_partial wait: %+v err=%v", wPart, err)
	}
	if rPart := wPart.Dispatches[0].Report; len(rPart.ToolEditedFiles) != 0 || rPart.EditEvidence != protocol.EditEvidencePartial {
		t.Fatalf("agy_partial report: %+v", rPart)
	}
}

func TestResumeCommandGating(t *testing.T) {
	ctx := context.Background()
	eng, repo, _ := setupEngineTest(t, fakeDriver{id: "test"})
	for _, task := range []protocol.Task{{}, {Status: protocol.TaskRunning}, {Status: protocol.TaskDormant, ActiveDispatchID: "disp_1"}} {
		if hint := eng.resumeHint(task, "test", "s1"); hint != "" {
			t.Errorf("task %+v exposed %q", task, hint)
		}
	}
	task := protocol.Task{ID: "task_1", Status: protocol.TaskRunning, ActiveDispatchID: "disp_1", WorktreePath: repo,
		SessionAgentID: "test", ProviderSessionID: "s1"}
	d := protocol.Dispatch{ID: task.ActiveDispatchID, TaskID: task.ID, AgentID: "test", ProviderSessionID: "s1", ExecStatus: protocol.ExecRunning}
	if err := eng.store.CreateTaskAndDispatch(ctx, task, d, false); err != nil {
		t.Fatal(err)
	}
	check := func(status protocol.TaskStatus, want string) {
		t.Helper()
		w, waitErr := eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{d.ID}, BudgetSec: 1})
		ps, psErr := eng.PS(ctx, "", true, false, protocol.DefaultPSLimit)
		if waitErr != nil || psErr != nil || len(w.Dispatches) != 1 || len(ps.Tasks) != 1 ||
			ps.Tasks[0].Task.Status != status || w.Dispatches[0].ResumeCommand != want || ps.Tasks[0].ResumeCommand != want {
			t.Errorf("want %s resume %q: wait=%+v (%v), ps=%+v (%v)", status, want, w, waitErr, ps, psErr)
		}
	}
	check(protocol.TaskRunning, "")
	if ok, err := eng.store.SettleDispatch(ctx, d.ID, protocol.ExecCompleted, nil, nil, "", "", "", 0); err != nil || !ok {
		t.Fatalf("settle: %v, %v", ok, err)
	}
	check(protocol.TaskDormant, "cd "+repo+" && test -r s1")

	// Settlement can commit between the dispatch and task reads.
	task.ID, task.Status, task.ActiveDispatchID = "task_race", protocol.TaskDormant, ""
	d.ID, d.TaskID = "disp_race", task.ID
	if err := eng.store.CreateTaskAndDispatch(ctx, task, d, false); err != nil {
		t.Fatal(err)
	}
	w, _, err := eng.buildWaitResponse(ctx, []string{d.ID}, false)
	if err != nil || len(w.Dispatches) != 1 || w.Dispatches[0].ExecStatus != protocol.ExecRunning || w.Dispatches[0].ResumeCommand != "" {
		t.Errorf("running dispatch with dormant task: %+v, %v", w, err)
	}
}

func TestFinalMessagePathIncludesFooterBytes(t *testing.T) {
	ctx := context.Background()
	body := strings.Repeat("a", supervisor.MaxSummaryBytes)
	script := `printf '%s\n' '{"type":"msg","text":"` + body + `\nOUTCOME: done"}'`
	eng, repo, brief := setupEngineTest(t, fakeDriver{id: "test", script: script})
	sp, err := eng.Spawn(ctx, protocol.SpawnRequest{Agent: "test", Mode: protocol.ModeReadonly, SpecFile: brief, Cwd: repo})
	if err != nil {
		t.Fatal(err)
	}
	w, err := eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{sp.DispatchID}, BudgetSec: 10})
	if err != nil || !w.AllSettled || len(w.Dispatches) != 1 {
		t.Fatalf("wait: %+v, %v", w, err)
	}
	report := w.Dispatches[0].Report
	if report == nil || report.Summary != body || report.FinalMessagePath == "" {
		t.Fatal("expected the intact summary and a full message path")
	}
}

func TestReportTruncationUsageReadonlyDiffCappingAndLogs(t *testing.T) {
	ctx := context.Background()
	longFooter := `cat > /dev/null; python3 -c 'import json; print(json.dumps({"type":"session","id":"s-long"})); print(json.dumps({"type":"usage"})); print(json.dumps({"type":"msg","text": "中"*2000 + "\nOUTCOME: needs_clarification\nQUESTION: Proceed?"}))'`
	bulkEdit := `cat > /dev/null; echo '{"type":"session","id":"s-bulk"}'; for i in $(seq -w 1 35); do echo "$i" > "f_${i}.txt"; done; echo '{"type":"msg","text":"done\nOUTCOME: done"}'`
	emptyOK := `cat > /dev/null; echo '{"type":"session","id":"s-empty"}'; exit 0`
	errZero := `cat > /dev/null; echo '{"type":"err","text":""}'; exit 0`
	eng, repo, brief := setupEngineTest(t,
		fakeDriver{id: "long", script: longFooter},
		fakeDriver{id: "bulk", script: bulkEdit},
		fakeDriver{id: "empty", script: emptyOK},
		fakeDriver{id: "err0", script: errZero},
	)

	// Dirty repo before readonly spawn: readonly report must omit pre-existing dirty files; >4 KiB footer parsed before truncation + final_message.md + usage.
	_ = os.WriteFile(filepath.Join(repo, "dirty.txt"), []byte("dirty\n"), 0o644)
	spL, _ := eng.Spawn(ctx, protocol.SpawnRequest{Agent: "long", Mode: protocol.ModeReadonly, SpecFile: brief, Cwd: repo})
	wL, _ := eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{spL.DispatchID}, BudgetSec: 10})
	repL := wL.Dispatches[0].Report
	if repL == nil || repL.Outcome != protocol.OutcomeNeedsClarification || repL.Question != "Proceed?" ||
		repL.FinalMessagePath == "" || len(repL.ChangedFiles) != 0 || repL.Usage == nil || repL.Usage.InputTokens != 1000 || repL.UsageTotal != nil {
		t.Fatalf("unexpected long readonly report: %+v", repL)
	}

	// >30 changed files capped with total and actionable --task ref hint.
	spB, err := eng.Spawn(ctx, protocol.SpawnRequest{Agent: "bulk", Name: "builder", Mode: protocol.ModeEdit, Worktree: protocol.PlacementCurrent, SpecFile: brief, Cwd: repo})
	if err != nil {
		t.Fatal(err)
	}
	wB, _ := eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{"builder"}, Cwd: repo, BudgetSec: 10})
	if wB.Dispatches[0].DispatchID != spB.DispatchID {
		t.Fatalf("wait by name returned wrong dispatch: %+v", wB)
	}
	repB := wB.Dispatches[0].Report
	if len(repB.ChangedFiles) != maxReportChangedFiles || repB.ChangedFilesTotal != 36 || !strings.Contains(repB.DiffStat, "forkeep diff --task "+spB.TaskID+" --stat") {
		t.Fatalf("unexpected capped diff report: files=%d total=%d stat=%q", len(repB.ChangedFiles), repB.ChangedFilesTotal, repB.DiffStat)
	}

	// Empty stdout exit 0 -> unreported; EventError exit 0 -> ExecCrashed.
	spE, _ := eng.Spawn(ctx, protocol.SpawnRequest{Agent: "empty", Mode: protocol.ModeReadonly, SpecFile: brief, Cwd: repo})
	if wE, _ := eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{spE.DispatchID}, BudgetSec: 10}); wE.Dispatches[0].WorkOutcome != protocol.OutcomeUnreported {
		t.Fatalf("empty stdout should be unreported, got %+v", wE.Dispatches[0])
	}
	spErr, _ := eng.Spawn(ctx, protocol.SpawnRequest{Agent: "err0", Mode: protocol.ModeReadonly, SpecFile: brief, Cwd: repo})
	if wErr, _ := eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{spErr.DispatchID}, BudgetSec: 10}); wErr.Dispatches[0].ExecStatus != protocol.ExecCrashed {
		t.Fatalf("EventError exit 0 should be crashed, got %+v", wErr.Dispatches[0])
	}
}

func seedDormantTask(t *testing.T, eng *Engine, task protocol.Task) {
	t.Helper()
	task.Status = protocol.TaskDormant
	if task.Placement == "" {
		task.Placement = protocol.PlacementCurrent
	}
	if task.Mode == "" {
		task.Mode = protocol.ModeReadonly
	}
	d := protocol.Dispatch{ID: "disp_" + task.ID, TaskID: task.ID, ExecStatus: protocol.ExecCompleted}
	if err := eng.store.CreateTaskAndDispatch(context.Background(), task, d, false); err != nil {
		t.Fatal(err)
	}
}

func checkBulkActions(t *testing.T, eng *Engine, req protocol.CloseBulkRequest, want ...string) {
	t.Helper()
	resp, err := eng.CloseBulk(context.Background(), req)
	if err != nil || resp.Items == nil {
		t.Fatalf("CloseBulk(%+v) = %#v, %v", req, resp, err)
	}
	var got []string
	for _, item := range resp.Items {
		if item.Reason == "" {
			t.Errorf("missing reason: %+v", item)
		}
		got = append(got, item.TaskID+"="+item.Action)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("CloseBulk(%+v) = %v, want %v", req, got, want)
	}
}

func TestCloseBulkMissingWorkspace(t *testing.T) {
	eng, repo, file := setupEngineTest(t)
	missing := filepath.Join(repo, "missing")
	for i, tc := range []struct{ id, path string }{
		{"existing", repo}, {"empty", ""}, {"missing", missing}, {"relative", "relative"},
		{"file", file}, {"notdir", filepath.Join(file, "child")}, {"live", missing},
	} {
		seedDormantTask(t, eng, protocol.Task{ID: tc.id, RepoRoot: repo, WorktreePath: tc.path, UpdatedAt: int64(i + 1)})
	}
	seedDormantTask(t, eng, protocol.Task{ID: "new", Placement: protocol.PlacementNewWorktree, WorktreePath: missing, UpdatedAt: 1})
	seedDormantTask(t, eng, protocol.Task{ID: "recent", WorktreePath: missing, UpdatedAt: time.Now().Unix()})
	eng.active["dispatch"] = &activeProcess{taskID: "live"}
	age := int64(86400)
	req := protocol.CloseBulkRequest{MissingWorkspace: true, OlderThanSec: &age, DryRun: true}
	checkBulkActions(t, eng, req, "empty=skipped_unreadable", "missing=would_close", "relative=skipped_unreadable",
		"file=skipped_unreadable", "notdir=skipped_unreadable", "live=retained_active")
	req.DryRun = false
	checkBulkActions(t, eng, req, "empty=skipped_unreadable", "missing=closed", "relative=skipped_unreadable",
		"file=skipped_unreadable", "notdir=skipped_unreadable", "live=retained_active")
	req.OlderThanSec = nil
	checkBulkActions(t, eng, req, "empty=skipped_unreadable", "relative=skipped_unreadable", "file=skipped_unreadable",
		"notdir=skipped_unreadable", "live=retained_active", "recent=closed")
	for _, id := range []string{"existing", "empty", "relative", "file", "notdir", "live", "new"} {
		if task, err := eng.store.GetTask(context.Background(), id); err != nil || task.Status != protocol.TaskDormant {
			t.Errorf("unexpected task: %+v, %v", task, err)
		}
	}
}

func TestCloseBulkOlderThan(t *testing.T) {
	eng, repo, _ := setupEngineTest(t)
	sub := filepath.Join(repo, "sub")
	if err := os.Mkdir(sub, 0o755); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(sub, link); err != nil {
		t.Fatal(err)
	}
	plain, err := workspace.CanonicalPath(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	plainSub := filepath.Join(plain, "sub")
	if err := os.Mkdir(plainSub, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(plainSub, filepath.Join(repo, "to_plain")); err != nil {
		t.Fatal(err)
	}
	for _, task := range []protocol.Task{
		{ID: "active", RepoRoot: repo, UpdatedAt: 1},
		{ID: "old", RepoRoot: repo, Name: "review", WorktreePath: sub, UpdatedAt: 2},
		{ID: "orphan", RepoRoot: repo, UpdatedAt: 3},
		{ID: "edit", RepoRoot: repo, Mode: protocol.ModeEdit, UpdatedAt: 4},
		{ID: "recent", RepoRoot: repo, UpdatedAt: time.Now().Unix()},
		{ID: "plain", RepoRoot: plain, UpdatedAt: 1},
	} {
		seedDormantTask(t, eng, task)
	}
	eng.active["disp_active"] = &activeProcess{taskID: "active"}
	eng.orphans["disp_orphan"] = "orphan"
	age := int64(86400)
	// Direct-RPC physical cwd checks: symlink/.. resolves to plain (not repo); missing/.. fails.
	missingParent := repo + "/missing/.."
	if _, err := eng.CloseBulk(context.Background(), protocol.CloseBulkRequest{OlderThanSec: &age, Cwd: &missingParent}); !isErrorCode(err, "invalid_cwd") {
		t.Fatalf("missing parent cwd: got %v, want invalid_cwd", err)
	}
	linkParent := repo + "/to_plain/.."
	req := protocol.CloseBulkRequest{OlderThanSec: &age, Cwd: &linkParent, ReadonlyOnly: true, DryRun: true}
	checkBulkActions(t, eng, req, "plain=would_close")
	for _, cwd := range []string{repo, sub, link} {
		req.Cwd = &cwd
		checkBulkActions(t, eng, req, "active=retained_active", "old=would_close", "orphan=retained_active")
	}
	req.DryRun = false
	checkBulkActions(t, eng, req, "active=retained_active", "old=closed", "orphan=retained_active")
	req.ReadonlyOnly = false
	checkBulkActions(t, eng, req, "active=retained_active", "orphan=retained_active", "edit=closed")
	req.Cwd = &linkParent
	checkBulkActions(t, eng, req, "plain=closed")
	checkBulkActions(t, eng, req)
}

func setTaskUpdatedAt(t *testing.T, eng *Engine, id string, updatedAt int64) {
	t.Helper()
	db, err := sql.Open("sqlite", eng.paths.DBPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec("UPDATE tasks SET updated_at = ? WHERE id = ?", updatedAt, id); err != nil {
		t.Fatal(err)
	}
}

func TestCloseBulkReconciliation(t *testing.T) {
	ctx := context.Background()
	eng, repo, _ := setupEngineTest(t)
	recoveredPath := filepath.Join(repo, "recovered")
	for _, task := range []protocol.Task{
		{ID: "closed", RepoRoot: repo, WorktreePath: filepath.Join(repo, "closed"), UpdatedAt: 1},
		{ID: "promoted", RepoRoot: repo, WorktreePath: filepath.Join(repo, "promoted"), UpdatedAt: 2},
		{ID: "recovered", RepoRoot: repo, WorktreePath: recoveredPath, UpdatedAt: 10},
		{ID: "eligible", RepoRoot: repo, WorktreePath: filepath.Join(repo, "eligible"), UpdatedAt: 11},
	} {
		seedDormantTask(t, eng, task)
	}
	filter := store.DormantFilter{ReadonlyOnly: true}
	candidates, err := eng.missingWorkspaceCandidates(ctx, filter)
	if err != nil || len(candidates) != 4 {
		t.Fatalf("candidates = %+v, %v", candidates, err)
	}
	// Interleave close, mode promotion, and a same-second follow-up between scan and locked reconciliation.
	if _, err := eng.CloseTask(ctx, protocol.CloseRequest{TaskID: "closed"}); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(recoveredPath, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		id      string
		promote bool
	}{{"promoted", true}, {"recovered", false}} {
		d := protocol.Dispatch{ID: "next_" + tc.id, TaskID: tc.id, Kind: protocol.DispatchFollowup, ExecStatus: protocol.ExecRunning, StartedAt: 10}
		if err := eng.store.StartFollowupOrRetryDispatch(ctx, tc.id, d, false, false, tc.promote); err != nil {
			t.Fatal(err)
		}
		if ok, err := eng.store.SettleDispatch(ctx, d.ID, protocol.ExecCompleted, nil, nil, "", "", "", 0); err != nil || !ok {
			t.Fatalf("settle %s: %v, %v", tc.id, ok, err)
		}
	}
	setTaskUpdatedAt(t, eng, "recovered", 10)
	for _, want := range []string{"would_close", "closed"} {
		req := protocol.CloseBulkRequest{MissingWorkspace: true, ReadonlyOnly: true, DryRun: want == "would_close"}
		resp, err := eng.closeBulkCandidates(ctx, req, filter, candidates)
		if err != nil || len(resp.Items) != 1 || resp.Items[0].TaskID != "eligible" || resp.Items[0].Action != want {
			t.Fatalf("want=%s reconciliation = %+v, %v", want, resp, err)
		}
	}
	if task, err := eng.store.GetTask(ctx, "recovered"); err != nil || task.Status != protocol.TaskDormant {
		t.Fatalf("recovered task should remain dormant: %+v, %v", task, err)
	}
}

func TestCloseBulkLifecycle(t *testing.T) {
	ctx := context.Background()
	slow := fakeDriver{id: "slow", script: `cat >/dev/null; echo '{"type":"session","id":"live"}'; sleep 30`}
	eng, repo, brief := setupEngineTest(t, slow, fakeDriver{id: "quick", script: "cat >/dev/null"})
	sp, err := eng.Spawn(ctx, protocol.SpawnRequest{Agent: "slow", Name: "active", Cwd: repo, SpecFile: brief})
	if err != nil {
		t.Fatal(err)
	}
	eng.mu.Lock()
	ap := eng.active[sp.DispatchID]
	eng.mu.Unlock()
	defer terminateDispatch(ap, 0, 0)
	waitBound(t, eng, sp.TaskID)
	// Exercise the window where SQLite has settled but the worker is still tracked.
	if ok, err := eng.store.SettleDispatch(ctx, sp.DispatchID, protocol.ExecCompleted, nil, nil, "", "", "", 0); err != nil || !ok {
		t.Fatalf("settle: %v, %v", ok, err)
	}
	setTaskUpdatedAt(t, eng, sp.TaskID, 1)
	old := protocol.Task{ID: "task_old", Name: "review", RepoRoot: repo, WorktreePath: repo, UpdatedAt: 2}
	seedDormantTask(t, eng, old)
	age := int64(86400)
	checkBulkActions(t, eng, protocol.CloseBulkRequest{OlderThanSec: &age, Cwd: &repo}, sp.TaskID+"=retained_active", old.ID+"=closed")
	if ps, err := eng.PS(ctx, repo, true, false, 0); err != nil || len(ps.Tasks) != 1 || ps.Tasks[0].Task.ID != sp.TaskID {
		t.Fatalf("open tasks: %+v, %v", ps, err)
	}
	if _, err := eng.Send(ctx, protocol.SendRequest{TaskID: old.ID, BodyFile: brief}); !isErrorCode(err, "task_closed") {
		t.Fatalf("send to closed task: %v", err)
	}
	replacement, err := eng.Spawn(ctx, protocol.SpawnRequest{Agent: "quick", Name: old.Name, Cwd: repo, SpecFile: brief})
	if err != nil || replacement.TaskID == old.ID || replacement.TaskName != old.Name {
		t.Fatalf("reuse name: %+v, %v", replacement, err)
	}
	if w, err := eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{replacement.DispatchID}, BudgetSec: 5}); err != nil || !w.AllSettled || w.Dispatches[0].ExecStatus != protocol.ExecCompleted {
		t.Fatalf("replacement: %+v, %v", w, err)
	}
}

func TestCloseBulkValidationBeforeLock(t *testing.T) {
	eng, repo, file := setupEngineTest(t)
	age, short := int64(60), int64(59)
	empty, relative, missing := "", ".", filepath.Join(repo, "missing")
	// Hold lifecycle lock to verify invalid inputs fail before acquiring it.
	eng.lifecycle.Lock()
	defer eng.lifecycle.Unlock()
	for _, tc := range []struct {
		req  protocol.CloseBulkRequest
		code string
	}{
		{protocol.CloseBulkRequest{}, "invalid_argument"},
		{protocol.CloseBulkRequest{OlderThanSec: &short}, "invalid_argument"},
		{protocol.CloseBulkRequest{MissingWorkspace: true, Cwd: &repo}, "invalid_argument"},
		{protocol.CloseBulkRequest{OlderThanSec: &age, Cwd: &empty}, "invalid_cwd"},
		{protocol.CloseBulkRequest{OlderThanSec: &age, Cwd: &relative}, "invalid_cwd"},
		{protocol.CloseBulkRequest{OlderThanSec: &age, Cwd: &missing}, "invalid_cwd"},
		{protocol.CloseBulkRequest{OlderThanSec: &age, Cwd: &file}, "invalid_cwd"},
	} {
		if _, err := eng.CloseBulk(context.Background(), tc.req); !isErrorCode(err, tc.code) {
			t.Errorf("%+v: got %v, want %s", tc.req, err, tc.code)
		}
	}
}

func TestRepoRootCancellationAndDeletedWorkspace(t *testing.T) {
	ctx := context.Background()
	eng, repo, _ := setupEngineTest(t)
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	age := int64(60)
	if _, err := eng.PS(cancelled, repo, false, false, 0); err != context.Canceled {
		t.Errorf("ps: %v", err)
	}
	if _, err := eng.resolveTask(cancelled, "review", repo); err != context.Canceled {
		t.Errorf("resolveTask: %v", err)
	}
	for _, req := range []protocol.CloseBulkRequest{{OlderThanSec: &age, Cwd: &repo}, {OlderThanSec: &age}, {MissingWorkspace: true}} {
		if _, err := eng.CloseBulk(cancelled, req); err != context.Canceled {
			t.Errorf("CloseBulk(%+v): %v", req, err)
		}
	}
	gone := filepath.Join(repo, "deleted")
	seedDormantTask(t, eng, protocol.Task{ID: "task_review", Name: "review", RepoRoot: gone, WorktreePath: gone})
	if ps, err := eng.PS(ctx, gone, true, false, 0); err != nil || len(ps.Tasks) != 1 || ps.Tasks[0].Task.ID != "task_review" {
		t.Fatalf("ps: %+v, %v", ps, err)
	}
	closed, err := eng.CloseTask(ctx, protocol.CloseRequest{TaskID: "review", Cwd: gone, CleanupWorktree: true})
	if err != nil || closed.Status != protocol.TaskClosed || closed.WorktreeRemoved || closed.Note == "" {
		t.Fatalf("close: %+v, %v", closed, err)
	}
	// readBriefFile must preserve trailing spaces in file paths and symlinks pointing to them.
	plainBrief, spacedBrief := filepath.Join(repo, "brief.md"), filepath.Join(repo, "brief.md ")
	_ = os.WriteFile(plainBrief, []byte("plain"), 0o600)
	_ = os.WriteFile(spacedBrief, []byte("spaced"), 0o600)
	linkBrief := filepath.Join(repo, "brief-link")
	if err := os.Symlink(spacedBrief, linkBrief); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{spacedBrief, linkBrief} {
		if got, err := readBriefFile(p, "--spec-file"); err != nil || string(got) != "spaced" {
			t.Fatalf("readBriefFile(%q) = %q, %v; want spaced", p, got, err)
		}
	}
}

func TestDoctorStorageSummary(t *testing.T) {
	ctx := context.Background()
	eng, _, _ := setupEngineTest(t)
	eng.cfg.WorktreeTTLHours = 1
	const threshold = 50 << 20
	check := func(dormant, dispatches int, size int64) {
		t.Helper()
		resp := eng.Doctor(ctx)
		want := protocol.DoctorStorageSummary{
			DormantTasks: dormant, ReclaimableArtifactDispatches: dispatches, ReclaimableArtifactBytes: size,
		}
		if resp.DaemonVersion != version.Current() || resp.Storage == nil || *resp.Storage != want {
			t.Fatalf("doctor version=%q storage=%+v, want %+v", resp.DaemonVersion, resp.Storage, want)
		}
		steps := strings.Join(resp.NextSteps, "\n")
		if strings.Contains(steps, "forkeep close --older-than 24h --readonly-only --dry-run") != (dormant >= 20) ||
			strings.Contains(steps, "forkeep gc --artifacts --dry-run") != (size >= threshold) {
			t.Fatalf("unexpected next steps for %+v: %v", want, resp.NextSteps)
		}
	}
	check(0, 0, 0)
	for i := range 19 {
		seedDormantTask(t, eng, protocol.Task{ID: fmt.Sprintf("task_%d", i)})
	}
	seed := func(id string, age time.Duration) string {
		dir := filepath.Join(eng.paths.DispatchesDir, id)
		seedArtifactDispatch(t, eng, id, dir, time.Now().Add(-age).Unix())
		writeArtifact(t, dir, "raw.stdout.log", "abc")
		return dir
	}
	seed("recent", 23*time.Hour)
	dir := seed("old", 25*time.Hour)
	if err := os.Truncate(filepath.Join(dir, "raw.stdout.log"), threshold-1); err != nil {
		t.Fatal(err)
	}
	check(19, 1, threshold-1)
	if err := os.Truncate(filepath.Join(dir, "raw.stdout.log"), threshold); err != nil {
		t.Fatal(err)
	}
	seedDormantTask(t, eng, protocol.Task{ID: "task_last", Placement: protocol.PlacementNewWorktree, Mode: protocol.ModeEdit})
	check(20, 1, threshold)
	_, stop := eng.SubscribeLogs("old")
	check(20, 0, 0)
	stop()
}

func TestWorktreeGCTTL(t *testing.T) {
	ctx := context.Background()
	eng, _, _ := setupEngineTest(t)
	if _, err := eng.GC(ctx, protocol.GCRequest{MaxAgeHr: -1}); !isErrorCode(err, "invalid_argument") {
		t.Fatalf("negative override: %v", err)
	}
	eng.cfg.WorktreeTTLHours = 3000000
	if _, err := eng.GC(ctx, protocol.GCRequest{}); !isErrorCode(err, "invalid_argument") {
		t.Fatalf("invalid default TTL: %v", err)
	}
}

func setupWorktreeGC(t *testing.T, status protocol.TaskStatus) (*Engine, protocol.Task) {
	t.Helper()
	eng, repo, _ := setupEngineTest(t)
	wt, err := workspace.CreateWorktree(context.Background(), repo, eng.paths.WorktreesDir, "task_gc", "", "")
	if err != nil {
		t.Fatal(err)
	}
	task := protocol.Task{ID: "task_gc", RepoRoot: repo, WorktreePath: wt.WorktreePath, BranchName: wt.BranchName,
		BaseCommit: wt.BaseCommit, Placement: protocol.PlacementNewWorktree, Status: status, UpdatedAt: 1}
	d := protocol.Dispatch{ID: "disp_gc", TaskID: task.ID, ExecStatus: protocol.ExecCompleted}
	if err := eng.store.CreateTaskAndDispatch(context.Background(), task, d, false); err != nil {
		t.Fatal(err)
	}
	return eng, task
}

func TestWorktreeGCRespectsRecentCurrentTask(t *testing.T) {
	ctx := context.Background()
	eng, task := setupWorktreeGC(t, protocol.TaskDormant)
	req := protocol.GCRequest{DryRun: true, MaxAgeHr: 1}
	if before, err := eng.GC(ctx, req); err != nil || len(before.Items) != 1 || before.Items[0].Action != "would_remove" {
		t.Fatalf("initial targets: %+v, %v", before, err)
	}
	seedDormantTask(t, eng, protocol.Task{ID: "task_reuse", Placement: protocol.PlacementCurrent,
		WorktreePath: task.WorktreePath + "/", UpdatedAt: time.Now().Unix()})
	if after, err := eng.GC(ctx, req); err != nil || len(after.Items) != 0 {
		t.Fatalf("recently reused worktree selected: %+v, %v", after, err)
	}
}

func TestCloseTaskWorktreeBlocked(t *testing.T) {
	ctx := context.Background()
	eng, task := setupWorktreeGC(t, protocol.TaskDormant)
	for _, tc := range []struct{ command, reason string }{
		{"git worktree lock .", "worktree_locked"},
		{"git worktree unlock . && git switch --detach", "branch_mismatch"},
	} {
		cmd := exec.Command("sh", "-c", tc.command)
		cmd.Dir = task.WorktreePath
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%s: %v, %s", tc.command, err, out)
		}
		for _, discard := range []bool{false, true} {
			_, err := eng.CloseTask(ctx, protocol.CloseRequest{TaskID: task.ID, CleanupWorktree: true, DiscardChanges: discard})
			body, ok := err.(*protocol.ErrorBody)
			if !ok || body.Code != "worktree_cleanup_blocked" || !strings.Contains(body.Message, tc.reason) ||
				len(body.NextSteps) == 0 || strings.Contains(strings.Join(body.NextSteps, " "), "--discard-changes") {
				t.Errorf("close %s discard=%t: %+v", tc.reason, discard, body)
			}
		}
	}
}

func TestWorktreeGCClosedTaskMissingRepo(t *testing.T) {
	ctx := context.Background()
	eng, task := setupWorktreeGC(t, protocol.TaskClosed)
	plan, ok, reason := workspace.PlanRemoval(ctx, task.RepoRoot, task.WorktreePath, task.BranchName, task.BaseCommit, false)
	if !ok {
		t.Fatal(reason)
	}
	if err := plan.Remove(ctx, false); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(task.RepoRoot); err != nil {
		t.Fatal(err)
	}
	for _, dry := range []bool{true, false} {
		if res, err := eng.GC(ctx, protocol.GCRequest{DryRun: dry}); err != nil || len(res.Items) != 0 {
			t.Errorf("missing repo dry_run=%t: %+v, %v", dry, res, err)
		}
	}

	// A regular file in the path must surface ENOTDIR even for a closed task.
	if err := os.Symlink(filepath.Join(eng.paths.DBPath, "repo"), task.RepoRoot); err != nil {
		t.Fatal(err)
	}
	res, err := eng.GC(ctx, protocol.GCRequest{})
	if err != nil || len(res.Items) != 1 || res.Items[0].Action != "retained_dirty" ||
		!strings.HasPrefix(res.Items[0].Reason, "worktree_lookup_failed") || !strings.Contains(res.Items[0].Reason, syscall.ENOTDIR.Error()) {
		t.Fatalf("invalid repo path: %+v, %v", res, err)
	}
}

func TestWorktreeGCMissingDirWithUnmergedBranch(t *testing.T) {
	eng, task := setupWorktreeGC(t, protocol.TaskClosed)
	git := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = task.RepoRoot
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v (%s)", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	git("-C", task.WorktreePath, "commit", "--allow-empty", "-m", "unmerged task commit")
	git("branch", "upstream", task.BranchName)
	git("branch", "--set-upstream-to=upstream", task.BranchName)
	ref := "refs/heads/" + task.BranchName
	head := git("rev-parse", "--verify", ref)
	if err := os.RemoveAll(task.WorktreePath); err != nil {
		t.Fatal(err)
	}
	for _, dry := range []bool{true, false} {
		res, err := eng.GC(context.Background(), protocol.GCRequest{DryRun: dry})
		if err != nil || len(res.Items) != 1 || res.Items[0].Action != "retained_dirty" || res.Items[0].Reason != "unmerged_commits(1)" {
			t.Errorf("GC dry_run=%t: %+v, %v", dry, res, err)
		}
		if got := git("rev-parse", "--verify", ref); got != head {
			t.Fatalf("GC dry_run=%t moved %s from %s to %s", dry, ref, head, got)
		}
	}
}

func TestWorktreeGCBranchDeleteFailure(t *testing.T) {
	ctx := context.Background()
	for _, status := range []protocol.TaskStatus{protocol.TaskDormant, protocol.TaskClosed} {
		t.Run(string(status), func(t *testing.T) {
			eng, task := setupWorktreeGC(t, status)
			lock := filepath.Join(task.RepoRoot, ".git", "refs", "heads", task.BranchName+".lock")
			if err := os.WriteFile(lock, nil, 0o600); err != nil {
				t.Fatal(err)
			}
			res, err := eng.GC(ctx, protocol.GCRequest{})
			if err != nil || len(res.Items) != 1 || res.Items[0].Action != "partial_cleanup" || !strings.Contains(res.Items[0].Reason, task.BranchName) {
				t.Fatalf("expected partial cleanup: %+v, %v", res, err)
			}
			if err := os.Remove(lock); err != nil {
				t.Fatal(err)
			}
			checkWorktreeGCRetry(t, eng, task)
		})
	}
}

func TestWorktreeGCStatusFailure(t *testing.T) {
	ctx := context.Background()
	eng, task := setupWorktreeGC(t, protocol.TaskDormant)
	db, err := sql.Open("sqlite", eng.paths.DBPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TRIGGER fail_close BEFORE UPDATE OF status ON tasks
		BEGIN SELECT RAISE(ABORT, 'close failed'); END`); err != nil {
		t.Fatal(err)
	}
	if _, err := eng.GC(ctx, protocol.GCRequest{}); !isErrorCode(err, "store_error") ||
		!strings.Contains(err.Error(), task.ID) || !strings.Contains(err.Error(), "close failed") {
		t.Fatalf("expected task status failure: %v", err)
	}
	if _, err := db.Exec("DROP TRIGGER fail_close"); err != nil {
		t.Fatal(err)
	}
	checkWorktreeGCRetry(t, eng, task)
}

func checkWorktreeGCRetry(t *testing.T, eng *Engine, task protocol.Task) {
	t.Helper()
	ctx := context.Background()
	if _, err := os.Stat(task.WorktreePath); !os.IsNotExist(err) {
		t.Fatalf("worktree still present: %v", err)
	}
	if got, err := eng.store.GetTask(ctx, task.ID); err != nil || got.Status != task.Status {
		t.Fatalf("expected %s task: %+v, %v", task.Status, got, err)
	}
	if res, err := eng.GC(ctx, protocol.GCRequest{}); err != nil || len(res.Items) != 1 || res.Items[0].Action != "removed" {
		t.Fatalf("retry: %+v, %v", res, err)
	}
	if out, err := exec.Command("git", "-C", task.RepoRoot, "branch", "--list", task.BranchName).Output(); err != nil || len(out) != 0 {
		t.Fatalf("branch after retry: %q, %v", out, err)
	}
	if got, err := eng.store.GetTask(ctx, task.ID); err != nil || got.Status != protocol.TaskClosed {
		t.Fatalf("retry did not close task: %+v, %v", got, err)
	}
	setTaskUpdatedAt(t, eng, task.ID, 1)
	if res, err := eng.GC(ctx, protocol.GCRequest{}); err != nil || len(res.Items) != 0 {
		t.Fatalf("fully cleaned task: %+v, %v", res, err)
	}
}

func TestWorktreeSetupConcurrencyInUseAndGC(t *testing.T) {
	ctx := context.Background()
	quick := `cat > /dev/null; echo '{"type":"session","id":"s-wt"}'; echo '{"type":"msg","text":"ok"}'`
	slow := `cat > /dev/null; echo '{"type":"session","id":"s-sl"}'; sleep 10`
	eng, repo, brief := setupEngineTest(t, fakeDriver{id: "q", script: quick}, fakeDriver{id: "slow", script: slow})

	// Concurrent spawn --name --reuse --setup-cmd runs setup-cmd exactly once.
	counter := filepath.Join(t.TempDir(), "count")
	var wg sync.WaitGroup
	var okCount int
	var mu sync.Mutex
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if sp, err := eng.Spawn(ctx, protocol.SpawnRequest{
				Agent: "q", Name: "shared-wt", Reuse: true, Mode: protocol.ModeEdit, Worktree: protocol.PlacementNewWorktree,
				SetupCmd: "echo x >> " + counter + " && sleep 0.2", SpecFile: brief, Cwd: repo,
			}); err == nil {
				mu.Lock()
				okCount++
				mu.Unlock()
				_, _ = eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{sp.DispatchID}, BudgetSec: 10})
			}
		}()
	}
	wg.Wait()
	if b, err := os.ReadFile(counter); err != nil || okCount != 1 || len(strings.Fields(string(b))) != 1 {
		t.Fatalf("expected setup-cmd executed once (ok=%d), got %q err=%v", okCount, b, err)
	}

	// Active task inside worktree blocks close --cleanup-worktree.
	ps, _ := eng.PS(ctx, repo, true, false, protocol.DefaultPSLimit)
	wtPath := ps.Tasks[0].Task.WorktreePath
	spInside, _ := eng.Spawn(ctx, protocol.SpawnRequest{Agent: "slow", Mode: protocol.ModeReadonly, SpecFile: brief, Cwd: wtPath})
	defer eng.Stop(ctx, protocol.StopRequest{DispatchID: spInside.DispatchID})
	if _, err := eng.CloseTask(ctx, protocol.CloseRequest{TaskID: "shared-wt", Cwd: repo, CleanupWorktree: true, DiscardChanges: true}); !isErrorCode(err, "worktree_in_use") {
		t.Fatalf("expected worktree_in_use, got %v", err)
	}
}

func TestStopAllActiveContracts(t *testing.T) {
	ctx := context.Background()
	seed := func(t *testing.T, eng *Engine, id string, d protocol.Dispatch) context.Context {
		t.Helper()
		task := protocol.Task{ID: "task_" + id, Status: protocol.TaskRunning, ActiveDispatchID: id}
		d.ID, d.TaskID = cmp.Or(d.ID, id), task.ID
		if err := eng.store.CreateTaskAndDispatch(ctx, task, d, false); err != nil {
			t.Fatal(err)
		}
		run, cancel := context.WithCancel(ctx)
		t.Cleanup(cancel)
		ap := &activeProcess{taskID: task.ID, cancel: cancel, done: make(chan struct{})}
		close(ap.done)
		eng.active[d.ID] = ap
		return run
	}
	t.Run("lost CAS and lingering leases", func(t *testing.T) {
		eng, _, _ := setupEngineTest(t)
		runs := make(map[protocol.ExecStatus]context.Context)
		for _, status := range []protocol.ExecStatus{protocol.ExecCompleted, protocol.ExecCrashed, protocol.ExecTimedOut, protocol.ExecStopped} {
			runs[status] = seed(t, eng, string(status), protocol.Dispatch{ExecStatus: status})
		}
		// Completion won after the running snapshot. Only the earlier stop may be retried.
		stale := []protocol.Dispatch{{ID: string(protocol.ExecCompleted), ExecStatus: protocol.ExecRunning}}
		eng.lifecycle.Lock()
		defer eng.lifecycle.Unlock()
		if err := eng.stopAllActiveLocked(ctx, stale, "shutdown"); err != nil {
			t.Fatal(err)
		}
		for status, run := range runs {
			task, err := eng.store.GetTask(ctx, "task_"+string(status))
			want := status == protocol.ExecStopped
			if err != nil || (run.Err() != nil) != want || (task.Status == protocol.TaskDormant) != want {
				t.Errorf("%s: canceled=%v task=%+v err=%v", status, run.Err(), task, err)
			}
		}
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		if err := eng.stopAllActiveLocked(canceled, nil, "shutdown"); !errors.Is(err, context.Canceled) || !strings.Contains(err.Error(), "list running tasks:") {
			t.Errorf("lost task enumeration error: %v", err)
		}
	})
	t.Run("shutdown errors are joined", func(t *testing.T) {
		eng, _, _ := setupEngineTest(t)
		run := seed(t, eng, "running", protocol.Dispatch{ExecStatus: protocol.ExecRunning})
		seed(t, eng, "missing", protocol.Dispatch{ID: "previous", ExecStatus: protocol.ExecCompleted})
		seed(t, eng, "dead", protocol.Dispatch{ExecStatus: protocol.ExecStopped})
		seed(t, eng, "live", protocol.Dispatch{ExecStatus: protocol.ExecStopped})
		// The finished supervisor checks liveness without signaling the group.
		eng.active["live"].pgid = syscall.Getpgrp()
		ro, err := store.OpenReadOnly(eng.paths.DBPath)
		if err != nil {
			t.Fatal(err)
		}
		defer ro.Close()
		eng.store = ro
		err = eng.StopAllActive(ctx, "shutdown")
		if !errors.Is(err, store.ErrNotFound) || run.Err() != nil {
			t.Fatalf("lost lookup error or signaled without CAS: %v, canceled=%v", err, run.Err())
		}
		for _, want := range []string{"stop dispatch running:", "get dispatch missing:", "terminate dispatch live: process exit unconfirmed", "release task task_dead dispatch dead:"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("missing %q: %v", want, err)
			}
		}
	})
}

func TestProcessReapStopAllActiveAndOrphanReconciliation(t *testing.T) {
	ctx := context.Background()
	ignoreTerm := `trap '' TERM; cat > /dev/null; echo '{"type":"session","id":"s-ig"}'; while true; do sleep 1; done`
	strayPipe := `cat > /dev/null; sleep 30 & echo '{"type":"msg","text":"done-with-stray"}'`
	eng, repo, brief := setupEngineTest(t, fakeDriver{id: "ig", script: ignoreTerm}, fakeDriver{id: "stray", script: strayPipe})

	// Stray background child inheriting stdio pipes is reaped without causing timed_out.
	spStray, err := eng.Spawn(ctx, protocol.SpawnRequest{Agent: "stray", Mode: protocol.ModeReadonly, SpecFile: brief, Cwd: repo, WallTimeoutSec: 3})
	if err != nil {
		t.Fatal(err)
	}
	if wS, _ := eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{spStray.DispatchID}, BudgetSec: 8}); !wS.AllSettled || wS.Dispatches[0].ExecStatus != protocol.ExecCompleted {
		t.Fatalf("stray child caused non-completed settle: %+v", wS)
	}

	// Parallel StopAllActive terminates TERM-ignoring workers in <8s and releases leases.
	sp1, _ := eng.Spawn(ctx, protocol.SpawnRequest{Agent: "ig", Mode: protocol.ModeReadonly, SpecFile: brief, Cwd: repo})
	sp2, _ := eng.Spawn(ctx, protocol.SpawnRequest{Agent: "ig", Mode: protocol.ModeReadonly, SpecFile: brief, Cwd: repo})
	waitBound(t, eng, sp1.TaskID)
	waitBound(t, eng, sp2.TaskID)
	start := time.Now()
	if err := eng.StopAllActive(ctx, "test_shutdown"); err != nil || time.Since(start) > 8*time.Second {
		t.Fatalf("StopAllActive failed or slow (%v): %v", time.Since(start), err)
	}

	// Orphan with surviving PGID (dead leader) holds write lease on ReconcileOnStartup until child exits; PID>0 PGID==0 Stop terminates and releases cleanly.
	pgCmd := exec.Command("sh", "-c", "sleep 2 >/dev/null 2>&1 &")
	pgCmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := pgCmd.Start(); err != nil {
		t.Fatal(err)
	}
	pgid := pgCmd.Process.Pid
	_ = pgCmd.Wait()
	_ = eng.store.CreateTaskAndDispatch(ctx,
		protocol.Task{ID: "task_pg", RepoRoot: repo, Title: "pg", Mode: protocol.ModeEdit, Placement: protocol.PlacementCurrent, WorktreePath: repo, Status: protocol.TaskRunning, ActiveDispatchID: "disp_pg", SessionAgentID: "ig", CreatedAt: time.Now().Unix(), UpdatedAt: time.Now().Unix()},
		protocol.Dispatch{ID: "disp_pg", TaskID: "task_pg", SeqNo: 1, Kind: protocol.DispatchInitial, AgentID: "ig", SandboxPolicy: protocol.SandboxWorkspaceWrite, PID: pgid, PGID: pgid, ExecStatus: protocol.ExecRunning, ArtifactDir: t.TempDir(), StartedAt: time.Now().Unix(), LastActivityAt: time.Now().Unix()},
		false,
	)
	if err := eng.ReconcileOnStartup(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := eng.Spawn(ctx, protocol.SpawnRequest{Agent: "stray", Mode: protocol.ModeEdit, Worktree: protocol.PlacementCurrent, SpecFile: brief, Cwd: repo}); !isErrorCode(err, "workspace_busy") {
		t.Fatalf("expected workspace_busy while orphan PGID child alive, got %v", err)
	}
	if wPG, err := eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{"disp_pg"}, BudgetSec: 6}); err != nil || !wPG.AllSettled || wPG.Dispatches[0].ExecStatus != protocol.ExecCrashed {
		t.Fatalf("expected orphan PGID dispatch settled after child exit: %+v err=%v", wPG, err)
	}

	// PID>0 PGID==0 orphan stopped cleanly with concurrent watcher running.
	sleepCmd := exec.Command("sleep", "30")
	_ = sleepCmd.Start()
	reaped := make(chan struct{})
	go func() { _ = sleepCmd.Wait(); close(reaped) }()
	defer func() { _ = sleepCmd.Process.Kill(); <-reaped }()
	orphanDisp := protocol.Dispatch{ID: "disp_pid", TaskID: "task_pid", SeqNo: 1, Kind: protocol.DispatchInitial, AgentID: "ig", SandboxPolicy: protocol.SandboxWorkspaceWrite, PID: sleepCmd.Process.Pid, PGID: 0, ExecStatus: protocol.ExecRunning, ArtifactDir: t.TempDir(), StartedAt: time.Now().Unix(), LastActivityAt: time.Now().Unix()}
	_ = eng.store.CreateTaskAndDispatch(ctx, protocol.Task{ID: "task_pid", RepoRoot: repo, Title: "pid", Mode: protocol.ModeEdit, Placement: protocol.PlacementCurrent, WorktreePath: filepath.Join(repo, "sub-pid"), Status: protocol.TaskRunning, ActiveDispatchID: "disp_pid", SessionAgentID: "ig", CreatedAt: time.Now().Unix(), UpdatedAt: time.Now().Unix()}, orphanDisp, false)
	eng.watchOrphanDispatch(ctx, orphanDisp)
	if stopRes, err := eng.Stop(ctx, protocol.StopRequest{DispatchID: "disp_pid", Reason: "kill_pid"}); err != nil || !stopRes.Confirmed {
		t.Fatalf("expected confirmed Stop on PID>0 PGID==0 orphan, got %+v err=%v", stopRes, err)
	}
	<-reaped
	if tk, _ := eng.store.GetTask(ctx, "task_pid"); tk.Status != protocol.TaskDormant {
		t.Fatalf("expected orphan task dormant after Stop, got %+v", tk)
	}

	// Nonexistent --cwd fails synchronously on Spawn; nested git repo losing its inner .git refuses send/retry.
	if _, err := eng.Spawn(ctx, protocol.SpawnRequest{Agent: "stray", Mode: protocol.ModeReadonly, SpecFile: brief, Cwd: filepath.Join(t.TempDir(), "missing")}); !isErrorCode(err, "invalid_cwd") {
		t.Fatalf("expected synchronous invalid_cwd on missing dir, got %v", err)
	}
	nested := filepath.Join(repo, "nested-repo")
	_ = os.MkdirAll(nested, 0o755)
	for _, args := range [][]string{{"init", "-b", "main"}, {"config", "user.email", "t@e.com"}, {"config", "user.name", "T"}} {
		cmd := exec.Command("git", args...)
		cmd.Dir = nested
		_ = cmd.Run()
	}
	_ = os.WriteFile(filepath.Join(nested, "x.txt"), []byte("1\n"), 0o644)
	for _, args := range [][]string{{"add", "x.txt"}, {"commit", "-m", "init"}} {
		cmd := exec.Command("git", args...)
		cmd.Dir = nested
		_ = cmd.Run()
	}
	engN, _, briefN := setupEngineTest(t, fakeDriver{id: "q", script: `cat > /dev/null; echo '{"type":"session","id":"s-n"}'; echo '{"type":"msg","text":"ok"}'`})
	spN, err := engN.Spawn(ctx, protocol.SpawnRequest{Agent: "q", Mode: protocol.ModeEdit, Worktree: protocol.PlacementCurrent, SpecFile: briefN, Cwd: nested})
	if err != nil {
		t.Fatal(err)
	}
	_, _ = engN.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{spN.DispatchID}, BudgetSec: 10})
	_ = os.RemoveAll(filepath.Join(nested, ".git"))
	if _, err := engN.Send(ctx, protocol.SendRequest{TaskID: spN.TaskID, BodyFile: briefN}); !isErrorCode(err, "non_git_edit_requires_opt_in") {
		t.Fatalf("expected nested repo losing .git to refuse send, got %v", err)
	}
	if _, err := engN.Retry(ctx, protocol.RetryRequest{TaskID: spN.TaskID, SpecFile: briefN}); !isErrorCode(err, "non_git_edit_requires_opt_in") {
		t.Fatalf("expected nested repo losing .git to refuse retry, got %v", err)
	}
}

func TestModelsQuery(t *testing.T) {
	ctx := context.Background()
	codexModel := protocol.ModelInfo{AgentID: "codex", ID: "gpt-5.1-codex-max", SupportedEfforts: []string{"high", "xhigh"}, SupportedServiceTiers: []string{"UltraFast"}}
	cursorModel := protocol.ModelInfo{AgentID: "cursor", ID: "claude-opus-5-6-medium", DisplayName: "Claude Opus 5.6 Medium", SupportedEfforts: []string{"medium"}}
	eng, _, _ := setupEngineTest(t,
		fakeDriver{id: "codex", models: []protocol.ModelInfo{codexModel}},
		fakeDriver{id: "cursor", models: []protocol.ModelInfo{cursorModel}},
		failingCatalogDriver{fakeDriver: fakeDriver{id: "agy"}, listErr: errors.New("incomplete model pagination")},
	)
	if _, err := eng.Models(ctx, protocol.ModelsRequest{Query: "gpt-5"}); !isErrorCode(err, "invalid_argument") {
		t.Fatalf("query without agent: %v", err)
	}
	if resp, err := eng.Models(ctx, protocol.ModelsRequest{Agent: "codex", Query: "Codex Max", Effort: "extra high"}); err != nil ||
		resp.Resolved == nil || resp.Resolved.ModelID != codexModel.ID || resp.Resolved.Effort != "xhigh" ||
		!slices.Equal(resp.Resolved.SupportedServiceTiers, codexModel.SupportedServiceTiers) {
		t.Fatalf("codex query: %+v, %v", resp.Resolved, err)
	}
	if resp, err := eng.Models(ctx, protocol.ModelsRequest{Agent: "Cursor", Query: "Claude Opus 5.6", Effort: "medium"}); err != nil ||
		resp.Resolved == nil || resp.Resolved.AgentID != "cursor" || resp.Resolved.ModelID != cursorModel.ID {
		t.Fatalf("mixed-case cursor query: %+v, %v", resp.Resolved, err)
	}
	if _, err := eng.Models(ctx, protocol.ModelsRequest{Agent: "agy", Query: "any"}); !isErrorCode(err, "model_catalog_unavailable") {
		t.Fatalf("catalog unavailable: %v", err)
	}
}

type codexScriptDriver struct {
	fakeDriver
	script string
}

func (codexScriptDriver) Capabilities() driver.Capabilities {
	return driver.Capabilities{StructuredFileChanges: true}
}
func (d codexScriptDriver) BuildCommand(spec driver.LaunchSpec) (driver.CommandSpec, error) {
	return driver.CommandSpec{Binary: "sh", Args: []string{"-c", d.script, "worker", spec.WorkDir}, Stdin: spec.Prompt}, nil
}
func (codexScriptDriver) ParseLine(line []byte) []protocol.NormalizedEvent {
	return driver.CodexDriver{}.ParseLine(line)
}

func TestTurnCompletionPhasesAndLegacyDemotion(t *testing.T) {
	ctx := context.Background()
	eng, repo, brief := setupEngineTest(t,
		codexScriptDriver{
			fakeDriver: fakeDriver{id: "commentary"},
			script:     `cat >/dev/null; printf '%s\n' '{"type":"item.completed","item":{"type":"agent_message","phase":"commentary","text":"Still investigating..."}}'`,
		},
		codexScriptDriver{
			fakeDriver: fakeDriver{id: "explicit"},
			script: `cat >/dev/null
printf '%s\n' '{"type":"item.completed","item":{"type":"agent_message","phase":"final_answer","text":"Second answer\nOUTCOME: findings_reported"}}'
printf '%s\n' '{"type":"turn.completed"}'`,
		},
		codexScriptDriver{
			fakeDriver: fakeDriver{id: "inferred"},
			script: `cat >/dev/null
printf '%s\n' '{"type":"item.completed","item":{"type":"agent_message","phase":"final_answer","text":"All edits verified."}}'
printf '%s\n' '{"type":"turn.completed"}'`,
		},
	)

	for _, tc := range []struct {
		agent        string
		wantOutcome  protocol.WorkOutcome
		wantSource   protocol.OutcomeSource
		wantSummary  string
		wantArchived string
	}{
		{"commentary", protocol.OutcomeUnreported, "", "commentary", "Still investigating..."},
		{"explicit", protocol.OutcomeFindingsReported, protocol.OutcomeSourceExplicit, "Second answer", ""},
		{"inferred", protocol.OutcomeDone, protocol.OutcomeSourceInferred, "All edits verified.", ""},
	} {
		sp, err := eng.Spawn(ctx, protocol.SpawnRequest{Agent: tc.agent, Mode: protocol.ModeReadonly, SpecFile: brief, Cwd: repo})
		if err != nil {
			t.Fatalf("%s spawn: %v", tc.agent, err)
		}
		w, err := eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{sp.DispatchID}, BudgetSec: 10})
		if err != nil || !w.AllSettled || w.Dispatches[0].ExecStatus != protocol.ExecCompleted || w.Dispatches[0].Report == nil {
			t.Fatalf("%s wait: %+v err=%v", tc.agent, w.Dispatches, err)
		}
		r := w.Dispatches[0].Report
		if w.Dispatches[0].WorkOutcome != tc.wantOutcome || r.OutcomeSource != tc.wantSource || !strings.Contains(r.Summary, tc.wantSummary) {
			t.Fatalf("%s: outcome=%s source=%s summary=%q", tc.agent, w.Dispatches[0].WorkOutcome, r.OutcomeSource, r.Summary)
		}
		if tc.wantArchived != "" {
			if raw, rerr := os.ReadFile(r.FinalMessagePath); rerr != nil || string(raw) != tc.wantArchived {
				t.Fatalf("%s final_message.md (%q): %q err=%v", tc.agent, r.FinalMessagePath, raw, rerr)
			}
		}
	}
}

func TestSharedWorkspaceDiffAttributionAndErrors(t *testing.T) {
	ctx := context.Background()
	outsideDir := t.TempDir()
	var mixedChanges []map[string]string
	for i := 1; i <= 35; i++ {
		mixedChanges = append(mixedChanges, map[string]string{"path": fmt.Sprintf("pkg/f_%02d.go", i)})
	}
	mixedChanges = append(mixedChanges, map[string]string{"path": filepath.Join(outsideDir, "ext.go")}, map[string]string{"path": "../out.go"})
	mixedEvent, err := json.Marshal(map[string]any{
		"type": "item.completed",
		"item": map[string]any{"id": "fc1", "type": "file_change", "changes": mixedChanges},
	})
	if err != nil {
		t.Fatal(err)
	}
	const finish = `printf '%s\n' '{"type":"item.completed","item":{"type":"agent_message","phase":"final_answer","text":"Done\nOUTCOME: done"}}' '{"type":"turn.completed"}'`
	eng, repo, brief := setupEngineTest(t,
		codexScriptDriver{
			fakeDriver: fakeDriver{id: "codex"},
			script: fmt.Sprintf(`cat >/dev/null
mkdir -p "$1/pkg" && echo "edited" > "$1/pkg/worker.go"
printf '{"type":"item.completed","item":{"id":"fc1","type":"file_change","changes":[{"path":"%%s/pkg/worker.go"},{"path":"pkg/worker.go"},{"path":%q},{"path":"../escaped.go"}]}}\n' "$1"
`, filepath.Join(outsideDir, "temp.go")) + finish,
		},
		codexScriptDriver{
			fakeDriver: fakeDriver{id: "capped_mixed"},
			script:     fmt.Sprintf("cat >/dev/null\nprintf '%%s\\n' '%s'\n%s", string(mixedEvent), finish),
		},
		codexScriptDriver{
			fakeDriver: fakeDriver{id: "failed_clean"},
			script:     `cat >/dev/null; printf '%s\n' '{"type":"item.completed","item":{"id":"fc1","type":"file_change","status":"failed","changes":[{"path":"example.txt"}]}}'; ` + finish,
		},
		codexScriptDriver{
			fakeDriver: fakeDriver{id: "failed_partial"},
			script:     `cat >/dev/null; echo "partial" > "$1/partial.txt"; printf '%s\n' '{"type":"item.completed","item":{"id":"fc1","type":"file_change","status":"failed","changes":[{"path":"partial.txt"}]}}'; ` + finish,
		},
		codexScriptDriver{fakeDriver: fakeDriver{id: "noop"}, script: "cat >/dev/null; " + finish},
		startFailDriver{fakeDriver: fakeDriver{id: "startfail"}},
	)
	run := func(agent string, mode protocol.TaskMode) *protocol.WorkerReport {
		t.Helper()
		sp, err := eng.Spawn(ctx, protocol.SpawnRequest{Agent: agent, Mode: mode, Worktree: protocol.PlacementCurrent, SpecFile: brief, Cwd: repo})
		if err != nil {
			t.Fatalf("%s spawn: %v", agent, err)
		}
		w, err := eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{sp.DispatchID}, BudgetSec: 10})
		if err != nil || !w.AllSettled || w.Dispatches[0].Report == nil {
			t.Fatalf("%s wait: %+v err=%v", agent, w, err)
		}
		return w.Dispatches[0].Report
	}

	// Failed patch on clean repo stays provider_events with empty tool_edited_files.
	if r := run("failed_clean", protocol.ModeEdit); len(r.ChangedFiles) != 0 || len(r.ToolEditedFiles) != 0 ||
		r.DiffState != protocol.DiffStateOK || r.EditEvidence != protocol.EditEvidenceProviderEvents {
		t.Fatalf("failed_clean: %+v", r)
	}
	// Failed patch leaving partial disk write degrades edit_evidence=partial.
	if r := run("failed_partial", protocol.ModeEdit); len(r.ToolEditedFiles) != 0 ||
		!slices.Contains(r.ChangedFiles, "partial.txt") || r.EditEvidence != protocol.EditEvidencePartial {
		t.Fatalf("failed_partial: %+v", r)
	}
	_ = os.Remove(filepath.Join(repo, "partial.txt"))

	// 35 in-repo + outside paths: only in-repo paths count toward the 30-item cap and total.
	if r := run("capped_mixed", protocol.ModeEdit); len(r.ToolEditedFiles) != maxReportChangedFiles || r.ToolEditedFilesTotal != 35 {
		t.Fatalf("capped_mixed: len=%d total=%d report=%+v", len(r.ToolEditedFiles), r.ToolEditedFilesTotal, r)
	}

	// Pre-existing dirty file in shared checkout is separated from tool_edited_files.
	if err := os.WriteFile(filepath.Join(repo, "preexisting.txt"), []byte("dirty\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if r := run("codex", protocol.ModeEdit); r.DiffScope != protocol.DiffScopeWorkspaceSinceTaskBase || r.DiffState != protocol.DiffStateOK ||
		!slices.Contains(r.ChangedFiles, "preexisting.txt") || !slices.Contains(r.ChangedFiles, "pkg/worker.go") ||
		!slices.Equal(r.ToolEditedFiles, []string{"pkg/worker.go"}) || r.EditEvidence != protocol.EditEvidenceProviderEvents {
		t.Fatalf("shared edit attribution: %+v", r)
	}

	// Readonly task skips workspace diff.
	if r := run("noop", protocol.ModeReadonly); r.DiffState != protocol.DiffStateSkipped || r.DiffScope != "" || r.EditEvidence != "" {
		t.Fatalf("readonly diff attribution: %+v", r)
	}

	// Workspace diff timeout sets diff_state=unavailable.
	eng.settleWorkspaceTimeout = time.Nanosecond
	if r := run("noop", protocol.ModeEdit); r.DiffState != protocol.DiffStateUnavailable || r.DiffScope != "" {
		t.Fatalf("expected diff_state=unavailable on timeout: %+v", r)
	}
	eng.settleWorkspaceTimeout = 0

	// ExecStartFailed never attaches a spurious WorkerReport.
	spFail, err := eng.Spawn(ctx, protocol.SpawnRequest{
		Agent: "startfail", Mode: protocol.ModeEdit, Worktree: protocol.PlacementCurrent,
		AllowInPlaceNoGit: true, SpecFile: brief, Cwd: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if w, _ := eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{spFail.DispatchID}, BudgetSec: 10}); w.Dispatches[0].ExecStatus != protocol.ExecStartFailed || w.Dispatches[0].Report != nil {
		t.Fatalf("expected start_failed with nil report, got %+v", w.Dispatches[0])
	}
}

func TestRuntimeDiagnosticsLiveAndSettledAndStdinTruncation(t *testing.T) {
	ctx := context.Background()
	readyFile := filepath.Join(t.TempDir(), "stderr-emitted")
	eng, repo, brief := setupEngineTest(t,
		fakeDriver{
			id: "live",
			script: fmt.Sprintf(`cat >/dev/null
printf 'line1\nline2\n' >&2
touch %q
sleep 2
echo '{"type":"msg","text":"done\nOUTCOME: done"}'`, readyFile),
		},
		fakeDriver{
			id:     "shortstdin",
			script: `echo '{"type":"msg","text":"partial"}'; exit 0`,
		},
	)

	sp, err := eng.Spawn(ctx, protocol.SpawnRequest{Agent: "live", Mode: protocol.ModeReadonly, SpecFile: brief, Cwd: repo})
	if err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if _, err := os.Stat(readyFile); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("worker did not emit stderr in time")
		}
	}
	wLive, err := eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{sp.DispatchID}, BudgetSec: 1})
	if err != nil || len(wLive.Dispatches) != 1 || wLive.Dispatches[0].ExecStatus != protocol.ExecRunning ||
		wLive.Dispatches[0].StderrLines != 2 || wLive.Dispatches[0].AwakeDurationSec == nil {
		t.Fatalf("expected live diagnostics while running: %+v err=%v", wLive.Dispatches, err)
	}
	wDone, err := eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{sp.DispatchID}, BudgetSec: 10})
	if err != nil || !wDone.AllSettled || wDone.Dispatches[0].Report == nil ||
		wDone.Dispatches[0].Report.StderrLines != 2 || wDone.Dispatches[0].Report.AwakeDurationSec == nil ||
		wDone.Dispatches[0].StderrLines != 2 || wDone.Dispatches[0].AwakeDurationSec == nil {
		t.Fatalf("expected settled diagnostics persisted in report: %+v err=%v", wDone.Dispatches[0], err)
	}

	// Stdin short-write on exit-0 without turn.completed must settle as unreported, not done.
	hugeBrief := filepath.Join(t.TempDir(), "huge.md")
	if err := os.WriteFile(hugeBrief, []byte(strings.Repeat("x", 768*1024)), 0o600); err != nil {
		t.Fatal(err)
	}
	spShort, err := eng.Spawn(ctx, protocol.SpawnRequest{Agent: "shortstdin", Mode: protocol.ModeReadonly, SpecFile: hugeBrief, Cwd: repo})
	if err != nil {
		t.Fatal(err)
	}
	wShort, err := eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{spShort.DispatchID}, BudgetSec: 10})
	if err != nil || !wShort.AllSettled || wShort.Dispatches[0].WorkOutcome != protocol.OutcomeUnreported ||
		wShort.Dispatches[0].Report == nil || !wShort.Dispatches[0].Report.OutputIncomplete {
		t.Fatalf("expected stdin short-write exit-0 to settle as unreported with output_incomplete: %+v err=%v", wShort.Dispatches[0], err)
	}
}

type pausingPrepareDriver struct {
	fakeDriver
	mu          sync.Mutex
	pauseActive bool
	entered     chan struct{}
	release     chan struct{}
}

func (d *pausingPrepareDriver) PrepareLaunch(_ context.Context, spec driver.LaunchSpec) (driver.LaunchSpec, error) {
	d.mu.Lock()
	pause := d.pauseActive
	entered, release := d.entered, d.release
	d.mu.Unlock()
	if pause {
		close(entered)
		<-release
	}
	return spec, nil
}

func TestSendInterruptIfDispatchGuard(t *testing.T) {
	ctx := context.Background()
	sessionBound := filepath.Join(t.TempDir(), "bound")
	drv := &pausingPrepareDriver{
		fakeDriver: fakeDriver{
			id: "slow",
			script: fmt.Sprintf(`cat >/dev/null
echo '{"type":"session","id":"sess-1"}'
touch %q
sleep 20`, sessionBound),
		},
	}
	eng, repo, brief := setupEngineTest(t, drv)
	sp1, err := eng.Spawn(ctx, protocol.SpawnRequest{Agent: "slow", Name: "worker", Mode: protocol.ModeReadonly, SpecFile: brief, Cwd: repo})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Stop(ctx, protocol.StopRequest{DispatchID: sp1.DispatchID})
	waitBound(t, eng, sp1.TaskID)

	// 1. Mismatched --if-dispatch rejects with active_dispatch_changed without stopping active dispatch.
	_, err = eng.Send(ctx, protocol.SendRequest{
		TaskID: sp1.TaskID, BodyFile: brief, Interrupt: true, IfDispatchID: "disp_stale",
	})
	var eb *protocol.ErrorBody
	if !errors.As(err, &eb) || eb.Code != "active_dispatch_changed" ||
		eb.Data["current_dispatch_id"] != sp1.DispatchID || !strings.Contains(strings.Join(eb.NextSteps, " "), sp1.DispatchID) {
		t.Fatalf("expected active_dispatch_changed with current dispatch %s, got %v", sp1.DispatchID, err)
	}
	if d1, _ := eng.store.GetDispatch(ctx, sp1.DispatchID); d1.ExecStatus != protocol.ExecRunning {
		t.Fatalf("mismatched --if-dispatch must not stop active dispatch, status=%s", d1.ExecStatus)
	}

	// 2. Race under lifecycle lock: caller passes matching IfDispatchID=disp1, pauses in PrepareLaunch,
	// while another Send interrupts disp1 and starts disp2. Caller must reject with active_dispatch_changed
	// and MUST NOT interrupt disp2.
	entered := make(chan struct{})
	release := make(chan struct{})
	drv.mu.Lock()
	drv.pauseActive = true
	drv.entered = entered
	drv.release = release
	drv.mu.Unlock()

	raceErrCh := make(chan error, 1)
	go func() {
		_, rerr := eng.Send(ctx, protocol.SendRequest{
			TaskID: sp1.TaskID, BodyFile: brief, Interrupt: true, IfDispatchID: sp1.DispatchID,
		})
		raceErrCh <- rerr
	}()
	<-entered
	drv.mu.Lock()
	drv.pauseActive = false
	drv.mu.Unlock()

	// Matching --if-dispatch succeeds and reports interrupted_dispatch_id=sp1.DispatchID.
	sp2, err := eng.Send(ctx, protocol.SendRequest{
		TaskID: sp1.TaskID, BodyFile: brief, Interrupt: true, IfDispatchID: sp1.DispatchID,
	})
	if err != nil || sp2.InterruptedDispatchID != sp1.DispatchID || sp2.DispatchID == sp1.DispatchID {
		t.Fatalf("matching send --interrupt --if-dispatch failed: resp=%+v err=%v", sp2, err)
	}
	defer eng.Stop(ctx, protocol.StopRequest{DispatchID: sp2.DispatchID})

	close(release)
	raceErr := <-raceErrCh
	var raceBody *protocol.ErrorBody
	if !errors.As(raceErr, &raceBody) || raceBody.Code != "active_dispatch_changed" ||
		raceBody.Data["current_dispatch_id"] != sp2.DispatchID {
		t.Fatalf("expected raced send to fail with active_dispatch_changed(%s), got %v", sp2.DispatchID, raceErr)
	}
	if d2, _ := eng.store.GetDispatch(ctx, sp2.DispatchID); d2.ExecStatus != protocol.ExecRunning {
		t.Fatalf("raced --if-dispatch must not interrupt newer dispatch %s, status=%s", sp2.DispatchID, d2.ExecStatus)
	}

	// 3. Natural completion race: if the active dispatch settles as ExecCompleted right before
	// StopDispatch runs, Send must resume without misreporting interrupted_dispatch_id.
	engDone, repoDone, briefDone := setupEngineTest(t, fakeDriver{
		id: "fast",
		script: `cat >/dev/null
echo '{"type":"session","id":"sess-done"}'
echo '{"type":"msg","text":"done\nOUTCOME: done"}'`,
	})
	spDone, err := engDone.Spawn(ctx, protocol.SpawnRequest{Agent: "fast", Mode: protocol.ModeReadonly, SpecFile: briefDone, Cwd: repoDone})
	if err != nil {
		t.Fatal(err)
	}
	wDone, _ := engDone.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{spDone.DispatchID}, BudgetSec: 10})
	if !wDone.AllSettled || wDone.Dispatches[0].ExecStatus != protocol.ExecCompleted {
		t.Fatalf("expected fast dispatch to complete: %+v", wDone)
	}
	db, err := sql.Open("sqlite", engDone.paths.DBPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`UPDATE tasks SET status = 'running', active_dispatch_id = ? WHERE id = ?`, spDone.DispatchID, spDone.TaskID); err != nil {
		t.Fatal(err)
	}
	spResume, err := engDone.Send(ctx, protocol.SendRequest{
		TaskID: spDone.TaskID, BodyFile: briefDone, Interrupt: true, IfDispatchID: spDone.DispatchID,
	})
	if err != nil {
		t.Fatalf("send after natural completion failed: %v", err)
	}
	if spResume.InterruptedDispatchID != "" || slices.Contains(spResume.Warnings, "interrupted_previous_dispatch") {
		t.Fatalf("naturally completed dispatch must not report interrupted_dispatch_id: resp=%+v", spResume)
	}
	_, _ = engDone.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{spResume.DispatchID}, BudgetSec: 10})
}

type startFailDriver struct {
	fakeDriver
}

func (d startFailDriver) BuildCommand(driver.LaunchSpec) (driver.CommandSpec, error) {
	return driver.CommandSpec{}, errors.New("simulated start failure")
}

type failingCatalogDriver struct {
	fakeDriver
	listErr error
}

func (f failingCatalogDriver) ListModels(context.Context) ([]protocol.ModelInfo, error) {
	return nil, f.listErr
}
func TestLogsLivePartialLineNotSkippedAndTerminalTailConsumedOnce(t *testing.T) {
	ctx := context.Background()
	eng, repo, _ := setupEngineTest(t)

	artDir := filepath.Join(eng.paths.DispatchesDir, "disp_live_page")
	if err := os.MkdirAll(artDir, 0o700); err != nil {
		t.Fatal(err)
	}
	task := protocol.Task{ID: "task_live_page", RepoRoot: repo, WorktreePath: repo, Status: protocol.TaskRunning, ActiveDispatchID: "disp_live_page", Mode: protocol.ModeReadonly}
	disp := protocol.Dispatch{ID: "disp_live_page", TaskID: task.ID, SeqNo: 1, ArtifactDir: artDir, ExecStatus: protocol.ExecRunning}
	if err := eng.store.CreateTaskAndDispatch(ctx, task, disp, false); err != nil {
		t.Fatal(err)
	}

	rawPath := filepath.Join(artDir, "raw.stdout.log")
	part1 := "first-line\n" + strings.Repeat("A", 65*1024)
	if err := os.WriteFile(rawPath, []byte(part1), 0o600); err != nil {
		t.Fatal(err)
	}

	// Phase 1: while running, emit only newline-terminated lines and do not advance cursor past partial line.
	p1, err := eng.Logs(ctx, protocol.LogsRequest{DispatchID: disp.ID, Raw: true, Cursor: 0, Limit: 50})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(p1.RawLines, []string{"first-line"}) || p1.NextCursor != 1 || p1.HasMore || !p1.IncompleteTail {
		t.Fatalf("phase 1: lines=%d next=%d more=%v incomplete=%v", len(p1.RawLines), p1.NextCursor, p1.HasMore, p1.IncompleteTail)
	}
	// Repeating from cursor=1 while still partial must keep cursor=1 and not emit half-line.
	p1b, err := eng.Logs(ctx, protocol.LogsRequest{DispatchID: disp.ID, Raw: true, Cursor: p1.NextCursor, Limit: 50})
	if err != nil {
		t.Fatal(err)
	}
	if len(p1b.RawLines) != 0 || p1b.NextCursor != 1 || p1b.HasMore || !p1b.IncompleteTail {
		t.Fatalf("phase 1b: lines=%d next=%d more=%v incomplete=%v", len(p1b.RawLines), p1b.NextCursor, p1b.HasMore, p1b.IncompleteTail)
	}

	// Phase 2: writer appends remainder of the >64 KiB line + newline + an unterminated final line.
	part2 := strings.Repeat("B", 10*1024) + "\nfinal-no-newline"
	f, err := os.OpenFile(rawPath, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(part2); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	_ = f.Close()

	wantBig := strings.Repeat("A", 65*1024) + strings.Repeat("B", 10*1024)
	p2, err := eng.Logs(ctx, protocol.LogsRequest{DispatchID: disp.ID, Raw: true, Cursor: p1.NextCursor, Limit: 50})
	if err != nil {
		t.Fatal(err)
	}
	if len(p2.RawLines) != 1 || p2.RawLines[0] != wantBig || p2.NextCursor != 2 || p2.HasMore || !p2.IncompleteTail {
		t.Fatalf("phase 2: len=%d match=%v next=%d more=%v incomplete=%v", len(p2.RawLines), len(p2.RawLines) == 1 && p2.RawLines[0] == wantBig, p2.NextCursor, p2.HasMore, p2.IncompleteTail)
	}

	// Phase 3: once dispatch is terminal, consume final non-newline-terminated line exactly once.
	if _, err := eng.store.SettleDispatch(ctx, disp.ID, protocol.ExecCompleted, nil, nil, "", "", "", 0); err != nil {
		t.Fatal(err)
	}
	p3, err := eng.Logs(ctx, protocol.LogsRequest{DispatchID: disp.ID, Raw: true, Cursor: p2.NextCursor, Limit: 50})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(p3.RawLines, []string{"final-no-newline"}) || p3.NextCursor != 3 || p3.HasMore || p3.IncompleteTail {
		t.Fatalf("phase 3: lines=%q next=%d more=%v incomplete=%v", p3.RawLines, p3.NextCursor, p3.HasMore, p3.IncompleteTail)
	}
	p4, err := eng.Logs(ctx, protocol.LogsRequest{DispatchID: disp.ID, Raw: true, Cursor: p3.NextCursor, Limit: 50})
	if err != nil {
		t.Fatal(err)
	}
	if len(p4.RawLines) != 0 || p4.NextCursor != 3 || p4.HasMore {
		t.Fatalf("phase 4 should be empty at EOF: lines=%q next=%d more=%v", p4.RawLines, p4.NextCursor, p4.HasMore)
	}
}

func setupCompletedLogDispatch(t *testing.T) (*Engine, protocol.Dispatch) {
	t.Helper()
	ctx := context.Background()
	eng, repo, _ := setupEngineTest(t)
	task := protocol.Task{ID: "task_large", RepoRoot: repo, WorktreePath: repo, Status: protocol.TaskDormant}
	disp := protocol.Dispatch{ID: "disp_large", TaskID: task.ID, SeqNo: 1, ArtifactDir: t.TempDir(), ExecStatus: protocol.ExecCompleted}
	if err := eng.store.CreateTaskAndDispatch(ctx, task, disp, false); err != nil {
		t.Fatal(err)
	}
	return eng, disp
}

func TestReplayLogsBatchesFullEvents(t *testing.T) {
	eng, disp := setupCompletedLogDispatch(t)
	f, err := os.Create(filepath.Join(disp.ArtifactDir, "events.ndjson"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	enc := json.NewEncoder(f)
	sizes := []int{replayLogsPageMaxBytes + 1, replayLogsPageMaxBytes / 2, replayLogsPageMaxBytes / 2, 10}
	for i, size := range sizes {
		if err := enc.Encode(protocol.NormalizedEvent{Seq: int64(i + 1), Kind: protocol.EventMessage, Text: strings.Repeat("x", size)}); err != nil {
			t.Fatal(err)
		}
	}
	req := protocol.LogsRequest{DispatchID: disp.ID, Limit: 200}
	for _, next := range []int64{1, 2, 4} {
		page, _, err := eng.ReplayLogs(context.Background(), req)
		if err != nil || page.NextCursor != next || page.HasMore != (next < int64(len(sizes))) ||
			page.PreviewTruncated || page.MalformedLines != 0 || int64(len(page.Events)) != next-req.Cursor {
			t.Fatalf("cursor=%d next=%d count=%d more=%v err=%v", req.Cursor, page.NextCursor, len(page.Events), page.HasMore, err)
		}
		for i, ev := range page.Events {
			index := int(req.Cursor) + i
			if ev.Seq != int64(index+1) || ev.Truncated || len(ev.Text) != sizes[index] {
				t.Fatalf("event %d: seq=%d truncated=%v size=%d", index, ev.Seq, ev.Truncated, len(ev.Text))
			}
		}
		req.Cursor = page.NextCursor
	}
}

func TestLogsCodexMessageNearStdoutLimit(t *testing.T) {
	ctx := context.Background()
	eng, disp := setupCompletedLogDispatch(t)
	dir := t.TempDir()
	binary := filepath.Join(dir, "fake-codex")
	if err := os.WriteFile(binary, []byte("#!/bin/sh\nexec cat message.json\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	const stdoutLimit = supervisor.MaxStdoutLineBytes
	text := strings.Repeat("a", stdoutLimit-80)
	raw := `{"type":"item.completed","item":{"type":"agent_message","text":"` + text + `"}}` + "\n"
	if len(raw) > stdoutLimit {
		t.Fatalf("fixture exceeds stdout limit: %d", len(raw))
	}
	if err := os.WriteFile(filepath.Join(dir, "message.json"), []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}
	res := supervisor.Run(ctx, supervisor.RunParams{
		ArtifactDir: disp.ArtifactDir, WorkDir: dir, Driver: driver.CodexDriver{Binary: binary},
		LaunchSpec: driver.LaunchSpec{Sandbox: protocol.SandboxReadonly},
	})
	if res.ExecStatus != protocol.ExecCompleted || res.SkippedOversizedStdout || res.LastMessage != text {
		t.Fatalf("status=%s skipped=%v message bytes=%d", res.ExecStatus, res.SkippedOversizedStdout, len(res.LastMessage))
	}
	info, err := os.Stat(filepath.Join(disp.ArtifactDir, "events.ndjson"))
	if err != nil || info.Size()-1 <= stdoutLimit {
		t.Fatalf("expected normalized payload larger than stdout limit: info=%v err=%v", info, err)
	}
	req := protocol.LogsRequest{DispatchID: disp.ID}
	replay, _, err := eng.ReplayLogs(ctx, req)
	if err != nil || replay.MalformedLines != 0 || len(replay.Events) != 1 || replay.Events[0].Truncated || replay.Events[0].Text != text {
		t.Fatalf("replay: malformed=%d events=%d err=%v", replay.MalformedLines, len(replay.Events), err)
	}
	page, err := eng.Logs(ctx, req)
	if err != nil || page.MalformedLines != 0 || len(page.Events) != 1 || !page.PreviewTruncated ||
		!page.Events[0].Truncated || encodedJSONSize(page.Events) > defaultLogsPageMaxBytes {
		t.Fatalf("preview: malformed=%d events=%d err=%v", page.MalformedLines, len(page.Events), err)
	}
}

func TestLogsOversizedMetadataAndRawLines(t *testing.T) {
	ctx := context.Background()
	eng, disp := setupCompletedLogDispatch(t)
	ev := protocol.NormalizedEvent{Seq: 1, Timestamp: 42, Kind: protocol.EventToolCall, ToolID: strings.Repeat("x", 96<<10)}
	data, err := json.Marshal(ev)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(disp.ArtifactDir, "events.ndjson"), append(data, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	page, err := eng.Logs(ctx, protocol.LogsRequest{DispatchID: disp.ID})
	if err != nil || !page.PreviewTruncated || page.NextCursor != 1 || len(page.Events) != 1 ||
		!page.Events[0].Truncated || page.Events[0].ToolID != "" || page.Events[0].Seq != ev.Seq ||
		page.Events[0].Timestamp != ev.Timestamp || page.Events[0].Kind != ev.Kind || encodedJSONSize(page.Events) > defaultLogsPageMaxBytes {
		t.Fatalf("metadata preview: size=%d cursor=%d err=%v", encodedJSONSize(page.Events), page.NextCursor, err)
	}

	large := strings.Repeat("\u754c", maxRawLogLineBytes/3+100)
	contents := "first\n" + large + "\nafter\n"
	for _, name := range []string{"raw.stdout.log", "raw.stderr.log"} {
		path := filepath.Join(disp.ArtifactDir, name)
		if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
			t.Fatal(err)
		}
		req := protocol.LogsRequest{DispatchID: disp.ID, Raw: name == "raw.stdout.log", Stderr: name == "raw.stderr.log"}
		first, err := eng.Logs(ctx, req)
		if err != nil || !slices.Equal(first.RawLines, []string{"first"}) || first.NextCursor != 1 || !first.HasMore || first.PreviewTruncated {
			t.Fatalf("%s: first page cursor=%d err=%v", name, first.NextCursor, err)
		}
		req.Cursor = first.NextCursor
		second, err := eng.Logs(ctx, req)
		if err != nil || !second.PreviewTruncated || len(second.RawLines) != 1 || second.NextCursor != 2 || !second.HasMore {
			t.Fatalf("%s: second page cursor=%d err=%v", name, second.NextCursor, err)
		}
		line := second.RawLines[0]
		if len(line) > maxRawLogLineBytes || !utf8.ValidString(line) || !strings.HasSuffix(line, rawLogPreviewNotice) ||
			!strings.HasPrefix(large, strings.TrimSuffix(line, rawLogPreviewNotice)) {
			t.Fatalf("%s: invalid preview, size=%d", name, len(line))
		}
		req.Cursor = second.NextCursor
		last, err := eng.Logs(ctx, req)
		if err != nil || !slices.Equal(last.RawLines, []string{"after"}) || last.NextCursor != 3 || last.HasMore || last.PreviewTruncated {
			t.Fatalf("%s: skipped history cursor=%d err=%v", name, last.NextCursor, err)
		}
		if data, err := os.ReadFile(path); err != nil || string(data) != contents {
			t.Fatalf("%s archive changed: %v", name, err)
		}
	}
}

func TestReadLogPageStopsAtEventBudget(t *testing.T) {
	data, err := json.Marshal(protocol.NormalizedEvent{Kind: protocol.EventMessage, Text: strings.Repeat("x", 36<<10)})
	if err != nil {
		t.Fatal(err)
	}
	src := io.MultiReader(strings.NewReader(strings.Repeat(string(data)+"\n", 2)), iotest.ErrReader(errors.New("read beyond page")))
	var page protocol.LogsResponse
	if err := readLogPage(src, protocol.LogsRequest{Limit: 200}, false, defaultLogsPageMaxBytes, true, &page); err != nil ||
		len(page.Events) != 1 || page.NextCursor != 1 || !page.HasMore || page.IncompleteTail {
		t.Fatalf("early stop: events=%d cursor=%d more=%v err=%v", len(page.Events), page.NextCursor, page.HasMore, err)
	}
}

func TestReadLogPageAccountsForUTF8Replacement(t *testing.T) {
	// Both lines fit separately. Replacing the invalid byte puts the pair over budget.
	first := strings.Repeat("a", maxRawLogsPageBytes-2)
	input := first + "\n\xffx\n"
	req := protocol.LogsRequest{Stderr: true, Limit: 2}
	var page protocol.LogsResponse
	if err := readLogPage(strings.NewReader(input), req, true, defaultLogsPageMaxBytes, true, &page); err != nil ||
		!slices.Equal(page.RawLines, []string{first}) || page.NextCursor != 1 || !page.HasMore || page.PreviewTruncated {
		t.Fatalf("first page: cursor=%d more=%v truncated=%v err=%v", page.NextCursor, page.HasMore, page.PreviewTruncated, err)
	}
	page = protocol.LogsResponse{NextCursor: page.NextCursor}
	if err := readLogPage(strings.NewReader(input), req, true, defaultLogsPageMaxBytes, true, &page); err != nil ||
		!slices.Equal(page.RawLines, []string{"\uFFFDx"}) || page.NextCursor != 2 || page.HasMore || page.PreviewTruncated {
		t.Fatalf("second page: cursor=%d more=%v truncated=%v err=%v", page.NextCursor, page.HasMore, page.PreviewTruncated, err)
	}
}

func TestReadLogPageOversizedWritableTail(t *testing.T) {
	input := strings.Repeat("x", maxRawLogLineBytes+1)
	for _, cursor := range []int64{0, 1} {
		page := protocol.LogsResponse{NextCursor: cursor}
		err := readLogPage(strings.NewReader(input), protocol.LogsRequest{Raw: true, Limit: 1}, false, defaultLogsPageMaxBytes, true, &page)
		if err != nil || page.IncompleteTail != (cursor == 0) || page.NextCursor != cursor || page.HasMore || page.PreviewTruncated || len(page.RawLines) != 0 {
			t.Fatalf("cursor=%d incomplete=%v next=%d err=%v", cursor, page.IncompleteTail, page.NextCursor, err)
		}
	}
}

func TestTruncateLogEventForBudgetEscapedText(t *testing.T) {
	const chunk = "\"\\\n\u754c"
	ev := protocol.NormalizedEvent{Kind: protocol.EventMessage, Text: strings.Repeat(chunk, 100)}
	base := protocol.NormalizedEvent{Kind: ev.Kind, Truncated: true}
	withMetadata := ev
	withMetadata.ProviderSessionID = strings.Repeat("s", 100)
	if got := truncateLogEventForBudget(withMetadata, encodedJSONSize(base)); !reflect.DeepEqual(got, base) {
		t.Fatalf("expected minimal preview when metadata exceeds budget, got %+v", got)
	}
	for _, tc := range []struct {
		name  string
		want  string
		spare int
	}{
		{"empty", "", 0},
		{"split_rune_without_notice", chunk[:3], 2},
		{"escaped_without_notice", strings.Repeat(chunk, 8), 1},
		{"notice_only", logEventPreviewNotice, 0},
		{"split_rune_with_notice", chunk[:3] + logEventPreviewNotice, 2},
		{"escaped_with_notice", chunk + logEventPreviewNotice, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := base
			want.Text = tc.want
			budget := encodedJSONSize(want) + tc.spare
			got := truncateLogEventForBudget(ev, budget)
			if size := encodedJSONSize(got); size > budget || !utf8.ValidString(got.Text) || !got.Truncated || got.Text != tc.want {
				t.Fatalf("size=%d budget=%d truncated=%v text=%q, want %q", size, budget, got.Truncated, got.Text, tc.want)
			}
		})
	}
}

func TestLogsMalformedNDJSONPageByteBudgetAndStderr(t *testing.T) {
	ctx := context.Background()
	eng, repo, _ := setupEngineTest(t)

	artDir := filepath.Join(eng.paths.DispatchesDir, "disp_budget")
	if err := os.MkdirAll(artDir, 0o700); err != nil {
		t.Fatal(err)
	}
	task := protocol.Task{ID: "task_budget", RepoRoot: repo, WorktreePath: repo, Status: protocol.TaskDormant, Mode: protocol.ModeReadonly}
	disp := protocol.Dispatch{ID: "disp_budget", TaskID: task.ID, SeqNo: 1, ArtifactDir: artDir, ExecStatus: protocol.ExecCompleted}
	if err := eng.store.CreateTaskAndDispatch(ctx, task, disp, false); err != nil {
		t.Fatal(err)
	}

	ev1, _ := json.Marshal(protocol.NormalizedEvent{Seq: 1, Timestamp: 10, Kind: protocol.EventMessage, Text: strings.Repeat("a", 35*1024)})
	ev2, _ := json.Marshal(protocol.NormalizedEvent{Seq: 2, Timestamp: 11, Kind: protocol.EventMessage, Text: strings.Repeat("b", 35*1024)})
	ev3, _ := json.Marshal(protocol.NormalizedEvent{Seq: 3, Timestamp: 12, Kind: protocol.EventMessage, Text: strings.Repeat("中", 30*1024)}) // 90 KiB
	eventsContent := "{corrupt json\n" + string(ev1) + "\n" + string(ev2) + "\n" + string(ev3) + "\n"
	eventsPath := filepath.Join(artDir, "events.ndjson")
	if err := os.WriteFile(eventsPath, []byte(eventsContent), 0o600); err != nil {
		t.Fatal(err)
	}

	p1, err := eng.Logs(ctx, protocol.LogsRequest{DispatchID: disp.ID, Cursor: 0, Limit: 50})
	if err != nil {
		t.Fatal(err)
	}
	if p1.MalformedLines != 1 || len(p1.Events) != 1 || p1.Events[0].Seq != 1 || p1.NextCursor != 2 || !p1.HasMore || p1.PreviewTruncated {
		t.Fatalf("page 1 unexpected: malformed=%d events=%d next=%d more=%v trunc=%v", p1.MalformedLines, len(p1.Events), p1.NextCursor, p1.HasMore, p1.PreviewTruncated)
	}

	p2, err := eng.Logs(ctx, protocol.LogsRequest{DispatchID: disp.ID, Cursor: p1.NextCursor, Limit: 50})
	if err != nil {
		t.Fatal(err)
	}
	if p2.MalformedLines != 0 || len(p2.Events) != 1 || p2.Events[0].Seq != 2 || p2.NextCursor != 3 || !p2.HasMore || p2.PreviewTruncated {
		t.Fatalf("page 2 unexpected: malformed=%d events=%d next=%d more=%v trunc=%v", p2.MalformedLines, len(p2.Events), p2.NextCursor, p2.HasMore, p2.PreviewTruncated)
	}

	p3, err := eng.Logs(ctx, protocol.LogsRequest{DispatchID: disp.ID, Cursor: p2.NextCursor, Limit: 50})
	if err != nil {
		t.Fatal(err)
	}
	if len(p3.Events) != 1 || p3.Events[0].Seq != 3 || p3.NextCursor != 4 || p3.HasMore || !p3.PreviewTruncated || !p3.Events[0].Truncated {
		t.Fatalf("page 3 unexpected: events=%d next=%d more=%v trunc=%v", len(p3.Events), p3.NextCursor, p3.HasMore, p3.PreviewTruncated)
	}
	if !utf8.ValidString(p3.Events[0].Text) || encodedJSONSize(p3.Events) > defaultLogsPageMaxBytes {
		t.Fatalf("page 3 event invalid utf8 or exceeded budget: valid=%v size=%d", utf8.ValidString(p3.Events[0].Text), encodedJSONSize(p3.Events))
	}
	onDisk, err := os.ReadFile(eventsPath)
	if err != nil || string(onDisk) != eventsContent {
		t.Fatal("events.ndjson on disk was modified")
	}

	if _, err := eng.Logs(ctx, protocol.LogsRequest{DispatchID: disp.ID, Raw: true, Stderr: true}); !isErrorCode(err, "invalid_argument") {
		t.Fatalf("expected invalid_argument for raw+stderr, got %v", err)
	}
	missingStderr, err := eng.Logs(ctx, protocol.LogsRequest{DispatchID: disp.ID, Stderr: true})
	if err != nil || len(missingStderr.RawLines) != 0 || missingStderr.Note == "" {
		t.Fatalf("expected missing stderr note, got %+v err=%v", missingStderr, err)
	}
	if err := os.WriteFile(filepath.Join(artDir, "raw.stderr.log"), []byte("err1\nerr2\nerr3\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	s1, err := eng.Logs(ctx, protocol.LogsRequest{DispatchID: disp.ID, Stderr: true, Cursor: 0, Limit: 2})
	if err != nil || !slices.Equal(s1.RawLines, []string{"err1", "err2"}) || s1.NextCursor != 2 || !s1.HasMore {
		t.Fatalf("stderr page 1 unexpected: %+v err=%v", s1, err)
	}
	s2, err := eng.Logs(ctx, protocol.LogsRequest{DispatchID: disp.ID, Stderr: true, Cursor: s1.NextCursor, Limit: 2})
	if err != nil || !slices.Equal(s2.RawLines, []string{"err3"}) || s2.NextCursor != 3 || s2.HasMore {
		t.Fatalf("stderr page 2 unexpected: %+v err=%v", s2, err)
	}
}

func TestBoundedRecentActionsQuestionAndCompactPS(t *testing.T) {
	ctx := context.Background()
	const script = `cat >/dev/null
python3 - <<'PY'
import json
print(json.dumps({"type":"tool","id":"t0","phase":"started","text":"bash: " + "a"*55000}), flush=True)
for i in range(1, 6):
    print(json.dumps({"type":"tool","id":f"t{i}","phase":"started","text":f"cmd{i}:\n\t" + "中"*120}), flush=True)
print(json.dumps({"type":"session","id":"sess-bounded"}), flush=True)
PY
while [ ! -f "$FORKEEP_HOME/finish" ]; do sleep 0.02; done
python3 - <<'PY'
import json
q = "请确认配置项：" + "问"*400
print(json.dumps({"type":"msg","text":"Short summary\nOUTCOME: needs_clarification\nQUESTION: " + q}), flush=True)
PY`
	eng, repo, brief := setupEngineTest(t, fakeDriver{id: "fake", script: script})
	sp, err := eng.Spawn(ctx, protocol.SpawnRequest{Agent: "fake", Cwd: repo, SpecFile: brief})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Stop(ctx, protocol.StopRequest{DispatchID: sp.DispatchID})
	waitBound(t, eng, sp.TaskID)

	ps, err := eng.PS(ctx, repo, true, false, protocol.DefaultPSLimit)
	if err != nil || len(ps.Tasks) != 1 {
		t.Fatalf("ps: %+v err=%v", ps, err)
	}
	wRunning, err := eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{sp.DispatchID}, BudgetSec: 1})
	if err != nil || len(wRunning.Dispatches) != 1 {
		t.Fatalf("wait running: %+v err=%v", wRunning, err)
	}
	for label, actions := range map[string][]string{"ps": ps.Tasks[0].RecentActions, "wait": wRunning.Dispatches[0].RecentActions} {
		if len(actions) == 0 || len(actions) > maxRecentActions {
			t.Fatalf("%s recent_actions count = %d", label, len(actions))
		}
		serialized, _ := json.Marshal(actions)
		if len(serialized) > maxRecentActionsTotalByte {
			t.Fatalf("%s recent_actions serialized size %d > %d", label, len(serialized), maxRecentActionsTotalByte)
		}
		for _, a := range actions {
			if len(a) > maxRecentActionBytes || !utf8.ValidString(a) || strings.ContainsAny(a, "\n\t") {
				t.Fatalf("%s action violated cap/utf8/whitespace: len=%d valid=%v %q", label, len(a), utf8.ValidString(a), a)
			}
		}
		if !strings.HasPrefix(actions[len(actions)-1], "cmd5:") {
			t.Fatalf("%s expected latest action cmd5 last, got %v", label, actions)
		}
	}

	if err := os.WriteFile(filepath.Join(eng.paths.DataDir, "finish"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	wDone, err := eng.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{sp.DispatchID}, BudgetSec: 10})
	if err != nil || !wDone.AllSettled || len(wDone.Dispatches) != 1 {
		t.Fatalf("wait settled: %+v err=%v", wDone, err)
	}
	rep := wDone.Dispatches[0].Report
	if rep == nil || rep.Outcome != protocol.OutcomeNeedsClarification {
		t.Fatalf("unexpected report: %+v", rep)
	}
	if len(rep.Question) > supervisor.MaxQuestionBytes || !utf8.ValidString(rep.Question) || !strings.Contains(rep.Question, "final_message_path") {
		t.Fatalf("question not capped cleanly: len=%d valid=%v q=%q", len(rep.Question), utf8.ValidString(rep.Question), rep.Question)
	}
	if rep.FinalMessagePath == "" {
		t.Fatal("expected final_message_path when question is truncated")
	}
	fullMsg, err := os.ReadFile(rep.FinalMessagePath)
	if err != nil || !strings.Contains(string(fullMsg), strings.Repeat("问", 400)) {
		t.Fatalf("expected full untruncated question in final_message.md, err=%v len=%d", err, len(fullMsg))
	}

	// Compact PS (verbose=false) must not decode report_json even if corrupted on disk.
	db, err := sql.Open("sqlite", eng.paths.DBPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.ExecContext(ctx, "UPDATE dispatches SET report_json = '{corrupt' WHERE id = ?", sp.DispatchID); err != nil {
		t.Fatal(err)
	}
	psCompact, err := eng.PS(ctx, repo, false, false, protocol.DefaultPSLimit)
	if err != nil || len(psCompact.Tasks) != 1 || psCompact.Tasks[0].LatestDispatch == nil || psCompact.Tasks[0].LatestDispatch.Report != nil {
		t.Fatalf("compact PS should skip report_json decode: %+v err=%v", psCompact, err)
	}
	if _, err := eng.PS(ctx, repo, false, true, protocol.DefaultPSLimit); err == nil {
		t.Fatal("verbose PS expected to decode corrupted report_json and fail")
	}
}

func TestStopUnconfirmedReturnsRecoveryNextSteps(t *testing.T) {
	lifeCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	eng, repo, _ := setupEngineTest(t)
	if err := eng.ReconcileOnStartup(lifeCtx); err != nil {
		t.Fatal(err)
	}

	task := protocol.Task{ID: "task_unconf", RepoRoot: repo, WorktreePath: repo, Status: protocol.TaskRunning, ActiveDispatchID: "disp_unconf", Mode: protocol.ModeReadonly}
	// Already marked stopped with a live PID (our own test process, which !stopped branch never signals):
	// Stop must return Confirmed=false and actionable recovery NextSteps.
	disp := protocol.Dispatch{ID: "disp_unconf", TaskID: task.ID, SeqNo: 1, PID: os.Getpid(), ExecStatus: protocol.ExecStopped}
	if err := eng.store.CreateTaskAndDispatch(lifeCtx, task, disp, false); err != nil {
		t.Fatal(err)
	}
	res, err := eng.Stop(lifeCtx, protocol.StopRequest{DispatchID: disp.ID})
	if err != nil {
		t.Fatal(err)
	}
	if res.Confirmed || len(res.NextSteps) != 2 || !strings.Contains(res.NextSteps[0], task.ID) ||
		!strings.Contains(res.NextSteps[1], "forkeep stop "+disp.ID) || !strings.Contains(res.NextSteps[1], "verify process identity") {
		t.Fatalf("expected unconfirmed stop with recovery next_steps, got %+v", res)
	}
}

func awaitCondition(t *testing.T, ready func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !ready() {
		if time.Now().After(deadline) {
			t.Fatal("condition timed out")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestPendingExitLease(t *testing.T) {
	ctx := context.Background()
	e, repo, brief := setupEngineTest(t, fakeDriver{id: "quick", script: `cat >/dev/null; echo '{"type":"msg","text":"ok\nOUTCOME: done"}'`})
	e.cleanupGroup = func(int) bool { return false }
	gone := make(chan struct{})
	e.processGone = func(pid, group int) bool {
		select {
		case <-gone:
			return pid > 0 && group > 0
		default:
			return false
		}
	}
	req := protocol.SpawnRequest{Agent: "quick", Cwd: repo, SpecFile: brief, Mode: protocol.ModeEdit, Worktree: protocol.PlacementCurrent}
	sp, err := e.Spawn(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	w, err := e.Wait(ctx, protocol.WaitRequest{DispatchIDs: []string{sp.DispatchID}, BudgetSec: 5})
	if err != nil || len(w.Dispatches) != 1 || !w.Dispatches[0].CleanupPending || w.Dispatches[0].ExecStatus != protocol.ExecCompleted || w.Dispatches[0].Report == nil || !strings.Contains(strings.Join(w.NextSteps, " "), "pending") {
		t.Fatalf("%+v %v", w, err)
	}
	ps, err := e.PS(ctx, "", true, false, 10)
	if err != nil || len(ps.Tasks) != 1 || !ps.Tasks[0].CleanupPending {
		t.Fatalf("%+v %v", ps, err)
	}
	if _, err := e.Spawn(ctx, req); !isErrorCode(err, "workspace_busy") {
		t.Fatalf("overlap: %v", err)
	}
	req.AllowSharedEdit = true
	if _, err := e.Spawn(ctx, req); !isErrorCode(err, "workspace_busy") {
		t.Fatalf("shared overlap: %v", err)
	}
	close(gone)
	awaitCondition(t, func() bool {
		task, _ := e.store.GetTask(ctx, sp.TaskID)
		return task.Status == protocol.TaskDormant && task.ActiveDispatchID == ""
	})
}

func TestStopBeforeProcessPersistence(t *testing.T) {
	ctx := context.Background()
	e, repo, brief := setupEngineTest(t, fakeDriver{id: "slow", script: "exec sleep 30"})
	entered, release := make(chan struct{}), make(chan struct{})
	e.beforePersist = func() { close(entered); <-release }
	e.cleanupGroup = func(int) bool { return false }
	seen := make(chan [2]int, 1)
	e.processGone = func(pid, pgid int) bool { seen <- [2]int{pid, pgid}; return true }
	sp, err := e.Spawn(ctx, protocol.SpawnRequest{Agent: "slow", Cwd: repo, SpecFile: brief, Mode: protocol.ModeEdit, Worktree: protocol.PlacementCurrent})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("start timeout")
	}
	done := make(chan error, 1)
	go func() { _, err := e.Stop(ctx, protocol.StopRequest{DispatchID: sp.DispatchID}); done <- err }()
	awaitCondition(t, func() bool {
		d, _ := e.store.GetDispatch(ctx, sp.DispatchID)
		return d.ExecStatus == protocol.ExecStopped && d.PID == 0
	})
	task, _ := e.store.GetTask(ctx, sp.TaskID)
	if task.ActiveDispatchID != sp.DispatchID {
		t.Error("early release")
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	d, err := e.store.GetDispatch(ctx, sp.DispatchID)
	if err != nil || d.PID <= 0 || d.PGID <= 0 || !supervisor.ProcessGone(d.PID, d.PGID) {
		t.Fatalf("%+v %v", d, err)
	}
	select {
	case ids := <-seen:
		if ids != [2]int{d.PID, d.PGID} {
			t.Fatalf("watcher checked %v", ids)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("missing orphan check")
	}
	awaitCondition(t, func() bool { task, _ := e.store.GetTask(ctx, sp.TaskID); return task.Status == protocol.TaskDormant })
}

func TestSetupReservationAndRollback(t *testing.T) {
	ctx := context.Background()
	e, repo, brief := setupEngineTest(t, fakeDriver{id: "fake"})
	gate := filepath.Join(t.TempDir(), "gate")
	t.Setenv("GATE", gate)
	done := make(chan error, 1)
	req := protocol.SpawnRequest{Agent: "fake", Cwd: repo, SpecFile: brief, Mode: protocol.ModeEdit, SetupCmd: `ln -s "$PWD" "$GATE"; while [ ! -f "$GATE.go" ];do sleep .02; done; exit 1`}
	go func() { _, err := e.Spawn(ctx, req); done <- err }()
	awaitCondition(t, func() bool { _, err := os.Readlink(gate); return err == nil })
	path, _ := os.Readlink(gate)
	for _, dir := range []string{gate, path} {
		for _, mode := range []protocol.TaskMode{protocol.ModeReadonly, protocol.ModeEdit} {
			other := protocol.SpawnRequest{Agent: "fake", Cwd: dir, SpecFile: brief, Mode: mode, Worktree: protocol.PlacementCurrent}
			if _, err := e.Spawn(ctx, other); !isErrorCode(err, "workspace_busy") {
				t.Errorf("%s %s: %v", mode, dir, err)
			}
			other.BaseRef = "HEAD"
			if _, err := e.Spawn(ctx, other); !isErrorCode(err, "invalid_argument") {
				t.Errorf("base ref: %v", err)
			}
		}
	}
	// Simulate an existing owner discovered during rollback.
	if err := e.store.CreateTaskAndDispatch(ctx, protocol.Task{ID: "owner", Status: protocol.TaskRunning, ActiveDispatchID: "live", WorktreePath: path}, protocol.Dispatch{ID: "live", TaskID: "owner", ExecStatus: protocol.ExecRunning}, false); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(path, "keep")
	if err := os.WriteFile(file, []byte("mine"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(gate+".go", nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err == nil || !strings.Contains(err.Error(), path) {
		t.Fatalf("setup: %v", err)
	}
	if b, err := os.ReadFile(file); err != nil || string(b) != "mine" {
		t.Fatalf("lost file: %v", err)
	}
}

func gitFixture(t *testing.T, script string) {
	t.Helper()
	real, err := exec.LookPath("git")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	t.Setenv("REAL_GIT", real)
	if err := os.WriteFile(filepath.Join(dir, "git"), []byte("#!/bin/sh\n"+script+"\nexec \"$REAL_GIT\" \"$@\"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
}

func TestGCConcurrentStopAndTTL(t *testing.T) {
	ctx := context.Background()
	e, task := setupWorktreeGC(t, protocol.TaskDormant)
	e.registry = driver.NewRegistry(fakeDriver{id: "slow", script: `cat >/dev/null; echo '{"type":"session","id":"running"}'; exec sleep 30`})
	brief := filepath.Join(t.TempDir(), "brief")
	if err := os.WriteFile(brief, []byte("check"), 0600); err != nil {
		t.Fatal(err)
	}
	gate := filepath.Join(t.TempDir(), "gate")
	t.Setenv("GATE", gate)
	t.Setenv("BLOCK_DIR", task.WorktreePath)
	gitFixture(t, `if [ "$PWD" = "$BLOCK_DIR" ] && [ "$1" = status ];then touch "$GATE";while [ ! -f "$GATE.go" ];do sleep .02;done;fi`)
	sp, err := e.Spawn(ctx, protocol.SpawnRequest{Agent: "slow", Cwd: initTestRepo(t), SpecFile: brief, Mode: protocol.ModeReadonly})
	if err != nil {
		t.Fatal(err)
	}
	waitBound(t, e, sp.TaskID)
	done := make(chan protocol.GCResponse, 1)
	go func() { res, _ := e.GC(ctx, protocol.GCRequest{}); done <- res }()
	awaitCondition(t, func() bool { _, err := os.Stat(gate); return err == nil })
	stopped := make(chan error, 1)
	go func() { _, err := e.Stop(ctx, protocol.StopRequest{DispatchID: sp.DispatchID}); stopped <- err }()
	select {
	case err := <-stopped:
		if err != nil {
			t.Error(err)
		}
	case <-time.After(3 * time.Second):
		t.Error("GC blocked stop")
	}
	seedDormantTask(t, e, protocol.Task{ID: "recent", WorktreePath: task.WorktreePath, Placement: protocol.PlacementCurrent, UpdatedAt: time.Now().Unix()})
	if err := os.WriteFile(gate+".go", nil, 0600); err != nil {
		t.Fatal(err)
	}
	if res := <-done; len(res.Items) != 1 || res.Items[0].Action != "retained_active" {
		t.Fatalf("%+v", res)
	}
}

func TestGCBranchTipChanged(t *testing.T) {
	e, task := setupWorktreeGC(t, protocol.TaskDormant)
	cmd := exec.Command("git", "-C", task.RepoRoot, "commit", "--allow-empty", "-m", "next")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%s %v", out, err)
	}
	t.Setenv("TASK_REF", "refs/heads/"+task.BranchName)
	gitFixture(t, `if [ "$1" = update-ref ] && [ "$2" = --stdin ];then "$REAL_GIT" update-ref "$TASK_REF" HEAD || exit 2;fi`)
	res, err := e.GC(context.Background(), protocol.GCRequest{})
	if err != nil || len(res.Items) != 1 || res.Items[0].Action != "partial_cleanup" {
		t.Fatalf("%+v %v", res, err)
	}
	if err := exec.Command("git", "-C", task.RepoRoot, "rev-parse", "--verify", task.BranchName).Run(); err != nil {
		t.Fatal(err)
	}
}

func TestGCIgnoredLocal(t *testing.T) {
	e, task := setupWorktreeGC(t, protocol.TaskDormant)
	for path, data := range map[string]string{filepath.Join(task.RepoRoot, ".git/info/exclude"): ".env*\n", filepath.Join(task.WorktreePath, ".env.local"): "secret-value"} {
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	res, err := e.GC(context.Background(), protocol.GCRequest{})
	if err != nil || len(res.Items) != 1 || !strings.Contains(res.Items[0].Reason, "ignored_local_files") || strings.Contains(res.Items[0].Reason, "secret-value") {
		t.Fatalf("%+v %v", res, err)
	}
	req := protocol.CloseRequest{TaskID: task.ID, CleanupWorktree: true}
	if _, err := e.CloseTask(context.Background(), req); err == nil {
		t.Fatal("removed ignored file")
	}
	req.DiscardChanges = true
	if _, err := e.CloseTask(context.Background(), req); err != nil {
		t.Fatal(err)
	}
}

func TestGCIgnoredFilesUnverifiable(t *testing.T) {
	e, task := setupWorktreeGC(t, protocol.TaskDormant)
	if err := os.WriteFile(filepath.Join(task.RepoRoot, ".git/info/exclude"), []byte(".env\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(task.WorktreePath, ".env"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	gitFixture(t, `if [ "$1" = ls-files ]; then exit 2; fi`)
	res, err := e.GC(context.Background(), protocol.GCRequest{})
	if err != nil || len(res.Items) != 1 || res.Items[0].Reason != "ignored_files_unverifiable" || res.Items[0].Action != "retained_dirty" {
		t.Fatalf("%+v %v", res, err)
	}
}

func TestGCReplacementDuringLookup(t *testing.T) {
	e, task := setupWorktreeGC(t, protocol.TaskDormant)
	t.Setenv("WT", task.WorktreePath)
	t.Setenv("FIRST", filepath.Join(t.TempDir(), "first"))
	gitFixture(t, `if [ "$1 $2" = "worktree list" ];then
 if [ -f "$FIRST" ]; then
 "$REAL_GIT" "$@" || exit 1
 mv "$WT" "$WT.old" && mkdir "$WT" && cp "$WT.old/.git" "$WT/.git" && touch "$WT/keep"
 exit $?
 fi
 touch "$FIRST"
 fi`)
	res, err := e.GC(context.Background(), protocol.GCRequest{})
	if err != nil || len(res.Items) != 1 || !strings.Contains(res.Items[0].Reason, "replaced") {
		t.Fatalf("%+v %v", res, err)
	}
	if _, err := os.Stat(filepath.Join(task.WorktreePath, "keep")); err != nil {
		t.Fatal(err)
	}
}

func TestGCSourceResetDuringRemoval(t *testing.T) {
	e, task := setupWorktreeGC(t, protocol.TaskDormant)
	git := func(dir string, args ...string) string {
		t.Helper()
		out, err := exec.Command("git", append([]string{"-C", dir}, args...)...).CombinedOutput()
		if err != nil {
			t.Fatalf("%v: %s", err, out)
		}
		return strings.TrimSpace(string(out))
	}
	git(task.WorktreePath, "commit", "--allow-empty", "-m", "worker")
	git(task.RepoRoot, "merge", "--ff-only", task.BranchName)
	tip := git(task.RepoRoot, "rev-parse", "HEAD")
	t.Setenv("BASE", task.BaseCommit)
	gitFixture(t, `if [ "$1" = update-ref ] && [ "$2" = --stdin ];then "$REAL_GIT" update-ref HEAD "$BASE" || exit 2;fi`)
	res, err := e.GC(context.Background(), protocol.GCRequest{})
	if err != nil || len(res.Items) != 1 || res.Items[0].Action != "partial_cleanup" {
		t.Fatalf("%+v %v", res, err)
	}
	if git(task.RepoRoot, "rev-parse", "HEAD") != task.BaseCommit || git(task.RepoRoot, "rev-parse", task.BranchName) != tip {
		t.Fatal("lost worker tip after source reset")
	}
}
