package daemon

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/QuakeWang/forkeep/internal/config"
	"github.com/QuakeWang/forkeep/internal/driver"
	"github.com/QuakeWang/forkeep/internal/engine"
	"github.com/QuakeWang/forkeep/internal/protocol"
	"github.com/QuakeWang/forkeep/internal/store"
)

func testPaths(t *testing.T, prefix string) (string, config.Paths) {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", prefix)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir, config.Paths{
		DataDir:       dir,
		ConfigPath:    filepath.Join(dir, "config.json"),
		DBPath:        filepath.Join(dir, "state.db"),
		SocketPath:    filepath.Join(dir, "forkeep.sock"),
		LockPath:      filepath.Join(dir, "daemon.lock"),
		RunLockPath:   filepath.Join(dir, "daemon.run.lock"),
		DaemonLog:     filepath.Join(dir, "daemon.log"),
		DispatchesDir: filepath.Join(dir, "dispatches"),
		WorktreesDir:  filepath.Join(dir, "worktrees"),
	}
}

func startTestDaemon(t *testing.T, paths config.Paths) (context.CancelFunc, *Client, <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	errCh := make(chan error, 1)
	go func() { errCh <- Serve(ctx, paths) }()
	client := NewClient(paths)
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := client.Health(ctx); err == nil {
			return cancel, client, errCh
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatal("daemon failed to become healthy")
	return nil, nil, nil
}

func TestHandleStrictJSON(t *testing.T) {
	var called bool
	h := handleStrictJSON(func(_ context.Context, req protocol.CloseBulkRequest) (any, error) {
		called = true
		return req, nil
	})
	for _, raw := range []string{
		"", " \t\n", "null", "[]", `{"older_than_sec":86400}{}`,
		`{"older_than_sec":86400,"dryRun":true}`,
		`{"older_than_sec":86400,"DRY_RUN":true}`,
		`{"older_than_sec":86400,"cwd":null,"dry_run":null}`,
		`{"missing_workspace":true,"older_than_sec":null}`,
		`{"older_than_sec":86400,"dry_run":true,"dry_run":false}`,
		`{"older_than_sec":86400,"dry_run":true,"DRY_RUN":false}`,
	} {
		called = false
		rec := httptest.NewRecorder()
		h(rec, httptest.NewRequest(http.MethodPost, "/v1/close/bulk", strings.NewReader(raw)))
		var env protocol.Envelope
		if json.Unmarshal(rec.Body.Bytes(), &env) != nil || env.OK || env.Error == nil || env.Error.Code != "invalid_json" || called {
			t.Fatalf("POST %q: called=%t body=%s", raw, called, rec.Body.String())
		}
	}
}

func TestCloseBulkAndWorktreeGCRPC(t *testing.T) {
	ctx := context.Background()
	_, paths := testPaths(t, "sm-close-*")
	st, err := store.Open(paths.DBPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	task := protocol.Task{ID: "task_old", Name: "review", RepoRoot: paths.DataDir, WorktreePath: paths.DataDir,
		Placement: protocol.PlacementCurrent, Mode: protocol.ModeReadonly, Status: protocol.TaskDormant, UpdatedAt: 1}
	if err := st.CreateTaskAndDispatch(ctx, task, protocol.Dispatch{ID: "disp_old", TaskID: task.ID, ExecStatus: protocol.ExecCompleted}, false); err != nil {
		t.Fatal(err)
	}
	cancel, client, done := startTestDaemon(t, paths)
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("daemon: %v", err)
		}
	}()
	if resp, err := client.http.Get("http://unix/v1/gc"); err != nil {
		t.Fatal(err)
	} else {
		resp.Body.Close()
		if resp.StatusCode != http.StatusMethodNotAllowed {
			t.Fatalf("GET /v1/gc: %s", resp.Status)
		}
	}
	// Reject invalid JSON on both destructive endpoints without mutating state.
	for _, tc := range []struct{ route, body, code string }{
		{"/v1/close/bulk", `{"older_than_sec":86400,"dryRun":true}`, "invalid_json"},
		{"/v1/close/bulk", `{"older_than_sec":86400,"cwd":""}`, "invalid_cwd"},
		{"/v1/gc", `{"unknown":true}`, "invalid_json"},
	} {
		resp, err := client.http.Post("http://unix"+tc.route, "application/json", strings.NewReader(tc.body))
		if err != nil {
			t.Fatal(err)
		}
		var env protocol.Envelope
		err = json.NewDecoder(resp.Body).Decode(&env)
		resp.Body.Close()
		if err != nil || env.OK || env.Error == nil || env.Error.Code != tc.code {
			t.Fatalf("POST %s %s: env=%+v err=%v", tc.route, tc.body, env, err)
		}
	}
	if got, err := st.GetTask(ctx, task.ID); err != nil || got.Status != protocol.TaskDormant {
		t.Fatalf("task changed after invalid request: %+v, %v", got, err)
	}

	age := int64(86400)
	var closeResp protocol.CloseBulkResponse
	if err := client.Call(ctx, "/v1/close/bulk", protocol.CloseBulkRequest{OlderThanSec: &age, ReadonlyOnly: true}, &closeResp); err != nil ||
		len(closeResp.Items) != 1 || closeResp.Items[0].Action != "closed" {
		t.Fatalf("close bulk: %+v, %v", closeResp, err)
	}
	var gcResp protocol.GCResponse
	if err := client.Call(ctx, "/v1/gc", protocol.GCRequest{}, &gcResp); err != nil || gcResp.Items == nil || len(gcResp.Items) != 0 {
		t.Fatalf("gc: %#v, %v", gcResp, err)
	}
}

func TestGCArtifactsRPC(t *testing.T) {
	ctx := context.Background()
	_, paths := testPaths(t, "sm-gc-*")
	st, err := store.Open(paths.DBPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	task := protocol.Task{ID: "task_old", Status: protocol.TaskClosed, Placement: protocol.PlacementCurrent}
	dir := filepath.Join(paths.DispatchesDir, "disp_old")
	d := protocol.Dispatch{ID: "disp_old", TaskID: task.ID, ExecStatus: protocol.ExecCompleted, ArtifactDir: dir, EndedAt: 1}
	if err := st.CreateTaskAndDispatch(ctx, task, d, false); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	log := filepath.Join(dir, "events.ndjson")
	if err := os.WriteFile(log, []byte("{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cancel, client, done := startTestDaemon(t, paths)
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("daemon: %v", err)
		}
	}()
	resp, err := client.http.Post("http://unix/v1/gc/artifacts", "application/json", strings.NewReader(`{"dryRun":true}`))
	if err != nil {
		t.Fatal(err)
	}
	var env protocol.Envelope
	err = json.NewDecoder(resp.Body).Decode(&env)
	resp.Body.Close()
	if err != nil || env.OK || env.Error == nil || env.Error.Code != "invalid_json" {
		t.Fatalf("invalid POST /v1/gc/artifacts: env=%+v err=%v", env, err)
	}
	if data, err := os.ReadFile(log); err != nil || string(data) != "{}\n" {
		t.Fatalf("log changed after invalid request: %q, %v", data, err)
	}
	var result protocol.GCArtifactsResponse
	if err := client.Call(ctx, "/v1/gc/artifacts", protocol.GCArtifactsRequest{}, &result); err != nil ||
		len(result.Items) != 1 || result.Items[0].Action != "removed" || result.ReclaimedBytes != 3 {
		t.Fatalf("default cleanup: %+v, %v", result, err)
	}
	if _, err := os.Stat(log); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("log still present: %v", err)
	}
	resp, err = client.http.Get("http://unix/v1/logs?dispatch=disp_old&follow=1")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil || len(data) != 0 || resp.Header.Get("Content-Type") != "application/x-ndjson" {
		t.Fatalf("unexpected log stream: %q, %v", data, err)
	}

	// Concurrent GET /v1/logs?follow=1 replay across >1 page (201 events) vs POST /v1/gc/artifacts
	// must observe either all 201 events or 0 events, never a truncated partial replay.
	const numEvents = 201
	var payload strings.Builder
	for seq := 1; seq <= numEvents; seq++ {
		fmt.Fprintf(&payload, "{\"seq\":%d,\"kind\":\"message\",\"text\":\"ok\"}\n", seq)
	}
	ids := make([]string, 8)
	for i := range ids {
		id := fmt.Sprintf("disp_conc_%d", i)
		ids[i] = id
		dDir := filepath.Join(paths.DispatchesDir, id)
		if err := os.MkdirAll(dDir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dDir, "raw.stdout.log"), []byte("out"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dDir, "events.ndjson"), []byte(payload.String()), 0o600); err != nil {
			t.Fatal(err)
		}
		tk := protocol.Task{ID: "task_" + id, Status: protocol.TaskClosed, Placement: protocol.PlacementCurrent}
		disp := protocol.Dispatch{ID: id, TaskID: tk.ID, ExecStatus: protocol.ExecCompleted, ArtifactDir: dDir, EndedAt: 1}
		if err := st.CreateTaskAndDispatch(ctx, tk, disp, false); err != nil {
			t.Fatal(err)
		}
	}
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		var res protocol.GCArtifactsResponse
		if err := client.Call(ctx, "/v1/gc/artifacts", protocol.GCArtifactsRequest{}, &res); err != nil {
			t.Errorf("GCArtifacts RPC: %v", err)
		}
	}()
	for _, id := range ids {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			<-start
			r, err := client.http.Get("http://unix/v1/logs?dispatch=" + id + "&follow=1")
			if err != nil {
				t.Errorf("GET logs %s: %v", id, err)
				return
			}
			body, err := io.ReadAll(r.Body)
			r.Body.Close()
			if err != nil {
				t.Errorf("read logs %s: %v", id, err)
				return
			}
			lines := 0
			for _, line := range strings.Split(strings.TrimSpace(string(body)), "\n") {
				if line != "" {
					lines++
				}
			}
			if lines != 0 && lines != numEvents {
				t.Errorf("GET /v1/logs %s truncated: got %d events, want 0 or %d", id, lines, numEvents)
			}
		}(id)
	}
	close(start)
	wg.Wait()
}

func TestClientOutdatedRoutes(t *testing.T) {
	_, paths := testPaths(t, "sm-old-*")
	ln, err := net.Listen("unix", paths.SocketPath)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/get-only", func(w http.ResponseWriter, r *http.Request) {})
	mux.HandleFunc("/v1/json", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusNotFound)
		fmt.Fprint(w, `{"ok":false,"error":{"code":"task_not_found","message":"missing task"}}`)
	})
	srv := &http.Server{Handler: mux}
	go srv.Serve(ln)
	defer srv.Close()
	client := NewClient(paths)
	for _, path := range []string{"/v1/close/bulk", "/v1/get-only", "/v1/json"} {
		err := client.do(context.Background(), "POST", path, protocol.CloseBulkRequest{}, nil, false)
		var body *protocol.ErrorBody
		if !errors.As(err, &body) {
			t.Fatalf("%s: %v", path, err)
		}
		if path == "/v1/json" {
			if body.Code != "task_not_found" {
				t.Errorf("lost JSON error: %v", body)
			}
			continue
		}
		steps := strings.Join(body.NextSteps, " ")
		if body.Code != "daemon_outdated" || !strings.Contains(body.Message, "POST "+path) ||
			!strings.Contains(steps, "forkeep daemon restart") || strings.Contains(steps, "--force") {
			t.Errorf("%s: %v, %q", path, body, steps)
		}
	}
}

func TestPSLimitQuery(t *testing.T) {
	ctx := context.Background()
	_, paths := testPaths(t, "sm-ps-*")
	st, err := store.Open(paths.DBPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	for i := 0; i < 52; i++ {
		task := protocol.Task{ID: fmt.Sprintf("task_%d", i), Status: protocol.TaskDormant, UpdatedAt: int64(i)}
		d := protocol.Dispatch{ID: "disp_" + task.ID, TaskID: task.ID, ExecStatus: protocol.ExecCompleted}
		if err := st.CreateTaskAndDispatch(ctx, task, d, false); err != nil {
			t.Fatal(err)
		}
	}
	handler := handlePS(engine.New(st, driver.NewRegistry(), config.DefaultConfig(), paths))
	get := func(query string) protocol.Envelope {
		t.Helper()
		rec := httptest.NewRecorder()
		handler(rec, httptest.NewRequest("GET", "/v1/ps"+query, nil))
		var env protocol.Envelope
		if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil || rec.Code != 200 {
			t.Fatalf("query %q: status=%d, err=%v", query, rec.Code, err)
		}
		return env
	}
	for _, tc := range []struct {
		query string
		want  int
	}{{"", 50}, {"?limit=0", 52}, {"?limit=52", 52}, {"?limit=2", 2}} {
		env := get(tc.query)
		var ps protocol.PSResponse
		err := json.Unmarshal(env.Result, &ps)
		if !env.OK || err != nil || len(ps.Tasks) != tc.want || ps.TotalTasks != 52 || ps.Truncated != (tc.want < 52) {
			t.Errorf("query %q: got %d tasks, total=%d, truncated=%t, err=%v", tc.query, len(ps.Tasks), ps.TotalTasks, ps.Truncated, err)
		}
	}
	for _, query := range []string{"?limit=", "?limit=-1", "?limit=abc", "?limit=99999999999999999999", "?limit=0&limit=2", "?limit=2&limit=-1"} {
		env := get(query)
		if env.OK || env.Error == nil || env.Error.Code != "invalid_argument" {
			t.Errorf("query %q: expected invalid_argument, got %v", query, env.Error)
		}
	}
	env := get("?cwd=" + paths.DataDir)
	var fields map[string]json.RawMessage
	if !env.OK || json.Unmarshal(env.Result, &fields) != nil || string(fields["tasks"]) != "[]" ||
		string(fields["total_tasks"]) != "0" || string(fields["truncated"]) != "false" {
		t.Errorf("empty result: %s, err=%v", env.Result, env.Error)
	}
}

func TestEnsureStartedRejectsInvalidConfigBeforeLaunch(t *testing.T) {
	_, paths := testPaths(t, "sm-invalid-*")
	if err := os.WriteFile(paths.ConfigPath, []byte(`{"agents":{"codex":{"disable_mcps":true}}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	err := NewClient(paths).EnsureStarted(context.Background())
	var body *protocol.ErrorBody
	if !errors.As(err, &body) || body.Code != "invalid_config" || !strings.Contains(body.Message, paths.ConfigPath) ||
		!strings.Contains(body.Message, "disable_mcps") || time.Since(start) >= time.Second {
		t.Fatalf("expected immediate config error, got %v after %s", err, time.Since(start))
	}
}

func TestCallWithCapabilityPreservesStartupErrors(t *testing.T) {
	_, paths := testPaths(t, "sm-cap-*")
	if err := os.WriteFile(paths.ConfigPath, []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	client := NewClient(paths)
	check := func(want string) {
		t.Helper()
		err := client.CallWithCapability(context.Background(), "service_tier", "/v1/retry", protocol.RetryRequest{ServiceTier: "fast"}, nil)
		var body *protocol.ErrorBody
		if !errors.As(err, &body) || body.Code != want || len(body.NextSteps) == 0 {
			t.Fatalf("expected %s with next steps, got %v", want, err)
		}
	}
	check("invalid_config")
	client.http.Transport = &http.Transport{DialContext: func(context.Context, string, string) (net.Conn, error) {
		return nil, syscall.EACCES
	}}
	check("sandbox_access_denied")
}

func TestDoctorReportsConfiguredDriversAndWritableDirs(t *testing.T) {
	_, paths := testPaths(t, "sm-doctor-*")
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("CODEX_HOME", "")
	t.Setenv("PATH", home)
	if err := os.Mkdir(filepath.Join(home, "cache"), 0o700); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"codex", "agy"} {
		if err := os.WriteFile(filepath.Join(home, id+"-cli"), []byte("#!/bin/sh\necho "+id+"-test\n"), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	raw := `{"agents":{"codex":{"binary":"~/codex-cli","disable_mcp":false},"agy":{"binary":"~/agy-cli"}},
		"writable_dirs":["~/cache","~/missing","~/codex-cli"]}`
	if err := os.WriteFile(paths.ConfigPath, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}
	cancel, client, done := startTestDaemon(t, paths)
	var r protocol.DoctorResponse
	err := client.Get(context.Background(), "/v1/doctor", &r)
	cancel()
	if serveErr := <-done; serveErr != nil || err != nil || len(r.Agents) != 4 || len(r.WritableDirs) != 3 {
		t.Fatalf("doctor: %+v, %v, %v", r, err, serveErr)
	}
	codex, agy := r.Agents[0], r.Agents[1]
	if !codex.Installed || codex.Version != "codex-test" || codex.DisableMCP == nil || *codex.DisableMCP ||
		!agy.Installed || agy.Version != "agy-test" || agy.DisableMCP != nil {
		t.Errorf("unexpected probes: %+v", r.Agents)
	}
	for i, want := range []string{"ok", "missing", "invalid"} {
		if dir := r.WritableDirs[i]; dir.Status != want || dir.Path == "" || (want == "invalid" && dir.Note == "") {
			t.Errorf("unexpected directory: %+v", dir)
		}
	}
}

func TestDaemonServeHealthAndGracefulShutdown(t *testing.T) {
	_, paths := testPaths(t, "sm-*")
	_, client, errCh := startTestDaemon(t, paths)
	ctx := context.Background()

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if h, err := client.Health(ctx); err != nil || h.Status != "ok" || !slices.Contains(h.Capabilities, "service_tier") {
				t.Errorf("health failed: %+v err=%v", h, err)
			}
		}()
	}
	wg.Wait()

	if err := Serve(ctx, paths); err == nil {
		t.Fatal("expected second concurrent Serve to be rejected by lifetime flock")
	}
	brief := filepath.Join(paths.DataDir, "brief.md")
	if err := os.WriteFile(brief, []byte("test brief\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := client.Shutdown(ctx, false); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}
	// Concurrent spawn during shutdown window must be refused by admission gate (or closed socket), never reach brief/agent validation.
	var sp protocol.SpawnResponse
	serr := client.do(ctx, "POST", "/v1/spawn", protocol.SpawnRequest{Agent: "codex", Mode: protocol.ModeReadonly, SpecFile: brief, Cwd: paths.DataDir}, &sp, false)
	if serr == nil {
		t.Fatalf("expected spawn rejected during shutdown window, got %+v", sp)
	}
	var eb *protocol.ErrorBody
	if errors.As(serr, &eb) {
		if eb.Code != "daemon_shutting_down" && eb.Code != "daemon_unavailable" {
			t.Fatalf("expected shutdown/unavailable refusal, got error code %q (%s)", eb.Code, eb.Message)
		}
	} else if !errors.Is(serr, io.EOF) && !errors.Is(serr, net.ErrClosed) &&
		!errors.Is(serr, syscall.ECONNREFUSED) && !errors.Is(serr, syscall.EPIPE) && !errors.Is(serr, syscall.ECONNRESET) &&
		!errors.Is(serr, os.ErrNotExist) {
		t.Fatalf("expected shutdown protocol error or closed-socket transport error, got %T: %v", serr, serr)
	}
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("Serve returned error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("daemon did not exit after Shutdown")
	}
}

func TestSocketRegularFileSafetyOnStartAndExit(t *testing.T) {
	dir, paths := testPaths(t, "sm-sock-*")
	regular := filepath.Join(dir, "precious.txt")
	if err := os.WriteFile(regular, []byte("keep-me"), 0o600); err != nil {
		t.Fatal(err)
	}
	badPaths := paths
	badPaths.SocketPath = regular
	if err := Serve(context.Background(), badPaths); err == nil || !strings.Contains(err.Error(), "non-socket") {
		t.Fatalf("expected non-socket refusal, got %v", err)
	}
	if got, err := os.ReadFile(regular); err != nil || string(got) != "keep-me" {
		t.Fatalf("regular file damaged: %q err=%v", got, err)
	}

	cancel, _, errCh := startTestDaemon(t, paths)
	if err := os.Rename(paths.SocketPath, paths.SocketPath+".moved"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(paths.SocketPath, []byte("replacement-keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("Serve error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Serve did not exit")
	}
	if got, err := os.ReadFile(paths.SocketPath); err != nil || string(got) != "replacement-keep" {
		t.Fatalf("replaced regular file deleted or modified: %q err=%v", got, err)
	}
}

func TestShutdownBusyDuringSetupCmdAndForceRollback(t *testing.T) {
	dir, paths := testPaths(t, "sm-setup-*")
	repo := filepath.Join(dir, "repo")
	_ = os.MkdirAll(repo, 0o755)
	for _, args := range [][]string{{"init", "-b", "main"}, {"config", "user.email", "t@e.com"}, {"config", "user.name", "T"}} {
		cmd := exec.Command("git", args...)
		cmd.Dir = repo
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v (%s)", args, err, out)
		}
	}
	_ = os.WriteFile(filepath.Join(repo, "f.txt"), []byte("v1\n"), 0o644)
	for _, args := range [][]string{{"add", "f.txt"}, {"commit", "-m", "init"}} {
		cmd := exec.Command("git", args...)
		cmd.Dir = repo
		_ = cmd.Run()
	}
	fakeBin := filepath.Join(dir, "bin")
	_ = os.MkdirAll(fakeBin, 0o755)
	_ = os.WriteFile(filepath.Join(fakeBin, "codex"), []byte("#!/bin/sh\nexit 0\n"), 0o755)
	t.Setenv("PATH", fakeBin+":"+os.Getenv("PATH"))

	brief := filepath.Join(dir, "brief.md")
	_ = os.WriteFile(brief, []byte("hello\n"), 0o644)
	marker := filepath.Join(dir, "setup-started")

	_, client, errCh := startTestDaemon(t, paths)
	spawnDone := make(chan error, 1)
	go func() {
		var resp protocol.SpawnResponse
		spawnDone <- client.Call(context.Background(), "/v1/spawn", protocol.SpawnRequest{
			Agent: "codex", Mode: protocol.ModeEdit, Worktree: protocol.PlacementNewWorktree,
			SetupCmd: "touch " + marker + " && sleep 15", SpecFile: brief, Cwd: repo,
		}, &resp)
	}()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(marker); err == nil {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatal("setup-cmd never started")
	}

	ctx := context.Background()
	var eb *protocol.ErrorBody
	if err := client.Shutdown(ctx, false); !errors.As(err, &eb) || eb.Code != "daemon_busy" {
		t.Fatalf("expected daemon_busy during setup-cmd, got %v", err)
	}
	if err := client.Shutdown(ctx, true); err != nil {
		t.Fatalf("force shutdown failed: %v", err)
	}
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("Serve error after force shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not drain after force shutdown")
	}
	<-spawnDone

	branches, _ := exec.Command("git", "-C", repo, "branch", "--list", "forkeep/*").CombinedOutput()
	if strings.TrimSpace(string(branches)) != "" {
		t.Fatalf("expected temp worktree branch rolled back on force shutdown, got %q", string(branches))
	}
}

type fakeTimeoutErr struct{}

func (fakeTimeoutErr) Error() string   { return "i/o timeout" }
func (fakeTimeoutErr) Timeout() bool   { return true }
func (fakeTimeoutErr) Temporary() bool { return true }

func TestClassifyProbeError(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want ProbeErrorKind
	}{
		{"enoent", fmt.Errorf("dial: %w", syscall.ENOENT), ProbeNotRunning},
		{"not_exist", os.ErrNotExist, ProbeNotRunning},
		{"econnrefused", fmt.Errorf("dial: %w", syscall.ECONNREFUSED), ProbeNotRunning},
		{"eperm", fmt.Errorf("dial: %w", syscall.EPERM), ProbeAccessDenied},
		{"eacces", fmt.Errorf("dial: %w", syscall.EACCES), ProbeAccessDenied},
		{"deadline", context.DeadlineExceeded, ProbeTimeout},
		{"net_timeout", fakeTimeoutErr{}, ProbeTimeout},
		{"eof", io.EOF, ProbeUnhealthy},
		{"corrupt", errors.New("decode daemon response: invalid character"), ProbeUnhealthy},
	}
	for _, tc := range cases {
		if got := ClassifyProbeError(tc.err); got != tc.want {
			t.Errorf("%s: ClassifyProbeError(%v) = %q, want %q", tc.name, tc.err, got, tc.want)
		}
	}
}

func TestRemoveStaleSocketConservativeCleanup(t *testing.T) {
	dir, _ := testPaths(t, "sm-stale-*")
	origDial := dialUnixSocket
	defer func() { dialUnixSocket = origDial }()
	makeStaleSocket := func(name string) string {
		t.Helper()
		p := filepath.Join(dir, name)
		ln, err := net.Listen("unix", p)
		if err != nil {
			t.Fatal(err)
		}
		if ul, ok := ln.(*net.UnixListener); ok {
			ul.SetUnlinkOnClose(false)
		}
		_ = ln.Close()
		return p
	}

	// 1a. Injected permission-denied probe (works even under root) must NOT remove socket.
	permInjSock := makeStaleSocket("perm-injected.sock")
	dialUnixSocket = func(string, time.Duration) (net.Conn, error) { return nil, syscall.EACCES }
	err := removeStaleSocket(permInjSock)
	dialUnixSocket = origDial
	if err == nil || !strings.Contains(err.Error(), string(ProbeAccessDenied)) {
		t.Fatalf("expected access_denied refusal, got %v", err)
	}
	if _, statErr := os.Lstat(permInjSock); statErr != nil {
		t.Fatalf("permission-denied socket should NOT be deleted: %v", statErr)
	}

	// 1b. OS-enforced mode 000 socket must NOT be removed (skipped when running as root).
	t.Run("chmod_000", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root can connect to mode 000 unix sockets")
		}
		permSock := makeStaleSocket("perm.sock")
		if err := os.Chmod(permSock, 0o000); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(permSock, 0o600) })
		if err := removeStaleSocket(permSock); err == nil {
			t.Fatal("expected permission-denied socket cleanup to fail")
		}
		if _, err := os.Lstat(permSock); err != nil {
			t.Fatalf("permission-denied socket should NOT be deleted: %v", err)
		}
	})

	// 2. Timeout during probe must NOT delete socket.
	timeoutSock := makeStaleSocket("timeout.sock")
	dialUnixSocket = func(string, time.Duration) (net.Conn, error) { return nil, fakeTimeoutErr{} }
	err = removeStaleSocket(timeoutSock)
	dialUnixSocket = origDial
	if err == nil || !strings.Contains(err.Error(), "timeout") {
		t.Fatalf("expected timeout refusal, got %v", err)
	}
	if _, statErr := os.Lstat(timeoutSock); statErr != nil {
		t.Fatalf("timed-out socket should NOT be deleted: %v", statErr)
	}

	// 3. Socket replaced between probes must NOT delete replacement.
	swapSock := makeStaleSocket("swap.sock")
	probeCalls := 0
	dialUnixSocket = func(p string, _ time.Duration) (net.Conn, error) {
		probeCalls++
		if probeCalls == 1 {
			_ = os.Remove(p)
			_ = os.WriteFile(p, []byte("swapped"), 0o600)
		}
		return nil, syscall.ECONNREFUSED
	}
	err = removeStaleSocket(swapSock)
	dialUnixSocket = origDial
	if err == nil || !strings.Contains(err.Error(), "changed concurrently") {
		t.Fatalf("expected concurrent-change refusal, got %v", err)
	}
	if got, rerr := os.ReadFile(swapSock); rerr != nil || string(got) != "swapped" {
		t.Fatalf("swapped file damaged: %q err=%v", got, rerr)
	}

	// 4. Stale socket removed concurrently between Lstat and Dial returns nil cleanly.
	vanishSock := makeStaleSocket("vanish.sock")
	dialUnixSocket = func(p string, _ time.Duration) (net.Conn, error) {
		_ = os.Remove(p)
		return nil, syscall.ENOENT
	}
	err = removeStaleSocket(vanishSock)
	dialUnixSocket = origDial
	if err != nil {
		t.Fatalf("expected vanished socket cleanup to succeed, got %v", err)
	}

	// 5. Genuine stale socket (ECONNREFUSED twice on same inode) IS removed.
	staleSock := makeStaleSocket("stale.sock")
	if err := removeStaleSocket(staleSock); err != nil {
		t.Fatalf("expected genuine stale socket removal, got %v", err)
	}
	if _, err := os.Lstat(staleSock); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected stale socket removed, stat err=%v", err)
	}
}

type healthResponse string

func (body healthResponse) RoundTrip(*http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(string(body)))}, nil
}

func TestHealthRejectsMissingOrUnhealthyStatus(t *testing.T) {
	for _, body := range []string{
		`{"ok":true}`,
		`{"ok":true,"result":null}`,
		`{"ok":true,"result":{"status":"unhealthy"}}`,
	} {
		t.Run(body, func(t *testing.T) {
			_, paths := testPaths(t, "sm-status-*")
			client := NewClient(paths)
			client.http.Transport = healthResponse(body)
			ctx := context.Background()
			if _, err := client.Health(ctx); ClassifyProbeError(err) != ProbeUnhealthy {
				t.Fatalf("expected unhealthy probe, got %v", err)
			}
			var eb *protocol.ErrorBody
			if err := client.EnsureStarted(ctx); !errors.As(err, &eb) || eb.Code != "daemon_unavailable" {
				t.Fatalf("expected daemon_unavailable, got %v", err)
			}
			if _, err := os.Stat(paths.DaemonLog); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("unexpected daemon launch, stat daemon.log: %v", err)
			}
		})
	}
}

func TestStartupCanceledDuringProbe(t *testing.T) {
	for _, tc := range []struct {
		name       string
		cancelDial int
		probe      func(*Client, context.Context) (protocol.HealthCheckResponse, error)
	}{
		{"initial", 1, nil},
		{"after_flock", 2, nil},
		{"start_daemon", 1, (*Client).startDaemon},
		{"post_launch_poll", 1, (*Client).waitForHealth},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, paths := testPaths(t, "sm-cancel-*")
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			client := NewClient(paths)
			dials := 0
			client.http.Transport = &http.Transport{DialContext: func(context.Context, string, string) (net.Conn, error) {
				dials++
				if dials == tc.cancelDial {
					cancel()
					return nil, context.Canceled
				}
				return nil, syscall.ENOENT
			}}
			var err error
			if tc.probe == nil {
				err = client.EnsureStarted(ctx)
			} else {
				_, err = tc.probe(client, ctx)
			}
			if err != context.Canceled {
				t.Fatalf("expected context.Canceled, got %T: %v", err, err)
			}
			if _, err := os.Stat(paths.DaemonLog); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("unexpected daemon launch, stat daemon.log: %v", err)
			}
		})
	}
}

func TestWaitForHealthStopsOnAccessDenied(t *testing.T) {
	_, paths := testPaths(t, "sm-denied-*")
	client := NewClient(paths)
	client.http.Transport = &http.Transport{DialContext: func(context.Context, string, string) (net.Conn, error) {
		return nil, syscall.EACCES
	}}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	var body *protocol.ErrorBody
	if _, err := client.waitForHealth(ctx); !errors.As(err, &body) || body.Code != "sandbox_access_denied" {
		t.Fatalf("expected sandbox_access_denied, got %v", err)
	}
}

func TestEnsureStartedBoundedDeadlineWithHeldFlock(t *testing.T) {
	_, paths := testPaths(t, "sm-flock-*")
	if err := config.EnsureDirs(paths); err != nil {
		t.Fatal(err)
	}
	lockFile, err := os.OpenFile(paths.LockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer lockFile.Close()
	if err := syscall.Flock(int(lockFile.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatal(err)
	}
	defer syscall.Flock(int(lockFile.Fd()), syscall.LOCK_UN)

	origStart := daemonStartTimeout
	origProbe := healthProbeTimeout
	daemonStartTimeout = 250 * time.Millisecond
	healthProbeTimeout = 100 * time.Millisecond
	defer func() {
		daemonStartTimeout = origStart
		healthProbeTimeout = origProbe
	}()

	client := NewClient(paths)
	start := time.Now()
	err = client.EnsureStarted(context.Background())
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected EnsureStarted to fail while daemon.lock is held")
	}
	if elapsed > 2*time.Second {
		t.Fatalf("EnsureStarted hung beyond bounded deadline: elapsed=%v err=%v", elapsed, err)
	}
	var eb *protocol.ErrorBody
	if !errors.As(err, &eb) || eb.Code != "daemon_unavailable" {
		t.Fatalf("expected daemon_unavailable error, got %v", err)
	}
}

func TestStreamLogsFollowConsistentWithBudgetedReplay(t *testing.T) {
	_, paths := testPaths(t, "sm-follow-*")
	_, client, _ := startTestDaemon(t, paths)
	ctx := context.Background()

	// Replay spans two 200-event pages and preserves events larger than a paged preview.
	st, err := store.Open(paths.DBPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	artDir := filepath.Join(paths.DispatchesDir, "disp_follow_budget")
	if err := os.MkdirAll(artDir, 0o700); err != nil {
		t.Fatal(err)
	}
	task := protocol.Task{ID: "task_follow_budget", Status: protocol.TaskDormant}
	disp := protocol.Dispatch{ID: "disp_follow_budget", TaskID: task.ID, SeqNo: 1, ArtifactDir: artDir, ExecStatus: protocol.ExecCompleted}
	if err := st.CreateTaskAndDispatch(ctx, task, disp, false); err != nil {
		t.Fatal(err)
	}
	var lines strings.Builder
	var wantSeqs []int64
	for seq := int64(1); seq <= 205; seq++ {
		wantSeqs = append(wantSeqs, seq)
		text := "ok"
		if seq == 1 || seq == 200 || seq == 201 {
			text = strings.Repeat("x", 70*1024)
		}
		b, _ := json.Marshal(protocol.NormalizedEvent{Seq: seq, Timestamp: 100 + seq, Kind: protocol.EventMessage, Text: text})
		lines.Write(b)
		lines.WriteByte('\n')
	}
	if err := os.WriteFile(filepath.Join(artDir, "events.ndjson"), []byte(lines.String()), 0o600); err != nil {
		t.Fatal(err)
	}

	var gotSeqs []int64
	streamCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := client.StreamLogs(streamCtx, disp.ID, func(ev protocol.NormalizedEvent) {
		gotSeqs = append(gotSeqs, ev.Seq)
	}); err != nil {
		t.Fatalf("StreamLogs failed: %v", err)
	}
	if !slices.Equal(gotSeqs, wantSeqs) {
		t.Fatalf("expected all 205 events without drops or duplicates, got %v", gotSeqs)
	}
}

func TestStartDaemonPostFlockRefusesUnhealthyAndExpiredCtx(t *testing.T) {
	origStart := daemonStartTimeout
	origProbe := healthProbeTimeout
	daemonStartTimeout = 300 * time.Millisecond
	healthProbeTimeout = 100 * time.Millisecond
	defer func() {
		daemonStartTimeout = origStart
		healthProbeTimeout = origProbe
	}()
	startStub := func(prefix string, h http.HandlerFunc) config.Paths {
		t.Helper()
		_, paths := testPaths(t, prefix)
		if err := config.EnsureDirs(paths); err != nil {
			t.Fatal(err)
		}
		ln, err := net.Listen("unix", paths.SocketPath)
		if err != nil {
			t.Fatal(err)
		}
		srv := &http.Server{Handler: h}
		go srv.Serve(ln)
		t.Cleanup(func() { _ = srv.Close() })
		return paths
	}

	// 1. Corrupt/unhealthy daemon responding after flock acquisition must fail fast without spawning.
	pathsBad := startStub("sm-postflock-bad-*", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "corrupt-not-json")
	})
	var eb *protocol.ErrorBody
	if _, err := NewClient(pathsBad).startDaemon(context.Background()); !errors.As(err, &eb) || eb.Code != "daemon_unavailable" {
		t.Fatalf("expected daemon_unavailable on post-flock unhealthy probe, got %v", err)
	}
	if _, err := os.Stat(pathsBad.DaemonLog); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected no daemon spawn (no daemon.log), stat err=%v", err)
	}

	// 2. Stalled daemon timing out during post-flock probe must fail fast without spawning.
	stallDone := make(chan struct{})
	pathsSlow := startStub("sm-postflock-slow-*", func(w http.ResponseWriter, r *http.Request) {
		<-stallDone
	})
	t.Cleanup(func() { close(stallDone) })
	eb = nil
	if _, err := NewClient(pathsSlow).startDaemon(context.Background()); !errors.As(err, &eb) || eb.Code != "daemon_unavailable" || !strings.Contains(eb.Message, "timed out") {
		t.Fatalf("expected daemon_unavailable timeout on post-flock stalled probe, got %v", err)
	}
	if _, err := os.Stat(pathsSlow.DaemonLog); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected no daemon spawn on stalled post-flock probe, stat err=%v", err)
	}

	// 3. Already-expired context must never spawn a detached daemon.
	_, pathsExp := testPaths(t, "sm-postflock-exp-*")
	expiredCtx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	if _, err := NewClient(pathsExp).startDaemon(expiredCtx); err == nil {
		t.Fatal("expected expired ctx startDaemon to fail")
	}
	if _, err := os.Stat(pathsExp.DaemonLog); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected no daemon spawn on expired ctx, stat err=%v", err)
	}
}

func setupStoppedLogDispatch(t *testing.T) (*engine.Engine, protocol.Dispatch) {
	t.Helper()
	_, paths := testPaths(t, "sm-follow-gap-*")
	st, err := store.Open(paths.DBPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	eng := engine.New(st, driver.NewRegistry(), config.Config{}, paths)
	task := protocol.Task{ID: "task_gap", Status: protocol.TaskDormant}
	disp := protocol.Dispatch{ID: "disp_gap", TaskID: task.ID, SeqNo: 1, ArtifactDir: t.TempDir(), ExecStatus: protocol.ExecStopped}
	if err := st.CreateTaskAndDispatch(context.Background(), task, disp, false); err != nil {
		t.Fatal(err)
	}
	return eng, disp
}

func TestRawLogUTF8BudgetRoundTrip(t *testing.T) {
	eng, disp := setupStoppedLogDispatch(t)
	const limit = 2 << 20
	// Separate invalid bytes so each one expands to a replacement rune.
	contents := "first\n" + strings.Repeat("\xffx", limit/4+1) + "\n"
	for _, name := range []string{"raw.stdout.log", "raw.stderr.log"} {
		path := filepath.Join(disp.ArtifactDir, name)
		if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
			t.Fatal(err)
		}
		read := func(cursor int64) protocol.LogsResponse {
			t.Helper()
			req := protocol.LogsRequest{DispatchID: disp.ID, Cursor: cursor, Raw: name == "raw.stdout.log", Stderr: name == "raw.stderr.log"}
			body, err := json.Marshal(req)
			if err != nil {
				t.Fatal(err)
			}
			w := httptest.NewRecorder()
			handleJSON(eng.Logs)(w, httptest.NewRequest(http.MethodPost, "/v1/logs", bytes.NewReader(body)))
			var env struct {
				OK     bool                  `json:"ok"`
				Result protocol.LogsResponse `json:"result"`
			}
			if err := json.Unmarshal(w.Body.Bytes(), &env); err != nil || !env.OK {
				t.Fatalf("%s: invalid logs response: %v", name, err)
			}
			return env.Result
		}
		first := read(0)
		if !slices.Equal(first.RawLines, []string{"first"}) || first.NextCursor != 1 || !first.HasMore || first.PreviewTruncated {
			t.Fatalf("%s: unexpected first page: cursor=%d more=%v truncated=%v", name, first.NextCursor, first.HasMore, first.PreviewTruncated)
		}
		second := read(first.NextCursor)
		if len(second.RawLines) != 1 || !second.PreviewTruncated || second.NextCursor != 2 || second.HasMore {
			t.Fatalf("%s: unexpected second page: cursor=%d truncated=%v", name, second.NextCursor, second.PreviewTruncated)
		}
		line := second.RawLines[0]
		if !utf8.ValidString(line) || len(line) > limit || !strings.HasPrefix(line, "\uFFFDx") || !strings.Contains(line, "[truncated;") {
			t.Fatalf("%s: invalid decoded preview, size=%d", name, len(line))
		}
		if data, err := os.ReadFile(path); err != nil || string(data) != contents {
			t.Fatalf("%s: archive changed: %v", name, err)
		}
	}
}

type logFlushRecorder struct {
	*httptest.ResponseRecorder
	onFlush func()
}

func (w *logFlushRecorder) Flush() {
	w.ResponseRecorder.Flush()
	w.onFlush()
}

func TestLogsFollowLiveOnlyEventDoesNotAdvanceDiskCursor(t *testing.T) {
	eng, disp := setupStoppedLogDispatch(t)
	f, err := os.Create(filepath.Join(disp.ArtifactDir, "events.ndjson"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	enc := json.NewEncoder(f)
	if err := enc.Encode(protocol.NormalizedEvent{Seq: 1}); err != nil {
		t.Fatal(err)
	}
	sub := make(chan protocol.NormalizedEvent, 1)
	done := make(chan struct{})
	w := &logFlushRecorder{ResponseRecorder: httptest.NewRecorder()}
	var flushes int
	w.onFlush = func() {
		flushes++
		switch flushes {
		case 1:
			// The second event was published even though its disk write failed.
			sub <- protocol.NormalizedEvent{Seq: 2}
		case 2:
			// Settle before the third event reaches the subscriber.
			if err := enc.Encode(protocol.NormalizedEvent{Seq: 3}); err != nil {
				t.Fatal(err)
			}
			close(done)
		}
	}
	replay := func(ctx context.Context, req protocol.LogsRequest) (protocol.LogsResponse, <-chan struct{}, error) {
		page, _, err := eng.ReplayLogs(ctx, req)
		if req.Cursor == 0 {
			return page, done, err
		}
		return page, nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	r := httptest.NewRequest(http.MethodGet, "/v1/logs?follow=1", nil).WithContext(ctx)
	streamLogs(w, r, disp.ID, sub, replay)
	checkLogSequences(t, w.Body, []int64{1, 2, 3})
}

func TestLogsFollowMalformedLineBeforeLiveEvents(t *testing.T) {
	eng, disp := setupStoppedLogDispatch(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	f, err := os.Create(filepath.Join(disp.ArtifactDir, "events.ndjson"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := fmt.Fprintln(f, "malformed"); err != nil {
		t.Fatal(err)
	}
	enc := json.NewEncoder(f)
	if err := enc.Encode(protocol.NormalizedEvent{Seq: 1, Kind: protocol.EventMessage}); err != nil {
		t.Fatal(err)
	}

	sub := make(chan protocol.NormalizedEvent, 2)
	done := make(chan struct{})
	replay := func(ctx context.Context, req protocol.LogsRequest) (protocol.LogsResponse, <-chan struct{}, error) {
		page, _, err := eng.ReplayLogs(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		if req.Cursor == 0 {
			// Queue both live events after the initial disk read and before writer closure.
			for _, seq := range []int64{2, 3} {
				ev := protocol.NormalizedEvent{Seq: seq, Kind: protocol.EventMessage}
				if err := enc.Encode(ev); err != nil {
					t.Fatal(err)
				}
				sub <- ev
			}
			return page, done, nil
		}
		if req.Cursor != 2 {
			t.Fatalf("expected replay from physical line 2, got %d", req.Cursor)
		}
		return page, nil, nil
	}
	w := &logFlushRecorder{ResponseRecorder: httptest.NewRecorder()}
	w.onFlush = func() {
		if len(sub) == 0 && done != nil {
			close(done)
			done = nil
		}
	}
	r := httptest.NewRequest(http.MethodGet, "/v1/logs?follow=1", nil).WithContext(ctx)
	streamLogs(w, r, disp.ID, sub, replay)
	checkLogSequences(t, w.Body, []int64{1, 2, 3})
}

func checkLogSequences(t *testing.T, body io.Reader, want []int64) {
	t.Helper()
	var got []int64
	dec := json.NewDecoder(body)
	for dec.More() {
		var ev protocol.NormalizedEvent
		if err := dec.Decode(&ev); err != nil {
			t.Fatal(err)
		}
		got = append(got, ev.Seq)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("expected sequences %v, got %v", want, got)
	}
}

func TestLogsFollowReplayPreservesLargeEventsAndDrainsOnStop(t *testing.T) {
	t.Run("large_event_live_matches_replay", func(t *testing.T) {
		dir, paths := testPaths(t, "sm-follow-big-*")
		gate := filepath.Join(dir, "emit-big")
		binary := filepath.Join(dir, "fake-codex")
		brief := filepath.Join(dir, "brief.md")
		const bigSize = 90 * 1024
		script := fmt.Sprintf(`#!/bin/sh
case "$*" in
  "exec --help") echo "--model" ;;
  exec\ *)
    cat >/dev/null
    printf '{"type":"item.completed","item":{"id":"m1","type":"agent_message","text":"ready"}}\n'
    while [ ! -f %q ]; do sleep 0.01; done
    python3 -c 'import json; print(json.dumps({"type":"item.completed","item":{"id":"m2","type":"agent_message","text":"a"*%d}}), flush=True)'
    printf '{"type":"turn.completed"}\n'
    ;;
  *) exit 1 ;;
esac
`, gate, bigSize)
		cfg := fmt.Sprintf(`{"agents":{"codex":{"binary":%q,"disable_mcp":false}}}`, binary)
		for p, body := range map[string]string{binary: script, brief: "test", paths.ConfigPath: cfg} {
			if err := os.WriteFile(p, []byte(body), 0o700); err != nil {
				t.Fatal(err)
			}
		}
		cancel, client, errCh := startTestDaemon(t, paths)
		defer func() {
			cancel()
			if err := <-errCh; err != nil {
				t.Errorf("daemon: %v", err)
			}
		}()

		ctx, timeoutCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer timeoutCancel()
		var spawnResp protocol.SpawnResponse
		if err := client.Call(ctx, "/v1/spawn", protocol.SpawnRequest{
			Agent: "codex", Mode: protocol.ModeReadonly, SpecFile: brief, Cwd: dir,
		}, &spawnResp); err != nil {
			t.Fatalf("spawn: %v", err)
		}

		var liveEvents []protocol.NormalizedEvent
		if err := client.StreamLogs(ctx, spawnResp.DispatchID, func(ev protocol.NormalizedEvent) {
			liveEvents = append(liveEvents, ev)
			if ev.Text == "ready" {
				_ = os.WriteFile(gate, nil, 0o600)
			}
		}); err != nil {
			t.Fatalf("live StreamLogs: %v", err)
		}
		var liveBig protocol.NormalizedEvent
		for _, ev := range liveEvents {
			if len(ev.Text) == bigSize {
				liveBig = ev
				break
			}
		}
		if liveBig.Seq == 0 || liveBig.Truncated {
			t.Fatalf("expected full %d-byte live event, got events=%d big=%+v", bigSize, len(liveEvents), liveBig)
		}

		// Reconnect (pure replay from disk): must return the identical full event for the same seq.
		var replayBig protocol.NormalizedEvent
		if err := client.StreamLogs(ctx, spawnResp.DispatchID, func(ev protocol.NormalizedEvent) {
			if ev.Seq == liveBig.Seq {
				replayBig = ev
			}
		}); err != nil {
			t.Fatalf("replay StreamLogs: %v", err)
		}
		if replayBig.Text != liveBig.Text || replayBig.Truncated {
			t.Fatalf("replay mismatch for seq %d: replay len=%d truncated=%t, live len=%d",
				liveBig.Seq, len(replayBig.Text), replayBig.Truncated, len(liveBig.Text))
		}

		// Paged POST /v1/logs must still apply the 64 KiB preview budget.
		var paged protocol.LogsResponse
		if err := client.Call(ctx, "/v1/logs", protocol.LogsRequest{
			DispatchID: spawnResp.DispatchID, Cursor: liveBig.Seq - 1, Limit: 10,
		}, &paged); err != nil {
			t.Fatalf("paged /v1/logs: %v", err)
		}
		if len(paged.Events) != 1 {
			t.Fatalf("expected one paged event, got %d", len(paged.Events))
		}
		if !paged.PreviewTruncated || !paged.Events[0].Truncated || len(paged.Events[0].Text) >= bigSize {
			t.Fatalf("expected paged /v1/logs preview truncation, got preview_truncated=%t len=%d event_len=%d",
				paged.PreviewTruncated, len(paged.Events), len(paged.Events[0].Text))
		}
	})

	t.Run("stop_drains_sigterm_final_event", func(t *testing.T) {
		dir, paths := testPaths(t, "sm-follow-stop-*")
		trapEntered := filepath.Join(dir, "trap-entered")
		releaseLast := filepath.Join(dir, "release-last")
		binary := filepath.Join(dir, "fake-codex")
		brief := filepath.Join(dir, "brief.md")
		script := fmt.Sprintf(`#!/bin/sh
case "$*" in
  "exec --help") echo "--model" ;;
  exec\ *)
    cat >/dev/null
    trap 'touch %q; while [ ! -f %q ]; do sleep 0.01; done; printf '\''{"type":"item.completed","item":{"id":"m2","type":"agent_message","text":"last"}}\n'\''; exit 0' TERM
    printf '{"type":"item.completed","item":{"id":"m1","type":"agent_message","text":"first"}}\n'
    sleep 30 &
    wait $!
    ;;
  *) exit 1 ;;
esac
`, trapEntered, releaseLast)
		cfg := fmt.Sprintf(`{"agents":{"codex":{"binary":%q,"disable_mcp":false}}}`, binary)
		for p, body := range map[string]string{binary: script, brief: "test", paths.ConfigPath: cfg} {
			if err := os.WriteFile(p, []byte(body), 0o700); err != nil {
				t.Fatal(err)
			}
		}
		cancel, client, errCh := startTestDaemon(t, paths)
		defer func() {
			cancel()
			if err := <-errCh; err != nil {
				t.Errorf("daemon: %v", err)
			}
		}()

		ctx, timeoutCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer timeoutCancel()
		var spawnResp protocol.SpawnResponse
		if err := client.Call(ctx, "/v1/spawn", protocol.SpawnRequest{
			Agent: "codex", Mode: protocol.ModeReadonly, SpecFile: brief, Cwd: dir,
		}, &spawnResp); err != nil {
			t.Fatalf("spawn: %v", err)
		}

		// Wait until "first" is persisted on disk.
		waitDeadline := time.Now().Add(5 * time.Second)
		for {
			var paged protocol.LogsResponse
			if err := client.Call(ctx, "/v1/logs", protocol.LogsRequest{DispatchID: spawnResp.DispatchID}, &paged); err == nil && len(paged.Events) >= 1 {
				break
			}
			if time.Now().After(waitDeadline) {
				t.Fatal("timed out waiting for first event on disk")
			}
			time.Sleep(15 * time.Millisecond)
		}

		// Trigger Stop; StopDispatch marks exec_status=stopped before the worker finishes its SIGTERM handler.
		stopDone := make(chan protocol.StopResponse, 1)
		stopErr := make(chan error, 1)
		go func() {
			var sr protocol.StopResponse
			if err := client.Call(ctx, "/v1/stop", protocol.StopRequest{DispatchID: spawnResp.DispatchID}, &sr); err != nil {
				stopErr <- err
				return
			}
			stopDone <- sr
		}()

		// Wait until the worker is paused inside its SIGTERM handler (so DB is stopped, writer still open, "last" not yet emitted).
		for {
			if _, err := os.Stat(trapEntered); err == nil {
				break
			}
			if time.Now().After(waitDeadline) {
				t.Fatal("timed out waiting for worker to enter SIGTERM trap")
			}
			time.Sleep(10 * time.Millisecond)
		}

		// Start follow now: ExecStatus is already stopped and events.ndjson ends at a newline after "first",
		// yet follow must wait for writer closure and drain "last".
		firstSeen := make(chan struct{}, 1)
		var gotTexts []string
		followDone := make(chan error, 1)
		go func() {
			followDone <- client.StreamLogs(ctx, spawnResp.DispatchID, func(ev protocol.NormalizedEvent) {
				if ev.Text != "" {
					gotTexts = append(gotTexts, ev.Text)
					if ev.Text == "first" {
						select {
						case firstSeen <- struct{}{}:
						default:
						}
					}
				}
			})
		}()

		select {
		case <-firstSeen:
		case err := <-followDone:
			t.Fatalf("StreamLogs exited before emitting first: err=%v texts=%v", err, gotTexts)
		case <-ctx.Done():
			t.Fatal("timed out waiting for first event from StreamLogs")
		}
		// Ensure StreamLogs stays open while the writer is still alive, then release the SIGTERM handler.
		select {
		case err := <-followDone:
			t.Fatalf("StreamLogs exited prematurely before writer closed: err=%v texts=%v", err, gotTexts)
		case <-time.After(40 * time.Millisecond):
		}
		if err := os.WriteFile(releaseLast, nil, 0o600); err != nil {
			t.Fatal(err)
		}

		if err := <-followDone; err != nil {
			t.Fatalf("StreamLogs error: %v", err)
		}
		select {
		case err := <-stopErr:
			t.Fatalf("stop error: %v", err)
		case sr := <-stopDone:
			if !sr.Confirmed {
				t.Fatalf("expected stop confirmed=true, got %+v", sr)
			}
		}
		if !slices.Equal(gotTexts, []string{"first", "last"}) {
			t.Fatalf("expected follow to drain [first last], got %v", gotTexts)
		}
	})
}
