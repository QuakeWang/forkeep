package daemon

import (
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

func TestSendRejectsServiceTierBeforeInterrupt(t *testing.T) {
	ctx := context.Background()
	dir, paths := testPaths(t, "sm-send-*")
	binary := filepath.Join(dir, "codex")
	brief := filepath.Join(dir, "brief.md")
	script := `#!/bin/sh
cat >/dev/null
echo '{"type":"thread.started","thread_id":"s1"}'
exec sleep 30
`
	cfg := fmt.Sprintf(`{"agents":{"codex":{"binary":%q,"disable_mcp":false}}}`, binary)
	for path, contents := range map[string]string{binary: script, brief: "test", paths.ConfigPath: cfg} {
		if err := os.WriteFile(path, []byte(contents), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	cancel, client, done := startTestDaemon(t, paths)
	defer func() {
		if err := client.Shutdown(ctx, true); err != nil {
			t.Errorf("shutdown: %v", err)
			cancel()
		}
		if err := <-done; err != nil {
			t.Errorf("daemon: %v", err)
		}
	}()
	var sp protocol.SpawnResponse
	if err := client.Call(ctx, "/v1/spawn", protocol.SpawnRequest{Agent: "codex", Cwd: dir, SpecFile: brief}, &sp); err != nil {
		t.Fatal(err)
	}
	current := func() protocol.PSTaskSummary {
		t.Helper()
		var ps protocol.PSResponse
		if err := client.Get(ctx, "/v1/ps", &ps); err != nil || len(ps.Tasks) != 1 {
			t.Fatalf("ps: %+v, %v", ps, err)
		}
		return ps.Tasks[0]
	}
	deadline := time.Now().Add(5 * time.Second)
	for current().Task.ProviderSessionID != "s1" {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for the running session")
		}
		time.Sleep(20 * time.Millisecond)
	}

	req := map[string]any{"task_id": sp.TaskID, "body_file": brief, "interrupt": true, "service_tier": "fast"}
	var body *protocol.ErrorBody
	if err := client.Call(ctx, "/v1/send", req, nil); !errors.As(err, &body) || body.Code != "unsupported_service_tier" {
		t.Errorf("expected unsupported_service_tier, got %v", err)
	}
	got := current()
	if got.Task.Status != protocol.TaskRunning || got.Task.ActiveDispatchID != sp.DispatchID || got.LatestDispatch == nil ||
		got.LatestDispatch.ID != sp.DispatchID || got.LatestDispatch.ExecStatus != protocol.ExecRunning || got.LatestDispatch.SeqNo != 1 {
		t.Fatalf("send changed the running dispatch: %+v, %+v", got.Task, got.LatestDispatch)
	}
}

func TestCloseBulkRPC(t *testing.T) {
	ctx := context.Background()
	_, paths := testPaths(t, "sm-close-*")
	st, err := store.Open(paths.DBPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	task := protocol.Task{ID: "task_old", Name: "review", RepoRoot: paths.DataDir, WorktreePath: paths.DataDir,
		Placement: protocol.PlacementCurrent, Mode: protocol.ModeReadonly, Status: protocol.TaskDormant, UpdatedAt: 1}
	d := protocol.Dispatch{ID: "disp_old", TaskID: task.ID, ExecStatus: protocol.ExecCompleted}
	if err := st.CreateTaskAndDispatch(ctx, task, d, false); err != nil {
		t.Fatal(err)
	}
	cancel, client, done := startTestDaemon(t, paths)
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("daemon: %v", err)
		}
	}()
	for _, tc := range []struct{ raw, code string }{
		{"", "invalid_json"},
		{" \t\n", "invalid_json"},
		{`{"older_than_sec":86400,"dryRun":true}`, "invalid_json"},
		{`{"older_than_sec":86400}{}`, "invalid_json"},
		{`{"older_than_sec":86400,"cwd":null,"dry_run":null}`, "invalid_json"},
		{`{"missing_workspace":true,"older_than_sec":null}`, "invalid_json"},
		{`{"older_than_sec":86400,"dry_run":true,"dry_run":false}`, "invalid_json"},
		{`{"older_than_sec":86400,"dry_run":true,"DRY_RUN":false}`, "invalid_json"},
		{`{"older_than_sec":86400,"DRY_RUN":true}`, "invalid_json"},
		{`null`, "invalid_json"},
		{`[]`, "invalid_json"},
		{`{"older_than_sec":86400,"cwd":""}`, "invalid_cwd"},
	} {
		resp, err := client.http.Post("http://unix/v1/close/bulk", "application/json", strings.NewReader(tc.raw))
		if err != nil {
			t.Fatal(err)
		}
		var env protocol.Envelope
		err = json.NewDecoder(resp.Body).Decode(&env)
		resp.Body.Close()
		if err != nil || env.OK || env.Error == nil || env.Error.Code != tc.code {
			t.Fatalf("POST %s: env=%+v err=%v", tc.raw, env, err)
		}
		if got, err := st.GetTask(ctx, task.ID); err != nil || got.Status != protocol.TaskDormant {
			t.Fatalf("task changed after invalid request %s: %+v, %v", tc.raw, got, err)
		}
	}
	age := int64(86400)
	for _, action := range []string{"would_close", "closed"} {
		req := protocol.CloseBulkRequest{OlderThanSec: &age, ReadonlyOnly: true, DryRun: action == "would_close"}
		var resp protocol.CloseBulkResponse
		if err := client.Call(ctx, "/v1/close/bulk", req, &resp); err != nil {
			t.Fatal(err)
		}
		want := protocol.CloseBulkItem{TaskID: task.ID, TaskName: task.Name, RepoRoot: task.RepoRoot,
			WorktreePath: task.WorktreePath, Mode: task.Mode, Action: action, Reason: "dormant >= 24h"}
		if len(resp.Items) != 1 || resp.Items[0] != want {
			t.Fatalf("got %+v, want %+v", resp, want)
		}
	}
	if got, err := st.GetTask(ctx, task.ID); err != nil || got.Status != protocol.TaskClosed || got.UpdatedAt != 1 {
		t.Fatalf("archived task: %+v, %v", got, err)
	}
}

func TestWorktreeGCRPC(t *testing.T) {
	_, paths := testPaths(t, "sm-wt-gc-*")
	cancel, client, done := startTestDaemon(t, paths)
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("daemon: %v", err)
		}
	}()
	const url = "http://unix/v1/gc"
	resp, err := client.http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("GET /v1/gc: %s", resp.Status)
	}
	for _, raw := range []string{"", `{"unknown":true}`} {
		resp, err := client.http.Post(url, "application/json", strings.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		var env protocol.Envelope
		err = json.NewDecoder(resp.Body).Decode(&env)
		resp.Body.Close()
		if err != nil || env.OK || env.Error == nil || env.Error.Code != "invalid_json" {
			t.Fatalf("POST %q: env=%+v err=%v", raw, env, err)
		}
	}
	var result protocol.GCResponse
	if err := client.Call(context.Background(), "/v1/gc", protocol.GCRequest{}, &result); err != nil || result.Items == nil || len(result.Items) != 0 {
		t.Fatalf("expected empty GC array, got %#v, %v", result, err)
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
	for _, raw := range []string{"", " \t\n", "null", "[]", "{}{}", `{"older_than_sec":null}`,
		`{"dry_run":null}`, `{"dryRun":true}`, `{"dry_run":true,"dry_run":false}`, `{"older_than_sec":0,"older_than_sec":1}`} {
		resp, err := client.http.Post("http://unix/v1/gc/artifacts", "application/json", strings.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		var env protocol.Envelope
		err = json.NewDecoder(resp.Body).Decode(&env)
		resp.Body.Close()
		if err != nil || env.OK || env.Error == nil || env.Error.Code != "invalid_json" {
			t.Fatalf("POST %q: env=%+v err=%v", raw, env, err)
		}
		if data, err := os.ReadFile(log); err != nil || string(data) != "{}\n" {
			t.Fatalf("log changed after invalid request %q: %q, %v", raw, data, err)
		}
	}
	var result protocol.GCArtifactsResponse
	if err := client.Call(ctx, "/v1/gc/artifacts", protocol.GCArtifactsRequest{}, &result); err != nil ||
		len(result.Items) != 1 || result.Items[0].Action != "removed" || result.ReclaimedBytes != 3 {
		t.Fatalf("default cleanup: %+v, %v", result, err)
	}
	if _, err := os.Stat(log); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("log still present: %v", err)
	}
	resp, err := client.http.Get("http://unix/v1/logs?dispatch=disp_old&follow=1")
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
	payload := strings.Repeat(`{"seq":1,"kind":"message","text":"ok"}`+"\n", numEvents)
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
		if err := os.WriteFile(filepath.Join(dDir, "events.ndjson"), []byte(payload), 0o600); err != nil {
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
