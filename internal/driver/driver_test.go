package driver

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/QuakeWang/forkeep/internal/protocol"
)

func fakeBinary(t *testing.T, script string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "test agent's binary")
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"+script+"\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestDriverBinaryOverrides(t *testing.T) {
	path := fakeBinary(t, `
case "$*" in
  --version) echo warning >&2; printf '\n  test version  \nextra\n' ;;
  models) printf 'agy-model\tTest model\ncursor-model - Test model\n' ;;
  "$EXPECTED_CODEX_ARGS")
    read -r init; echo '{"id":1,"result":{}}'
    read -r ready; read -r list; echo '{"id":2,"result":{"data":[{"id":"codex-model"}]}}' ;;
  *) exit 3 ;;
esac`)
	ctx := context.Background()
	t.Setenv("EXPECTED_CODEX_ARGS", `-c approval_policy="never" app-server`)
	quoted := "'" + filepath.Dir(path) + `/test agent'\''s binary' `
	for _, d := range []Driver{CodexDriver{Binary: path}, AgyDriver{Binary: path}, ClaudeDriver{Binary: path}, CursorDriver{Binary: path}} {
		for _, session := range []string{"", "s1"} {
			cmd, err := d.BuildCommand(LaunchSpec{Sandbox: protocol.SandboxWorkspaceWrite, ResumeSessionID: session})
			if err != nil || cmd.Binary != path || d.BinaryName() != path {
				t.Fatalf("%s session %q: %+v, %v", d.ID(), session, cmd, err)
			}
		}
		if got := d.ResumeHint("s1", ""); !strings.HasPrefix(got, quoted) {
			t.Errorf("%s hint = %q", d.ID(), got)
		}
		if rep := d.ProbeHealth(ctx); !rep.Installed || rep.Binary != path || rep.Version != "test version" || rep.Note != "" {
			t.Errorf("%s health: %+v", d.ID(), rep)
		}
		models, err := d.ListModels(ctx)
		if err != nil || len(models) == 0 || models[0].AgentID != d.ID() {
			t.Errorf("%s models: %+v, %v", d.ID(), models, err)
		} else if d.ID() != "claude" && (len(models) != 1 || models[0].ID != d.ID()+"-model") {
			t.Errorf("%s ignored binary override: %+v", d.ID(), models)
		}
	}
	t.Setenv("EXPECTED_CODEX_ARGS", `-c approval_policy="never" -c features.plugins=false -c features.apps=false app-server`)
	if models, err := (CodexDriver{Binary: path, DisableMCP: true}).ListModels(ctx); err != nil || len(models) != 1 || models[0].ID != "codex-model" {
		t.Errorf("codex models with MCP disabled: %+v, %v", models, err)
	}
}

func TestSanitizeParentEnv(t *testing.T) {
	keep := []string{"PATH=/bin", "CODEX_HOME=/codex", "CLAUDE_CONFIG_DIR=/claude", "HTTPS_PROXY=http://proxy",
		"OPENAI_API_KEY=a=b", "CLAUDECODE_EXTRA=1", "CODEX_CI_EXTRA=2", "ORCA=3"}
	env := append([]string{
		"CLAUDECODE=1", "CLAUDE_CODE_SESSION_ID=id", "CLAUDE_CODE_ENTRYPOINT=cli",
		"CODEX_THREAD_ID=id", "CODEX_SESSION_ID=id", "CODEX_TOOL_CALL_ID=id", "CODEX_CI=",
		"ORCA_TASK_ID=id", "ORCA_OTHER=value",
	}, keep...)
	if got := SanitizeParentEnv(env); !slices.Equal(got, keep) {
		t.Fatalf("sanitized environment = %q, want %q", got, keep)
	}
}

func TestProbeBinaryVersionFailure(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing")
	if r := probeBinaryVersion(context.Background(), "test", missing); r.Installed || !strings.Contains(r.Note, missing) {
		t.Fatalf("missing binary: %+v", r)
	}
	path := fakeBinary(t, `echo ignored; printf '\nfailed\nmore\n' >&2; exit 2`)
	if r := probeBinaryVersion(context.Background(), "test", path); r.Installed || r.Binary != path || r.Version != "" || r.Note != "failed" {
		t.Fatalf("failed probe: %+v", r)
	}
}

func TestProbeCancellationClosesChildPipes(t *testing.T) {
	d := CodexDriver{Binary: fakeBinary(t, "sleep 10 & wait")}
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if _, err := d.ListModels(ctx); err != context.DeadlineExceeded || time.Since(start) > 3*time.Second {
		t.Fatalf("expected prompt model probe timeout, got %v after %s", err, time.Since(start))
	}
}

func TestSuccessfulProbesKillBackgroundChildren(t *testing.T) {
	ctx := context.Background()
	pidFile := filepath.Join(t.TempDir(), "pid")
	t.Setenv("PIDFILE", pidFile)
	path := fakeBinary(t, `
sleep 30 >/dev/null 2>&1 &
echo $! > "$PIDFILE"
case "$1" in
  --version) echo v1 ;;
  models) printf 'model\tModel\nmodel - Model\n' ;;
  -c) echo '[]' ;;
esac`)
	checkChild := func() {
		t.Helper()
		raw, err := os.ReadFile(pidFile)
		if err != nil {
			t.Fatal(err)
		}
		pid, err := strconv.Atoi(strings.TrimSpace(string(raw)))
		if err != nil || pid <= 0 {
			t.Fatalf("invalid child pid %q", raw)
		}
		deadline := time.Now().Add(time.Second)
		for syscall.Kill(pid, 0) == nil {
			if time.Now().After(deadline) {
				_ = syscall.Kill(pid, syscall.SIGKILL)
				t.Errorf("probe left child %d running", pid)
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if err := os.Remove(pidFile); err != nil {
			t.Fatal(err)
		}
	}
	if rep := probeBinaryVersion(ctx, "test", path); !rep.Installed || rep.Version != "v1" {
		t.Errorf("version: %+v", rep)
	}
	checkChild()
	if models, err := (AgyDriver{Binary: path}).ListModels(ctx); err != nil || len(models) != 1 {
		t.Errorf("models: %+v, %v", models, err)
	}
	checkChild()
	if models, err := (CursorDriver{Binary: path}).ListModels(ctx); err != nil || len(models) != 1 {
		t.Errorf("cursor models: %+v, %v", models, err)
	}
	checkChild()
	if _, err := (CodexDriver{Binary: path, DisableMCP: true}).PrepareLaunch(ctx, LaunchSpec{}); err != nil {
		t.Errorf("prepare: %v", err)
	}
	checkChild()
}

func TestCodexPreparedCommands(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("EXPECTED_DIR", dir)
	t.Setenv("GIT_DIR", "/wrong/repo")
	t.Setenv("CODEX_THREAD_ID", "parent")
	d := CodexDriver{DisableMCP: true, Binary: fakeBinary(t, `
[ . -ef "$EXPECTED_DIR" ] && [ -z "$GIT_DIR" ] && [ -z "$CODEX_THREAD_ID" ] || exit 1
[ "$*" = "-c features.plugins=false -c features.apps=false mcp list --json" ] || exit 2
printf '%s\n' '[{"name":"foo.bar","env":{"key":"secret"}},{"name":"a\\b"},{"name":"a\"b"},{"name":"foo-bar"},{"name":"foo.bar"}]'`)}
	spec, err := d.PrepareLaunch(context.Background(), LaunchSpec{WorkDir: dir, Prompt: "do work", Model: "test-model-alpha", WritableDirs: []string{"/one", "/two words"}})
	if err != nil || spec.MCPPolicy == nil || !slices.Equal(spec.MCPPolicy.DisabledServers, []string{`a"b`, `a\b`, "foo-bar", "foo.bar"}) {
		t.Fatalf("prepare: %+v, %v", spec.MCPPolicy, err)
	}
	const override = `mcp_servers={"a\"b"={enabled=false},"a\\b"={enabled=false},"foo-bar"={enabled=false},"foo.bar"={enabled=false}}`
	mcp := []string{"-c", "features.plugins=false", "-c", "features.apps=false", "-c", override}
	fresh := []string{"exec", "--json", "--skip-git-repo-check", "-C", dir, "-m", "test-model-alpha"}
	resume := []string{"exec", "resume", "--json", "--skip-git-repo-check", "-m", "test-model-alpha"}
	check := func(sandbox protocol.SandboxPolicy, session string, prefix []string, flags ...string) {
		t.Helper()
		spec.Sandbox, spec.ResumeSessionID = sandbox, session
		cmd, err := d.BuildCommand(spec)
		want := slices.Concat(prefix, flags, mcp)
		if session != "" {
			want = append(want, session)
		}
		if err != nil || cmd.Stdin != "do work" || !slices.Equal(cmd.Args, append(want, "-")) {
			t.Errorf("%s session %q: %q, %v", sandbox, session, cmd.Args, err)
		}
	}
	check(protocol.SandboxReadonly, "", fresh, "-s", "read-only", "-c", `approval_policy="never"`)
	check(protocol.SandboxFullAccess, "", fresh, "--dangerously-bypass-approvals-and-sandbox")
	check(protocol.SandboxReadonly, "s1", resume, "-c", `sandbox_mode="read-only"`, "-c", `approval_policy="never"`)
	check(protocol.SandboxFullAccess, "s1", resume, "--dangerously-bypass-approvals-and-sandbox")

	for _, tc := range []struct {
		dirs  []string
		roots string
	}{
		{spec.WritableDirs, `["/one","/two words"]`},
		{[]string{`/a"b\c`}, `["/a\"b\\c"]`},
		{nil, `[]`},
	} {
		spec.WritableDirs = tc.dirs
		roots := "sandbox_workspace_write.writable_roots=" + tc.roots
		check(protocol.SandboxWorkspaceWrite, "", fresh, "--approve-for-me", "-c", roots)
		check(protocol.SandboxWorkspaceWrite, "s1", resume, "-c", `sandbox_mode="workspace-write"`, "-c", `approval_policy="never"`, "-c", roots)
	}
	spec.Sandbox, spec.WritableDirs = protocol.SandboxWorkspaceWrite, []string{"/bad\npath"}
	if _, err := d.BuildCommand(spec); err == nil || !strings.Contains(err.Error(), "invalid writable directory") {
		t.Fatalf("invalid path: %v", err)
	}
}

func TestCodexMCPPolicyRequiredAndOptOut(t *testing.T) {
	spec := LaunchSpec{Sandbox: protocol.SandboxReadonly}
	d := CodexDriver{DisableMCP: true, Binary: fakeBinary(t, "echo '[]'")}
	if _, err := d.BuildCommand(spec); err == nil {
		t.Fatal("unprepared launch accepted")
	}
	prepared, probeErr := d.PrepareLaunch(context.Background(), spec)
	cmd, err := d.BuildCommand(prepared)
	want := []string{"exec", "--json", "--skip-git-repo-check", "-s", "read-only", "-c", `approval_policy="never"`, "-c", "features.plugins=false", "-c", "features.apps=false", "-"}
	if probeErr != nil || err != nil || !slices.Equal(cmd.Args, want) {
		t.Fatalf("empty policy: %q, %v, %v", cmd.Args, probeErr, err)
	}
	d = CodexDriver{Binary: filepath.Join(t.TempDir(), "missing")}
	if got, err := d.PrepareLaunch(context.Background(), spec); err != nil || got.MCPPolicy != nil {
		t.Fatalf("opt-out: %+v, %v", got, err)
	}
}

func TestServiceTierCommands(t *testing.T) {
	d := CodexDriver{}
	for _, tier := range []string{"", "fast", "default", "priority", "flex", "UltraFast"} {
		cmd, err := d.BuildCommand(LaunchSpec{Sandbox: protocol.SandboxReadonly, ServiceTier: tier})
		if err != nil || (tier == "" && slices.Contains(cmd.Args, "--service-tier")) ||
			(tier != "" && !hasFlagValue(cmd.Args, "--service-tier", tier)) {
			t.Errorf("tier %q: %q, %v", tier, cmd.Args, err)
		}
	}
	for _, tc := range []struct {
		drv           Driver
		tier, session string
	}{
		{d, "two words", ""}, {d, "a\x00b", ""}, {d, "fast", "s1"},
		{ClaudeDriver{}, "fast", ""}, {AgyDriver{}, "fast", ""}, {CursorDriver{}, "fast", ""},
	} {
		spec := LaunchSpec{Sandbox: protocol.SandboxReadonly, ServiceTier: tc.tier, ResumeSessionID: tc.session}
		if _, err := tc.drv.BuildCommand(spec); err == nil || !strings.Contains(err.Error(), "--service-tier") {
			t.Errorf("%s tier %q session %q: %v", tc.drv.ID(), tc.tier, tc.session, err)
		}
	}
}

func TestCodexServiceTierProbe(t *testing.T) {
	ctx := context.Background()
	binary := fakeBinary(t, `
if [ "$*" = "exec --help" ]; then echo '  -s, --service-tier=<TIER>'; else echo '[]'; fi`)
	for _, disableMCP := range []bool{false, true} {
		d := CodexDriver{Binary: binary, DisableMCP: disableMCP}
		spec, err := d.PrepareLaunch(ctx, LaunchSpec{ServiceTier: "fast"})
		if err != nil || spec.ServiceTier != "fast" || (spec.MCPPolicy != nil) != disableMCP {
			t.Fatalf("disable_mcp=%t: %+v, %v", disableMCP, spec, err)
		}
	}
	for _, script := range []string{`echo '--model <MODEL>'`, `echo '--service-tier-preview'`,
		`echo 'warning: --service-tier is not supported' >&2`, `echo '--service-tier'; exit 2`} {
		d := CodexDriver{Binary: fakeBinary(t, script)}
		if _, err := d.PrepareLaunch(ctx, LaunchSpec{}); err != nil {
			t.Errorf("empty tier should skip probe: %v", err)
		}
		_, err := d.PrepareLaunch(ctx, LaunchSpec{ServiceTier: "default"})
		if body, ok := err.(*protocol.ErrorBody); !ok || body.Code != "unsupported_service_tier" ||
			!strings.Contains(strings.Join(body.NextSteps, " "), "0.180.0+") {
			t.Errorf("script %q: %v", script, err)
		}
	}
}

func TestCodexListModelServiceTiers(t *testing.T) {
	d := CodexDriver{Binary: fakeBinary(t, `
read -r init; echo '{"id":1,"result":{}}'
read -r ready; read -r list
echo '{"id":2,"result":{"data":[{"id":"new","serviceTiers":[{"id":" UltraFast "},{"id":"ultrafast"}],"additionalSpeedTiers":["ignored"]},{"id":"old","additionalSpeedTiers":["Flex","PRIORITY","flex"]}]}}'`)}
	models, err := d.ListModels(context.Background())
	if err != nil || len(models) != 2 || !slices.Equal(models[0].SupportedServiceTiers, []string{"UltraFast"}) ||
		!slices.Equal(models[1].SupportedServiceTiers, []string{"Flex", "PRIORITY"}) {
		t.Fatalf("model tiers: %+v, %v", models, err)
	}
}

func TestCodexMCPProbeRedactsStderr(t *testing.T) {
	d := CodexDriver{Binary: fakeBinary(t, "echo stderr-secret >&2; exit 2"), DisableMCP: true}
	log, err := os.CreateTemp(t.TempDir(), "stderr")
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	original := os.Stderr
	os.Stderr = log
	defer func() { os.Stderr = original }()
	if _, err := d.PrepareLaunch(context.Background(), LaunchSpec{}); err == nil {
		t.Fatal("expected probe failure")
	}
	raw, err := os.ReadFile(log.Name())
	if err != nil || strings.Contains(string(raw), "stderr-secret") || !strings.Contains(string(raw), "exit status 2") {
		t.Fatalf("expected only safe failure details, got %q, %v", raw, err)
	}
}

func TestCodexMCPProbeFailsClosed(t *testing.T) {
	for _, tc := range []struct{ name, script, hint string }{
		{"exit", "echo stdout-secret; echo stderr-secret >&2; exit 2", "command exited with error (exit status 2)"},
		{"invalid_json", "echo null", "JSON array"},
		{"invalid_name", `printf '%s' '[{"name":"secret\u007f"}]'`, "invalid MCP server name"},
		{"timeout", "sleep 10 & wait", "deadline exceeded"},
	} {
		d := CodexDriver{Binary: fakeBinary(t, tc.script), DisableMCP: true}
		timeout := 5 * time.Second
		if tc.name == "timeout" {
			timeout = 200 * time.Millisecond
		}
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		_, err := d.PrepareLaunch(ctx, LaunchSpec{})
		cancel()
		body, ok := err.(*protocol.ErrorBody)
		if !ok || body.Code != "mcp_probe_failed" || !strings.Contains(body.Message, tc.hint) || strings.Contains(body.Message, "daemon.log") ||
			len(body.NextSteps) == 0 || strings.Contains(body.Error()+strings.Join(body.NextSteps, ""), "secret") {
			t.Errorf("%s: missing safe probe error or hint", tc.name)
		}
	}
}

func TestCodexEffortProbe(t *testing.T) {
	check := func(t *testing.T, path, workDir, session string, modern bool) {
		t.Helper()
		drv := CodexDriver{Binary: path}
		spec, err := drv.PrepareLaunch(context.Background(), LaunchSpec{
			WorkDir: workDir, Sandbox: protocol.SandboxReadonly, ResumeSessionID: session, Effort: "persistent",
		})
		if err != nil {
			t.Fatalf("PrepareLaunch(session=%q): %v", session, err)
		}
		cmd, err := drv.BuildCommand(spec)
		if err != nil || hasFlagValue(cmd.Args, "--effort", "persistent") != modern ||
			hasFlagValue(cmd.Args, "-c", `model_reasoning_effort="persistent"`) == modern {
			t.Errorf("session=%q modern=%t: %q, %v", session, modern, cmd.Args, err)
		}
	}

	// Fresh vs resume detection (including stderr), plus rejecting prefix-matching flags like --effort-level.
	path := fakeBinary(t, `case "$*" in
  "exec --help") printf 'warning: ' >&2; echo "  --effort <VALUE>" ;;
  "exec resume --help") printf 'warning: '; echo "  --effort-level <VALUE>" >&2 ;;
esac`)
	check(t, path, "", "", true)
	check(t, path, "", "session", false)
	check(t, path+".missing", "", "", false)

	// Probe failure and timeout fall back to -c within the time bound; caller cancellation propagates.
	flaky := fakeBinary(t, `case "$TEST_PROBE" in failure) exit 1 ;; timeout) exec sleep 20 ;; *) echo "--effort <LEVEL>" ;; esac`)
	for _, tc := range []struct{ name, session string }{{"failure", ""}, {"timeout", "session"}} {
		t.Setenv("TEST_PROBE", tc.name)
		old := codexHelpProbeTimeout
		if tc.name == "timeout" {
			codexHelpProbeTimeout = 100 * time.Millisecond
		}
		start := time.Now()
		check(t, flaky, "", tc.session, false)
		codexHelpProbeTimeout = old
		if time.Since(start) > 2*time.Second {
			t.Fatalf("%s probe fallback exceeded its time bound", tc.name)
		}
	}
	t.Setenv("TEST_PROBE", "timeout")
	cancelCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := (CodexDriver{Binary: flaky}).PrepareLaunch(cancelCtx, LaunchSpec{Sandbox: protocol.SandboxReadonly, Effort: "high"}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("caller cancellation should propagate, got %v", err)
	}
	t.Setenv("TEST_PROBE", "")
	check(t, flaky, "", "", true)

	// BuildCommand must stay pure (no subprocess probe) and PrepareLaunch shares one probe across flags.
	pureBin := fakeBinary(t, `echo "$*" >> "$0.probes"; echo '  --effort <V> --service-tier <T>'`)
	if _, err := (CodexDriver{Binary: pureBin}).BuildCommand(LaunchSpec{Sandbox: protocol.SandboxReadonly, Effort: "high"}); err != nil {
		t.Fatalf("pure BuildCommand: %v", err)
	}
	if _, err := os.Stat(pureBin + ".probes"); !os.IsNotExist(err) {
		t.Fatalf("BuildCommand invoked probe subprocess: %v", err)
	}
	spec, err := (CodexDriver{Binary: pureBin}).PrepareLaunch(context.Background(), LaunchSpec{Sandbox: protocol.SandboxReadonly, Effort: "high", ServiceTier: "fast"})
	if err != nil || !spec.UseEffortFlag {
		t.Fatalf("PrepareLaunch combined flags: %+v, %v", spec, err)
	}
	if got, err := os.ReadFile(pureBin + ".probes"); err != nil || string(got) != "exec --help\n" {
		t.Fatalf("expected single shared --help probe, got %q, %v", got, err)
	}

	// Probe runs inside spec.WorkDir.
	dirModern, dirLegacy := t.TempDir(), t.TempDir()
	_ = os.WriteFile(filepath.Join(dirLegacy, "legacy-marker"), nil, 0o600)
	shim := fakeBinary(t, `if [ -f legacy-marker ]; then echo '  --config <V>'; else echo '  --effort <V> --service-tier <T>'; fi`)
	check(t, shim, dirModern, "", true)
	check(t, shim, dirLegacy, "", false)
}

func TestCodexParseLine(t *testing.T) {
	d := CodexDriver{}

	if evs := d.ParseLine([]byte(`{"type":"thread.started","thread_id":"s1"}`)); len(evs) != 1 || evs[0].ProviderSessionID != "s1" {
		t.Fatalf("unexpected thread.started: %+v", evs)
	}
	for _, tc := range []struct {
		line  string
		phase protocol.MessagePhase
	}{
		{`{"type":"item.completed","item":{"type":"agent_message","phase":"commentary","text":"checking"}}`, protocol.MessagePhaseCommentary},
		{`{"type":"item.completed","item":{"type":"agent_message","phase":"final_answer","text":"done"}}`, protocol.MessagePhaseFinalAnswer},
		{`{"type":"item.completed","item":{"type":"agent_message","text":"legacy"}}`, protocol.MessagePhaseUnknown},
		{`{"type":"item.completed","item":{"type":"agent_message","phase":"other","text":"other"}}`, protocol.MessagePhaseUnknown},
	} {
		evs := d.ParseLine([]byte(tc.line))
		if len(evs) != 1 || evs[0].Kind != protocol.EventMessage || evs[0].MessagePhase != tc.phase || evs[0].MessageScope != protocol.MessageScopeRoot {
			t.Errorf("%s: got %+v, want phase=%s", tc.line, evs, tc.phase)
		}
	}
	const missingMessage = `{"type":"turn.failed"}`
	if evs := d.ParseLine([]byte(missingMessage)); len(evs) != 1 || !evs[0].TerminalError || !evs[0].ErrorFallback || evs[0].Text != missingMessage {
		t.Errorf("expected raw terminal fallback: %+v", evs)
	}
	for _, tc := range []struct{ line, id, phase, text string }{
		{`{"type":"item.started","item":{"id":"c","type":"command_execution","command":"pwd"}}`, "c", protocol.ToolPhaseStarted, "bash: pwd"},
		{`{"type":"item.started","item":{"id":"c","type":"command_execution","exit_code":7}}`, "c", protocol.ToolPhaseStarted, ""},
		{`{"type":"item.started","item":{"type":"command_execution","command":"pwd"}}`, "", protocol.ToolPhaseStarted, "bash: pwd"},
		{`{"type":"item.completed","item":{"id":"c","type":"command_execution","command":"pwd","aggregated_output":"output"}}`, "c", protocol.ToolPhaseCompleted, ""},
		{`{"type":"item.completed","item":{"id":"c","type":"command_execution"}}`, "c", protocol.ToolPhaseCompleted, ""},
	} {
		evs := d.ParseLine([]byte(tc.line))
		if len(evs) != 1 || evs[0].Kind != protocol.EventToolCall || evs[0].ToolID != tc.id ||
			evs[0].ToolPhase != tc.phase || evs[0].Text != tc.text || evs[0].Raw != nil || evs[0].ExitCode != nil {
			t.Errorf("unexpected command event for %s: %+v", tc.line, evs)
		}
	}
	for _, line := range []string{
		`{"type":"item.started","item":{"type":"command_execution"}}`,
		`{"type":"item.completed","item":{"type":"command_execution","command":"pwd"}}`,
	} {
		if evs := d.ParseLine([]byte(line)); len(evs) != 0 {
			t.Errorf("expected no events for %s, got %+v", line, evs)
		}
	}
	for _, tc := range []struct{ value, want string }{
		{"0", "0"}, {"-1", "-1"}, {"1.5", ""}, {"3000000000", ""}, {`"7"`, ""},
	} {
		evs := d.ParseLine([]byte(`{"type":"item.completed","item":{"id":"c","type":"command_execution","exit_code":` + tc.value + `}}`))
		var got string
		if len(evs) == 1 && evs[0].ExitCode != nil {
			got = strconv.Itoa(*evs[0].ExitCode)
		}
		if len(evs) != 1 || got != tc.want {
			t.Errorf("exit_code=%s: got %q (%+v), want %q", tc.value, got, evs, tc.want)
		}
	}
	for _, tc := range []struct {
		line, wantPhase, wantText string
		wantEdited, wantFailed    []string
		wantFailedEmpty           bool
	}{
		{`{"type":"item.started","item":{"id":"f","type":"file_change"}}`, protocol.ToolPhaseStarted, "file_change", nil, nil, false},
		{`{"type":"item.started","item":{"id":"f","type":"file_change","changes":[{"path":"/repo/a.go"}]}}`, protocol.ToolPhaseStarted, "file_change: a.go", nil, nil, false},
		{`{"type":"item.completed","item":{"id":"fc1","type":"file_change","changes":[{"path":"/repo/pkg/a.go"},{"path":"cmd/b.go"},{"path":"  "}]}}`, protocol.ToolPhaseCompleted, "file_change: a.go, b.go", []string{"/repo/pkg/a.go", "cmd/b.go"}, nil, false},
		{`{"type":"item.completed","item":{"id":"f3","type":"file_change","changes":[{"path":"/r/1.go"},{"path":"/r/2.go"},{"path":"/r/3.go"},{"path":"/r/4.go"}]}}`, protocol.ToolPhaseCompleted, "file_change: 1.go, 2.go, 3.go (+1 more)", []string{"/r/1.go", "/r/2.go", "/r/3.go", "/r/4.go"}, nil, false},
		{`{"type":"item.completed","item":{"id":"fc2","type":"file_change","status":"completed","changes":[{"path":"example.txt"}]}}`, protocol.ToolPhaseCompleted, "file_change: example.txt", []string{"example.txt"}, nil, false},
		{`{"type":"item.completed","item":{"id":"fc3","type":"file_change","status":"failed","changes":[{"path":"example.txt"}]}}`, protocol.ToolPhaseCompleted, "file_change (failed): example.txt", nil, []string{"example.txt"}, false},
		{`{"type":"item.completed","item":{"id":"fc4","type":"file_change","status":"declined","changes":[{"path":"example.txt"}]}}`, protocol.ToolPhaseCompleted, "file_change (declined): example.txt", nil, []string{"example.txt"}, false},
		{`{"type":"item.completed","item":{"id":"fc5","type":"file_change","status":"failed","changes":[]}}`, protocol.ToolPhaseCompleted, "file_change (failed)", nil, nil, true},
		{`{"type":"item.started","item":{"id":"t1","type":"tool_call","name":"read_file"}}`, protocol.ToolPhaseStarted, "tool_call: read_file", nil, nil, false},
		{`{"type":"item.completed","item":{"id":"c1","type":"collab_tool_call","tool":"spawn_agent"}}`, protocol.ToolPhaseCompleted, "collab_tool_call: spawn_agent", nil, nil, false},
		{`{"type":"item.started","item":{"id":"m1","type":"mcp_tool_call","server":"github","tool":"get_pr"}}`, protocol.ToolPhaseStarted, "mcp: github/get_pr", nil, nil, false},
		{`{"type":"item.completed","item":{"id":"w1","type":"web_search","query":"golang filepath.Rel"}}`, protocol.ToolPhaseCompleted, "web_search: golang filepath.Rel", nil, nil, false},
	} {
		evs := d.ParseLine([]byte(tc.line))
		if len(evs) != 1 || evs[0].Kind != protocol.EventToolCall || evs[0].MessageScope != protocol.MessageScopeRoot ||
			evs[0].ToolPhase != tc.wantPhase || evs[0].ToolID != "" || evs[0].Text != tc.wantText ||
			!slices.Equal(evs[0].EditedPaths, tc.wantEdited) || !slices.Equal(evs[0].FailedEditedPaths, tc.wantFailed) ||
			evs[0].FileChangeFailed != tc.wantFailedEmpty {
			t.Errorf("%s: got %+v", tc.line, evs)
		}
	}

	uEvs := d.ParseLine([]byte(`{"type":"turn.completed","usage":{"input_tokens":1500,"cached_input_tokens":1200,"output_tokens":80,"reasoning_output_tokens":35}}`))
	want := protocol.TokenUsage{InputTokens: 1500, CachedInputTokens: 1200, OutputTokens: 80, ReasoningOutputTokens: 35}
	if len(uEvs) != 1 || uEvs[0].Kind != protocol.EventUsage || !uEvs[0].TurnCompleted || uEvs[0].Usage == nil || *uEvs[0].Usage != want {
		t.Fatalf("unexpected usage parse: %+v", uEvs)
	}
	for _, line := range []string{
		`{"type":"turn.completed","usage":{"reasoning_output_tokens":5}}`,
		`{"type":"turn.completed","usage":{"reasoning_output_tokens":-1}}`,
		`{"type":"turn.completed"}`,
	} {
		if got := d.ParseLine([]byte(line)); len(got) != 1 || got[0].Kind != protocol.EventTurnCompleted || !got[0].TurnCompleted || got[0].Usage != nil {
			t.Fatalf("%s: unexpected completion: %+v", line, got)
		}
	}
}

func TestDriverCapabilities(t *testing.T) {
	want := map[Driver]Capabilities{
		CodexDriver{}:  {WritableDirs: true, CumulativeUsage: true, StructuredFileChanges: true, ServiceTier: true},
		AgyDriver{}:    {WritableDirs: true, CumulativeUsage: true, StructuredFileChanges: true},
		ClaudeDriver{}: {},
		CursorDriver{}: {WritableDirs: true},
	}
	for drv, caps := range want {
		if got := drv.Capabilities(); got != caps {
			t.Errorf("%s capabilities = %+v, want %+v", drv.ID(), got, caps)
		}
	}
}

func TestDriversSandboxTurnCompletedAndResumeQuoting(t *testing.T) {
	// All drivers must reject unknown sandbox policies on fresh and resume commands.
	bad := protocol.SandboxPolicy("read-only")
	for _, drv := range []Driver{CodexDriver{}, AgyDriver{}, ClaudeDriver{}, CursorDriver{}} {
		if _, err := drv.BuildCommand(LaunchSpec{Prompt: "hi", Sandbox: bad}); err == nil {
			t.Fatalf("%s accepted unknown sandbox", drv.ID())
		}
		if _, err := drv.BuildCommand(LaunchSpec{Prompt: "hi", Sandbox: bad, ResumeSessionID: "s1"}); err == nil {
			t.Fatalf("%s resume accepted unknown sandbox", drv.ID())
		}
	}

	// Non-error result sets TurnCompleted across agy, claude, and cursor.
	for _, tc := range []struct {
		drv  Driver
		line string
	}{
		{AgyDriver{}, `{"event":"result","result":{"conversation_id":"c1","status":"SUCCESS","response":"OK"}}`},
		{ClaudeDriver{}, `{"type":"result","session_id":"s1","is_error":false,"result":"OK"}`},
		{CursorDriver{}, `{"type":"result","session_id":"u1","result":"OK"}`},
	} {
		evs := tc.drv.ParseLine([]byte(tc.line))
		found := false
		for _, ev := range evs {
			if ev.TurnCompleted {
				found = true
			}
		}
		if !found {
			t.Fatalf("%s did not set TurnCompleted: %+v", tc.drv.ID(), evs)
		}
	}

	// Shell quoting boundary on ResumeHint.
	if got := (CodexDriver{}).ResumeHint("sess-1", "/tmp/my repo/it's"); got != `cd '/tmp/my repo/it'\''s' && codex resume sess-1` {
		t.Fatalf("unexpected quoted ResumeHint: %q", got)
	}
	if got := (CodexDriver{}).ResumeHint("", "/tmp/repo"); got != "" {
		t.Fatalf("expected empty ResumeHint without session, got %q", got)
	}
}

func hasFlagValue(args []string, flag, val string) bool {
	for i := 0; i+1 < len(args); i++ {
		if args[i] == flag && args[i+1] == val {
			return true
		}
	}
	return false
}

func TestAgyBuildCommand(t *testing.T) {
	const (
		prompt                     = "review <a>&b\n\"line two\""
		wantReadonlySettings       = `{"toolPermission":"request-review","permissions":{"allow":["read_file(*)"],"deny":["write_file(*)"]}}`
		wantWorkspaceWriteSettings = `{"toolPermission":"proceed-in-sandbox"}`
	)
	d := AgyDriver{}
	for _, tc := range []struct {
		sandbox      protocol.SandboxPolicy
		session      string
		model        string
		effort       string
		writableDirs []string
		wantFlags    []string
	}{
		{protocol.SandboxReadonly, "", "", "", []string{"/one"}, []string{"--mode", "plan", "--sandbox", "--settings", wantReadonlySettings}},
		{protocol.SandboxReadonly, "conv-1", "test-composite-high", "high", nil, []string{"-r", "conv-1", "--model", "test-composite-high", "--mode", "plan", "--sandbox", "--settings", wantReadonlySettings}},
		{protocol.SandboxWorkspaceWrite, "", "", "high", []string{"/one", "/two words"}, []string{"--effort", "high", "--mode", "accept-edits", "--sandbox", "--settings", wantWorkspaceWriteSettings, "--add-dir", "/one", "--add-dir", "/two words"}},
		{protocol.SandboxFullAccess, "", "", "", []string{"/one"}, []string{"--dangerously-skip-permissions"}},
	} {
		cmd, err := d.BuildCommand(LaunchSpec{
			Prompt: prompt, Sandbox: tc.sandbox, ResumeSessionID: tc.session,
			Model: tc.model, Effort: tc.effort, WritableDirs: tc.writableDirs,
		})
		wantArgs := append([]string{"--print=", "--input-format=stream-json", "--output-format=stream-json"}, tc.wantFlags...)
		if err != nil || !slices.Equal(cmd.Args, wantArgs) || !slices.Contains(cmd.Env, agyDisableAutoUpdateEnv) {
			t.Fatalf("%s/%q: got %+v, want %q, err=%v", tc.sandbox, tc.session, cmd, wantArgs, err)
		}
		var input struct {
			Event   string
			Message struct {
				Role    string
				Content []struct{ Type, Text string }
			}
		}
		if err := json.Unmarshal([]byte(cmd.Stdin), &input); err != nil || strings.Count(cmd.Stdin, "\n") != 1 ||
			!strings.HasSuffix(cmd.Stdin, "\n") || !strings.Contains(cmd.Stdin, "<a>&b") || input.Event != "user" ||
			input.Message.Role != "user" || len(input.Message.Content) != 1 || input.Message.Content[0].Type != "text" ||
			input.Message.Content[0].Text != prompt {
			t.Fatalf("unexpected stdin %q: %v", cmd.Stdin, err)
		}
	}
}

func TestAgyProbeEnv(t *testing.T) {
	t.Setenv("AGY_CLI_DISABLE_AUTO_UPDATE", "false")
	d := AgyDriver{Binary: fakeBinary(t, `
[ "$AGY_CLI_DISABLE_AUTO_UPDATE" = true ] || exit 1
case "$1" in
  --version) echo v1 ;;
  models) printf 'model\tModel\n' ;;
esac`)}
	ctx := context.Background()
	if rep := d.ProbeHealth(ctx); !rep.Installed || rep.Version != "v1" {
		t.Fatalf("health: %+v", rep)
	}
	if models, err := d.ListModels(ctx); err != nil || len(models) != 1 || models[0].ID != "model" {
		t.Fatalf("models: %+v, %v", models, err)
	}
}

func TestAgyUsage(t *testing.T) {
	d := AgyDriver{}
	const usage = `"usage":{"input_tokens":12,"cache_read_tokens":100,"output_tokens":7,"thinking_tokens":4}`
	if got := d.ParseLine([]byte(`{"event":"step_update","step_update":{"step_type":"agent_response","state":"DONE",` + usage + `}}`)); len(got) != 0 {
		t.Fatalf("unexpected step usage: %+v", got)
	}
	want := protocol.TokenUsage{InputTokens: 112, CachedInputTokens: 100, OutputTokens: 7, ReasoningOutputTokens: 4}
	for _, tc := range []struct {
		fields string
		kind   protocol.EventKind
	}{
		{`"status":"SUCCESS","response":"OK"`, protocol.EventMessage},
		{`"status":"SUCCESS","denied_actions":["run_command"]`, protocol.EventError},
		{`"status":"ERROR","error":"failed"`, protocol.EventError},
	} {
		got := d.ParseLine([]byte(`{"event":"result","result":{"conversation_id":"c1",` + usage + "," + tc.fields + `}}`))
		if len(got) != 3 || got[0].Kind != protocol.EventSessionBound || got[1].Kind != protocol.EventUsage ||
			got[1].Usage == nil || *got[1].Usage != want || got[1].TurnCompleted ||
			got[2].Kind != tc.kind || got[2].TurnCompleted != (tc.kind == protocol.EventMessage) || got[2].Usage != nil {
			t.Fatalf("%s: %+v", tc.fields, got)
		}
	}
	for _, line := range []string{
		`{"event":"result","result":{"status":"SUCCESS","usage":{"input_tokens":-1,"cache_read_tokens":0,"output_tokens":-2,"thinking_tokens":-3}}}`,
		`{"event":"result","result":{"status":"SUCCESS","usage":{"thinking_tokens":5}}}`,
	} {
		got := d.ParseLine([]byte(line))
		if len(got) != 1 || got[0].Kind != protocol.EventTurnCompleted || got[0].Usage != nil {
			t.Fatalf("%s: unexpected non-positive usage: %+v", line, got)
		}
	}
}

func TestAgyToolSteps(t *testing.T) {
	parse := func(fields string) []protocol.NormalizedEvent {
		return (AgyDriver{}).ParseLine([]byte(`{"event":"step_update","step_update":{` + fields + `}}`))
	}
	got := parse(`"step_type":"tool","step_index":0,"state":"active","tool_name":"run_command"`)
	if len(got) != 1 || got[0].Kind != protocol.EventToolCall || got[0].ToolID != "step:0" ||
		got[0].ToolPhase != protocol.ToolPhaseStarted || got[0].Text != "run_command" {
		t.Fatalf("tool start: %+v", got)
	}
	for _, state := range []string{"DONE", "ERROR", "CANCELLED"} {
		got := parse(`"step_type":"tool","step_index":0,"state":"` + state + `","tool_name":"run_command"`)
		if len(got) != 1 || got[0].Kind != protocol.EventToolCall || got[0].ToolID != "step:0" ||
			got[0].ToolPhase != protocol.ToolPhaseCompleted || got[0].Text != "" {
			t.Fatalf("%s: %+v", state, got)
		}
	}
	if got := parse(`"step_type":"tool","step_index":-1,"state":"DONE"`); len(got) != 0 {
		t.Fatalf("invalid index completion: %+v", got)
	}
	if got := parse(`"step_type":"system_message","step_index":1,"state":"ACTIVE"`); len(got) != 0 {
		t.Fatalf("system_message: %+v", got)
	}

	// Subagent steps use paired tool lifecycle phases so active subagents pause idle timeout.
	subStart := parse(`"step_type":"subagent","step_index":17,"state":"ACTIVE","tool_name":"invoke_subagent"`)
	if len(subStart) != 1 || subStart[0].Kind != protocol.EventToolCall || subStart[0].ToolID != "step:17" ||
		subStart[0].ToolPhase != protocol.ToolPhaseStarted || subStart[0].Text != "invoke_subagent" {
		t.Fatalf("subagent start: %+v", subStart)
	}
	subDone := parse(`"step_type":"subagent","step_index":17,"state":"DONE","tool_name":"invoke_subagent"`)
	if len(subDone) != 1 || subDone[0].Kind != protocol.EventToolCall || subDone[0].ToolID != "step:17" ||
		subDone[0].ToolPhase != protocol.ToolPhaseCompleted || subDone[0].Text != "" {
		t.Fatalf("subagent done: %+v", subDone)
	}

	// Structured file-change attribution for agy edit/write tools.
	for _, tc := range []struct {
		name            string
		fields          string
		wantPhase       string
		wantToolID      string
		wantEdited      []string
		wantFailed      []string
		wantFailedEmpty bool
	}{
		{
			name:       "edit_active_no_paths",
			fields:     `"step_type":"tool","step_index":2,"state":"ACTIVE","tool_name":"edit_file","tool_info":{"name":"edit_file","parameters":{"Path":"/repo/a.go"}}`,
			wantPhase:  protocol.ToolPhaseStarted,
			wantToolID: "step:2",
		},
		{
			name:       "edit_done",
			fields:     `"step_type":"tool","step_index":2,"state":"DONE","tool_name":"edit_file","tool_info":{"name":"edit_file","parameters":{"Path":"/repo/a.go"}}`,
			wantPhase:  protocol.ToolPhaseCompleted,
			wantToolID: "step:2",
			wantEdited: []string{"/repo/a.go"},
		},
		{
			name:       "write_done_name_fallback_and_targetfile",
			fields:     `"step_type":"tool","step_index":3,"state":"DONE","tool_name":"  ","tool_info":{"name":"write_to_file","parameters":{"target_file":"pkg/new.go"}}`,
			wantPhase:  protocol.ToolPhaseCompleted,
			wantToolID: "step:3",
			wantEdited: []string{"pkg/new.go"},
		},
		{
			name:       "edit_error_with_path",
			fields:     `"step_type":"tool","step_index":4,"state":"ERROR","tool_name":"edit_file","tool_info":{"name":"edit_file","parameters":{"Path":"/repo/b.go"}}`,
			wantPhase:  protocol.ToolPhaseCompleted,
			wantToolID: "step:4",
			wantFailed: []string{"/repo/b.go"},
		},
		{
			name:            "write_failed_without_path",
			fields:          `"step_type":"tool","step_index":5,"state":"FAILED","tool_name":"write_file","tool_info":{"name":"write_file","parameters":{}}`,
			wantPhase:       protocol.ToolPhaseCompleted,
			wantToolID:      "step:5",
			wantFailedEmpty: true,
		},
		{
			name:            "edit_done_without_path_marks_incomplete",
			fields:          `"step_type":"tool","step_index":7,"state":"DONE","tool_name":"edit_file","tool_info":{"name":"edit_file","parameters":{}}`,
			wantPhase:       protocol.ToolPhaseCompleted,
			wantToolID:      "step:7",
			wantFailedEmpty: true,
		},
		{
			name:       "edit_done_missing_index_still_emits_paths",
			fields:     `"step_type":"tool","state":"DONE","tool_name":"write_file","tool_info":{"name":"write_file","parameters":{"Path":"/repo/c.go"}}`,
			wantPhase:  protocol.ToolPhaseCompleted,
			wantEdited: []string{"/repo/c.go"},
		},
		{
			name:       "read_file_not_treated_as_edit",
			fields:     `"step_type":"tool","step_index":6,"state":"DONE","tool_name":"read_file","tool_info":{"name":"read_file","parameters":{"Path":"/repo/r.go"}}`,
			wantPhase:  protocol.ToolPhaseCompleted,
			wantToolID: "step:6",
		},
	} {
		evs := parse(tc.fields)
		if len(evs) != 1 || evs[0].Kind != protocol.EventToolCall || evs[0].MessageScope != protocol.MessageScopeRoot ||
			evs[0].ToolPhase != tc.wantPhase || evs[0].ToolID != tc.wantToolID ||
			!slices.Equal(evs[0].EditedPaths, tc.wantEdited) || !slices.Equal(evs[0].FailedEditedPaths, tc.wantFailed) ||
			evs[0].FileChangeFailed != tc.wantFailedEmpty {
			t.Errorf("%s: got %+v", tc.name, evs)
		}
	}
}

func TestAgyErrorsAndDeniedActions(t *testing.T) {
	d := AgyDriver{}
	for _, tc := range []struct {
		line, want         string
		terminal, fallback bool
	}{
		{`{"event":"result","result":{"status":"ERROR","error":{"message":" failed ","detail":"ignored"},"response":"partial"}}`, "failed", false, false},
		{`{"event":"result","result":{"status":"FAILED","error":{"message":"  ","error":{"detail":"nested"}}}}`, "nested", false, false},
		{`{"event":"result","result":{"status":"CANCELLED"}}`, "agy reported status CANCELLED", false, true},
		{`{"event":"result","result":{"status":"success","response":"partial"}}`, "partial", false, true},
		{`{"event":"error","error":{"message":{"detail":"nested error"}}}`, "nested error", false, false},
		{`{"event":"result","result":{"status":"SUCCESS","response":"  \n","denied_actions":[{"action":"read_file","display_name":"ReadFile"},{"action":"command","display_name":"Bash"},{"action":"command","display_name":"Bash"}]}}`, "agy headless permission denied: read_file (ReadFile), command (Bash)", true, false},
		{`{"event":"result","result":{"status":"SUCCESS","response":"","denied_actions":[{"action":"read_file"},{"display_name":"Bash"},{"action":"Bash","display_name":"Bash"}]}}`, "agy headless permission denied: read_file, Bash", true, false},
		{`{"event":"result","result":{"status":"SUCCESS","response":"","denied_actions":[{}]}}`, "agy headless permission denied (unknown action)", true, false},
		{`{"event":"result","result":{"status":"ERROR","denied_actions":[{"action":"write_file","display_name":"Edit"}]}}`, "agy headless permission denied: write_file (Edit)", true, false},
		{`{"event":"result","result":{"status":"ERROR","error":"Permission denied","denied_actions":["command"]}}`, "agy headless permission denied: command: Permission denied", true, false},
		{`{"event":"result","result":{"status":"ERROR","message":{"detail":"agy headless permission denied: read access required"},"denied_actions":["read_file"]}}`, "agy headless permission denied: read access required", true, false},
	} {
		got := d.ParseLine([]byte(tc.line))
		if len(got) != 1 || got[0].Kind != protocol.EventError || got[0].TurnCompleted ||
			got[0].Text != tc.want || got[0].TerminalError != tc.terminal || got[0].ErrorFallback != tc.fallback {
			t.Errorf("%s: got %+v, want error %q (terminal=%t fallback=%t)", tc.line, got, tc.want, tc.terminal, tc.fallback)
		}
	}
	kind, retry := protocol.ClassifyFailure(protocol.ExecCrashed, d.ID(), "agy headless permission denied: read_file")
	if kind != protocol.FailurePermissionDenied || retry == nil || *retry {
		t.Fatalf("expected non-retryable permission denial, got %s, %v", kind, retry)
	}
	if evs := d.ParseLine([]byte(`{"event":"result","result":{"conversation_id":"c1","status":"SUCCESS","response":"","denied_actions":["read_file"]}}`)); len(evs) != 2 || evs[0].Kind != protocol.EventSessionBound || evs[1].Kind != protocol.EventError {
		t.Fatalf("expected session bound + denied error, got %+v", evs)
	}
	if evs := d.ParseLine([]byte(`{"event":"result","result":{"status":"SUCCESS","response":"Recovered","denied_actions":["command"]}}`)); len(evs) != 1 || evs[0].Kind != protocol.EventMessage || !evs[0].TurnCompleted || evs[0].Text != "Recovered" {
		t.Fatalf("expected non-empty response preserved despite denied_actions, got %+v", evs)
	}
	for _, line := range []string{
		`{"event":"result","result":{"status":"SUCCESS","response":""}}`,
		`{"event":"result","result":{"status":"SUCCESS","response":"","denied_actions":[]}}`,
	} {
		if got := d.ParseLine([]byte(line)); len(got) != 1 || got[0].Kind != protocol.EventTurnCompleted || !got[0].TurnCompleted {
			t.Fatalf("expected EventTurnCompleted for %s, got %+v", line, got)
		}
	}
	var deep any = "too deep"
	for range 20 {
		deep = map[string]any{"error": deep}
	}
	if got := extractAgyErrorText(deep); got != "" {
		t.Fatalf("expected bounded depth to return empty, got %q", got)
	}
}

func TestCursorCommand(t *testing.T) {
	d := CursorDriver{}
	spec := LaunchSpec{
		WorkDir: "/my repo", ResumeSessionID: "chat-1", Prompt: "review\nthis",
		Model: "claude-opus-5-6-high", Effort: "high", WritableDirs: []string{"/one", "/two words"},
	}
	prefix := []string{"-p", "--output-format", "stream-json", "--workspace", spec.WorkDir, "--resume", spec.ResumeSessionID, "--model", spec.Model}
	for _, tc := range []struct {
		sandbox protocol.SandboxPolicy
		flags   []string
	}{
		{protocol.SandboxReadonly, []string{"--mode", "plan", "--trust"}},
		{protocol.SandboxWorkspaceWrite, []string{"--trust", "--force", "--sandbox", "enabled", "--add-dir", "/one", "--add-dir", "/two words"}},
		{protocol.SandboxFullAccess, []string{"--trust", "--force", "--sandbox", "disabled"}},
	} {
		spec.Sandbox = tc.sandbox
		cmd, err := d.BuildCommand(spec)
		if err != nil || cmd.Binary != "agent" || !slices.Equal(cmd.Args, slices.Concat(prefix, tc.flags)) || cmd.Stdin != spec.Prompt {
			t.Errorf("%s: %+v, %v", tc.sandbox, cmd, err)
		}
	}
	cmd, err := d.BuildCommand(LaunchSpec{Sandbox: protocol.SandboxReadonly})
	if err != nil || !slices.Equal(cmd.Args, []string{"-p", "--output-format", "stream-json", "--mode", "plan", "--trust"}) {
		t.Errorf("fresh command: %+v, %v", cmd, err)
	}
	if got := d.ResumeHint("chat's id", "/my repo"); got != `cd '/my repo' && agent --resume 'chat'\''s id'` {
		t.Errorf("resume hint: %q", got)
	}
}

func TestCursorListModels(t *testing.T) {
	d := CursorDriver{Binary: fakeBinary(t, `
[ "$*" = models ] || exit 2
printf 'Loading... - please wait\n\033[1mAvailable models\033[0m\n\n'
printf '\033[32mauto\033[0m - Auto \033[2m(default)\033[0m\n'
cat <<'MODELS'
claude-opus-5-6-low - Claude Opus 5.6 Low
claude-opus-5-6-max - Claude Opus 5.6 Max
claude-opus-5-5-high-fast - Claude Opus 5.5 1M High Fast
gpt-5.5-extra-high - GPT-5.5 Extra High
claude-4.6-opus-high-thinking - Claude 4.6 Opus High Thinking
auto - Duplicate
composer-2.5 - Composer - 2.5

Tip: use --model <id> - switch models
MODELS`)}
	want := []protocol.ModelInfo{
		{AgentID: "cursor", ID: "auto", DisplayName: "Auto", IsDefault: true},
		{AgentID: "cursor", ID: "claude-opus-5-6-low", DisplayName: "Claude Opus 5.6 Low", SupportedEfforts: []string{"low"}},
		{AgentID: "cursor", ID: "claude-opus-5-6-max", DisplayName: "Claude Opus 5.6 Max", SupportedEfforts: []string{"max"}},
		{AgentID: "cursor", ID: "claude-opus-5-5-high-fast", DisplayName: "Claude Opus 5.5 1M High Fast", SupportedEfforts: []string{"high"}},
		{AgentID: "cursor", ID: "gpt-5.5-extra-high", DisplayName: "GPT-5.5 Extra High", SupportedEfforts: []string{"xhigh"}},
		{AgentID: "cursor", ID: "claude-4.6-opus-high-thinking", DisplayName: "Claude 4.6 Opus High Thinking", SupportedEfforts: []string{"high"}},
		{AgentID: "cursor", ID: "composer-2.5", DisplayName: "Composer - 2.5"},
	}
	if got, err := d.ListModels(context.Background()); err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("cursor models: %+v, %v", got, err)
	}
	for _, script := range []string{"echo 'auto - Auto'; exit 1", "echo 'Available models'; echo 'Tip: - no models'", "exit 0"} {
		d.Binary = fakeBinary(t, script)
		if models, err := d.ListModels(context.Background()); err == nil || len(models) != 0 {
			t.Errorf("script %q: %+v, %v", script, models, err)
		}
	}
}

func TestCursorParseLine(t *testing.T) {
	d := CursorDriver{}
	init := d.ParseLine([]byte(`{"type":"system","subtype":"init","session_id":"s1","model":"auto"}`))
	if len(init) != 1 || init[0].Kind != protocol.EventSessionBound || init[0].ProviderSessionID != "s1" {
		t.Fatalf("init: %+v", init)
	}
	for _, line := range []string{
		`{"type":"thinking","subtype":"delta","session_id":"s1","text":"..."}`,
		`{"type":"tool_call","subtype":"delta","call_id":"c1","tool_call":{"shellToolCall":{}}}`,
		`{"type":"tool_call","subtype":"started"}`,
		`{"type":"tool_call","subtype":"completed","session_id":"s1","tool_call":{"readToolCall":{}}}`,
		`{"type":"tool_call","subtype":"completed","name":"legacy"}`,
		`{"type":"tool_call","subtype":"error","tool_call":{"shellToolCall":{}}}`,
	} {
		if got := d.ParseLine([]byte(line)); len(got) != 0 {
			t.Errorf("%s: unexpected events %+v", line, got)
		}
	}
	for _, tc := range []struct {
		line   string
		kind   protocol.EventKind
		toolID string
		phase  string
		text   string
		done   bool
	}{
		{`{"type":"tool_call","subtype":"started","call_id":" call_1 ","tool_call":{"shellToolCall":{"args":{"command":"go test ./..."}}}}`, protocol.EventToolCall, "call_1", protocol.ToolPhaseStarted, "shellToolCall", false},
		{`{"type":"tool_call","subtype":"started","call_id":"call_meta","tool_call":{"readToolCall":{"args":{"path":"a"}},"hookAdditionalContexts":[]}}`, protocol.EventToolCall, "call_meta", protocol.ToolPhaseStarted, "readToolCall", false},
		{`{"type":"tool_call","subtype":"started","call_id":"call_obj","tool_call":{"customExec":{"cmd":"ls"},"hookAdditionalContexts":["ctx"]}}`, protocol.EventToolCall, "call_obj", protocol.ToolPhaseStarted, "customExec", false},
		{`{"type":"tool_call","subtype":"started","call_id":"call_nonobj","tool_call":{"shellToolCall":"scalar","hookAdditionalContexts":[]}}`, protocol.EventToolCall, "call_nonobj", protocol.ToolPhaseStarted, "shellToolCall", false},
		{`{"type":"tool_call","subtype":"started","call_id":"call_id_only"}`, protocol.EventToolCall, "call_id_only", protocol.ToolPhaseStarted, "", false},
		{`{"type":"tool_call","subtype":"started","tool_call":{"readToolCall":{"args":{"path":"a"}}}}`, protocol.EventToolCall, "", protocol.ToolPhaseStarted, "readToolCall", false},
		{`{"type":"tool_call","subtype":"completed","call_id":"call_1","tool_call":{"shellToolCall":{"result":{}}}}`, protocol.EventToolCall, "call_1", protocol.ToolPhaseCompleted, "", false},
		{`{"type":"tool_call","subtype":"error","call_id":"call_2","tool_call":{"shellToolCall":"failed"}}`, protocol.EventToolCall, "call_2", protocol.ToolPhaseCompleted, "", false},
		{`{"type":"tool_call","subtype":"cancelled","call_id":"call_3"}`, protocol.EventToolCall, "call_3", protocol.ToolPhaseCompleted, "", false},
		{`{"type":"tool_call","call_id":"legacy_id","tool_call":{"shellToolCall":{}}}`, protocol.EventToolCall, "legacy_id", "", "shellToolCall", false},
		{`{"type":"tool_call","tool_call":{"shellToolCall":{}}}`, protocol.EventToolCall, "", "", "shellToolCall", false},
		{`{"type":"tool_call","name":"legacy"}`, protocol.EventToolCall, "", "", "legacy", false},
		{`{"type":"result","is_error":true,"result":"denied"}`, protocol.EventError, "", "", "denied", false},
		{`{"type":"result","subtype":"error","error":"offline"}`, protocol.EventError, "", "", "offline", false},
		{`{"type":"result","is_error":true,"result":" ","message":"failed"}`, protocol.EventError, "", "", "failed", false},
		{`{"type":"result","result":"  "}`, protocol.EventTurnCompleted, "", "", "", true},
		{`{"type":"error","message":"failure"}`, protocol.EventError, "", "", "failure", false},
		{`{"type":"error","error":{"message":"nested"}}`, protocol.EventError, "", "", "nested", false},
	} {
		got := d.ParseLine([]byte(tc.line))
		if len(got) != 1 || got[0].Kind != tc.kind || got[0].ToolID != tc.toolID || got[0].ToolPhase != tc.phase ||
			got[0].Text != tc.text || got[0].TurnCompleted != tc.done ||
			(tc.kind == protocol.EventToolCall && got[0].MessageScope != protocol.MessageScopeRoot) {
			t.Errorf("%s: %+v", tc.line, got)
		}
	}
	got := d.ParseLine([]byte(`{"type":"result","subtype":"success","is_error":false,"result":"OK","session_id":"s1","usage":{"inputTokens":25894,"outputTokens":1,"cacheReadTokens":500,"cacheWriteTokens":42}}`))
	want := protocol.TokenUsage{InputTokens: 25894, OutputTokens: 1, CachedInputTokens: 500}
	if len(got) != 2 || got[0].Kind != protocol.EventSessionBound || got[0].ProviderSessionID != "s1" || got[0].Usage != nil ||
		got[1].Kind != protocol.EventMessage || got[1].Text != "OK" || !got[1].TurnCompleted || got[1].Usage == nil || *got[1].Usage != want {
		t.Fatalf("success: %+v", got)
	}
}

func TestClaudeParentToolUseIDScope(t *testing.T) {
	d := ClaudeDriver{}

	// Child events with parent_tool_use_id must never bind root session or emit TurnCompleted.
	childSystem := d.ParseLine([]byte(`{"type":"system","session_id":"child-sess","parent_tool_use_id":"tu_1"}`))
	if len(childSystem) != 0 {
		t.Fatalf("child system event must not bind root session: %+v", childSystem)
	}
	childAsst := d.ParseLine([]byte(`{"type":"assistant","parent_tool_use_id":"tu_1","message":{"content":[{"type":"text","text":"subagent working"},{"type":"tool_use","id":"tu_child_1","name":"Read"}]}}`))
	if len(childAsst) != 2 || childAsst[0].MessageScope != protocol.MessageScopeChild || childAsst[0].MessagePhase != protocol.MessagePhaseCommentary ||
		childAsst[1].Kind != protocol.EventToolCall || childAsst[1].MessageScope != protocol.MessageScopeChild ||
		childAsst[1].ToolID != "tu_child_1" || childAsst[1].ToolPhase != protocol.ToolPhaseStarted || childAsst[1].Text != "Read" {
		t.Fatalf("unexpected child assistant events: %+v", childAsst)
	}
	childToolRes := d.ParseLine([]byte(`{"type":"user","parent_tool_use_id":"tu_1","message":{"content":[{"type":"tool_result","tool_use_id":"tu_child_1","content":"ok"}]}}`))
	if len(childToolRes) != 1 || childToolRes[0].Kind != protocol.EventToolCall || childToolRes[0].MessageScope != protocol.MessageScopeChild ||
		childToolRes[0].ToolID != "tu_child_1" || childToolRes[0].ToolPhase != protocol.ToolPhaseCompleted || childToolRes[0].Text != "" {
		t.Fatalf("unexpected child tool_result event: %+v", childToolRes)
	}
	childRes := d.ParseLine([]byte(`{"type":"result","session_id":"child-sess","parent_tool_use_id":"tu_1","is_error":false,"result":"subagent summary"}`))
	if len(childRes) != 1 || childRes[0].Kind != protocol.EventMessage || childRes[0].MessageScope != protocol.MessageScopeChild ||
		childRes[0].MessagePhase != protocol.MessagePhaseCommentary || childRes[0].TurnCompleted || childRes[0].ProviderSessionID != "" {
		t.Fatalf("child result must not bind session or complete root turn: %+v", childRes)
	}
	childErr := d.ParseLine([]byte(`{"type":"result","session_id":"child-sess","parent_tool_use_id":"tu_1","is_error":true,"result":"subagent failed"}`))
	if len(childErr) != 1 || childErr[0].Kind != protocol.EventError || childErr[0].MessageScope != protocol.MessageScopeChild || childErr[0].TurnCompleted {
		t.Fatalf("unexpected child error result: %+v", childErr)
	}

	// Root assistant text alongside tool_use is commentary; tool_use pairs with user tool_result by tool_use_id.
	rootToolAsst := d.ParseLine([]byte(`{"type":"assistant","message":{"content":[{"type":"text","text":"running tools"},{"type":"tool_use","id":" tu_a ","name":"Bash"},{"type":"tool_use","id":"tu_b","name":"Read"}]}}`))
	if len(rootToolAsst) != 3 ||
		rootToolAsst[0].MessageScope != protocol.MessageScopeRoot || rootToolAsst[0].MessagePhase != protocol.MessagePhaseCommentary ||
		rootToolAsst[1].Kind != protocol.EventToolCall || rootToolAsst[1].MessageScope != protocol.MessageScopeRoot || rootToolAsst[1].ToolID != "tu_a" || rootToolAsst[1].ToolPhase != protocol.ToolPhaseStarted || rootToolAsst[1].Text != "Bash" ||
		rootToolAsst[2].Kind != protocol.EventToolCall || rootToolAsst[2].MessageScope != protocol.MessageScopeRoot || rootToolAsst[2].ToolID != "tu_b" || rootToolAsst[2].ToolPhase != protocol.ToolPhaseStarted || rootToolAsst[2].Text != "Read" {
		t.Fatalf("expected root text+tool_use started events: %+v", rootToolAsst)
	}
	rootToolRes := d.ParseLine([]byte(`{"type":"user","session_id":"root-sess","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":" tu_a ","content":"PASS"},{"type":"text","text":"<system-reminder>hook</system-reminder>"},{"type":"tool_result","tool_use_id":"tu_b","is_error":true,"content":"denied"},{"type":"tool_result","tool_use_id":"  "}]}}`))
	if len(rootToolRes) != 2 ||
		rootToolRes[0].Kind != protocol.EventToolCall || rootToolRes[0].MessageScope != protocol.MessageScopeRoot || rootToolRes[0].ToolID != "tu_a" || rootToolRes[0].ToolPhase != protocol.ToolPhaseCompleted || rootToolRes[0].Text != "" ||
		rootToolRes[1].Kind != protocol.EventToolCall || rootToolRes[1].MessageScope != protocol.MessageScopeRoot || rootToolRes[1].ToolID != "tu_b" || rootToolRes[1].ToolPhase != protocol.ToolPhaseCompleted || rootToolRes[1].Text != "" {
		t.Fatalf("expected paired root tool_result completed events: %+v", rootToolRes)
	}
	for _, line := range []string{
		`{"type":"user","session_id":"root-sess","message":{"role":"user","content":"plain prompt"}}`,
		`{"type":"user","session_id":"root-sess","message":{"role":"user","content":[{"type":"text","text":"prompt block"}]}}`,
		`{"type":"assistant","message":{"content":[{"type":"tool_use","id":"  ","name":" "}]}}`,
	} {
		if got := d.ParseLine([]byte(line)); len(got) != 0 {
			t.Fatalf("%s: expected no events, got %+v", line, got)
		}
	}
	rootTextOnly := d.ParseLine([]byte(`{"type":"assistant","message":{"content":[{"type":"text","text":"hello"}]}}`))
	if len(rootTextOnly) != 1 || rootTextOnly[0].MessageScope != protocol.MessageScopeRoot || rootTextOnly[0].MessagePhase != protocol.MessagePhaseUnknown {
		t.Fatalf("expected root text-only marked unknown: %+v", rootTextOnly)
	}

	// Root result binds session and completes root turn with final_answer phase.
	rootRes := d.ParseLine([]byte(`{"type":"result","session_id":"root-sess","is_error":false,"result":"Final root answer"}`))
	if len(rootRes) != 2 || rootRes[0].Kind != protocol.EventSessionBound || rootRes[0].ProviderSessionID != "root-sess" || rootRes[0].MessageScope != protocol.MessageScopeRoot ||
		rootRes[1].Kind != protocol.EventMessage || rootRes[1].MessageScope != protocol.MessageScopeRoot || rootRes[1].MessagePhase != protocol.MessagePhaseFinalAnswer || !rootRes[1].TurnCompleted {
		t.Fatalf("unexpected root result: %+v", rootRes)
	}
}

func TestModelDiscoveryPaginationAndScannerSafety(t *testing.T) {
	ctx := context.Background()
	const codexInit = "read -r init; echo '{\"id\":1,\"result\":{}}'\nread -r ready\n"
	for _, tc := range []struct {
		name, script, wantSubstr string
	}{
		{
			name: "repeated_cursor",
			script: codexInit +
				"read -r req1; echo '{\"id\":2,\"result\":{\"data\":[{\"id\":\"m1\"}],\"nextCursor\":\"loop\"}}'\n" +
				"read -r req2; echo '{\"id\":3,\"result\":{\"data\":[{\"id\":\"m2\"}],\"nextCursor\":\"loop\"}}'",
			wantSubstr: "repeated pagination cursor",
		},
		{
			name: "page_limit",
			script: codexInit +
				"i=1; while read -r req; do id=$((i+1)); printf '{\"id\":%d,\"result\":{\"data\":[{\"id\":\"m%d\"}],\"nextCursor\":\"c%d\"}}\\n' \"$id\" \"$i\" \"$i\"; i=$((i+1)); done",
			wantSubstr: "page limit",
		},
		{
			name: "premature_eof",
			script: codexInit +
				"read -r req1; echo '{\"id\":2,\"result\":{\"data\":[{\"id\":\"m1\"}],\"nextCursor\":\"page2\"}}'\nread -r req2",
			wantSubstr: "before completing",
		},
		{
			name: "scanner_error",
			script: codexInit +
				"read -r req1; echo '{\"id\":2,\"result\":{\"data\":[{\"id\":\"m1\"}],\"nextCursor\":\"p2\"}}'\nread -r req2; head -c 4500000 /dev/zero | tr '\\0' 'a'; echo",
		},
	} {
		d := CodexDriver{Binary: fakeBinary(t, tc.script)}
		if models, err := d.ListModels(ctx); err == nil || len(models) != 0 || (tc.wantSubstr != "" && !strings.Contains(err.Error(), tc.wantSubstr)) {
			t.Errorf("codex %s: got models=%+v err=%v (want substr %q)", tc.name, models, err, tc.wantSubstr)
		}
	}

	dTimeout := CodexDriver{Binary: fakeBinary(t, codexInit+
		"read -r req1; echo '{\"id\":2,\"result\":{\"data\":[{\"id\":\"m1\"}],\"nextCursor\":\"p2\"}}'\nread -r req2; sleep 10 & wait")}
	tctx, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
	defer cancel()
	if models, err := dTimeout.ListModels(tctx); !errors.Is(err, context.DeadlineExceeded) || len(models) != 0 {
		t.Errorf("codex mid_pagination_timeout: got models=%+v err=%v", models, err)
	}

	for _, tc := range []struct{ name, script string }{
		{"scanner_error", `printf 'm1\tModel 1\n'; head -c 1200000 /dev/zero | tr '\0' 'a'; echo`},
		{"empty_exit_0", `exit 0`},
	} {
		d := AgyDriver{Binary: fakeBinary(t, tc.script)}
		if models, err := d.ListModels(ctx); err == nil || len(models) != 0 {
			t.Errorf("agy %s: expected error, got models=%+v err=%v", tc.name, models, err)
		}
	}
}
