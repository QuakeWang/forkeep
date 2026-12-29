package driver

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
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
	spec, err := d.PrepareLaunch(context.Background(), LaunchSpec{WorkDir: dir, WritableDirs: []string{"/one", "/two words"}})
	if err != nil || spec.MCPPolicy == nil || !slices.Equal(spec.MCPPolicy.DisabledServers, []string{`a"b`, `a\b`, "foo-bar", "foo.bar"}) {
		t.Fatalf("prepare: %+v, %v", spec.MCPPolicy, err)
	}
	const override = `mcp_servers={"a\"b"={enabled=false},"a\\b"={enabled=false},"foo-bar"={enabled=false},"foo.bar"={enabled=false}}`
	mcp := []string{"-c", "features.plugins=false", "-c", "features.apps=false", "-c", override}
	fresh := []string{"exec", "--json", "--skip-git-repo-check", "-C", dir}
	resume := []string{"exec", "resume", "--json", "--skip-git-repo-check"}
	check := func(sandbox protocol.SandboxPolicy, session string, prefix []string, flags ...string) {
		t.Helper()
		spec.Sandbox, spec.ResumeSessionID = sandbox, session
		cmd, err := d.BuildCommand(spec)
		want := slices.Concat(prefix, flags, mcp)
		if session != "" {
			want = append(want, session)
		}
		if err != nil || !slices.Equal(cmd.Args, append(want, "-")) {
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

func TestAgyWritableDirs(t *testing.T) {
	for _, sandbox := range []protocol.SandboxPolicy{protocol.SandboxReadonly, protocol.SandboxWorkspaceWrite, protocol.SandboxFullAccess} {
		spec := LaunchSpec{Sandbox: sandbox, WritableDirs: []string{"/one", "/two words"}}
		cmd, err := (AgyDriver{}).BuildCommand(spec)
		i := slices.Index(cmd.Args, "--add-dir")
		if sandbox == protocol.SandboxWorkspaceWrite && !hasFlagValue(cmd.Args, "--settings", agyWorkspaceWriteSettings) {
			t.Errorf("missing workspace settings with writable directories: %q", cmd.Args)
		}
		if err != nil || (i >= 0) != (sandbox == protocol.SandboxWorkspaceWrite) ||
			(i >= 0 && !slices.Equal(cmd.Args[i:], []string{"--add-dir", "/one", "--add-dir", "/two words"})) {
			t.Errorf("%s: %q, %v", sandbox, cmd.Args, err)
		}
	}
}

func TestCodexEffortProbe(t *testing.T) {
	check := func(t *testing.T, path, session string, modern bool) {
		t.Helper()
		cmd, err := (CodexDriver{Binary: path}).BuildCommand(LaunchSpec{
			Sandbox: protocol.SandboxReadonly, ResumeSessionID: session, Effort: "persistent",
		})
		if err != nil || hasFlagValue(cmd.Args, "--effort", "persistent") != modern ||
			hasFlagValue(cmd.Args, "-c", `model_reasoning_effort="persistent"`) == modern {
			t.Errorf("session=%q modern=%t: %q, %v", session, modern, cmd.Args, err)
		}
	}
	for _, tc := range []struct{ name, fresh, resume string }{
		{"modern", "--effort", "--effort"},
		{"legacy", "--config", "--config"},
		{"different flag", "--effort-level", "--effort-level"},
		{"fresh only", "--effort", "--config"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := fakeBinary(t, `echo "$*" >> "$0.probes"
case "$*" in
  "exec --help") printf 'warning: ' >&2; echo "  `+tc.fresh+` <VALUE>" ;;
  "exec resume --help") printf 'warning: '; echo "  `+tc.resume+` <VALUE>" >&2 ;;
esac`)
			var wg sync.WaitGroup
			for range 4 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					check(t, path, "", tc.fresh == "--effort")
					check(t, path, "session", tc.resume == "--effort")
				}()
			}
			wg.Wait()
			if got, err := os.ReadFile(path + ".probes"); err != nil || string(got) != "exec --help\nexec resume --help\n" {
				t.Fatalf("probes: %q, %v", got, err)
			}
		})
	}
	path := fakeBinary(t, `echo "--effort <LEVEL>"
case "$TEST_PROBE" in failure) exit 1 ;; timeout) exec sleep 20 ;; esac`)
	for _, tc := range []struct{ name, session string }{{"failure", ""}, {"timeout", "session"}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("TEST_PROBE", tc.name)
			old := codexEffortProbeTimeout
			if tc.name == "timeout" {
				codexEffortProbeTimeout = 100 * time.Millisecond
			}
			start := time.Now()
			check(t, path, tc.session, false)
			codexEffortProbeTimeout = old
			if time.Since(start) > 2*time.Second {
				t.Fatal("probe fallback exceeded its time bound")
			}
			t.Setenv("TEST_PROBE", "")
			check(t, path, tc.session, true) // Transient failures are not cached.
		})
	}
	if err := os.WriteFile(path, []byte("#!/bin/sh\necho legacy\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	check(t, path, "", false) // Replacing the binary invalidates the cache.
	// Retargeting a symlink to an equal-size, equal-mtime target invalidates the cache.
	modern := fakeBinary(t, "echo '  --effort <V>'")
	legacy := fakeBinary(t, "echo '  --config <V>'")
	now := time.Now().Truncate(time.Second)
	_ = os.Chtimes(modern, now, now)
	_ = os.Chtimes(legacy, now, now)
	link := filepath.Join(t.TempDir(), "codex-link")
	if err := os.Symlink(modern, link); err != nil {
		t.Fatal(err)
	}
	check(t, link, "", true)
	if err := os.Remove(link); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(legacy, link); err != nil {
		t.Fatal(err)
	}
	check(t, link, "", false)
	check(t, path+".missing", "", false)
}

func TestCodexCommandAndParsing(t *testing.T) {
	d := CodexDriver{Binary: fakeBinary(t, "echo legacy")}

	fresh, err := d.BuildCommand(LaunchSpec{
		WorkDir: "/tmp/repo", Prompt: "do work", Model: "test-model-alpha", Effort: "high", Sandbox: protocol.SandboxWorkspaceWrite,
	})
	if err != nil || fresh.Stdin != "do work" || slices.Contains(fresh.Args, "-s") {
		t.Fatalf("unexpected fresh command: %+v err=%v", fresh, err)
	}
	for _, want := range []string{"exec", "--json", "-C", "/tmp/repo", "-m", "test-model-alpha", "--approve-for-me", "-"} {
		if !slices.Contains(fresh.Args, want) {
			t.Fatalf("fresh args missing %q: %v", want, fresh.Args)
		}
	}

	resume, err := d.BuildCommand(LaunchSpec{
		WorkDir: "/tmp/repo", Prompt: "fix", Model: "test-model-alpha", Effort: "high", Sandbox: protocol.SandboxWorkspaceWrite, ResumeSessionID: "sess-1",
	})
	if err != nil || !slices.Contains(resume.Args, "sess-1") || !slices.Contains(resume.Args, `approval_policy="never"`) {
		t.Fatalf("unexpected resume command: %+v err=%v", resume, err)
	}
	for _, forbidden := range []string{"-C", "-s", "--approve-for-me"} {
		if slices.Contains(resume.Args, forbidden) {
			t.Fatalf("resume args must not contain %q: %v", forbidden, resume.Args)
		}
	}

	if evs := d.ParseLine([]byte(`{"type":"thread.started","thread_id":"s1"}`)); len(evs) != 1 || evs[0].ProviderSessionID != "s1" {
		t.Fatalf("unexpected thread.started: %+v", evs)
	}
	if evs := d.ParseLine([]byte(`{"type":"item.completed","item":{"type":"agent_message","text":"OK"}}`)); len(evs) != 1 || evs[0].Text != "OK" {
		t.Fatalf("unexpected agent_message: %+v", evs)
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
	for _, tc := range []struct{ line, want string }{
		{`{"type":"item.started","item":{"type":"command_execution"}}`, ""},
		{`{"type":"item.completed","item":{"type":"command_execution","command":"pwd"}}`, ""},
		{`{"type":"item.completed","item":{"id":"f","type":"file_change","changes":[{"path":"/repo/a.go"},{"path":"/repo/b.go"}]}}`, "file_change: a.go, b.go"},
		{`{"type":"item.completed","item":{"id":"f3","type":"file_change","changes":[{"path":"/r/1.go"},{"path":"/r/2.go"},{"path":"/r/3.go"},{"path":"/r/4.go"}]}}`, "file_change: 1.go, 2.go, 3.go (+1 more)"},
	} {
		evs := d.ParseLine([]byte(tc.line))
		if tc.want == "" && len(evs) != 0 {
			t.Errorf("expected no events for %s, got %+v", tc.line, evs)
		} else if tc.want != "" && (len(evs) != 1 || evs[0].Kind != protocol.EventToolCall || evs[0].ToolPhase != protocol.ToolPhaseCompleted || evs[0].Text != tc.want) {
			t.Errorf("expected %q for %s, got %+v", tc.want, tc.line, evs)
		}
	}
	if evs := d.ParseLine([]byte(`{"type":"item.started","item":{"id":"f","type":"file_change"}}`)); len(evs) != 1 ||
		evs[0].Kind != protocol.EventToolCall || evs[0].MessageScope != protocol.MessageScopeRoot ||
		evs[0].ToolPhase != protocol.ToolPhaseStarted || evs[0].ToolID != "" || evs[0].Text != "file_change" || len(evs[0].EditedPaths) != 0 {
		t.Errorf("unexpected file_change item.started event: %+v", evs)
	}
	if evs := d.ParseLine([]byte(`{"type":"item.started","item":{"id":"f","type":"file_change","changes":[{"path":"/repo/a.go"}]}}`)); len(evs) != 1 ||
		evs[0].Kind != protocol.EventToolCall || evs[0].ToolPhase != protocol.ToolPhaseStarted || evs[0].ToolID != "" ||
		evs[0].Text != "file_change: a.go" || len(evs[0].EditedPaths) != 0 {
		t.Errorf("unexpected file_change item.started with paths event: %+v", evs)
	}

	uEvs := d.ParseLine([]byte(`{"type":"turn.completed","usage":{"input_tokens":1500,"cached_input_tokens":1200,"output_tokens":80,"reasoning_output_tokens":35}}`))
	want := protocol.TokenUsage{InputTokens: 1500, CachedInputTokens: 1200, OutputTokens: 80, ReasoningOutputTokens: 35}
	if len(uEvs) != 1 || uEvs[0].Kind != protocol.EventUsage || !uEvs[0].TurnCompleted || uEvs[0].Usage == nil || *uEvs[0].Usage != want {
		t.Fatalf("unexpected usage parse: %+v", uEvs)
	}
	if got := d.ParseLine([]byte(`{"type":"turn.completed","usage":{"reasoning_output_tokens":5}}`)); len(got) != 1 ||
		got[0].Kind != protocol.EventTurnCompleted || !got[0].TurnCompleted || got[0].Usage != nil {
		t.Fatalf("expected completion without a reasoning-only snapshot: %+v", got)
	}
	if got := d.ParseLine([]byte(`{"type":"turn.completed","usage":{"reasoning_output_tokens":-1}}`)); len(got) != 1 || got[0].Usage != nil {
		t.Fatalf("unexpected negative usage: %+v", got)
	}
	if bare := d.ParseLine([]byte(`{"type":"turn.completed"}`)); len(bare) != 1 || bare[0].Kind != protocol.EventTurnCompleted || !bare[0].TurnCompleted {
		t.Fatalf("expected TurnCompleted on bare turn.completed: %+v", bare)
	}
}

func TestCodexCommandExitCode(t *testing.T) {
	for _, tc := range []struct{ value, want string }{
		{"0", "0"},
		{"7", "7"},
		{"-1", "-1"},
		{"null", ""},
		{"1.5", ""},
		{"3000000000", ""},
		{"-3000000000", ""},
		{`"7"`, ""},
	} {
		line := `{"type":"item.completed","item":{"id":"c","type":"command_execution","exit_code":` + tc.value + `}}`
		evs := (CodexDriver{}).ParseLine([]byte(line))
		if len(evs) != 1 || evs[0].Kind != protocol.EventToolCall || evs[0].ToolPhase != protocol.ToolPhaseCompleted || evs[0].ToolID != "c" {
			t.Errorf("exit_code=%s: unexpected completion: %+v", tc.value, evs)
			continue
		}
		var got string
		if code := evs[0].ExitCode; code != nil {
			got = strconv.Itoa(*code)
		}
		if got != tc.want {
			t.Errorf("exit_code=%s: got %q, want %q", tc.value, got, tc.want)
		}
	}
}

func TestReportsCumulativeUsage(t *testing.T) {
	if !ReportsCumulativeUsage(CodexDriver{}) || ReportsCumulativeUsage(AgyDriver{}) {
		t.Fatal("expected cumulative usage only for Codex")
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

	// Composite agy model ID must not emit redundant --effort.
	agyCmd, err := (AgyDriver{}).BuildCommand(LaunchSpec{
		Prompt: "review", Model: "test-composite-high", Effort: "high", Sandbox: protocol.SandboxReadonly, ResumeSessionID: "conv-1",
	})
	if err != nil || agyCmd.Stdin == "" || slices.Contains(agyCmd.Args, "--effort") || !hasFlagValue(agyCmd.Args, "-r", "conv-1") {
		t.Fatalf("unexpected agy command: %+v err=%v", agyCmd, err)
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

func TestAgyCommandStdin(t *testing.T) {
	const prompt = "review <a>&b\n\"line two\""
	for _, session := range []string{"", "conv-1"} {
		cmd, err := (AgyDriver{}).BuildCommand(LaunchSpec{Prompt: prompt, Sandbox: protocol.SandboxReadonly, ResumeSessionID: session})
		if err != nil || !slices.Contains(cmd.Args, "--print=") || !slices.Contains(cmd.Args, "--input-format=stream-json") ||
			!slices.Contains(cmd.Args, "--output-format=stream-json") || strings.Contains(strings.Join(cmd.Args, " "), prompt) ||
			!slices.Contains(cmd.Env, "AGY_CLI_DISABLE_AUTO_UPDATE=true") || slices.Contains(cmd.Args, "-r") != (session != "") ||
			(session != "" && !hasFlagValue(cmd.Args, "-r", session)) {
			t.Fatalf("session %q: %+v, %v", session, cmd, err)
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

func TestAgyCommandSandboxFlags(t *testing.T) {
	d := AgyDriver{}

	const wantReadonlySettings = `{"toolPermission":"request-review","permissions":{"allow":["read_file(*)"],"deny":["write_file(*)"]}}`
	ro, err := d.BuildCommand(LaunchSpec{Prompt: "inspect", Sandbox: protocol.SandboxReadonly})
	if err != nil {
		t.Fatalf("readonly BuildCommand: %v", err)
	}
	if !hasFlagValue(ro.Args, "--mode", "plan") || !slices.Contains(ro.Args, "--sandbox") ||
		!hasFlagValue(ro.Args, "--settings", wantReadonlySettings) {
		t.Fatalf("unexpected agy readonly args: %v", ro.Args)
	}

	const wantWorkspaceWriteSettings = `{"toolPermission":"proceed-in-sandbox"}`
	ww, err := d.BuildCommand(LaunchSpec{Prompt: "edit", Sandbox: protocol.SandboxWorkspaceWrite})
	if err != nil {
		t.Fatalf("workspace_write BuildCommand: %v", err)
	}
	if !hasFlagValue(ww.Args, "--mode", "accept-edits") || !slices.Contains(ww.Args, "--sandbox") ||
		!hasFlagValue(ww.Args, "--settings", wantWorkspaceWriteSettings) ||
		hasFlagValue(ww.Args, "--mode", "auto") || slices.Contains(ww.Args, "--dangerously-skip-permissions") {
		t.Fatalf("unexpected agy workspace_write args: %v", ww.Args)
	}

	fa, err := d.BuildCommand(LaunchSpec{Prompt: "all", Sandbox: protocol.SandboxFullAccess})
	if err != nil {
		t.Fatalf("full_access BuildCommand: %v", err)
	}
	if !slices.Contains(fa.Args, "--dangerously-skip-permissions") {
		t.Fatalf("unexpected agy full_access args: %v", fa.Args)
	}
}

func TestAgyUsage(t *testing.T) {
	d := AgyDriver{}
	const usage = `"usage":{"input_tokens":12,"cache_read_tokens":100,"output_tokens":7}`
	if got := d.ParseLine([]byte(`{"event":"step_update","step_update":{"step_type":"agent_response","state":"DONE",` + usage + `}}`)); len(got) != 0 {
		t.Fatalf("unexpected step usage: %+v", got)
	}
	want := protocol.TokenUsage{InputTokens: 112, CachedInputTokens: 100, OutputTokens: 7}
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
	got := d.ParseLine([]byte(`{"event":"result","result":{"status":"SUCCESS","usage":{"input_tokens":-1,"cache_read_tokens":0,"output_tokens":-2}}}`))
	if len(got) != 1 || got[0].Kind != protocol.EventTurnCompleted || got[0].Usage != nil {
		t.Fatalf("unexpected non-positive usage: %+v", got)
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
}

func TestAgyErrors(t *testing.T) {
	for _, tc := range []struct{ line, want string }{
		{`{"event":"result","result":{"status":"ERROR","error":{"message":" failed ","detail":"ignored"},"response":"partial"}}`, "failed"},
		{`{"event":"result","result":{"status":"FAILED","error":{"message":"  ","error":{"detail":"nested"}}}}`, "nested"},
		{`{"event":"result","result":{"status":"ERROR","denied_actions":["edit_file"],"response":"partial"}}`, "agy headless permission denied: edit_file"},
		{`{"event":"result","result":{"status":"CANCELLED"}}`, "agy reported status CANCELLED"},
		{`{"event":"result","result":{"status":"success","response":"partial"}}`, "partial"},
		{`{"event":"error","error":{"message":{"detail":"nested error"}}}`, "nested error"},
	} {
		got := (AgyDriver{}).ParseLine([]byte(tc.line))
		if len(got) != 1 || got[0].Kind != protocol.EventError || got[0].TurnCompleted || got[0].Text != tc.want {
			t.Errorf("%s: got %+v, want error %q", tc.line, got, tc.want)
		}
	}
	var deep any = "too deep"
	for i := 0; i < 20; i++ {
		deep = map[string]any{"error": deep}
	}
	if got := extractAgyErrorText(deep); got != "" {
		t.Fatalf("expected bounded depth to return empty, got %q", got)
	}
}

func TestAgyDeniedActionsParsing(t *testing.T) {
	d := AgyDriver{}

	// Empty response + denied_actions emits EventError instead of silent EventTurnCompleted.
	evs := d.ParseLine([]byte(`{"event":"result","result":{"conversation_id":"c1","status":"SUCCESS","response":"","denied_actions":[{"action":"read_file","display_name":"ReadFile"}]}}`))
	if len(evs) != 2 || evs[0].Kind != protocol.EventSessionBound || evs[0].ProviderSessionID != "c1" ||
		evs[1].Kind != protocol.EventError || evs[1].TurnCompleted ||
		evs[1].Text != "agy headless permission denied: read_file (ReadFile)" {
		t.Fatalf("unexpected single denied_actions events: %+v", evs)
	}

	// Whitespace-only response + multiple/duplicate denied_actions deduplicates while preserving order.
	evsMulti := d.ParseLine([]byte(`{"event":"result","result":{"status":"SUCCESS","response":"  \n","denied_actions":[{"action":"read_file","display_name":"ReadFile"},{"action":"command","display_name":"Bash"},{"action":"command","display_name":"Bash"}]}}`))
	if len(evsMulti) != 1 || evsMulti[0].Kind != protocol.EventError || evsMulti[0].TurnCompleted ||
		evsMulti[0].Text != "agy headless permission denied: read_file (ReadFile), command (Bash)" {
		t.Fatalf("unexpected multi denied_actions events: %+v", evsMulti)
	}

	// Partial/fallback denied_actions shapes still emit clear EventError text.
	for _, tc := range []struct {
		name string
		line string
		want string
	}{
		{
			name: "action_only",
			line: `{"event":"result","result":{"status":"SUCCESS","response":"","denied_actions":[{"action":"read_file"}]}}`,
			want: "agy headless permission denied: read_file",
		},
		{
			name: "display_only",
			line: `{"event":"result","result":{"status":"SUCCESS","response":"","denied_actions":[{"display_name":"Bash"}]}}`,
			want: "agy headless permission denied: Bash",
		},
		{
			name: "same_action_and_display",
			line: `{"event":"result","result":{"status":"SUCCESS","response":"","denied_actions":[{"action":"Bash","display_name":"Bash"}]}}`,
			want: "agy headless permission denied: Bash",
		},
		{
			name: "empty_entry",
			line: `{"event":"result","result":{"status":"SUCCESS","response":"","denied_actions":[{}]}}`,
			want: "agy headless permission denied (unknown action)",
		},
		{
			name: "error_status_fallback",
			line: `{"event":"result","result":{"status":"ERROR","response":"","denied_actions":[{"action":"write_file","display_name":"Edit"}]}}`,
			want: "agy headless permission denied: write_file (Edit)",
		},
		{
			name: "explicit_error",
			line: `{"event":"result","result":{"status":"ERROR","error":"Permission denied","denied_actions":["command"]}}`,
			want: "agy headless permission denied: command: Permission denied",
		},
		{
			name: "already_prefixed_message",
			line: `{"event":"result","result":{"status":"ERROR","message":{"detail":"agy headless permission denied: read access required"},"denied_actions":["read_file"]}}`,
			want: "agy headless permission denied: read access required",
		},
	} {
		got := d.ParseLine([]byte(tc.line))
		if len(got) != 1 || got[0].Kind != protocol.EventError || got[0].Text != tc.want || !got[0].TerminalError || got[0].ErrorFallback {
			t.Fatalf("%s: got %+v, want terminal EventError %q", tc.name, got, tc.want)
		}
		kind, retry := protocol.ClassifyFailure(protocol.ExecCrashed, d.ID(), got[0].Text)
		if kind != protocol.FailurePermissionDenied || retry == nil || *retry {
			t.Errorf("%s: expected non-retryable permission denial, got %s, %v", tc.name, kind, retry)
		}
	}

	// Non-empty response with denied_actions preserves the final message.
	evsResp := d.ParseLine([]byte(`{"event":"result","result":{"status":"SUCCESS","response":"Recovered answer","denied_actions":[{"action":"command","display_name":"Bash"}]}}`))
	if len(evsResp) != 1 || evsResp[0].Kind != protocol.EventMessage || !evsResp[0].TurnCompleted || evsResp[0].Text != "Recovered answer" {
		t.Fatalf("expected non-empty response preserved despite denied_actions, got %+v", evsResp)
	}

	// Empty response without denied_actions still emits EventTurnCompleted.
	for _, line := range []string{
		`{"event":"result","result":{"status":"SUCCESS","response":""}}`,
		`{"event":"result","result":{"status":"SUCCESS","response":"","denied_actions":[]}}`,
	} {
		got := d.ParseLine([]byte(line))
		if len(got) != 1 || got[0].Kind != protocol.EventTurnCompleted || !got[0].TurnCompleted {
			t.Fatalf("expected EventTurnCompleted for %s, got %+v", line, got)
		}
	}
}

func TestCursorCommand(t *testing.T) {
	d := CursorDriver{}
	if !SupportsWritableDirs(d) {
		t.Fatal("cursor must accept writable directories")
	}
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
claude-opus-5-6-medium - Claude Opus 5.6 Medium
claude-opus-5-6-high - Claude Opus 5.6 High
claude-opus-5-6-xhigh - Claude Opus 5.6 Extra High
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
		{AgentID: "cursor", ID: "claude-opus-5-6-medium", DisplayName: "Claude Opus 5.6 Medium", SupportedEfforts: []string{"medium"}},
		{AgentID: "cursor", ID: "claude-opus-5-6-high", DisplayName: "Claude Opus 5.6 High", SupportedEfforts: []string{"high"}},
		{AgentID: "cursor", ID: "claude-opus-5-6-xhigh", DisplayName: "Claude Opus 5.6 Extra High", SupportedEfforts: []string{"xhigh"}},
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
		`{"type":"tool_call","subtype":"completed","session_id":"s1","tool_call":{"readToolCall":{}}}`,
		`{"type":"tool_call","subtype":"completed","name":"legacy"}`,
	} {
		if got := d.ParseLine([]byte(line)); len(got) != 0 {
			t.Errorf("%s: unexpected events %+v", line, got)
		}
	}
	for _, tc := range []struct {
		line string
		kind protocol.EventKind
		text string
		done bool
	}{
		{`{"type":"tool_call","subtype":"started","tool_call":{"readToolCall":{"args":{"path":"a"}}}}`, protocol.EventToolCall, "readToolCall", false},
		{`{"type":"tool_call","tool_call":{"shellToolCall":{}}}`, protocol.EventToolCall, "shellToolCall", false},
		{`{"type":"tool_call","name":"legacy"}`, protocol.EventToolCall, "legacy", false},
		{`{"type":"result","is_error":true,"result":"denied"}`, protocol.EventError, "denied", false},
		{`{"type":"result","subtype":"error","error":"offline"}`, protocol.EventError, "offline", false},
		{`{"type":"result","is_error":true,"result":" ","message":"failed"}`, protocol.EventError, "failed", false},
		{`{"type":"result","result":"  "}`, protocol.EventTurnCompleted, "", true},
		{`{"type":"error","message":"failure"}`, protocol.EventError, "failure", false},
		{`{"type":"error","error":{"message":"nested"}}`, protocol.EventError, "nested", false},
	} {
		got := d.ParseLine([]byte(tc.line))
		if len(got) != 1 || got[0].Kind != tc.kind || got[0].Text != tc.text || got[0].TurnCompleted != tc.done {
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

func TestCodexPhaseAndFileChangePaths(t *testing.T) {
	d := CodexDriver{}
	if !ReportsFileChanges(d) || ReportsFileChanges(ClaudeDriver{}) || ReportsFileChanges(AgyDriver{}) || ReportsFileChanges(CursorDriver{}) {
		t.Fatal("expected only CodexDriver to report structured file changes")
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
			t.Errorf("%s: got %+v, want phase=%s scope=root", tc.line, evs, tc.phase)
		}
	}

	for _, tc := range []struct {
		name, line, wantText string
		wantEdited           []string
		wantFailed           []string
		wantFailedEmpty      bool
	}{
		{
			name:       "missing_status_legacy",
			line:       `{"type":"item.completed","item":{"id":"fc1","type":"file_change","changes":[{"path":"/repo/pkg/a.go"},{"path":"cmd/b.go"},{"path":"  "}]}}`,
			wantText:   "file_change: a.go, b.go",
			wantEdited: []string{"/repo/pkg/a.go", "cmd/b.go"},
		},
		{
			name:       "completed_status",
			line:       `{"type":"item.completed","item":{"id":"fc2","type":"file_change","status":"completed","changes":[{"path":"example.txt"}]}}`,
			wantText:   "file_change: example.txt",
			wantEdited: []string{"example.txt"},
		},
		{
			name:       "failed_status",
			line:       `{"type":"item.completed","item":{"id":"fc3","type":"file_change","status":"failed","changes":[{"path":"example.txt"}]}}`,
			wantText:   "file_change (failed): example.txt",
			wantFailed: []string{"example.txt"},
		},
		{
			name:       "declined_status",
			line:       `{"type":"item.completed","item":{"id":"fc4","type":"file_change","status":"declined","changes":[{"path":"example.txt"}]}}`,
			wantText:   "file_change (declined): example.txt",
			wantFailed: []string{"example.txt"},
		},
		{
			name:            "failed_empty_changes",
			line:            `{"type":"item.completed","item":{"id":"fc5","type":"file_change","status":"failed","changes":[]}}`,
			wantText:        "file_change (failed)",
			wantFailedEmpty: true,
		},
	} {
		fc := d.ParseLine([]byte(tc.line))
		if len(fc) != 1 || fc[0].Kind != protocol.EventToolCall || fc[0].ToolPhase != protocol.ToolPhaseCompleted || fc[0].Text != tc.wantText ||
			!slices.Equal(fc[0].EditedPaths, tc.wantEdited) || !slices.Equal(fc[0].FailedEditedPaths, tc.wantFailed) ||
			fc[0].FileChangeFailed != tc.wantFailedEmpty {
			t.Fatalf("%s: unexpected file_change event: %+v", tc.name, fc)
		}
	}

	for _, tc := range []struct {
		line, wantPhase, wantText string
	}{
		{`{"type":"item.started","item":{"id":"t1","type":"tool_call","name":"read_file"}}`, protocol.ToolPhaseStarted, "tool_call: read_file"},
		{`{"type":"item.completed","item":{"id":"t1","type":"tool_call","name":"read_file"}}`, protocol.ToolPhaseCompleted, "tool_call: read_file"},
		{`{"type":"item.started","item":{"id":"c1","type":"collab_tool_call","tool":"spawn_agent"}}`, protocol.ToolPhaseStarted, "collab_tool_call: spawn_agent"},
		{`{"type":"item.completed","item":{"id":"c1","type":"collab_tool_call","tool":"spawn_agent"}}`, protocol.ToolPhaseCompleted, "collab_tool_call: spawn_agent"},
		{`{"type":"item.started","item":{"id":"m1","type":"mcp_tool_call","server":"github","tool":"get_pr"}}`, protocol.ToolPhaseStarted, "mcp: github/get_pr"},
		{`{"type":"item.completed","item":{"id":"w1","type":"web_search","query":"golang filepath.Rel"}}`, protocol.ToolPhaseCompleted, "web_search: golang filepath.Rel"},
	} {
		evs := d.ParseLine([]byte(tc.line))
		if len(evs) != 1 || evs[0].Kind != protocol.EventToolCall || evs[0].MessageScope != protocol.MessageScopeRoot ||
			evs[0].ToolPhase != tc.wantPhase || evs[0].ToolID != "" || evs[0].Text != tc.wantText {
			t.Errorf("%s: got %+v, want phase=%s text=%q tool_id=\"\"", tc.line, evs, tc.wantPhase, tc.wantText)
		}
	}
}

func TestClaudeParentToolUseIDScope(t *testing.T) {
	d := ClaudeDriver{}

	// Child events with parent_tool_use_id must never bind root session or emit TurnCompleted.
	childSystem := d.ParseLine([]byte(`{"type":"system","session_id":"child-sess","parent_tool_use_id":"tu_1"}`))
	if len(childSystem) != 0 {
		t.Fatalf("child system event must not bind root session: %+v", childSystem)
	}
	childAsst := d.ParseLine([]byte(`{"type":"assistant","parent_tool_use_id":"tu_1","message":{"content":[{"type":"text","text":"subagent working"},{"type":"tool_use","name":"Read"}]}}`))
	if len(childAsst) != 2 || childAsst[0].MessageScope != protocol.MessageScopeChild || childAsst[0].MessagePhase != protocol.MessagePhaseCommentary ||
		childAsst[1].Kind != protocol.EventToolCall || childAsst[1].MessageScope != protocol.MessageScopeChild {
		t.Fatalf("unexpected child assistant events: %+v", childAsst)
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

	// Root assistant text alongside tool_use is commentary; text alone is unknown (candidate unless later demoted).
	rootToolAsst := d.ParseLine([]byte(`{"type":"assistant","message":{"content":[{"type":"text","text":"running tool"},{"type":"tool_use","name":"Bash"}]}}`))
	if len(rootToolAsst) != 2 || rootToolAsst[0].MessageScope != protocol.MessageScopeRoot || rootToolAsst[0].MessagePhase != protocol.MessagePhaseCommentary {
		t.Fatalf("expected root text+tool_use marked commentary: %+v", rootToolAsst)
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
