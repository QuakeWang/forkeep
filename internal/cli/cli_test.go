package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/QuakeWang/forkeep/internal/config"
	"github.com/QuakeWang/forkeep/internal/daemon"
	"github.com/QuakeWang/forkeep/internal/protocol"
	"github.com/QuakeWang/forkeep/internal/skill"
	"github.com/QuakeWang/forkeep/internal/store"
	"github.com/QuakeWang/forkeep/internal/version"
	"github.com/QuakeWang/forkeep/internal/workspace"
)

func TestDispatchTimeouts(t *testing.T) {
	t.Setenv("FORKEEP_HOME", "/dev/null")
	t.Setenv("FORKEEP_SOCK", "")
	for _, cmd := range []string{"spawn", "send", "retry"} {
		for _, tc := range []struct {
			args       []string
			idle, wall string
		}{
			{nil, "", ""},
			{[]string{"--idle-timeout", "0"}, "0", ""},
			{[]string{"--idle-timeout", "10"}, "10", ""},
			{[]string{"--wall-timeout", "0"}, "", ""},
			{[]string{"--wall-timeout", "1"}, "", "1"},
			{[]string{"--idle-timeout", "600", "--wall-timeout", "600"}, "600", "600"},
		} {
			c := command{FlagSet: flag.NewFlagSet(cmd, flag.ContinueOnError), args: tc.args}
			var req any
			switch cmd {
			case "spawn":
				r := new(protocol.SpawnRequest)
				c.dispatchFlags(&r.Model, &r.Effort, &r.WallTimeoutSec, &r.IdleTimeoutSec)
				req = r
			case "send":
				r := new(protocol.SendRequest)
				c.dispatchFlags(&r.Model, &r.Effort, &r.WallTimeoutSec, &r.IdleTimeoutSec)
				req = r
			case "retry":
				r := new(protocol.RetryRequest)
				c.dispatchFlags(&r.Model, &r.Effort, &r.WallTimeoutSec, &r.IdleTimeoutSec)
				req = r
			}
			if err := c.parseNoPositional(); err != nil {
				t.Fatal(err)
			}
			raw, err := json.Marshal(req)
			var body map[string]json.RawMessage
			if err != nil || json.Unmarshal(raw, &body) != nil ||
				string(body["idle_timeout_sec"]) != tc.idle || string(body["wall_timeout_sec"]) != tc.wall {
				t.Fatalf("%s %v: unexpected payload %s, %v", cmd, c.args, raw, err)
			}
		}
		for _, flags := range [][]string{
			{"--idle-timeout", "-1"}, {"--idle-timeout", "1"}, {"--idle-timeout", "9"}, {"--idle-timeout", "abc"},
			{"--wall-timeout", "-1"}, {"--wall-timeout", "9223372037"}, {"--wall-timeout", "abc"},
		} {
			args := append([]string{cmd, "--json"}, flags...)
			var out, stderr bytes.Buffer
			code := Run(args, &out, &stderr)
			if code != 1 || !strings.Contains(out.String(), `"invalid_argument"`) {
				t.Fatalf("%v: exit=%d output=%s", args, code, &out)
			}
		}
	}
}

func TestServiceTierValidation(t *testing.T) {
	var posts atomic.Int32
	startFakeDaemon(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/health" {
			fmt.Fprint(w, `{"ok":true,"result":{"status":"ok"}}`)
			return
		}
		posts.Add(1)
		fmt.Fprint(w, `{"ok":true,"result":{"dispatch_id":"disp_1"}}`)
	}))

	expectCLIError(t, "invalid_argument", "flag provided but not defined", "send", "--service-tier", "fast")
	for _, cmd := range []string{"spawn", "retry"} {
		expectCLIError(t, "invalid_argument", "--service-tier cannot be empty", cmd, "--service-tier", "")
		expectCLIError(t, "invalid_argument", "--service-tier cannot be empty", cmd, "--service-tier", " \t")
	}
	if posts.Load() != 0 {
		t.Fatalf("sent %d dispatches before validation", posts.Load())
	}
	for _, args := range [][]string{{"spawn"}, {"retry"}, {"spawn", "--service-tier", "fast"}} {
		if got := runCLI(t, args...); !strings.Contains(got, "dispatch=disp_1") {
			t.Fatalf("%q: %s", args, got)
		}
	}

	t.Setenv("FORKEEP_HOME", "/dev/null")
	expectCLIError(t, "daemon_unavailable", "forkeep daemon status", "retry")
	expectCLIError(t, "daemon_unavailable", "forkeep daemon status", "retry", "--service-tier", "fast")
}

func TestServiceTierCLI(t *testing.T) {
	paths := cliTestPaths(t)
	t.Setenv("FORKEEP_DEPTH", "")
	dir := t.TempDir()
	binary := filepath.Join(dir, "fake-codex")
	script := `#!/bin/sh
case "$*" in
  *app-server)
    read -r init; echo '{"id":1,"result":{}}'
    read -r ready; read -r list
    echo '{"id":2,"result":{"data":[{"id":"test-model","serviceTiers":[{"id":"UltraFast"}]}]}}' ;;
  "exec --help")
    if [ -f old-cli ]; then echo '--model'; else echo '--service-tier <TIER>'; fi ;;
  exec\ *)
    cat >/dev/null
    while [ "$#" -gt 0 ] && [ "$1" != "--service-tier" ]; do shift; done
    printf '{"type":"item.completed","item":{"type":"agent_message","text":"tier=%s"}}\n' "$2" ;;
  *) exit 1 ;;
esac
`
	brief := filepath.Join(dir, "brief.md")
	cfg := fmt.Sprintf(`{"agents":{"codex":{"binary":%q,"disable_mcp":false}}}`, binary)
	for path, contents := range map[string]string{binary: script, brief: "test", paths.ConfigPath: cfg} {
		if err := os.WriteFile(path, []byte(contents), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	startCLITestDaemon(t, paths)
	run := func(args ...string) string {
		t.Helper()
		var out, stderr bytes.Buffer
		if code := Run(args, &out, &stderr); code != 0 || stderr.Len() != 0 {
			t.Fatalf("%q: exit=%d stdout=%s stderr=%s", args, code, &out, &stderr)
		}
		return out.String()
	}
	for _, args := range [][]string{{"models", "--agent", "codex"}, {"models", "--agent", "codex", "--query", "test-model"}} {
		if got := run(args...); !strings.HasSuffix(got, " tiers=[UltraFast]\n") {
			t.Errorf("model tiers: %q", got)
		}
	}
	for _, cmd := range []string{"spawn", "retry"} {
		args := []string{cmd, "--cwd", dir, "--spec-file", brief}
		tier := "UltraFast"
		if cmd == "spawn" {
			args = append(args, "--agent", "codex", "--name", "coder", "--model", "test-model", "--service-tier", " UltraFAST ")
		} else {
			tier = "default"
			args = append(args, "--task", "coder", "--service-tier=default")
		}
		if got := run(args...); !strings.HasSuffix(got, " service_tier="+tier+"\n") {
			t.Errorf("%s: %q", cmd, got)
		}
		wait := run("wait", "coder", "--cwd", dir, "--budget-sec", "10", "--json")
		if !strings.Contains(wait, `"resolved_service_tier": "`+tier+`"`) || !strings.Contains(wait, `"summary": "tier=`+tier+`"`) {
			t.Fatalf("%s: worker arguments or wait response lost tier: %s", cmd, wait)
		}
	}
	// An inherited tier must also be checked against the currently installed CLI.
	if err := os.WriteFile(filepath.Join(dir, "old-cli"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	var out, stderr bytes.Buffer
	args := []string{"retry", "--cwd", dir, "--task", "coder", "--spec-file", brief, "--json"}
	if code := Run(args, &out, &stderr); code != 1 || !strings.Contains(out.String(), `"unsupported_service_tier"`) {
		t.Fatalf("retry on old Codex CLI: exit=%d stdout=%s stderr=%s", code, &out, &stderr)
	}
}

func TestPrintToolEvents(t *testing.T) {
	zero, nonzero := 0, 1
	for _, tc := range []struct {
		name string
		ev   protocol.NormalizedEvent
		want string
	}{
		{
			name: "started ignores exit code",
			ev:   protocol.NormalizedEvent{Kind: protocol.EventToolCall, ToolID: "item_1", ToolPhase: protocol.ToolPhaseStarted, Text: "bash: go test ./...", ExitCode: &nonzero},
			want: "] started (item_1) bash: go test ./...\n",
		},
		{
			name: "started without id keeps command text",
			ev:   protocol.NormalizedEvent{Kind: protocol.EventToolCall, ToolPhase: protocol.ToolPhaseStarted, Text: "bash: pwd"},
			want: "] bash: pwd\n",
		},
		{
			name: "completed with id",
			ev:   protocol.NormalizedEvent{Kind: protocol.EventToolCall, ToolID: "item_1", ToolPhase: protocol.ToolPhaseCompleted},
			want: "] completed (item_1)\n",
		},
		{
			name: "completed with id and zero exit code",
			ev:   protocol.NormalizedEvent{Kind: protocol.EventToolCall, ToolID: "item_1", ToolPhase: protocol.ToolPhaseCompleted, ExitCode: &zero},
			want: "] completed (item_1) exit=0\n",
		},
		{
			name: "completed without id with nonzero exit code",
			ev:   protocol.NormalizedEvent{Kind: protocol.EventToolCall, ToolPhase: protocol.ToolPhaseCompleted, ExitCode: &nonzero},
			want: "] completed exit=1\n",
		},
		{
			name: "completed without id with text prefixes phase",
			ev:   protocol.NormalizedEvent{Kind: protocol.EventToolCall, ToolPhase: protocol.ToolPhaseCompleted, Text: "tool_call: read_file"},
			want: "] completed tool_call: read_file\n",
		},
		{
			name: "unphased tool event unchanged",
			ev:   protocol.NormalizedEvent{Kind: protocol.EventToolCall, Text: "file_change: a.go"},
			want: "] file_change: a.go\n",
		},
	} {
		var out bytes.Buffer
		c := command{stdout: &out, encoder: json.NewEncoder(&out)}
		c.printEvent(tc.ev)
		if !strings.Contains(out.String(), tc.want) {
			t.Errorf("%s: got %q, want substring %q", tc.name, out.String(), tc.want)
		}
	}

	var out bytes.Buffer
	c := command{stdout: &out, encoder: json.NewEncoder(&out), asJSON: true}
	ev := protocol.NormalizedEvent{Kind: protocol.EventToolCall, ToolID: "item_1", ToolPhase: protocol.ToolPhaseCompleted, ExitCode: &zero}
	c.printEvent(ev)
	var got protocol.NormalizedEvent
	if err := json.Unmarshal(out.Bytes(), &got); err != nil || got.Text != "" || got.ToolID != ev.ToolID ||
		got.ToolPhase != ev.ToolPhase || got.ExitCode == nil || *got.ExitCode != zero {
		t.Fatalf("unexpected JSON: %s, %v", &out, err)
	}
}

func TestVersion(t *testing.T) {
	t.Setenv("HOME", "")
	t.Setenv("FORKEEP_HOME", "")
	for _, arg := range []string{"version", "--version", "-v"} {
		var out, stderr bytes.Buffer
		if code := Run([]string{arg}, &out, &stderr); code != 0 || out.String() != "forkeep "+version.Current()+"\n" || stderr.Len() != 0 {
			t.Errorf("%s: exit=%d stdout=%q stderr=%q", arg, code, &out, &stderr)
		}
	}
	var out, stderr bytes.Buffer
	var env protocol.Envelope
	var result map[string]string
	if code := Run([]string{"version", "--json"}, &out, &stderr); code != 0 || stderr.Len() != 0 ||
		json.Unmarshal(out.Bytes(), &env) != nil || !env.OK || json.Unmarshal(env.Result, &result) != nil || result["version"] != version.Current() {
		t.Fatalf("version --json: exit=%d stdout=%s stderr=%s", code, &out, &stderr)
	}
}

func TestVersionDiagnostics(t *testing.T) {
	original := version.Version
	version.Version = "0.1.0"
	t.Cleanup(func() { version.Version = original })
	const restart = "Wait for active dispatches to finish, then run `forkeep daemon restart`."
	current := version.Current()
	for _, tc := range []struct {
		name, daemonVersion string
		wantMismatch        bool
	}{
		{"mismatch", "0.0.9", true},
		{"match", current, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mux := http.NewServeMux()
			mux.HandleFunc("/v1/health", func(w http.ResponseWriter, r *http.Request) {
				_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "result": protocol.HealthCheckResponse{
					Status: "ok", PID: 42, Version: tc.daemonVersion,
				}})
			})
			mux.HandleFunc("/v1/doctor", func(w http.ResponseWriter, r *http.Request) {
				_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "result": protocol.DoctorResponse{
					DaemonRunning: true, DaemonPID: 42, DaemonVersion: tc.daemonVersion,
					Storage: &protocol.DoctorStorageSummary{DormantTasks: 20, ReclaimableArtifactDispatches: 2, ReclaimableArtifactBytes: 50 << 20},
				}})
			})
			startFakeDaemon(t, mux)

			wantWarnings := 0
			if tc.wantMismatch {
				wantWarnings = 1
			}
			for _, args := range [][]string{{"doctor"}, {"daemon", "status"}} {
				raw := runCLI(t, append(args, "--json")...)
				var env protocol.Envelope
				var res protocol.DoctorResponse
				if json.Unmarshal([]byte(raw), &env) != nil || !env.OK || json.Unmarshal(env.Result, &res) != nil ||
					res.DaemonVersion != tc.daemonVersion || res.CLIVersion != current || res.VersionMismatch != tc.wantMismatch ||
					strings.Count(strings.Join(res.NextSteps, "\n"), restart) != wantWarnings {
					t.Fatalf("%v: unexpected JSON: %s", args, raw)
				}
				out := runCLI(t, args...)
				if strings.Count(out, "Warning:") != wantWarnings || strings.Count(out, restart) != wantWarnings ||
					!strings.Contains(out, fmt.Sprintf("version_mismatch=%t", tc.wantMismatch)) {
					t.Errorf("%v: unexpected text: %s", args, out)
				}
			}
		})
	}
}

func TestDaemonStatusCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	paths := startFakeDaemon(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cancel()
	}))
	var out bytes.Buffer
	c := command{
		FlagSet: flag.NewFlagSet("daemon", flag.ContinueOnError),
		args:    []string{"status"},
		client:  daemon.NewClient(paths),
		asJSON:  true,
		encoder: json.NewEncoder(&out),
	}
	var env protocol.Envelope
	if code := c.daemon(ctx, paths); code == 0 || json.Unmarshal(out.Bytes(), &env) != nil ||
		env.OK || env.Error == nil || env.Error.Code != "canceled" || strings.Contains(out.String(), "unreachable") {
		t.Fatalf("status: exit=%d stdout=%s", code, &out)
	}
}

func TestDaemonStatusStopped(t *testing.T) {
	paths := cliTestPaths(t)
	var out, stderr bytes.Buffer
	var env protocol.Envelope
	var result struct {
		Running bool   `json:"running"`
		Socket  string `json:"socket"`
		protocol.DoctorResponse
	}
	if code := Run([]string{"daemon", "status", "--json"}, &out, &stderr); code != 0 || json.Unmarshal(out.Bytes(), &env) != nil ||
		!env.OK || json.Unmarshal(env.Result, &result) != nil || result.Running || result.Socket != paths.SocketPath ||
		result.CLIVersion != version.Current() || result.VersionMismatch || len(result.NextSteps) != 0 {
		t.Fatalf("status: exit=%d stdout=%s stderr=%s", code, &out, &stderr)
	}
}

func TestPrintDoctorPolicy(t *testing.T) {
	var out bytes.Buffer
	c := command{stdout: &out}
	c.printDoctor(protocol.DoctorResponse{
		Agents:       []protocol.HealthReport{{AgentID: "codex", Installed: true, Binary: "/codex", Version: "v1", DisableMCP: new(bool)}},
		WritableDirs: []protocol.WritableDirReport{{Path: "/file", Status: "invalid", Note: "not a directory"}},
	})
	if !strings.Contains(out.String(), "v1 (/codex) disable_mcp=false") || !strings.Contains(out.String(), "INVALID  /file (not a directory)") {
		t.Fatalf("unexpected doctor output: %s", &out)
	}
}

func TestCLISubcommandHelpAndInstallSkillProtection(t *testing.T) {
	// Every subcommand --help / -h must print usage to stdout and exit 0.
	for _, args := range [][]string{
		{"version", "--help"},
		{"spawn", "--help"},
		{"wait", "-h"},
		{"send", "--help"},
		{"diff", "--help"},
		{"install-skill", "--help"},
		{"daemon", "--help"},
		{"daemon", "stop", "--help"},
	} {
		var stdout, stderr bytes.Buffer
		if code := Run(args, &stdout, &stderr); code != 0 || stderr.Len() != 0 || !strings.Contains(stdout.String(), "Usage:") {
			t.Fatalf("args=%v exit=%d stdout=%q stderr=%q", args, code, stdout.String(), stderr.String())
		}
	}

	// install-skill: validate targets upfront, detect unchanged/conflict, refuse overwrite without --force, reject symlink.
	home := t.TempDir()
	t.Setenv("HOME", home)

	var stdout, stderr bytes.Buffer
	for _, bad := range [][]string{
		{"install-skill", "--target", "claude,invalid", "--json"},
		{"install-skill", "--target", "", "--json"},
		{"install-skill", "--target", "   ", "--json"},
	} {
		stdout.Reset()
		if code := Run(bad, &stdout, &stderr); code != 1 || !strings.Contains(stdout.String(), `"invalid_argument"`) {
			t.Fatalf("expected invalid_argument for %v: exit=%d out=%s", bad, code, stdout.String())
		}
	}
	claudePath := filepath.Join(home, ".claude", "skills", "forkeep", "SKILL.md")
	if _, err := os.Stat(claudePath); !os.IsNotExist(err) {
		t.Fatalf("invalid/empty target list must not partially write any target: %v", err)
	}

	// Fresh install + idempotent re-run -> unchanged.
	stdout.Reset()
	if code := Run([]string{"install-skill", "--target", "claude,codex", "--json"}, &stdout, &stderr); code != 0 {
		t.Fatalf("fresh install failed: exit=%d out=%s err=%s", code, stdout.String(), stderr.String())
	}
	stdout.Reset()
	if code := Run([]string{"install-skill", "--target", "claude,codex", "--json"}, &stdout, &stderr); code != 0 || !strings.Contains(stdout.String(), `"unchanged"`) {
		t.Fatalf("repeat install should report unchanged: exit=%d out=%s", code, stdout.String())
	}

	// Two customized skills: single-target conflict next_steps must preserve --target and never widen blast radius.
	codexPath := filepath.Join(home, ".codex", "skills", "forkeep", "SKILL.md")
	if err := os.WriteFile(claudePath, []byte("# user claude edits\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(codexPath, []byte("# user codex edits\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	stdout.Reset()
	if code := Run([]string{"install-skill", "--target", "codex", "--json"}, &stdout, &stderr); code != 1 ||
		!strings.Contains(stdout.String(), `"install_conflict"`) ||
		!strings.Contains(stdout.String(), "forkeep install-skill --target codex --force") {
		t.Fatalf("single-target conflict must preserve --target in next_steps: exit=%d out=%s", code, stdout.String())
	}
	stdout.Reset()
	if code := Run([]string{"install-skill", "--target", "codex", "--force", "--json"}, &stdout, &stderr); code != 0 || !strings.Contains(stdout.String(), `"overwritten"`) {
		t.Fatalf("scoped --force failed: exit=%d out=%s err=%s", code, stdout.String(), stderr.String())
	}
	if got, _ := os.ReadFile(claudePath); string(got) != "# user claude edits\n" {
		t.Fatalf("scoped --target codex --force clobbered claude SKILL.md: %q", string(got))
	}

	// Custom user edit with multi-target: dry-run reports conflict; real run refuses without writing other targets; --force overwrites.
	agyPath := filepath.Join(home, ".gemini", "config", "skills", "forkeep", "SKILL.md")
	stdout.Reset()
	if code := Run([]string{"install-skill", "--target", "agy,claude", "--dry-run", "--json"}, &stdout, &stderr); code != 0 || !strings.Contains(stdout.String(), `"conflict"`) {
		t.Fatalf("dry-run should surface conflict: exit=%d out=%s", code, stdout.String())
	}
	stdout.Reset()
	if code := Run([]string{"install-skill", "--target", "agy,claude", "--json"}, &stdout, &stderr); code != 1 || !strings.Contains(stdout.String(), `"install_conflict"`) {
		t.Fatalf("expected install_conflict without --force: exit=%d out=%s", code, stdout.String())
	}
	if _, err := os.Stat(agyPath); !os.IsNotExist(err) {
		t.Fatalf("conflict on second target must not write first target: %v", err)
	}
	if got, _ := os.ReadFile(claudePath); string(got) != "# user claude edits\n" {
		t.Fatalf("modified SKILL.md was clobbered: %q", string(got))
	}
	stdout.Reset()
	if code := Run([]string{"install-skill", "--target", "agy,claude", "--force", "--json"}, &stdout, &stderr); code != 0 || !strings.Contains(stdout.String(), `"overwritten"`) {
		t.Fatalf("expected --force overwrite to succeed: exit=%d out=%s err=%s", code, stdout.String(), stderr.String())
	}
	if got, _ := os.ReadFile(claudePath); string(got) != skill.StubSkillMD {
		t.Fatalf("expected forced overwrite to write StubSkillMD")
	}

	// Symlink destination must be refused even with --force and must NOT suggest --force.
	linkTarget := filepath.Join(home, "outside.txt")
	_ = os.WriteFile(linkTarget, []byte("keep"), 0o644)
	_ = os.Remove(agyPath)
	if err := os.Symlink(linkTarget, agyPath); err != nil {
		t.Fatal(err)
	}
	stdout.Reset()
	if code := Run([]string{"install-skill", "--target", "agy", "--force", "--json"}, &stdout, &stderr); code != 1 ||
		!strings.Contains(stdout.String(), `"install_conflict"`) || strings.Contains(stdout.String(), "--force") {
		t.Fatalf("expected symlink refusal without --force hint: exit=%d out=%s", code, stdout.String())
	}
	if got, _ := os.ReadFile(linkTarget); string(got) != "keep" {
		t.Fatalf("symlink target was modified: %q", string(got))
	}

	// Positive CLI path/cwd helpers: relative brief -> absolute; ID-only wait skips cwd while named wait resolves cwd.
	rel := "brief.md"
	if err := resolveBriefPath(&rel); err != nil || !filepath.IsAbs(rel) {
		t.Fatalf("resolveBriefPath failed: %q err=%v", rel, err)
	}
	cwdID := ""
	if err := resolveSelectorCwd(&cwdID, "disp_1", "task_2"); err != nil || cwdID != "" {
		t.Fatalf("ID-only wait should leave cwd empty: %q err=%v", cwdID, err)
	}
	cwdName := ""
	if err := resolveSelectorCwd(&cwdName, "disp_1", "coder"); err != nil || !filepath.IsAbs(cwdName) {
		t.Fatalf("named wait should resolve cwd to abs path: %q err=%v", cwdName, err)
	}
}

func TestCLIInvalidArgumentFlags(t *testing.T) {
	cliTestPaths(t)
	for _, args := range [][]string{
		{"logs", "disp", "--raw", "-f"},
		{"logs", "disp", "-f", "--cursor", "5"},
		{"logs", "disp", "-f", "--limit", "10"},
		{"gc", "coder", "--dry-run"},
		{"gc", "--max-age-hours", "-1"},
		{"gc", "--max-age-hours", "0"},
		{"gc", "--max-age-hours", "87601"},
		{"gc", "--artifacts=false"},
		{"gc", "--artifacts", "--max-age-hours", "0"},
		{"gc", "--older-than", "1h"},
		{"gc", "--artifacts", "--older-than", ""},
		{"gc", "--artifacts", "--older-than", "0h0m"},
		{"gc", "--artifacts", "--older-than", "1h", "--older-than", "2h"},
		{"gc", "--artifacts", "--older-than", "3650d1s"},
		{"gc", "--artifacts", "--older-than", "1m1m"},
		{"install-skill", "codex", "--dry-run"},
		{"ps", "--unknown-flag"},
		{"ps", "--limit", "-1"},
		{"ps", "--limit", "abc"},
		{"spawn", "extra", "--agent", "codex"},
		{"stop", "disp_1", "disp_2"},
		{"stop", "--dispatch", "disp_1", "--dispatch", "disp_2"},
		{"close", "task_1", "task_2", "--cleanup-worktree", "--discard-changes"},
		{"close", "extra", "--task", "task_1", "--cleanup-worktree"},
		{"close", "--task=", "task_1", "--cleanup-worktree"},
		{"close", "--task", "task_1", "--task", "task_2", "--cleanup-worktree"},
		{"close", "review", "--missing-workspace"},
		{"close", "--task", "", "--missing-workspace"},
		{"close", "--cleanup-worktree=false", "--older-than", "24h"},
		{"close", "review", "--dry-run=false"},
		{"close", "--missing-workspace=false"},
		{"close", "--readonly-only"},
		{"close", "--dry-run"},
		{"close", "--missing-workspace", "--cwd", "."},
		{"close", "--older-than", "1h", "--older-than", "2h"},
		{"close", "--older-than", "1h", "--cwd", ""},
		{"close", "--older-than", "1h", "--cwd", "   "},
		{"close", "--older-than", ""},
		{"close", "--older-than", "59s"},
		{"diff", "task_1", "task_2", "--stat"},
		{"guide", "core", "extra"},
	} {
		expectCLIError(t, "invalid_argument", "", args...)
	}
}

func cliTestPaths(t *testing.T) config.Paths {
	t.Helper()
	t.Setenv("FORKEEP_HOME", t.TempDir())
	t.Setenv("FORKEEP_SOCK", "")
	paths, err := config.ResolvePaths()
	if err != nil {
		t.Fatal(err)
	}
	return paths
}

func startFakeDaemon(t *testing.T, handler http.Handler) config.Paths {
	t.Helper()
	paths := cliTestPaths(t)
	ln, err := net.Listen("unix", paths.SocketPath)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: handler}
	go srv.Serve(ln)
	t.Cleanup(func() { _ = srv.Close() })
	return paths
}

func runCLI(t *testing.T, args ...string) string {
	t.Helper()
	var out, stderr bytes.Buffer
	if code := Run(args, &out, &stderr); code != 0 || stderr.Len() != 0 {
		t.Fatalf("%v: exit=%d stdout=%s stderr=%s", args, code, &out, &stderr)
	}
	return out.String()
}

func expectCLIError(t *testing.T, wantCode, hint string, args ...string) {
	t.Helper()
	var out, stderr bytes.Buffer
	code := Run(append(args, "--json"), &out, &stderr)
	var env protocol.Envelope
	if code != 1 || stderr.Len() != 0 || json.Unmarshal(out.Bytes(), &env) != nil ||
		env.Error == nil || env.Error.Code != wantCode || (hint != "" && !strings.Contains(out.String(), hint)) {
		t.Fatalf("%v: want %s (%q), exit=%d stdout=%s stderr=%s", args, wantCode, hint, code, &out, &stderr)
	}
}

func startCLITestDaemon(t *testing.T, paths config.Paths) (*daemon.Client, protocol.HealthCheckResponse) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- daemon.Serve(ctx, paths) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("daemon: %v", err)
		}
	})
	client := daemon.NewClient(paths)
	before, err := client.Health(ctx)
	for deadline := time.Now().Add(3 * time.Second); err != nil && time.Now().Before(deadline); {
		time.Sleep(25 * time.Millisecond)
		before, err = client.Health(ctx)
	}
	if err != nil || before.PID <= 0 {
		t.Fatalf("daemon did not start: %+v, %v", before, err)
	}
	return client, before
}

func TestParseDurationSeconds(t *testing.T) {
	for raw, want := range map[string]int64{
		"1m": 60, "24h": 86400, "7d": 604800, "1d12h": 129600, "1h30m": 5400, "3650d": 315360000,
	} {
		if got, err := parseDurationSeconds(raw, 60, maxOlderThanSec); err != nil || got != want {
			t.Errorf("%q = %d, %v, want %d", raw, got, err, want)
		}
	}
	for _, raw := range []string{
		"", "0", "0s", "59s", "-1d", "1.5d", "500ms", "1d1d", "1w", "3651d", "9223372036854775807d",
	} {
		if got, err := parseDurationSeconds(raw, 60, maxOlderThanSec); err == nil {
			t.Errorf("close accepted %q as %d", raw, got)
		}
	}
	for _, raw := range []string{"0", "0s", "0m", "0h", "0d"} {
		if got, err := parseDurationSeconds(raw, 0, maxOlderThanSec); err != nil || got != 0 {
			t.Errorf("artifacts %q = %d, %v, want 0", raw, got, err)
		}
	}
	if _, err := parseDurationSeconds("", 0, maxOlderThanSec); err == nil || !strings.Contains(err.Error(), "0s/0m/0h/0d") {
		t.Errorf("unexpected artifact age error: %v", err)
	}
}

func TestGCArtifactsCLI(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/health", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"ok":true,"result":{"status":"ok","pid":1}}`)
	})
	var worktreeCalls atomic.Int32
	mux.HandleFunc("POST /v1/gc", func(w http.ResponseWriter, r *http.Request) {
		worktreeCalls.Add(1)
		var req protocol.GCRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || !req.DryRun || req.MaxAgeHr != 7 {
			t.Errorf("unexpected worktree request: %+v, %v", req, err)
		}
		fmt.Fprint(w, `{"ok":true,"result":{"items":[]}}`)
	})
	requests := make(chan protocol.GCArtifactsRequest, 1)
	mux.HandleFunc("POST /v1/gc/artifacts", func(w http.ResponseWriter, r *http.Request) {
		var req protocol.GCArtifactsRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
		}
		requests <- req
		fmt.Fprint(w, `{"ok":true,"result":{"dry_run":true,"items":[],"reclaimed_bytes":0}}`)
	})
	startFakeDaemon(t, mux)

	for raw, want := range map[string]int64{"": -1, "0": 0, "1s": 1, "12h": 43200, "3650d": 315360000} {
		args := []string{"gc", "--artifacts", "--dry-run", "--json"}
		if raw != "" {
			args = append(args, "--older-than", raw)
		}
		var env protocol.Envelope
		var result protocol.GCArtifactsResponse
		if got := runCLI(t, args...); json.Unmarshal([]byte(got), &env) != nil || !env.OK ||
			json.Unmarshal(env.Result, &result) != nil || result.Items == nil || len(result.Items) != 0 {
			t.Fatalf("empty JSON: %s", got)
		}
		req := <-requests
		if !req.DryRun || (want == -1 && req.OlderThanSec != nil) || (want >= 0 && (req.OlderThanSec == nil || *req.OlderThanSec != want)) {
			t.Errorf("%q: unexpected request %+v", raw, req)
		}
	}
	if got := runCLI(t, "gc", "--artifacts", "--dry-run"); got != "Nothing to reclaim.\n" {
		t.Fatalf("empty text: %q", got)
	}
	<-requests
	if got := runCLI(t, "gc", "--max-age-hours", "7", "--dry-run"); got != "Nothing to reclaim.\n" || worktreeCalls.Load() != 1 {
		t.Fatalf("worktree cleanup: %q, calls=%d", got, worktreeCalls.Load())
	}
}

func TestGCArtifactsSummary(t *testing.T) {
	for _, tc := range []struct {
		dry   bool
		items []protocol.GCArtifactItem
		total int64
		want  string
	}{
		{true, []protocol.GCArtifactItem{{Action: "would_remove", DispatchID: "disp_a", TaskID: "task_a", Files: []string{"raw.stdout.log"}, ReclaimedBytes: 1536}}, 1536,
			"Would reclaim 1.5 KiB across 1 dispatch"},
		{false, []protocol.GCArtifactItem{{Action: "retained_active", Reason: "active"}}, 0,
			"Reclaimed 0 B across 0 dispatches (1 retained)"},
		{false, []protocol.GCArtifactItem{{Action: "remove_failed", Reason: "failed"}}, 0,
			"Reclaimed 0 B across 0 dispatches (1 failed)"},
		{false, []protocol.GCArtifactItem{
			{Action: "removed", Files: []string{"raw.stderr.log"}},
			{Action: "retained_active"}, {Action: "retained_unsafe"},
			{Action: "remove_failed", Files: []string{"events.ndjson"}, ReclaimedBytes: 5, Reason: "failed"},
			{Action: "remove_failed", Reason: "failed"},
		}, 5, "Reclaimed 5 B across 2 dispatches (2 retained, 2 failed)"},
	} {
		var out bytes.Buffer
		c := command{stdout: &out}
		c.printGCArtifacts(protocol.GCArtifactsResponse{DryRun: tc.dry, Items: tc.items, ReclaimedBytes: tc.total})
		if tc.dry {
			first, _, _ := strings.Cut(out.String(), "\n")
			if strings.Join(strings.Fields(first), " ") != "would_remove disp_a task_a 1.5 KiB raw.stdout.log" {
				t.Errorf("unexpected artifact row: %q", first)
			}
		}
		if strings.Count(out.String(), "\n") != len(tc.items)+1 || !strings.HasSuffix(out.String(), tc.want+"\n") {
			t.Errorf("got %q, want footer %q", out.String(), tc.want)
		}
	}
}

func TestLogsMissingNoteCLI(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/health", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"ok":true,"result":{"status":"ok","pid":1}}`)
	})
	mux.HandleFunc("POST /v1/logs", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"ok":true,"result":{"note":"Log file is not present (reclaimed or never written)."}}`)
	})
	startFakeDaemon(t, mux)

	var out, stderr bytes.Buffer
	if code := Run([]string{"logs", "disp_old", "--raw"}, &out, &stderr); code != 0 || out.Len() != 0 ||
		!strings.HasPrefix(stderr.String(), "note: Log file is not present") {
		t.Fatalf("text: exit=%d stdout=%s stderr=%s", code, &out, &stderr)
	}
	note := stderr.String()
	var env protocol.Envelope
	var resp protocol.LogsResponse
	if raw := runCLI(t, "logs", "disp_old", "--json"); json.Unmarshal([]byte(raw), &env) != nil || !env.OK ||
		json.Unmarshal(env.Result, &resp) != nil || "note: "+resp.Note+"\n" != note {
		t.Fatalf("JSON: %s", raw)
	}
}

func TestCloseBulkCLI(t *testing.T) {
	cwd, err := workspace.ResolveExistingDir(".")
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/health", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"ok":true,"result":{"status":"ok","pid":1}}`)
	})
	mux.HandleFunc("POST /v1/close/bulk", func(w http.ResponseWriter, r *http.Request) {
		var req protocol.CloseBulkRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
		}
		if req.MissingWorkspace {
			fmt.Fprint(w, `{"ok":true,"result":{"items":[]}}`)
			return
		}
		if req.Cwd == nil || *req.Cwd != cwd || req.OlderThanSec == nil || *req.OlderThanSec != 86400 || !req.ReadonlyOnly || !req.DryRun {
			t.Errorf("unexpected bulk request: %+v", req)
		}
		fmt.Fprint(w, `{"ok":true,"result":{"items":[
			{"task_id":"task_a","action":"retained_active","worktree_path":"/a","reason":"live"},
			{"task_id":"task_b","task_name":"review","action":"skipped_unreadable","worktree_path":"/b","reason":"unreadable"}
		]}}`)
	})
	mux.HandleFunc("POST /v1/close", func(w http.ResponseWriter, r *http.Request) {
		var req protocol.CloseRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.TaskID != "review" ||
			(req.CleanupWorktree && req.Cwd != cwd) || (!req.CleanupWorktree && req.Cwd != "/b") {
			t.Errorf("unexpected single request: %+v, %v", req, err)
		}
		fmt.Fprint(w, `{"ok":true,"result":{"task_id":"task_b","status":"closed"}}`)
	})
	startFakeDaemon(t, mux)

	args := []string{"close", "--missing-workspace=false", "--older-than", "24h", "--cwd", ".", "--readonly-only", "--dry-run"}
	if out := runCLI(t, args...); strings.Join(strings.Fields(out), " ") != "retained_active task_a - /a (live) skipped_unreadable task_b review /b (unreadable)" {
		t.Errorf("text: %s", out)
	}
	var env protocol.Envelope
	var resp protocol.CloseBulkResponse
	if out := runCLI(t, append(args, "--json")...); json.Unmarshal([]byte(out), &env) != nil || !env.OK || json.Unmarshal(env.Result, &resp) != nil || len(resp.Items) != 2 {
		t.Errorf("JSON: %s", out)
	}
	if out := runCLI(t, "close", "--missing-workspace"); out != "Nothing to close.\n" {
		t.Errorf("empty: %s", out)
	}
	if out := runCLI(t, "close", "review", "--cleanup-worktree"); out != "Closed task_b (worktree_removed=false)\n" {
		t.Errorf("single: %s", out)
	}
	if out := runCLI(t, "close", "--cwd", "/a", "--cwd", "/b", "review"); out != "Closed task_b (worktree_removed=false)\n" {
		t.Errorf("repeated --cwd: %s", out)
	}
}

func TestCloseBulkPhysicalCwd(t *testing.T) {
	paths := cliTestPaths(t)
	ctx := context.Background()
	st, err := store.Open(paths.DBPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	repoA, repoB := filepath.Join(base, "A"), filepath.Join(base, "B")
	for id, repo := range map[string]string{"task_a": repoA, "task_b": repoB} {
		cmd := exec.Command("git", "init", repo)
		cmd.Env = workspace.SanitizeGitEnv(os.Environ())
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git init: %v (%s)", err, out)
		}
		task := protocol.Task{ID: id, RepoRoot: repo, WorktreePath: repo, Placement: protocol.PlacementCurrent,
			Mode: protocol.ModeReadonly, Status: protocol.TaskDormant, UpdatedAt: 1}
		if err := st.CreateTaskAndDispatch(ctx, task, protocol.Dispatch{ID: "disp_" + id, TaskID: id, ExecStatus: protocol.ExecCompleted}, false); err != nil {
			t.Fatal(err)
		}
	}
	sub := filepath.Join(repoB, "sub")
	if err := os.Mkdir(sub, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(sub, filepath.Join(repoA, "link")); err != nil {
		t.Fatal(err)
	}
	startCLITestDaemon(t, paths)
	checkStates := func(wantB protocol.TaskStatus) {
		t.Helper()
		for id, want := range map[string]protocol.TaskStatus{"task_a": protocol.TaskDormant, "task_b": wantB} {
			if task, err := st.GetTask(ctx, id); err != nil || task.Status != want {
				t.Fatalf("%s: status = %q, %v, want %q", id, task.Status, err, want)
			}
		}
	}
	// ps and bulk close must resolve A/link/.. to repo B (not A), and reject A/missing/...
	var out, stderr bytes.Buffer
	if code := Run([]string{"ps", "--cwd", repoA + "/link/..", "--open", "--json"}, &out, &stderr); code != 0 ||
		!strings.Contains(out.String(), `"task_b"`) || strings.Contains(out.String(), `"task_a"`) {
		t.Fatalf("ps A/link/..: exit=%d stdout=%s stderr=%s", code, &out, &stderr)
	}
	for _, action := range []string{"would_close", "closed"} {
		out.Reset()
		stderr.Reset()
		args := []string{"close", "--cwd", repoA + "/link/..", "--older-than", "24h"}
		wantB := protocol.TaskClosed
		if action == "would_close" {
			args = append(args, "--dry-run")
			wantB = protocol.TaskDormant
		}
		code := Run(args, &out, &stderr)
		fields := strings.Fields(out.String())
		if code != 0 || stderr.Len() != 0 || len(fields) < 2 || fields[0] != action || fields[1] != "task_b" {
			t.Fatalf("%q: exit=%d stdout=%s stderr=%s", args, code, &out, &stderr)
		}
		checkStates(wantB)
	}
	// Single-task close on deleted B/deleted via A/link/../deleted must not fold onto existing A/deleted.
	delA, delB := filepath.Join(repoA, "deleted"), filepath.Join(repoB, "deleted")
	if err := os.Mkdir(delA, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ id, root, wt string }{
		{"task_del_a", repoA, delA},
		{"task_del_b", delB, delB},
	} {
		task := protocol.Task{ID: tc.id, Name: "review", RepoRoot: tc.root, WorktreePath: tc.wt,
			Placement: protocol.PlacementCurrent, Mode: protocol.ModeReadonly, Status: protocol.TaskDormant, UpdatedAt: 1}
		if err := st.CreateTaskAndDispatch(ctx, task, protocol.Dispatch{ID: "disp_" + tc.id, TaskID: tc.id, ExecStatus: protocol.ExecCompleted}, false); err != nil {
			t.Fatal(err)
		}
	}
	out.Reset()
	stderr.Reset()
	if code := Run([]string{"close", "review", "--cwd", repoA + "/link/../deleted"}, &out, &stderr); code != 0 || stderr.Len() != 0 {
		t.Fatalf("close deleted via symlink: exit=%d stdout=%s stderr=%s", code, &out, &stderr)
	}
	if tk, err := st.GetTask(ctx, "task_del_a"); err != nil || tk.Status != protocol.TaskDormant {
		t.Fatalf("task_del_a should remain dormant: %+v, %v", tk, err)
	}
	if tk, err := st.GetTask(ctx, "task_del_b"); err != nil || tk.Status != protocol.TaskClosed {
		t.Fatalf("task_del_b should be closed: %+v, %v", tk, err)
	}
	for _, args := range [][]string{
		{"ps", "--cwd", repoA + "/missing/..", "--json"},
		{"close", "--cwd", repoA + "/missing/..", "--older-than", "24h", "--json"},
	} {
		out.Reset()
		stderr.Reset()
		var env protocol.Envelope
		if code := Run(args, &out, &stderr); code != 1 ||
			stderr.Len() != 0 || json.Unmarshal(out.Bytes(), &env) != nil || env.Error == nil || env.Error.Code != "invalid_cwd" {
			t.Fatalf("%v: exit=%d stdout=%s stderr=%s", args, code, &out, &stderr)
		}
	}
}

func TestPSLimit(t *testing.T) {
	var resp protocol.PSResponse
	var gotQuery string
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/health", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"ok":true,"result":{"status":"ok","pid":1}}`)
	})
	mux.HandleFunc("GET /v1/ps", func(w http.ResponseWriter, r *http.Request) {
		gotQuery = r.URL.RawQuery
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "result": resp})
	})
	startFakeDaemon(t, mux)

	repo, err := workspace.CanonicalPath(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	resp = protocol.PSResponse{
		DaemonPID: 1, TotalTasks: 50, Truncated: true,
		Tasks: []protocol.PSTaskSummary{{Task: protocol.Task{ID: "task_01"}}, {Task: protocol.Task{ID: "task_02"}}},
	}
	out := runCLI(t, "ps", "--cwd", repo, "--open", "--limit", "2")
	if !strings.Contains(gotQuery, "limit=2") || !strings.Contains(gotQuery, "open=1") ||
		strings.Count(out, "\ntask_") != 2 || !strings.HasSuffix(out, "Showing 2 of 50 tasks (truncated; use --limit 0 to show all).\n") {
		t.Fatalf("truncated ps: query=%q out=%s", gotQuery, out)
	}
	resp = protocol.PSResponse{DaemonPID: 1}
	if out := runCLI(t, "ps", "--limit", "0"); !strings.Contains(gotQuery, "limit=0") || !strings.Contains(out, "No tasks recorded.") {
		t.Fatalf("empty ps: query=%q out=%s", gotQuery, out)
	}
}

func TestInvalidConfigRestartPreservesDaemon(t *testing.T) {
	paths := cliTestPaths(t)
	client, before := startCLITestDaemon(t, paths)
	if err := os.WriteFile(paths.ConfigPath, []byte(`{"writable_dir":[]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	code := Run([]string{"daemon", "restart", "--force", "--json"}, &stdout, &stderr)
	var env protocol.Envelope
	if json.Unmarshal(stdout.Bytes(), &env) != nil || code != 1 || env.Error == nil ||
		env.Error.Code != "invalid_config" || !strings.Contains(env.Error.Message, "writable_dir") {
		t.Errorf("restart exit=%d stdout=%s stderr=%s", code, &stdout, &stderr)
	}
	if after, err := client.Health(context.Background()); err != nil || after.PID != before.PID || after.Status != "ok" {
		t.Fatalf("daemon changed: before=%+v after=%+v err=%v", before, after, err)
	}
}

func TestRunLockFreeReflectsActiveFlock(t *testing.T) {
	if runLockFree("") {
		t.Fatalf("expected empty run lock path to fail closed")
	}
	lockPath := filepath.Join(t.TempDir(), "daemon.run.lock")
	if !runLockFree(lockPath) {
		t.Fatalf("expected missing run lock file to report free")
	}
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatal(err)
	}
	if runLockFree(lockPath) {
		t.Fatalf("expected held flock to report busy")
	}
	paths := config.Paths{DataDir: filepath.Dir(lockPath), SocketPath: filepath.Join(filepath.Dir(lockPath), "missing.sock"), RunLockPath: lockPath}
	c := &command{client: daemon.NewClient(paths)}
	if c.waitDaemonStopped(context.Background(), paths, 120*time.Millisecond) {
		t.Fatalf("expected waitDaemonStopped to return false while run lock remains held")
	}
	_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	if !runLockFree(lockPath) || !c.waitDaemonStopped(context.Background(), paths, 200*time.Millisecond) {
		t.Fatalf("expected run lock free and daemon stopped once flock is released")
	}

	// Unresponsive Unix socket must not cause waitDaemonStopped to hang past timeout.
	sockDir, err := os.MkdirTemp("/tmp", "sm-hang-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	sockPath := filepath.Join(sockDir, "hang.sock")
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, aerr := ln.Accept()
			if aerr != nil {
				return
			}
			t.Cleanup(func() { _ = conn.Close() })
		}
	}()
	hangLock := filepath.Join(sockDir, "daemon.run.lock")
	hf, err := os.OpenFile(hangLock, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer hf.Close()
	_ = syscall.Flock(int(hf.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	hangPaths := config.Paths{DataDir: sockDir, SocketPath: sockPath, RunLockPath: hangLock}
	hc := &command{client: daemon.NewClient(hangPaths)}
	start := time.Now()
	if hc.waitDaemonStopped(context.Background(), hangPaths, 250*time.Millisecond) {
		t.Fatalf("expected waitDaemonStopped to return false on hung socket + held lock")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("waitDaemonStopped hung past deadline: %v", elapsed)
	}
}

func TestStopExitCode(t *testing.T) {
	for confirmed, want := range map[bool]int{false: 1, true: 0} {
		startFakeDaemon(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/v1/health" {
				fmt.Fprint(w, `{"ok":true,"result":{"status":"ok"}}`)
				return
			}
			fmt.Fprintf(w, `{"ok":true,"result":{"dispatch_id":"disp_1","task_id":"task_1","exec_status":"stopped","confirmed":%t}}`, confirmed)
		}))

		var out, stderr bytes.Buffer
		code := Run([]string{"stop", "disp_1"}, &out, &stderr)
		if code != want {
			t.Errorf("text confirmed=%t: exit=%d want=%d stdout=%s stderr=%s", confirmed, code, want, &out, &stderr)
		}
		if confirmed {
			if out.String() != "Stopped disp_1 (exec=stopped confirmed=true)\n" {
				t.Errorf("confirmed=true text = %q", out.String())
			}
		} else {
			if strings.HasPrefix(out.String(), "Stopped ") ||
				!strings.HasPrefix(out.String(), "Stop requested; process exit unconfirmed for disp_1 (exec=stopped confirmed=false)\n") ||
				!strings.Contains(out.String(), "Next:") {
				t.Errorf("confirmed=false text unexpected: %q", out.String())
			}
		}
		out.Reset()
		var env protocol.Envelope
		resp := protocol.StopResponse{Confirmed: !confirmed}
		if code := Run([]string{"stop", "disp_1", "--json"}, &out, &stderr); code != want || json.Unmarshal(out.Bytes(), &env) != nil ||
			!env.OK || json.Unmarshal(env.Result, &resp) != nil || resp.Confirmed != confirmed || stderr.Len() != 0 {
			t.Errorf("json: exit=%d stdout=%s stderr=%s", code, &out, &stderr)
		}
		if !confirmed && (len(resp.NextSteps) != 2 || !strings.Contains(resp.NextSteps[1], "forkeep stop disp_1") ||
			!strings.Contains(resp.NextSteps[1], "verify process identity")) {
			t.Errorf("expected next_steps in unconfirmed stop JSON response: %+v", resp)
		}
	}
}

func TestPrintWait(t *testing.T) {
	total := protocol.TokenUsage{InputTokens: 20, CachedInputTokens: 5, OutputTokens: 6, ReasoningOutputTokens: 3}
	first := total
	delta := protocol.TokenUsage{InputTokens: 5, OutputTokens: 2}
	const totalText = "in=20 cached=5 (25.0%) out=6 reasoning=3\n"
	for _, tc := range []struct {
		item protocol.WaitDispatchItem
		want string
	}{
		{protocol.WaitDispatchItem{Report: &protocol.WorkerReport{Usage: &first, UsageTotal: &total}}, "  usage: " + totalText},
		{protocol.WaitDispatchItem{Report: &protocol.WorkerReport{Usage: &delta, UsageTotal: &total}}, "  usage: in=5 cached=0 out=2\n  usage_total: " + totalText},
		{protocol.WaitDispatchItem{Report: &protocol.WorkerReport{UsageTotal: &total}}, "  usage_total: " + totalText},
		{protocol.WaitDispatchItem{ErrorMessage: "permission denied"}, "  error: permission denied\n"},
		{protocol.WaitDispatchItem{ErrorMessage: "stderr note", Report: &protocol.WorkerReport{Summary: "All checks passed."}}, "  error: stderr note\n  summary: All checks passed.\n"},
		{protocol.WaitDispatchItem{Report: &protocol.WorkerReport{Summary: "OK"}}, "  summary: OK\n"},
	} {
		var stdout bytes.Buffer
		c := &command{stdout: &stdout}
		c.printWait(protocol.WaitResponse{NextSteps: []string{"Inspect logs."}, Dispatches: []protocol.WaitDispatchItem{tc.item}})
		if _, got, ok := strings.Cut(stdout.String(), "\n"); !ok || got != tc.want+"Next: Inspect logs.\n" {
			t.Errorf("wait lines = %q, want %q", got, tc.want+"Next: Inspect logs.\n")
		}
	}
}

func TestSendIfDispatchValidationCapabilityAndOutput(t *testing.T) {
	var hasCap atomic.Bool
	var gotReq protocol.SendRequest
	var posts atomic.Int32
	startFakeDaemon(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/health" {
			caps := []string{"service_tier", "effective_timeouts"}
			if hasCap.Load() {
				caps = append(caps, "if_dispatch")
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "result": protocol.HealthCheckResponse{
				Status: "ok", Capabilities: caps,
			}})
			return
		}
		posts.Add(1)
		_ = json.NewDecoder(r.Body).Decode(&gotReq)
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "result": protocol.SendResponse{
			TaskID: "task_1", TaskName: "coder", DispatchID: "disp_2",
			InterruptedDispatchID: gotReq.IfDispatchID, AgentID: "codex",
		}})
	}))

	brief := filepath.Join(t.TempDir(), "body.md")
	if err := os.WriteFile(brief, []byte("follow-up"), 0o600); err != nil {
		t.Fatal(err)
	}

	for _, val := range []string{"", "   "} {
		expectCLIError(t, "invalid_argument", "--if-dispatch cannot be empty", "send", "--task", "task_1", "--interrupt", "--if-dispatch", val, "--body-file", brief)
	}
	expectCLIError(t, "daemon_outdated", "--if-dispatch", "send", "--task", "task_1", "--interrupt", "--if-dispatch", "disp_1", "--body-file", brief)
	if posts.Load() != 0 {
		t.Fatalf("expected 0 /v1/send calls before capability check passed, got %d", posts.Load())
	}

	hasCap.Store(true)
	out := runCLI(t, "send", "--task", "task_1", "--interrupt", "--if-dispatch", "disp_1", "--body-file", brief)
	if gotReq.IfDispatchID != "disp_1" || !gotReq.Interrupt || !strings.Contains(out, "Resumed task=task_1 name=coder dispatch=disp_2 agent=codex interrupted=disp_1") {
		t.Fatalf("upgraded send: req=%+v out=%q", gotReq, out)
	}
}

func TestLogsStderrCLI(t *testing.T) {
	paths := cliTestPaths(t)
	st, err := store.Open(paths.DBPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	artDir := filepath.Join(paths.DispatchesDir, "disp_stderr_cli")
	if err := os.MkdirAll(artDir, 0o700); err != nil {
		t.Fatal(err)
	}
	task := protocol.Task{ID: "task_stderr_cli", Status: protocol.TaskDormant}
	d := protocol.Dispatch{ID: "disp_stderr_cli", TaskID: task.ID, ArtifactDir: artDir, ExecStatus: protocol.ExecCompleted}
	if err := st.CreateTaskAndDispatch(context.Background(), task, d, false); err != nil {
		t.Fatal(err)
	}
	startCLITestDaemon(t, paths)

	expectCLIError(t, "invalid_argument", "--raw and --stderr", "logs", d.ID, "--raw", "--stderr")
	expectCLIError(t, "invalid_argument", "--stderr", "logs", d.ID, "-f", "--stderr")

	// Missing raw.stderr.log emits note.
	var out, stderr bytes.Buffer
	if code := Run([]string{"logs", d.ID, "--stderr"}, &out, &stderr); code != 0 || out.Len() != 0 || !strings.HasPrefix(stderr.String(), "note: Log file is not present") {
		t.Fatalf("missing stderr: exit=%d stdout=%s stderr=%s", code, &out, &stderr)
	}

	// Happy path paging raw.stderr.log in text and JSON modes.
	if err := os.WriteFile(filepath.Join(artDir, "raw.stderr.log"), []byte("line-one\nline-two\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := runCLI(t, "logs", d.ID, "--stderr", "--limit", "1"); got != "line-one\n" {
		t.Fatalf("stderr text page 1 = %q", got)
	}
	var env protocol.Envelope
	var resp protocol.LogsResponse
	if raw := runCLI(t, "logs", d.ID, "--stderr", "--cursor", "1", "--json"); json.Unmarshal([]byte(raw), &env) != nil ||
		!env.OK || json.Unmarshal(env.Result, &resp) != nil ||
		len(resp.RawLines) != 1 || resp.RawLines[0] != "line-two" || resp.NextCursor != 2 || resp.HasMore {
		t.Fatalf("stderr JSON page 2: raw=%s resp=%+v", raw, resp)
	}

	// Outdated daemon missing logs_stderr capability returns actionable daemon_outdated error.
	startFakeDaemon(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"ok":true,"result":{"status":"ok","capabilities":["service_tier","effective_timeouts"]}}`)
	}))
	expectCLIError(t, "daemon_outdated", "--stderr", "logs", d.ID, "--stderr")
}

func TestDaemonStatusUnreachableVsStopped(t *testing.T) {
	origTimeout := daemonStatusProbeTimeout
	daemonStatusProbeTimeout = 150 * time.Millisecond
	defer func() { daemonStatusProbeTimeout = origTimeout }()

	t.Run("permission_denied", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root can connect to mode 000 unix sockets")
		}
		pathsPerm := cliTestPaths(t)
		lnPerm, err := net.Listen("unix", pathsPerm.SocketPath)
		if err != nil {
			t.Fatal(err)
		}
		defer lnPerm.Close()
		if err := os.Chmod(pathsPerm.SocketPath, 0o000); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(pathsPerm.SocketPath, 0o600) })
		var out, stderr bytes.Buffer
		if code := Run([]string{"daemon", "status"}, &out, &stderr); code == 0 || strings.Contains(out.String(), "stopped") || !strings.Contains(stderr.String(), "unreachable") {
			t.Fatalf("perm text: exit=%d stdout=%q stderr=%q", code, out.String(), stderr.String())
		}
		out.Reset()
		stderr.Reset()
		var env protocol.Envelope
		if code := Run([]string{"daemon", "status", "--json"}, &out, &stderr); code == 0 || json.Unmarshal(out.Bytes(), &env) != nil ||
			env.OK || env.Error == nil || env.Error.Code != "sandbox_access_denied" || env.Error.Data["status"] != "unreachable" {
			t.Fatalf("perm json: exit=%d stdout=%s stderr=%s", code, &out, &stderr)
		}
		if _, hasRunning := env.Error.Data["running"]; hasRunning {
			t.Fatalf("unreachable status should not assert running=false: %+v", env.Error.Data)
		}
	})

	t.Run("timeout", func(t *testing.T) {
		stallDone := make(chan struct{})
		startFakeDaemon(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			<-stallDone
		}))
		t.Cleanup(func() { close(stallDone) })
		expectCLIError(t, "daemon_unreachable", fmt.Sprintf(`"reason": %q`, daemon.ProbeTimeout), "daemon", "status")
	})

	t.Run("unhealthy", func(t *testing.T) {
		startFakeDaemon(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, "not-json")
		}))
		expectCLIError(t, "daemon_unreachable", fmt.Sprintf(`"reason": %q`, daemon.ProbeUnhealthy), "daemon", "status")
	})
}
