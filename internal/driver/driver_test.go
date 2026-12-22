package driver

import (
	"slices"
	"testing"

	"github.com/QuakeWang/forkeep/internal/protocol"
)

func TestCodexCommandAndParsing(t *testing.T) {
	d := CodexDriver{}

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
	for _, tc := range []struct{ line, want string }{
		{`{"type":"item.started","item":{"id":"c","type":"command_execution","command":"pwd"}}`, "bash: pwd"},
		{`{"type":"item.completed","item":{"id":"c","type":"command_execution","command":"pwd"}}`, ""},
		{`{"type":"item.started","item":{"id":"f","type":"file_change"}}`, ""},
		{`{"type":"item.completed","item":{"id":"f","type":"file_change","changes":[{"path":"/repo/a.go"},{"path":"/repo/b.go"}]}}`, "file_change: a.go, b.go"},
		{`{"type":"item.completed","item":{"id":"f3","type":"file_change","changes":[{"path":"/r/1.go"},{"path":"/r/2.go"},{"path":"/r/3.go"},{"path":"/r/4.go"}]}}`, "file_change: 1.go, 2.go, 3.go (+1 more)"},
	} {
		evs := d.ParseLine([]byte(tc.line))
		if tc.want == "" && len(evs) != 0 {
			t.Errorf("expected no events for %s, got %+v", tc.line, evs)
		} else if tc.want != "" && (len(evs) != 1 || evs[0].Kind != protocol.EventToolCall || evs[0].Text != tc.want) {
			t.Errorf("expected %q for %s, got %+v", tc.want, tc.line, evs)
		}
	}

	uEvs := d.ParseLine([]byte(`{"type":"turn.completed","usage":{"input_tokens":1500,"cached_input_tokens":1200,"output_tokens":80}}`))
	if len(uEvs) != 1 || uEvs[0].Kind != protocol.EventUsage || !uEvs[0].TurnCompleted || uEvs[0].Usage.InputTokens != 1500 {
		t.Fatalf("unexpected usage parse: %+v", uEvs)
	}
	if bare := d.ParseLine([]byte(`{"type":"turn.completed"}`)); len(bare) != 1 || bare[0].Kind != protocol.EventTurnCompleted || !bare[0].TurnCompleted {
		t.Fatalf("expected TurnCompleted on bare turn.completed: %+v", bare)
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
	if err != nil || agyCmd.Stdin != "" || slices.Contains(agyCmd.Args, "--effort") || !slices.Contains(agyCmd.Args, "conv-1") {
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
	} {
		got := d.ParseLine([]byte(tc.line))
		if len(got) != 1 || got[0].Kind != protocol.EventError || got[0].Text != tc.want {
			t.Errorf("%s: got %+v, want EventError %q", tc.name, got, tc.want)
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
