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
