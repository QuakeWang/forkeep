package supervisor

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/QuakeWang/forkeep/internal/driver"
	"github.com/QuakeWang/forkeep/internal/protocol"
)

func TestParseWorkerFooter(t *testing.T) {
	out, q, sum := ParseWorkerFooter("Cannot decide timeout behavior.\nOUTCOME: needs_clarification\nQUESTION: Fail open or fail closed?")
	if out != protocol.OutcomeNeedsClarification || q != "Fail open or fail closed?" || sum != "Cannot decide timeout behavior." {
		t.Fatalf("unexpected parse: outcome=%s q=%q sum=%q", out, q, sum)
	}

	out2, q2, sum2 := ParseWorkerFooter("Added Sub in calc.go.\n`OUTCOME: done`")
	if out2 != protocol.OutcomeDone || q2 != "" || sum2 != "Added Sub in calc.go." {
		t.Fatalf("unexpected parse2: outcome=%s q=%q sum=%q", out2, q2, sum2)
	}
}

func TestParseWorkerFooterTrailingBlock(t *testing.T) {
	for _, body := range []string{
		"Example:\nOUTCOME: blocked\nQUESTION: In the body?\nMore details.",
		"Example:\n```text\nOUTCOME: blocked\nQUESTION: In a fence?\n```",
	} {
		out, q, sum := ParseWorkerFooter(body)
		if out != protocol.OutcomeDone || q != "" || sum != body {
			t.Errorf("body without footer: outcome=%s q=%q sum=%q", out, q, sum)
		}
		out, q, sum = ParseWorkerFooter(body + "\nOUTCOME: needs_clarification\nQUESTION: Proceed?\n\n")
		if out != protocol.OutcomeNeedsClarification || q != "Proceed?" || sum != body {
			t.Errorf("body with footer: outcome=%s q=%q sum=%q", out, q, sum)
		}
	}
	body := "Example:\nOUTCOME: blocked\nQUESTION: Example?"
	out, q, sum := ParseWorkerFooter(body + "\n\nOUTCOME: findings_reported")
	if out != protocol.OutcomeFindingsReported || q != "" || sum != body {
		t.Errorf("blank line boundary: outcome=%s q=%q sum=%q", out, q, sum)
	}
}

func TestBuildWorkerEnvSanitizesOnlyInheritedAgentState(t *testing.T) {
	t.Setenv("CLAUDECODE", "parent")
	t.Setenv("CODEX_CI", "parent")
	env := buildWorkerEnv(RunParams{}, driver.CommandSpec{Env: []string{"CODEX_CI=worker"}})
	if slices.Contains(env, "CLAUDECODE=parent") || slices.Contains(env, "CODEX_CI=parent") || !slices.Contains(env, "CODEX_CI=worker") {
		t.Fatal("expected only explicit agent state in worker environment")
	}
}

func TestBuildWorkerEnvStripsGitOverrides(t *testing.T) {
	t.Setenv("GIT_DIR", "/bad/.git")
	t.Setenv("GIT_WORK_TREE", "/bad")
	t.Setenv("GIT_INDEX_FILE", "/bad/index")
	t.Setenv("GIT_COMMON_DIR", "/bad/common")
	env := buildWorkerEnv(RunParams{}, driver.CommandSpec{Env: []string{"GIT_DIR=/driver/.git"}})
	for _, kv := range env {
		for _, bad := range []string{"GIT_DIR=", "GIT_WORK_TREE=", "GIT_INDEX_FILE=", "GIT_COMMON_DIR="} {
			if strings.HasPrefix(kv, bad) {
				t.Fatalf("buildWorkerEnv leaked %q", kv)
			}
		}
	}
}

func TestTruncateSummaryPreservesValidUTF8(t *testing.T) {
	// 3-byte Chinese runes crossing the 4096-byte boundary must not be split mid-rune.
	input := "a" + strings.Repeat("中", 1500)
	got := TruncateSummary(input)
	if !utf8.ValidString(got) || !strings.Contains(got, "truncated at 4 KiB") || !strings.Contains(got, "final_message_path") {
		t.Fatalf("expected valid UTF-8 truncated summary, valid=%v got=%q", utf8.ValidString(got), got[max(0, len(got)-120):])
	}
	gotStderr := truncateStderr(input)
	if !utf8.ValidString(gotStderr) || !strings.Contains(gotStderr, "truncated at 4 KiB") ||
		!strings.Contains(gotStderr, "raw.stderr.log") || strings.Contains(gotStderr, "final_message_path") {
		t.Fatalf("expected valid UTF-8 truncated stderr pointing to raw.stderr.log, valid=%v got=%q", utf8.ValidString(gotStderr), gotStderr[max(0, len(gotStderr)-120):])
	}
}

func TestStreamLinesDrainsOversizedLineWithoutBlocking(t *testing.T) {
	big := strings.Repeat("x", 128*1024)
	input := big + "\n" + `{"type":"msg","text":"after-big"}` + "\n"
	var raw strings.Builder
	type seen struct {
		line      string
		oversized bool
	}
	var got []seen
	streamLines(strings.NewReader(input), 4096, func(chunk []byte) {
		raw.Write(chunk)
	}, func(line []byte, oversized bool) {
		got = append(got, seen{line: string(line), oversized: oversized})
	})
	if raw.String() != input {
		t.Fatalf("raw stream mismatch: len=%d want=%d", raw.Len(), len(input))
	}
	if len(got) != 2 || !got[0].oversized || len(got[0].line) != 4096 || got[1].oversized || got[1].line != `{"type":"msg","text":"after-big"}` {
		t.Fatalf("unexpected parsed lines: %+v", got)
	}
}

type stubTurnDriver struct {
	script string
}

func (stubTurnDriver) ID() string         { return "stub" }
func (stubTurnDriver) BinaryName() string { return "sh" }
func (stubTurnDriver) ProbeHealth(context.Context) protocol.HealthReport {
	return protocol.HealthReport{}
}
func (stubTurnDriver) ListModels(context.Context) ([]protocol.ModelInfo, error) { return nil, nil }
func (stubTurnDriver) ResumeHint(string, string) string                         { return "" }
func (d stubTurnDriver) BuildCommand(driver.LaunchSpec) (driver.CommandSpec, error) {
	return driver.CommandSpec{Binary: "sh", Args: []string{"-c", d.script}}, nil
}
func (stubTurnDriver) ParseLine(line []byte) []protocol.NormalizedEvent {
	switch string(line) {
	case "MSG":
		return []protocol.NormalizedEvent{{Kind: protocol.EventMessage, Text: "All checks passed.\nOUTCOME: done"}}
	case "TURN_DONE":
		return []protocol.NormalizedEvent{{Kind: protocol.EventTurnCompleted, TurnCompleted: true}}
	case "ERR_EMPTY":
		return []protocol.NormalizedEvent{{Kind: protocol.EventError}}
	case "ERR_MSG":
		return []protocol.NormalizedEvent{{Kind: protocol.EventError, Text: "flush failed"}}
	}
	if phase, id, ok := strings.Cut(string(line), " "); ok && (phase == protocol.ToolPhaseStarted || phase == protocol.ToolPhaseCompleted) {
		return []protocol.NormalizedEvent{{Kind: protocol.EventToolCall, ToolPhase: phase, ToolID: id}}
	}
	return nil
}

type usageDriver struct {
	stubTurnDriver
	cumulative bool
}

func (d usageDriver) ReportsCumulativeUsage() bool { return d.cumulative }
func (usageDriver) ParseLine(line []byte) []protocol.NormalizedEvent {
	return driver.CodexDriver{}.ParseLine(line)
}

func TestRunUsageAggregation(t *testing.T) {
	const script = `echo '{"type":"turn.completed","usage":{"input_tokens":10,"cached_input_tokens":5,"output_tokens":4,"reasoning_output_tokens":2}}'
		echo '{"type":"turn.completed","usage":{"input_tokens":30,"cached_input_tokens":8,"output_tokens":7,"reasoning_output_tokens":3}}'
		echo '{"type":"turn.completed","usage":{"reasoning_output_tokens":5}}'`
	for _, tc := range []struct {
		cumulative bool
		want       protocol.TokenUsage
	}{
		{true, protocol.TokenUsage{InputTokens: 30, CachedInputTokens: 8, OutputTokens: 7, ReasoningOutputTokens: 3}},
		{false, protocol.TokenUsage{InputTokens: 40, CachedInputTokens: 13, OutputTokens: 11, ReasoningOutputTokens: 5}},
	} {
		res := Run(context.Background(), RunParams{
			ArtifactDir: t.TempDir(), WorkDir: t.TempDir(),
			Driver: usageDriver{stubTurnDriver{script: script}, tc.cumulative},
		})
		if res.ExecStatus != protocol.ExecCompleted || res.Usage == nil || *res.Usage != tc.want {
			t.Fatalf("cumulative=%t: status=%s usage=%+v, want %+v", tc.cumulative, res.ExecStatus, res.Usage, tc.want)
		}
	}
}

func TestRunLogsEffectiveTimeouts(t *testing.T) {
	for _, tc := range []struct {
		wall, idle time.Duration
		disabled   bool
		want       string
	}{
		{0, 0, false, "wall_timeout_sec=2400 idle_timeout_sec=300"},
		{40 * time.Minute, 15 * time.Minute, false, "wall_timeout_sec=2400 idle_timeout_sec=900"},
		{10 * time.Minute, 5 * time.Minute, false, "wall_timeout_sec=600 idle_timeout_sec=300"},
		{40 * time.Minute, 0, true, "wall_timeout_sec=2400 idle_timeout_sec=0"},
	} {
		var logs bytes.Buffer
		res := Run(context.Background(), RunParams{
			ArtifactDir: t.TempDir(), WorkDir: t.TempDir(), LogWriter: &logs,
			Driver:      stubTurnDriver{script: "exit 0"},
			WallTimeout: tc.wall, IdleTimeout: tc.idle, DisableIdleTimeout: tc.disabled,
		})
		launch, _, _ := strings.Cut(logs.String(), "\n")
		if res.ExecStatus != protocol.ExecCompleted || !strings.Contains(launch, "[supervisor] launch ") || !strings.Contains(launch, tc.want) {
			t.Errorf("expected %q in launch log: %s", tc.want, &logs)
		}
	}
}

func TestRunLogsExitSummary(t *testing.T) {
	const crashScript = `i=0
	while [ "$i" -lt 11 ]; do
	  printf 'diagnostic\n\n' >&2
	  i=$((i + 1))
	done
	printf 'last diagnostic' >&2
	exit 7`
	for _, tc := range []struct {
		name        string
		status      protocol.ExecStatus
		script      string
		exitCode    string
		stderrLines int
		wantLaunch  bool
		errorPrefix string
	}{
		{"completed", protocol.ExecCompleted, `printf '%s\n' MSG TURN_DONE`, "0", 0, true, ""},
		{"crashed", protocol.ExecCrashed, crashScript, "7", 23, true, ""},
		{"provider_error", protocol.ExecCrashed, "echo ERR_MSG", "0", 0, true, "flush failed"},
		{"pre_launch_cancel", protocol.ExecStopped, "exit 0", "none", 0, false, "stopped"},
		{"start_failed", protocol.ExecStartFailed, "exit 0", "none", 0, true, "start "},
		{"missing_binary", protocol.ExecStartFailed, "", "none", 0, false, "binary "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			params := RunParams{
				DispatchID: "disp_summary", ArtifactDir: t.TempDir(), WorkDir: t.TempDir(),
				Driver: stubTurnDriver{script: tc.script}, LogWriter: &buf,
			}
			ctx := context.Background()
			agentID := "stub"
			switch tc.name {
			case "pre_launch_cancel":
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			case "start_failed":
				// LookPath still resolves sh, but cmd.Start cannot enter this directory.
				params.WorkDir = filepath.Join(params.WorkDir, "missing")
			case "missing_binary":
				params.Driver = driver.CodexDriver{Binary: filepath.Join(params.WorkDir, "missing")}
				params.LaunchSpec.Sandbox = protocol.SandboxReadonly
				agentID = "codex"
			}
			res := Run(ctx, params)
			exitCode := "none"
			if res.HasExitCode {
				exitCode = strconv.Itoa(res.ExitCode)
			}
			if res.ExecStatus != tc.status || exitCode != tc.exitCode || !strings.HasPrefix(res.ErrorMessage, tc.errorPrefix) {
				t.Fatalf("unexpected run result: %+v", res)
			}
			pattern := "^"
			if tc.wantLaunch {
				pattern += fmt.Sprintf(`(\S+Z) \[supervisor\] launch dispatch=disp_summary agent=%s [^\n]+\n`, agentID)
			}
			pattern += fmt.Sprintf(`(\S+Z) \[supervisor\] exit dispatch=disp_summary agent=%s status=%s exit_code=%s duration_ms=[0-9]+ stderr_lines=%d\n$`,
				agentID, tc.status, tc.exitCode, tc.stderrLines)
			match := regexp.MustCompile(pattern).FindStringSubmatch(buf.String())
			if match == nil {
				t.Fatalf("expected log matching %q, got %q", pattern, buf.String())
			}
			for _, stamp := range match[1:] {
				if _, err := time.Parse(time.RFC3339, stamp); err != nil {
					t.Errorf("invalid RFC3339 timestamp %q: %v", stamp, err)
				}
			}
		})
	}
}

func TestRunIdleWatchdog(t *testing.T) {
	const idle = 200 * time.Millisecond
	const wall = 600 * time.Millisecond
	for _, tc := range []struct {
		name, script string
		disableIdle  bool
		wantStatus   protocol.ExecStatus
		wantError    string
	}{
		{"active", "echo started a; sleep 0.5; echo completed a; echo MSG", false, protocol.ExecCompleted, ""},
		{"resume", "echo started a; sleep 0.5; echo completed a; echo MSG; exec sleep 10", false, protocol.ExecTimedOut, "worker exceeded idle timeout"},
		{"parallel", "echo started a; echo started b; echo started b; echo completed a; echo completed a; sleep 0.5; echo completed b; echo MSG; exec sleep 10", false, protocol.ExecTimedOut, "worker exceeded idle timeout"},
		{"missing completion", "echo started a; exec sleep 10", false, protocol.ExecTimedOut, "worker exceeded wall timeout"},
		{"oversized parallel", "echo started a; echo started b; head -c 16777217 /dev/zero; echo; echo completed a; sleep 0.5; echo completed b; echo MSG", false, protocol.ExecCompleted, ""},
		{"oversized missing completion", "echo started a; printf 'completed a '; head -c 16777217 /dev/zero; echo; exec sleep 10", false, protocol.ExecTimedOut, "worker exceeded wall timeout"},
		{"disabled", "sleep 0.5; echo MSG", true, protocol.ExecCompleted, ""},
		{"disabled wall", "exec sleep 10", true, protocol.ExecTimedOut, "worker exceeded wall timeout"},
		{"disabled cancel", "exec sleep 10", true, protocol.ExecStopped, "stopped"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			if tc.wantStatus == protocol.ExecStopped {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, wall)
				defer cancel()
			}
			var logs bytes.Buffer
			p := RunParams{
				DispatchID: "disp_watchdog", LogWriter: &logs,
				ArtifactDir: t.TempDir(), WorkDir: t.TempDir(), Driver: stubTurnDriver{script: tc.script},
				IdleTimeout: idle, DisableIdleTimeout: tc.disableIdle, WallTimeout: 4 * time.Second,
			}
			// Allow the oversized write to finish before the wall timer fires under -race.
			oversized := strings.HasPrefix(tc.name, "oversized")
			if tc.wantError == "worker exceeded wall timeout" && !oversized {
				p.WallTimeout = wall
			}
			res := Run(ctx, p)
			if res.ExecStatus != tc.wantStatus || res.ErrorMessage != tc.wantError {
				t.Fatalf("unexpected result: %+v", res)
			}
			wantExit := fmt.Sprintf("[supervisor] exit dispatch=disp_watchdog agent=stub status=%s exit_code=%d ", tc.wantStatus, res.ExitCode)
			if !strings.Contains(logs.String(), wantExit) {
				t.Errorf("missing %q in %q", wantExit, &logs)
			}
			if strings.Contains(tc.script, "echo MSG") && res.LastMessage == "" {
				t.Fatalf("worker did not reach the message after the silent interval: %+v", res)
			}
			if oversized && !res.SkippedOversizedStdout {
				t.Fatal("expected an oversized stdout line")
			}
		})
	}
}

func TestRunIdleWatchdogUsesAwakeClock(t *testing.T) {
	t.Parallel()
	const idle = 120 * time.Millisecond
	t.Run("paused", func(t *testing.T) {
		res := runWithAwakeClock(context.Background(), RunParams{
			ArtifactDir: t.TempDir(), WorkDir: t.TempDir(),
			Driver:      stubTurnDriver{script: "sleep 0.3; echo MSG"},
			IdleTimeout: idle, WallTimeout: 4 * time.Second,
		}, func() time.Duration { return 0 })
		if res.ExecStatus != protocol.ExecCompleted || res.ErrorMessage != "" || res.LastMessage == "" {
			t.Fatalf("expected completion after paused clock: %+v", res)
		}
	})
	t.Run("resumed", func(t *testing.T) {
		var awakeNs atomic.Int64
		var logs bytes.Buffer
		res := runWithAwakeClock(context.Background(), RunParams{
			ArtifactDir: t.TempDir(), WorkDir: t.TempDir(), LogWriter: &logs,
			Driver:      stubTurnDriver{script: "echo MSG; exec sleep 10"},
			IdleTimeout: idle, WallTimeout: 4 * time.Second,
			OnEvent: func(protocol.NormalizedEvent) {
				// Pause halfway through the idle window, then resume without new output.
				awakeNs.Store(int64(idle / 2))
				time.Sleep(2 * idle)
				awakeNs.Store(int64(time.Second))
			},
		}, func() time.Duration { return time.Duration(awakeNs.Load()) })
		if res.ExecStatus != protocol.ExecTimedOut || res.ErrorMessage != "worker exceeded idle timeout" ||
			!strings.Contains(logs.String(), " last_activity_age=1s\n") {
			t.Fatalf("expected idle timeout after 1s awake: result=%+v logs=%s", res, &logs)
		}
	})
	for _, tc := range []struct{ stream, redirect string }{{"stdout", ""}, {"stderr", " >&2"}} {
		t.Run(tc.stream, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			dir := t.TempDir()
			raw := filepath.Join(dir, "raw."+tc.stream+".log")
			var started, checked atomic.Bool
			awakeSince := func() time.Duration {
				if !started.Swap(true) {
					return 0
				}
				// The raw byte is written only after the pipe read records activity.
				if info, err := os.Stat(raw); err != nil || info.Size() == 0 {
					return 3 * idle / 4
				}
				if checked.Swap(true) {
					cancel() // The worker survived the first check past the original deadline.
				}
				return 5 * idle / 4
			}
			res := runWithAwakeClock(ctx, RunParams{
				ArtifactDir: dir, WorkDir: t.TempDir(),
				Driver:      stubTurnDriver{script: "printf x" + tc.redirect + "; exec sleep 10 >&- 2>&-"},
				IdleTimeout: idle, WallTimeout: 4 * time.Second,
			}, awakeSince)
			if res.ExecStatus != protocol.ExecStopped {
				t.Fatalf("expected pipe activity to keep worker alive until cancellation: %+v", res)
			}
		})
	}
}

func TestRunStallWarningOncePerIdleWindow(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	var logs bytes.Buffer
	var received atomic.Bool
	var before, after atomic.Int32
	awakeSince := func() time.Duration {
		if received.Load() {
			if after.Add(1) <= 2 {
				return 2 * time.Second
			}
			return 3 * time.Second
		}
		switch before.Add(1) {
		case 1:
			return 0
		case 3:
			// Allow output only after the watchdog has observed the first stall twice.
			if err := os.WriteFile(filepath.Join(dir, "ready"), nil, 0o600); err != nil {
				t.Error(err)
			}
		}
		return time.Second
	}
	res := runWithAwakeClock(context.Background(), RunParams{
		DispatchID: "disp_stall", ArtifactDir: t.TempDir(), WorkDir: dir, LogWriter: &logs,
		Driver:        stubTurnDriver{script: "while [ ! -f ready ]; do sleep 0.01; done; echo MSG; exec sleep 20"},
		IdleWarnAfter: time.Second, IdleTimeout: 2 * time.Second, WallTimeout: 8 * time.Second,
		OnEvent: func(protocol.NormalizedEvent) { received.Store(true) },
	}, awakeSince)
	if res.ExecStatus != protocol.ExecTimedOut || res.ErrorMessage != "worker exceeded idle timeout" || res.LastMessage == "" {
		t.Fatalf("expected activity between warnings and a final timeout: %+v, logs=%s", res, &logs)
	}
	warning := regexp.MustCompile(`\[supervisor\] stall_warning dispatch=disp_stall pgid=\d+ idle_age=1s idle_timeout=2s\n`)
	if len(warning.FindAllString(logs.String(), -1)) != 2 || strings.Count(logs.String(), "stall_warning") != 2 ||
		!strings.Contains(logs.String(), "kind=idle") || !strings.Contains(logs.String(), "last_activity_age=2s") {
		t.Fatalf("unexpected watchdog logs: %s", &logs)
	}
}

func TestStoreMaxInt64(t *testing.T) {
	var last atomic.Int64
	storeMaxInt64(&last, 10)
	storeMaxInt64(&last, 5)
	if got := last.Load(); got != 10 {
		t.Fatalf("out-of-order activity: got %d, want 10", got)
	}
}

func TestRunBufferedCompletionResetsIdle(t *testing.T) {
	t.Parallel()
	const idle = 300 * time.Millisecond
	var beforeCompleted time.Time
	var sawCompleted bool
	res := Run(context.Background(), RunParams{
		ArtifactDir: t.TempDir(), WorkDir: t.TempDir(),
		Driver:      stubTurnDriver{script: `printf 'started a\ncompleted a\n'; exec sleep 10`},
		IdleTimeout: idle, WallTimeout: 4 * time.Second,
		OnEvent: func(ev protocol.NormalizedEvent) {
			switch ev.ToolPhase {
			case protocol.ToolPhaseStarted:
				// Delay parsing the completion already buffered by the same read.
				time.Sleep(2 * idle)
				beforeCompleted = time.Now()
			case protocol.ToolPhaseCompleted:
				sawCompleted = true
			}
		},
	})
	if !sawCompleted || beforeCompleted.IsZero() || time.Since(beforeCompleted) < idle || res.ExecStatus != protocol.ExecTimedOut || res.ErrorMessage != "worker exceeded idle timeout" {
		t.Fatalf("expected a fresh idle interval after buffered completion: sawCompleted=%v elapsed=%v result=%+v", sawCompleted, time.Since(beforeCompleted), res)
	}
}

func TestRunPreservesCompletedTurnPastWallTimeoutAndTeardownHang(t *testing.T) {
	// Case A: Turn finishes before wall timeout, then process takes longer than wall timeout to flush and exit.
	resA := Run(context.Background(), RunParams{
		TaskID:        "task_a",
		DispatchID:    "disp_a",
		ArtifactDir:   t.TempDir(),
		WorkDir:       t.TempDir(),
		Driver:        stubTurnDriver{script: "echo MSG; echo TURN_DONE; sleep 0.5"},
		WallTimeout:   200 * time.Millisecond,
		IdleTimeout:   200 * time.Millisecond,
		TeardownGrace: 2 * time.Second,
	})
	if resA.ExecStatus != protocol.ExecCompleted || resA.ErrorMessage != "" || !strings.Contains(resA.LastMessage, "All checks passed.") {
		t.Fatalf("expected clean completed turn with disarmed wall timer, got %+v", resA)
	}

	// Case B: Turn finishes, then process hangs past TeardownGrace; supervisor kills PGID within grace and preserves result.
	var logs bytes.Buffer
	start := time.Now()
	resB := Run(context.Background(), RunParams{
		TaskID:        "task_b",
		DispatchID:    "disp_b",
		LogWriter:     &logs,
		ArtifactDir:   t.TempDir(),
		WorkDir:       t.TempDir(),
		Driver:        stubTurnDriver{script: "echo MSG; echo TURN_DONE; sleep 30"},
		WallTimeout:   5 * time.Second,
		IdleTimeout:   5 * time.Second,
		TeardownGrace: 300 * time.Millisecond,
	})
	if elapsed := time.Since(start); elapsed > 6*time.Second || resB.ExecStatus != protocol.ExecCompleted ||
		!strings.Contains(resB.ErrorMessage, "teardown grace") || !strings.Contains(resB.LastMessage, "All checks passed.") {
		t.Fatalf("expected teardown-grace kill preserving completed turn (<6s), elapsed=%v res=%+v", elapsed, resB)
	}
	_, afterGrace, ok := strings.Cut(logs.String(), "[supervisor] teardown_grace_exceeded dispatch=disp_b ")
	if !ok || !strings.Contains(afterGrace, "[supervisor] exit dispatch=disp_b agent=stub status=completed ") {
		t.Errorf("expected completed exit after teardown grace: %q", &logs)
	}
}

func TestRunOversizedFinalLineInvalidatesStaleProgressMessage(t *testing.T) {
	// Case A: Progress message followed by an oversized (>16 MiB) line must clear stale LastMessage.
	resA := Run(context.Background(), RunParams{
		TaskID:      "task_over_a",
		DispatchID:  "disp_over_a",
		ArtifactDir: t.TempDir(),
		WorkDir:     t.TempDir(),
		Driver: stubTurnDriver{
			script: `echo MSG; python3 -c 'print("x"*(17*1024*1024))'`,
		},
		WallTimeout: 15 * time.Second,
		IdleTimeout: 10 * time.Second,
	})
	if resA.ExecStatus != protocol.ExecCompleted || !resA.SkippedOversizedStdout || resA.LastMessage != "" {
		t.Fatalf("expected stale LastMessage cleared after oversized trailing line, got status=%s skipped=%v lastMsg=%q",
			resA.ExecStatus, resA.SkippedOversizedStdout, resA.LastMessage)
	}

	// Case B: Oversized line followed by a valid final message keeps the valid final message.
	resB := Run(context.Background(), RunParams{
		TaskID:      "task_over_b",
		DispatchID:  "disp_over_b",
		ArtifactDir: t.TempDir(),
		WorkDir:     t.TempDir(),
		Driver: stubTurnDriver{
			script: `python3 -c 'print("x"*(17*1024*1024))'; echo MSG`,
		},
		WallTimeout: 15 * time.Second,
		IdleTimeout: 10 * time.Second,
	})
	if resB.ExecStatus != protocol.ExecCompleted || !resB.SkippedOversizedStdout || !strings.Contains(resB.LastMessage, "All checks passed.") {
		t.Fatalf("expected valid final message after earlier oversized line preserved, got %+v", resB)
	}
}

type stubAgyDriver struct {
	driver.AgyDriver
	script string
	env    []string
}

func (d stubAgyDriver) BuildCommand(driver.LaunchSpec) (driver.CommandSpec, error) {
	return driver.CommandSpec{Binary: "sh", Args: []string{"-c", d.script}, Env: d.env}, nil
}

func TestRunDriverEnv(t *testing.T) {
	t.Setenv("AGY_CLI_DISABLE_AUTO_UPDATE", "false")
	t.Setenv("FORKEEP_TASK_ID", "parent")
	res := Run(context.Background(), RunParams{
		TaskID: "task_1", DispatchID: "disp_1", Depth: 2, SocketPath: "/tmp/s.sock", DataDir: "/tmp/home",
		ArtifactDir: t.TempDir(), WorkDir: t.TempDir(),
		Driver: stubAgyDriver{
			env: []string{"AGY_CLI_DISABLE_AUTO_UPDATE=true", "FORKEEP_TASK_ID=driver", "FORKEEP_DISPATCH_ID=driver",
				"FORKEEP_DEPTH=9", "FORKEEP_SOCK=driver", "FORKEEP_HOME=driver"},
			script: `printf '{"event":"result","result":{"status":"SUCCESS","response":"%s %s %s %s %s %s"}}\n' \
				"$AGY_CLI_DISABLE_AUTO_UPDATE" "$FORKEEP_TASK_ID" "$FORKEEP_DISPATCH_ID" "$FORKEEP_DEPTH" "$FORKEEP_SOCK" "$FORKEEP_HOME"`,
		},
	})
	if res.ExecStatus != protocol.ExecCompleted || res.LastMessage != "true task_1 disp_1 2 /tmp/s.sock /tmp/home" {
		t.Fatalf("worker environment: %+v", res)
	}
}

func TestRunAgyToolIdleWatchdog(t *testing.T) {
	for _, tc := range []struct {
		state, finish string
		wantStatus    protocol.ExecStatus
		wantErr       string
	}{
		{"DONE", `echo '{"event":"result","result":{"status":"SUCCESS","response":"done"}}'`, protocol.ExecCompleted, ""},
		{"ERROR", "exec sleep 10", protocol.ExecTimedOut, "worker exceeded idle timeout"},
	} {
		t.Run(tc.state, func(t *testing.T) {
			t.Parallel()
			script := `echo '{"event":"step_update","step_update":{"step_type":"tool","step_index":3,"state":"ACTIVE"}}'
				sleep 0.6
				echo '{"event":"step_update","step_update":{"step_type":"tool","step_index":3,"state":"` + tc.state + `"}}'
				sleep 0.1
				` + tc.finish
			var completed bool
			res := Run(context.Background(), RunParams{
				ArtifactDir: t.TempDir(), WorkDir: t.TempDir(), Driver: stubAgyDriver{script: script},
				IdleTimeout: 300 * time.Millisecond, WallTimeout: 4 * time.Second,
				OnEvent: func(ev protocol.NormalizedEvent) {
					if ev.ToolPhase == protocol.ToolPhaseCompleted && ev.ToolID == "step:3" {
						completed = true
					}
				},
			})
			if !completed || res.ExecStatus != tc.wantStatus || res.ErrorMessage != tc.wantErr {
				t.Fatalf("want completed=true status=%s err=%q, got completed=%v res=%+v", tc.wantStatus, tc.wantErr, completed, res)
			}
		})
	}
}

func TestRunSurfacesStderrOnEmptyExitZero(t *testing.T) {
	// Case A: Empty stdout + non-empty stderr on exit 0 surfaces stderr in ErrorMessage.
	resA := Run(context.Background(), RunParams{
		TaskID:      "task_stderr_a",
		DispatchID:  "disp_stderr_a",
		ArtifactDir: t.TempDir(),
		WorkDir:     t.TempDir(),
		Driver: stubTurnDriver{
			script: `echo "jetski: permission denied" >&2; echo "check settings.json" >&2; exit 0`,
		},
		WallTimeout: 10 * time.Second,
		IdleTimeout: 10 * time.Second,
	})
	if resA.ExecStatus != protocol.ExecCompleted || !resA.HasExitCode || resA.ExitCode != 0 ||
		resA.LastMessage != "" || resA.ErrorMessage != "jetski: permission denied\ncheck settings.json" {
		t.Fatalf("expected stderr surfaced on empty exit-0 run, got %+v", resA)
	}

	// Case B: Oversized UTF-8 stderr on empty exit-0 run is truncated cleanly.
	resB := Run(context.Background(), RunParams{
		TaskID:      "task_stderr_b",
		DispatchID:  "disp_stderr_b",
		ArtifactDir: t.TempDir(),
		WorkDir:     t.TempDir(),
		Driver: stubTurnDriver{
			script: `python3 -c 'import sys; sys.stderr.write("错"*2000 + "\n")'; exit 0`,
		},
		WallTimeout: 10 * time.Second,
		IdleTimeout: 10 * time.Second,
	})
	if resB.ExecStatus != protocol.ExecCompleted || resB.LastMessage != "" ||
		!utf8.ValidString(resB.ErrorMessage) || !strings.Contains(resB.ErrorMessage, "truncated at 4 KiB") ||
		!strings.Contains(resB.ErrorMessage, "raw.stderr.log") || strings.Contains(resB.ErrorMessage, "final_message_path") {
		t.Fatalf("expected valid UTF-8 truncated stderr referencing raw.stderr.log on empty exit-0 run, got %+v", resB)
	}

	// Case C: Benign stderr is ignored when final message is present.
	resC := Run(context.Background(), RunParams{
		TaskID:      "task_stderr_c",
		DispatchID:  "disp_stderr_c",
		ArtifactDir: t.TempDir(),
		WorkDir:     t.TempDir(),
		Driver: stubTurnDriver{
			script: `echo "benign warning" >&2; echo MSG; echo TURN_DONE; exit 0`,
		},
		WallTimeout: 10 * time.Second,
		IdleTimeout: 10 * time.Second,
	})
	if resC.ExecStatus != protocol.ExecCompleted || resC.ErrorMessage != "" || !strings.Contains(resC.LastMessage, "All checks passed.") {
		t.Fatalf("expected benign stderr ignored when LastMessage is present, got %+v", resC)
	}

	// Case D: Whitespace-only stderr on empty exit-0 run keeps ErrorMessage empty.
	resD := Run(context.Background(), RunParams{
		TaskID:      "task_stderr_d",
		DispatchID:  "disp_stderr_d",
		ArtifactDir: t.TempDir(),
		WorkDir:     t.TempDir(),
		Driver: stubTurnDriver{
			script: `printf "   \n\t\n" >&2; exit 0`,
		},
		WallTimeout: 10 * time.Second,
		IdleTimeout: 10 * time.Second,
	})
	if resD.ExecStatus != protocol.ExecCompleted || resD.ErrorMessage != "" {
		t.Fatalf("expected blank stderr ignored, got %+v", resD)
	}

	// Case E: Empty EventError on exit 0 falls back to stderr before generic fallback.
	resE := Run(context.Background(), RunParams{
		TaskID:      "task_stderr_e",
		DispatchID:  "disp_stderr_e",
		ArtifactDir: t.TempDir(),
		WorkDir:     t.TempDir(),
		Driver: stubTurnDriver{
			script: `echo ERR_EMPTY; echo "stderr root cause" >&2; exit 0`,
		},
		WallTimeout: 10 * time.Second,
		IdleTimeout: 10 * time.Second,
	})
	if resE.ExecStatus != protocol.ExecCrashed || resE.ErrorMessage != "stderr root cause" {
		t.Fatalf("expected empty EventError to fall back to stderr, got %+v", resE)
	}
}

func TestRunAgyErrorPrecedence(t *testing.T) {
	const (
		prior     = `{"event":"error","error":{"message":"Rate limit exceeded"}}`
		emptyErr  = `{"event":"result","result":{"status":"ERROR","response":""}}`
		cancelled = `{"event":"result","result":{"status":"CANCELLED"}}`
	)
	for _, tc := range []struct {
		name, script string
		wallTimeout  time.Duration
		wantStatus   protocol.ExecStatus
		wantErr      string
	}{
		{"prior_over_status_and_stderr", "printf '%s\\n%s\\n' '" + prior + "' '" + emptyErr + "'; echo 'stderr noise' >&2", 5 * time.Second, protocol.ExecCrashed, "Rate limit exceeded"},
		{"prior_over_partial", "printf '%s\\n%s\\n' '" + prior + `' '{"event":"result","result":{"status":"ERROR","response":"partial draft"}}'`, 5 * time.Second, protocol.ExecCrashed, "Rate limit exceeded"},
		{"explicit_updates_prior", "printf '%s\\n%s\\n' '" + prior + `' '{"event":"result","result":{"status":"ERROR","error":"Quota exceeded"}}'`, 5 * time.Second, protocol.ExecCrashed, "Quota exceeded"},
		{"stderr_over_fallback_exit0", "printf '%s\\n' '" + emptyErr + "'; echo 'quota exhausted' >&2; exit 0", 5 * time.Second, protocol.ExecCrashed, "quota exhausted"},
		{"stderr_over_fallback_exit1", "printf '%s\\n' '" + emptyErr + "'; echo 'quota exhausted' >&2; exit 1", 5 * time.Second, protocol.ExecCrashed, "quota exhausted"},
		{"stderr_over_fallback_wall_timeout", "printf '%s\\n' '" + emptyErr + "'; echo 'quota exhausted' >&2; sleep 30", 400 * time.Millisecond, protocol.ExecTimedOut, "worker exceeded wall timeout after provider error: quota exhausted"},
		{"fallback_when_no_stderr_exit0", "printf '%s\\n' '" + cancelled + "'; exit 0", 5 * time.Second, protocol.ExecCrashed, "agy reported status CANCELLED"},
		{"fallback_when_no_stderr_exit1", "printf '%s\\n' '" + cancelled + "'; exit 1", 5 * time.Second, protocol.ExecCrashed, "agy reported status CANCELLED"},
		{"first_fallback_preserved", `printf '%s\n%s\n' '{"event":"error","error":{"code":"RESOURCE_EXHAUSTED"}}' '` + emptyErr + `'`, 5 * time.Second, protocol.ExecCrashed, `{"event":"error","error":{"code":"RESOURCE_EXHAUSTED"}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			res := Run(context.Background(), RunParams{
				ArtifactDir: t.TempDir(), WorkDir: t.TempDir(),
				Driver:      stubAgyDriver{script: tc.script},
				WallTimeout: tc.wallTimeout, IdleTimeout: 5 * time.Second,
			})
			if res.ExecStatus != tc.wantStatus || res.ErrorMessage != tc.wantErr {
				t.Fatalf("want status=%s err=%q, got %+v", tc.wantStatus, tc.wantErr, res)
			}
		})
	}
}

func TestRunAgyDeniedActionsSettlesAsCrashed(t *testing.T) {
	var boundSession string
	res := Run(context.Background(), RunParams{
		TaskID:      "task_agy_denied",
		DispatchID:  "disp_agy_denied",
		ArtifactDir: t.TempDir(),
		WorkDir:     t.TempDir(),
		Driver: stubAgyDriver{
			script: `printf '%s\n' '{"event":"init","conversation_id":"conv-denied"}'
printf '%s\n' '{"event":"result","result":{"conversation_id":"conv-denied","status":"SUCCESS","response":"","denied_actions":[{"action":"read_file","display_name":"ReadFile"}]}}'
printf '%s\n' 'jetski: no output produced — a tool required the "read_file" permission' >&2
exit 0`,
		},
		WallTimeout: 10 * time.Second,
		IdleTimeout: 10 * time.Second,
		OnSessionBound: func(sessionID string) {
			boundSession = sessionID
		},
	})
	if res.ExecStatus != protocol.ExecCrashed || !res.HasExitCode || res.ExitCode != 0 || res.LastMessage != "" ||
		boundSession != "conv-denied" ||
		!strings.Contains(res.ErrorMessage, "read_file") || !strings.Contains(res.ErrorMessage, "ReadFile") {
		t.Fatalf("expected agy denied_actions run to settle as ExecCrashed with action names, bound=%q res=%+v", boundSession, res)
	}
}

func TestRunPreservesProviderErrorOnTimeoutAndTeardownHang(t *testing.T) {
	// Case A: agy emits denied_actions then hangs past WallTimeout -> timeout error preserves denial reason.
	var boundSession string
	resA := Run(context.Background(), RunParams{
		TaskID:      "task_agy_denied_hang",
		DispatchID:  "disp_agy_denied_hang",
		ArtifactDir: t.TempDir(),
		WorkDir:     t.TempDir(),
		Driver: stubAgyDriver{
			script: `printf '%s\n' '{"event":"init","conversation_id":"conv-denied-hang"}'
printf '%s\n' '{"event":"result","result":{"conversation_id":"conv-denied-hang","status":"SUCCESS","response":"","denied_actions":[{"action":"read_file","display_name":"ReadFile"}]}}'
sleep 30`,
		},
		WallTimeout: 400 * time.Millisecond,
		IdleTimeout: 5 * time.Second,
		OnSessionBound: func(sessionID string) {
			boundSession = sessionID
		},
	})
	if resA.ExecStatus != protocol.ExecTimedOut || boundSession != "conv-denied-hang" ||
		!strings.Contains(resA.ErrorMessage, "wall timeout") ||
		!strings.Contains(resA.ErrorMessage, "agy headless permission denied: read_file (ReadFile)") {
		t.Fatalf("expected wall timeout to preserve agy denied_actions reason, bound=%q res=%+v", boundSession, resA)
	}

	// Case B: Empty EventError with stderr followed by hang past WallTimeout -> preserves stderr cause.
	resB := Run(context.Background(), RunParams{
		TaskID:      "task_err_stderr_hang",
		DispatchID:  "disp_err_stderr_hang",
		ArtifactDir: t.TempDir(),
		WorkDir:     t.TempDir(),
		Driver: stubTurnDriver{
			script: `echo ERR_EMPTY; echo "stderr root cause" >&2; sleep 30`,
		},
		WallTimeout: 400 * time.Millisecond,
		IdleTimeout: 5 * time.Second,
	})
	if resB.ExecStatus != protocol.ExecTimedOut ||
		!strings.Contains(resB.ErrorMessage, "wall timeout") ||
		!strings.Contains(resB.ErrorMessage, "stderr root cause") {
		t.Fatalf("expected wall timeout after empty EventError to preserve stderr cause, got %+v", resB)
	}

	// Case C: EventError arriving after TurnCompleted while hanging past TeardownGrace -> preserves error cause.
	resC := Run(context.Background(), RunParams{
		TaskID:      "task_err_teardown_hang",
		DispatchID:  "disp_err_teardown_hang",
		ArtifactDir: t.TempDir(),
		WorkDir:     t.TempDir(),
		Driver: stubTurnDriver{
			script: `echo TURN_DONE; echo ERR_MSG; sleep 30`,
		},
		WallTimeout:   5 * time.Second,
		IdleTimeout:   5 * time.Second,
		TeardownGrace: 300 * time.Millisecond,
	})
	if resC.ExecStatus != protocol.ExecTimedOut ||
		!strings.Contains(resC.ErrorMessage, "teardown grace") ||
		!strings.Contains(resC.ErrorMessage, "flush failed") {
		t.Fatalf("expected teardown grace timeout after EventError to preserve error cause, got %+v", resC)
	}
}

func TestRunErrorPrecedenceAndRecovery(t *testing.T) {
	const (
		policy    = "Request violates our usage policy"
		flagged   = "Flagged for possible cybersecurity risk"
		transient = `{"type":"error","message":"` + policy + `"}`
		hard      = `{"type":"turn.failed","error":{"message":"` + flagged + `"}}`
		message   = `{"type":"item.completed","item":{"type":"agent_message","text":"recovered"}}`
		reconnect = `{"type":"error","message":"Reconnecting... 1/5"}`
		fallback  = `{"type":"turn.failed"}`
	)
	failed := func(msg string) string { return fmt.Sprintf(`{"type":"turn.failed","message":%q}`, msg) }
	for _, tc := range []struct {
		events []string
		exit   int
		status protocol.ExecStatus
		want   string
		kind   protocol.FailureKind
	}{
		{[]string{hard, message, reconnect, `{"type":"turn.completed"}`}, 0, protocol.ExecCrashed, flagged, protocol.FailureSafetyPolicy},
		{[]string{hard, message}, 1, protocol.ExecCrashed, flagged, protocol.FailureSafetyPolicy},
		{[]string{reconnect, message, `{"type":"turn.completed"}`}, 0, protocol.ExecCompleted, "", ""},
		{[]string{transient, failed("unknown error. ")}, 0, protocol.ExecCrashed, policy, protocol.FailureSafetyPolicy},
		{[]string{hard, failed("Turn failed!\n")}, 0, protocol.ExecCrashed, flagged, protocol.FailureSafetyPolicy},
		{[]string{transient, fallback}, 0, protocol.ExecCrashed, policy, protocol.FailureSafetyPolicy},
		{[]string{transient, failed("upstream 500")}, 0, protocol.ExecCrashed, "upstream 500", protocol.FailureProcessCrashed},
		{[]string{hard, failed("backend crash")}, 0, protocol.ExecCrashed, "backend crash", protocol.FailureProcessCrashed},
		{[]string{transient, message, failed("unknown error")}, 0, protocol.ExecCrashed, "unknown error", protocol.FailureProcessCrashed},
		{[]string{failed("reset"), transient, fallback}, 0, protocol.ExecCrashed, "reset", protocol.FailureProcessCrashed},
		{[]string{transient, reconnect}, 0, protocol.ExecCrashed, "Reconnecting... 1/5", protocol.FailureProcessCrashed},
	} {
		script := fmt.Sprintf(`printf '%%s\n' '%s'; exit %d`, strings.Join(tc.events, "' '"), tc.exit)
		res := Run(context.Background(), RunParams{
			ArtifactDir: t.TempDir(), WorkDir: t.TempDir(), WallTimeout: 5 * time.Second,
			Driver: usageDriver{stubTurnDriver: stubTurnDriver{script: script}},
		})
		kind, _ := protocol.ClassifyFailure(res.ExecStatus, "codex", res.ErrorMessage)
		if res.ExecStatus != tc.status || !res.HasExitCode || res.ExitCode != tc.exit || res.ErrorMessage != tc.want ||
			kind != tc.kind || (slices.Contains(tc.events, message) && res.LastMessage != "recovered") {
			t.Errorf("%v: want %s %q (%s), got %+v (%s)", tc.events, tc.status, tc.want, tc.kind, res, kind)
		}
	}
}

func TestRunTruncatedFailurePreservation(t *testing.T) {
	msg := strings.Repeat("\u20ac", 1700) + " Request violates our usage policy"
	const policy, denied = protocol.FailureSafetyPolicy, protocol.FailurePermissionDenied
	codex := `{"type":"turn.failed","error":{"message":"` + msg + `"}}`
	agy := `{"event":"result","result":{"status":"ERROR","error":"` + msg + `"`
	for _, tc := range []struct {
		agent, line string
		status      protocol.ExecStatus
		want        protocol.FailureKind
	}{
		{"codex", codex, protocol.ExecCrashed, policy},
		{"codex", codex, protocol.ExecTimedOut, policy},
		{"codex", `{"type":"turn.failed"}'; echo '` + msg + `' >&2; true '`, protocol.ExecCrashed, policy},
		{"agy", agy + `}}`, protocol.ExecCrashed, policy},
		{"agy", agy + `,"denied_actions":["command"]}}`, protocol.ExecCrashed, denied},
		{"agy", agy + `,"denied_actions":["command"]}}`, protocol.ExecTimedOut, denied},
	} {
		script, timeout := "echo '"+tc.line+"'", 5*time.Second
		if tc.status == protocol.ExecTimedOut {
			script, timeout = script+"; exec sleep 10", 500*time.Millisecond
		}
		var drv driver.Driver = stubAgyDriver{script: script}
		if tc.agent == "codex" {
			drv = usageDriver{stubTurnDriver: stubTurnDriver{script: script}}
		}
		res := Run(context.Background(), RunParams{Driver: drv, ArtifactDir: t.TempDir(), WorkDir: t.TempDir(), WallTimeout: timeout})
		kind, retry := protocol.ClassifyFailure(res.ExecStatus, tc.agent, res.ErrorMessage)
		if res.ExecStatus != tc.status || kind != tc.want || retry == nil || *retry ||
			!utf8.ValidString(res.ErrorMessage) || !strings.HasSuffix(res.ErrorMessage, summaryTruncationNotice) ||
			strings.HasPrefix(res.ErrorMessage, protocol.SafetyPolicyRejectedPrefix) != (tc.want == policy) ||
			(tc.want == policy && len(res.ErrorMessage) > MaxSummaryBytes) ||
			(tc.status == protocol.ExecTimedOut && !strings.Contains(res.ErrorMessage, "wall timeout after provider error: ")) {
			t.Errorf("%s %s: want %s, got %s/%s: %.120s", tc.agent, tc.status, tc.want, res.ExecStatus, kind, res.ErrorMessage)
		}
	}
}

func TestRunClearsTransientErrorOnRecoveryMessage(t *testing.T) {
	// Case A: Transient Codex reconnect error followed by recovery message and clean turn completion clears ErrorMessage.
	resA := Run(context.Background(), RunParams{
		TaskID:      "task_recover_codex",
		DispatchID:  "disp_recover_codex",
		ArtifactDir: t.TempDir(),
		WorkDir:     t.TempDir(),
		Driver: usageDriver{stubTurnDriver: stubTurnDriver{
			script: `printf '%s\n' '{"type":"error","message":"Reconnecting... 3/5 (stream disconnected before completion: error sending request)"}'
printf '%s\n' '{"type":"item.completed","item":{"type":"agent_message","text":"All checks passed.\nOUTCOME: done"}}'
printf '%s\n' '{"type":"turn.completed","usage":{"input_tokens":10,"output_tokens":5}}'`,
		}},
		WallTimeout: 10 * time.Second,
		IdleTimeout: 10 * time.Second,
	})
	if resA.ExecStatus != protocol.ExecCompleted || resA.ErrorMessage != "" || resA.LastMessage != "All checks passed.\nOUTCOME: done" {
		t.Fatalf("expected recovered completed turn to clear transient error, got %+v", resA)
	}

	// Case B: Transient error cleared by recovery message must not mask a later crash's stderr.
	resB := Run(context.Background(), RunParams{
		TaskID:      "task_recover_then_crash",
		DispatchID:  "disp_recover_then_crash",
		ArtifactDir: t.TempDir(),
		WorkDir:     t.TempDir(),
		Driver: stubTurnDriver{
			script: `echo ERR_MSG; echo MSG; echo "real crash cause" >&2; exit 1`,
		},
		WallTimeout: 10 * time.Second,
		IdleTimeout: 10 * time.Second,
	})
	if resB.ExecStatus != protocol.ExecCrashed || resB.ErrorMessage != "real crash cause" {
		t.Fatalf("expected post-recovery crash to surface stderr instead of stale error, got %+v", resB)
	}

	// Case C: Transient fallback error cleared by recovery message must not mask a later fallback error.
	resC := Run(context.Background(), RunParams{
		TaskID:      "task_recover_fallback",
		DispatchID:  "disp_recover_fallback",
		ArtifactDir: t.TempDir(),
		WorkDir:     t.TempDir(),
		Driver: stubAgyDriver{
			script: `printf '%s\n' '{"event":"error","error":{"code":"UNAVAILABLE"}}'
printf '%s\n' '{"event":"result","result":{"status":"SUCCESS","response":"Recovered"}}'
printf '%s\n' '{"event":"result","result":{"status":"CANCELLED"}}'`,
		},
		WallTimeout: 10 * time.Second,
		IdleTimeout: 10 * time.Second,
	})
	if resC.ExecStatus != protocol.ExecCrashed || resC.ErrorMessage != "agy reported status CANCELLED" {
		t.Fatalf("expected post-recovery fallback error to replace stale fallback error, got %+v", resC)
	}

	// Case D: Error arriving after a valid message is still reported as a crash.
	resD := Run(context.Background(), RunParams{
		TaskID:      "task_msg_then_err",
		DispatchID:  "disp_msg_then_err",
		ArtifactDir: t.TempDir(),
		WorkDir:     t.TempDir(),
		Driver: stubTurnDriver{
			script: `echo MSG; echo ERR_MSG`,
		},
		WallTimeout: 10 * time.Second,
		IdleTimeout: 10 * time.Second,
	})
	if resD.ExecStatus != protocol.ExecCrashed || resD.ErrorMessage != "flush failed" {
		t.Fatalf("expected error after message to settle as crashed, got %+v", resD)
	}
}

type stubClaudeDriver struct {
	stubTurnDriver
}

func (stubClaudeDriver) ID() string { return "claude" }
func (stubClaudeDriver) ParseLine(line []byte) []protocol.NormalizedEvent {
	return driver.ClaudeDriver{}.ParseLine(line)
}

func TestParseWorkerFooterWithSource(t *testing.T) {
	out, src, q, sum := ParseWorkerFooterWithSource("Implemented fix.\nOUTCOME: done")
	if out != protocol.OutcomeDone || src != protocol.OutcomeSourceExplicit || q != "" || sum != "Implemented fix." {
		t.Fatalf("explicit footer: out=%s src=%s q=%q sum=%q", out, src, q, sum)
	}
	out2, src2, q2, sum2 := ParseWorkerFooterWithSource("Implemented fix without footer.")
	if out2 != protocol.OutcomeDone || src2 != protocol.OutcomeSourceInferred || q2 != "" || sum2 != "Implemented fix without footer." {
		t.Fatalf("inferred footer: out=%s src=%s q=%q sum=%q", out2, src2, q2, sum2)
	}
}

func TestRunMessagePhasesFinalSelectionAndLegacyDemotion(t *testing.T) {
	for _, tc := range []struct {
		name, script, wantLast, wantPartial, wantArchive string
	}{
		{
			name:        "commentary_only_exit0",
			script:      `printf '%s\n' '{"type":"item.completed","item":{"type":"agent_message","phase":"commentary","text":"Checking repo..."}}'`,
			wantPartial: "Checking repo...",
			wantArchive: "Checking repo...",
		},
		{
			name: "multiple_final_answer_last_wins",
			script: `printf '%s\n' '{"type":"item.completed","item":{"type":"agent_message","phase":"final_answer","text":"Draft answer"}}'
printf '%s\n' '{"type":"item.started","item":{"id":"c1","type":"command_execution","command":"go test"}}'
printf '%s\n' '{"type":"item.completed","item":{"id":"c1","type":"command_execution","exit_code":0}}'
printf '%s\n' '{"type":"item.completed","item":{"type":"agent_message","phase":"final_answer","text":"Final verified answer\nOUTCOME: done"}}'
printf '%s\n' '{"type":"item.completed","item":{"type":"agent_message","phase":"commentary","text":"Trailing commentary"}}'
printf '%s\n' '{"type":"turn.completed"}'`,
			wantLast:    "Final verified answer\nOUTCOME: done",
			wantArchive: "Final verified answer\nOUTCOME: done",
		},
		{
			name: "legacy_pre_tool_demoted",
			script: `printf '%s\n' '{"type":"item.completed","item":{"type":"agent_message","text":"Let me inspect files first."}}'
printf '%s\n' '{"type":"item.started","item":{"id":"c1","type":"command_execution","command":"ls"}}'
printf '%s\n' '{"type":"item.completed","item":{"id":"c1","type":"command_execution","exit_code":0}}'
printf '%s\n' '{"type":"turn.completed"}'`,
			wantPartial: "Let me inspect files first.",
			wantArchive: "Let me inspect files first.",
		},
		{
			name: "legacy_collab_tool_call_early_exit",
			script: `printf '%s\n' '{"type":"item.completed","item":{"type":"agent_message","text":"Delegating check..."}}'
printf '%s\n' '{"type":"item.started","item":{"id":"ct1","type":"collab_tool_call","tool":"spawn_agent"}}'
printf '%s\n' '{"type":"item.completed","item":{"id":"ct1","type":"collab_tool_call","tool":"spawn_agent"}}'`,
			wantPartial: "Delegating check...",
			wantArchive: "Delegating check...",
		},
		{
			name: "legacy_tool_call_and_web_search_early_exit",
			script: `printf '%s\n' '{"type":"item.completed","item":{"type":"agent_message","text":"Searching docs..."}}'
printf '%s\n' '{"type":"item.completed","item":{"id":"ws1","type":"web_search","query":"forkeep"}}'`,
			wantPartial: "Searching docs...",
			wantArchive: "Searching docs...",
		},
		{
			name: "mid_turn_final_answer_followed_by_tool_early_exit",
			script: `printf '%s\n' '{"type":"item.completed","item":{"type":"agent_message","phase":"final_answer","text":"Continuing verification now..."}}'
printf '%s\n' '{"type":"item.completed","item":{"type":"agent_message","phase":"commentary","text":"Running tests..."}}'
printf '%s\n' '{"type":"item.started","item":{"id":"c1","type":"command_execution","command":"go test"}}'
printf '%s\n' '{"type":"item.completed","item":{"id":"c1","type":"command_execution","exit_code":0}}'`,
			wantPartial: "Running tests...",
			wantArchive: "Running tests...",
		},
		{
			name: "untagged_followed_by_file_change_started_early_exit",
			script: `printf '%s\n' '{"type":"item.completed","item":{"type":"agent_message","text":"Applying patch now..."}}'
printf '%s\n' '{"type":"item.started","item":{"id":"fc1","type":"file_change","status":"in_progress","changes":[{"path":"a.go"}]}}'`,
			wantPartial: "Applying patch now...",
			wantArchive: "Applying patch now...",
		},
		{
			name: "final_answer_followed_by_file_change_started_early_exit",
			script: `printf '%s\n' '{"type":"item.completed","item":{"type":"agent_message","phase":"final_answer","text":"Updating file now..."}}'
printf '%s\n' '{"type":"item.started","item":{"id":"fc1","type":"file_change","status":"in_progress","changes":[{"path":"a.go"}]}}'`,
			wantPartial: "Updating file now...",
			wantArchive: "Updating file now...",
		},
		{
			name: "untagged_followed_by_failed_file_change_early_exit",
			script: `printf '%s\n' '{"type":"item.completed","item":{"type":"agent_message","text":"Editing example.txt..."}}'
printf '%s\n' '{"type":"item.completed","item":{"id":"fc1","type":"file_change","status":"failed","changes":[{"path":"example.txt"}]}}'`,
			wantPartial: "Editing example.txt...",
			wantArchive: "Editing example.txt...",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			art := t.TempDir()
			res := Run(context.Background(), RunParams{
				ArtifactDir: art, WorkDir: t.TempDir(), WallTimeout: 5 * time.Second,
				Driver: usageDriver{stubTurnDriver: stubTurnDriver{script: tc.script}},
			})
			if res.ExecStatus != protocol.ExecCompleted || res.LastMessage != tc.wantLast || res.PartialMessage != tc.wantPartial {
				t.Fatalf("unexpected result: %+v", res)
			}
			if raw, err := os.ReadFile(filepath.Join(art, "final_message.md")); err != nil || string(raw) != tc.wantArchive {
				t.Fatalf("final_message.md: %q err=%v, want %q", raw, err, tc.wantArchive)
			}
		})
	}
}

func TestRunClaudeChildResultDoesNotCompleteRootTurn(t *testing.T) {
	var boundSession string
	res := Run(context.Background(), RunParams{
		ArtifactDir: t.TempDir(), WorkDir: t.TempDir(),
		WallTimeout: 5 * time.Second, IdleTimeout: 5 * time.Second,
		TeardownGrace: 100 * time.Millisecond,
		OnSessionBound: func(sid string) {
			boundSession = sid
		},
		Driver: stubClaudeDriver{stubTurnDriver: stubTurnDriver{
			script: `printf '%s\n' '{"type":"system","session_id":"sess-root"}'
printf '%s\n' '{"type":"result","session_id":"sess-child","parent_tool_use_id":"tu_1","is_error":false,"result":"subagent done"}'
printf '%s\n' '{"type":"result","session_id":"sess-child","parent_tool_use_id":"tu_2","is_error":true,"result":"subagent failed"}'
sleep 0.3
printf '%s\n' '{"type":"result","session_id":"sess-root","is_error":false,"result":"Root answer.\nOUTCOME: done"}'`,
		}},
	})
	if res.ExecStatus != protocol.ExecCompleted || res.ErrorMessage != "" || boundSession != "sess-root" ||
		res.LastMessage != "Root answer.\nOUTCOME: done" || !res.TurnCompleted {
		t.Fatalf("child result interfered with root turn: bound=%q res=%+v", boundSession, res)
	}
}

func TestRunNormalizedToolEditedFiles(t *testing.T) {
	workDir := t.TempDir()
	outsideDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(workDir, "pkg"), 0o755); err != nil {
		t.Fatal(err)
	}
	linkDir := filepath.Join(t.TempDir(), "link-work")
	if err := os.Symlink(workDir, linkDir); err != nil {
		t.Fatal(err)
	}
	escapeLink := filepath.Join(workDir, "escape-link")
	if err := os.Symlink(outsideDir, escapeLink); err != nil {
		t.Fatal(err)
	}
	script := fmt.Sprintf(`printf '%%s\n' '{"type":"item.completed","item":{"id":"f1","type":"file_change","changes":[{"path":%q},{"path":"./pkg/a.go"},{"path":%q},{"path":%q},{"path":"../outside.go"},{"path":"pkg/../../outside2.go"},{"path":"escape-link/secret.txt"},{"path":"escape-link/missing/../secret2.txt"},{"path":"."}]}}'
printf '%%s\n' '{"type":"item.completed","item":{"type":"agent_message","phase":"final_answer","text":"Done"}}'
printf '%%s\n' '{"type":"turn.completed"}'`,
		filepath.Join(workDir, "pkg", "a.go"),
		filepath.Join(linkDir, "sub", "b.go"),
		filepath.Join(outsideDir, "temp.go"),
	)
	res := Run(context.Background(), RunParams{
		ArtifactDir: t.TempDir(), WorkDir: workDir, WallTimeout: 5 * time.Second,
		Driver: usageDriver{stubTurnDriver: stubTurnDriver{script: script}},
	})
	want := []string{"pkg/a.go", "sub/b.go"}
	if res.ExecStatus != protocol.ExecCompleted || !slices.Equal(res.ToolEditedFiles, want) || res.HasFailedFileChange {
		t.Fatalf("ToolEditedFiles = %v, HasFailedFileChange=%v, want %v (res=%+v)", res.ToolEditedFiles, res.HasFailedFileChange, want, res)
	}

	// Failed file_change is excluded from ToolEditedFiles and sets HasFailedFileChange;
	// a subsequent succeeded retry on the same path clears HasFailedFileChange.
	resFail := Run(context.Background(), RunParams{
		ArtifactDir: t.TempDir(), WorkDir: workDir, WallTimeout: 5 * time.Second,
		Driver: usageDriver{stubTurnDriver: stubTurnDriver{
			script: `printf '%s\n' '{"type":"item.completed","item":{"id":"f1","type":"file_change","status":"failed","changes":[{"path":"pkg/fail.go"}]}}'
printf '%s\n' '{"type":"item.completed","item":{"type":"agent_message","phase":"final_answer","text":"Failed patch"}}'
printf '%s\n' '{"type":"turn.completed"}'`,
		}},
	})
	if len(resFail.ToolEditedFiles) != 0 || !resFail.HasFailedFileChange {
		t.Fatalf("failed file_change: ToolEditedFiles=%v HasFailedFileChange=%v", resFail.ToolEditedFiles, resFail.HasFailedFileChange)
	}

	resRetry := Run(context.Background(), RunParams{
		ArtifactDir: t.TempDir(), WorkDir: workDir, WallTimeout: 5 * time.Second,
		Driver: usageDriver{stubTurnDriver: stubTurnDriver{
			script: `printf '%s\n' '{"type":"item.completed","item":{"id":"f1","type":"file_change","status":"failed","changes":[{"path":"pkg/retry.go"}]}}'
printf '%s\n' '{"type":"item.completed","item":{"id":"f2","type":"file_change","status":"completed","changes":[{"path":"pkg/retry.go"}]}}'
printf '%s\n' '{"type":"item.completed","item":{"type":"agent_message","phase":"final_answer","text":"Retried OK"}}'
printf '%s\n' '{"type":"turn.completed"}'`,
		}},
	})
	if !slices.Equal(resRetry.ToolEditedFiles, []string{"pkg/retry.go"}) || resRetry.HasFailedFileChange {
		t.Fatalf("retried file_change: ToolEditedFiles=%v HasFailedFileChange=%v", resRetry.ToolEditedFiles, resRetry.HasFailedFileChange)
	}

	resEmptyFail := Run(context.Background(), RunParams{
		ArtifactDir: t.TempDir(), WorkDir: workDir, WallTimeout: 5 * time.Second,
		Driver: usageDriver{stubTurnDriver: stubTurnDriver{
			script: `printf '%s\n' '{"type":"item.completed","item":{"id":"f1","type":"file_change","status":"failed","changes":[]}}'
printf '%s\n' '{"type":"item.completed","item":{"type":"agent_message","phase":"final_answer","text":"Failed empty patch"}}'
printf '%s\n' '{"type":"turn.completed"}'`,
		}},
	})
	if len(resEmptyFail.ToolEditedFiles) != 0 || !resEmptyFail.HasFailedFileChange {
		t.Fatalf("empty failed file_change: ToolEditedFiles=%v HasFailedFileChange=%v", resEmptyFail.ToolEditedFiles, resEmptyFail.HasFailedFileChange)
	}
}

func TestDetachedPipeHelper(t *testing.T) {
	pidFile := os.Getenv("FORKEEP_TEST_DETACHED_PID_FILE")
	if pidFile == "" {
		return
	}
	if os.Getenv("FORKEEP_TEST_DETACHED_GRANDCHILD") == "1" {
		time.Sleep(10 * time.Second)
		return
	}
	exe, err := os.Executable()
	if err != nil {
		os.Exit(2)
	}
	cmd := exec.Command(exe, "-test.run=^TestDetachedPipeHelper$")
	cmd.Env = append(os.Environ(), "FORKEEP_TEST_DETACHED_GRANDCHILD=1")
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := cmd.Start(); err != nil {
		os.Exit(3)
	}
	_ = os.WriteFile(pidFile, []byte(strconv.Itoa(cmd.Process.Pid)), 0o600)
	fmt.Println("MSG")
	fmt.Println("TURN_DONE")
	os.Exit(0)
}

type detachedPipeDriver struct {
	stubTurnDriver
	exe     string
	pidFile string
}

func (d detachedPipeDriver) BuildCommand(driver.LaunchSpec) (driver.CommandSpec, error) {
	return driver.CommandSpec{
		Binary: d.exe,
		Args:   []string{"-test.run=^TestDetachedPipeHelper$"},
		Env:    []string{"FORKEEP_TEST_DETACHED_PID_FILE=" + d.pidFile},
	}, nil
}

type stdinPromptDriver struct {
	stubTurnDriver
	stdin string
}

func (d stdinPromptDriver) BuildCommand(driver.LaunchSpec) (driver.CommandSpec, error) {
	return driver.CommandSpec{Binary: "sh", Args: []string{"-c", d.script}, Stdin: d.stdin}, nil
}

func TestRunDiagnosticsStdinForcedPipeCloseAndArtifactWarnings(t *testing.T) {
	// 1. AwakeDurationSec derives from the monotonic awake clock, not wall time.
	resAwake := runWithAwakeClock(context.Background(), RunParams{
		ArtifactDir: t.TempDir(), WorkDir: t.TempDir(),
		Driver: stubTurnDriver{script: "echo MSG; echo TURN_DONE"},
	}, func() time.Duration { return 42 * time.Second })
	if resAwake.ExecStatus != protocol.ExecCompleted || resAwake.AwakeDurationSec != 42 || !resAwake.HasStarted {
		t.Fatalf("expected AwakeDurationSec=42 from awake clock, got %+v", resAwake)
	}

	// 2. StderrLines, StallWarningCount, callbacks, and ExitSignal.
	var maxStderr, maxStall atomic.Int32
	resStall := Run(context.Background(), RunParams{
		ArtifactDir: t.TempDir(), WorkDir: t.TempDir(),
		IdleWarnAfter: 80 * time.Millisecond, IdleTimeout: 500 * time.Millisecond, WallTimeout: 5 * time.Second,
		OnStderrLine:   func(n int) { maxStderr.Store(int32(n)) },
		OnStallWarning: func(n int) { maxStall.Store(int32(n)) },
		Driver:         stubTurnDriver{script: `printf 'e1\ne2\ne3\n' >&2; sleep 0.22; echo MSG; echo TURN_DONE`},
	})
	if resStall.ExecStatus != protocol.ExecCompleted || resStall.StderrLines != 3 || maxStderr.Load() != 3 ||
		resStall.StallWarningCount < 1 || maxStall.Load() < 1 {
		t.Fatalf("expected stderr_lines=3 and stall_warning_count>=1, got %+v (cb stderr=%d stall=%d)", resStall, maxStderr.Load(), maxStall.Load())
	}

	resSig := Run(context.Background(), RunParams{
		ArtifactDir: t.TempDir(), WorkDir: t.TempDir(), WallTimeout: 5 * time.Second,
		Driver: stubTurnDriver{script: "kill -KILL $$"},
	})
	if resSig.ExecStatus != protocol.ExecCrashed || resSig.ExitSignal != "SIGKILL" {
		t.Fatalf("expected ExitSignal=SIGKILL, got %+v", resSig)
	}

	// 3. Stdin short-write / EPIPE: must NOT mask real provider stderr error, and exit-0 without turn.completed marks StdinTruncated + OutputIncomplete.
	bigStdin := strings.Repeat("prompt-data-", 64*1024) // >768 KiB exceeds kernel pipe buffer
	resEpipeErr := Run(context.Background(), RunParams{
		ArtifactDir: t.TempDir(), WorkDir: t.TempDir(), WallTimeout: 5 * time.Second,
		Driver: stdinPromptDriver{
			stubTurnDriver: stubTurnDriver{script: `echo "provider auth failed" >&2; exit 1`},
			stdin:          bigStdin,
		},
	})
	if resEpipeErr.ExecStatus != protocol.ExecCrashed || resEpipeErr.ErrorMessage != "provider auth failed" ||
		!resEpipeErr.StdinTruncated || !resEpipeErr.OutputIncomplete {
		t.Fatalf("expected provider stderr preserved over EPIPE with OutputIncomplete, got %+v", resEpipeErr)
	}

	resEpipeExit0 := Run(context.Background(), RunParams{
		ArtifactDir: t.TempDir(), WorkDir: t.TempDir(), WallTimeout: 5 * time.Second,
		Driver: stdinPromptDriver{
			stubTurnDriver: stubTurnDriver{script: `echo MSG; exit 0`},
			stdin:          bigStdin,
		},
	})
	if resEpipeExit0.ExecStatus != protocol.ExecCompleted || !resEpipeExit0.StdinTruncated || !resEpipeExit0.OutputIncomplete ||
		!strings.Contains(resEpipeExit0.ErrorMessage, "stdin delivery incomplete") {
		t.Fatalf("expected exit-0 stdin short-write without turn.completed to flag StdinTruncated+OutputIncomplete, got %+v", resEpipeExit0)
	}

	// 4. Forced pipe close when a detached grandchild holds stdout open sets OutputIncomplete=true.
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	pidFile := filepath.Join(t.TempDir(), "grandchild.pid")
	t.Cleanup(func() {
		if raw, rerr := os.ReadFile(pidFile); rerr == nil {
			if pid, perr := strconv.Atoi(strings.TrimSpace(string(raw))); perr == nil && pid > 0 {
				_ = syscall.Kill(pid, syscall.SIGKILL)
			}
		}
	})
	resPipe := Run(context.Background(), RunParams{
		ArtifactDir:      t.TempDir(),
		WorkDir:          t.TempDir(),
		WallTimeout:      5 * time.Second,
		pipeGraceTimeout: 50 * time.Millisecond,
		pipeDrainTimeout: 100 * time.Millisecond,
		Driver:           detachedPipeDriver{exe: exe, pidFile: pidFile},
	})
	if resPipe.ExecStatus != protocol.ExecCompleted || !resPipe.OutputIncomplete {
		t.Fatalf("expected forced pipe-close to mark OutputIncomplete=true, got %+v", resPipe)
	}

	// 5. Artifact write failures log a one-time warning without blocking pipe draining.
	artWarn := t.TempDir()
	for _, blocked := range []string{"prompt.txt", "final_message.md"} {
		if err := os.Mkdir(filepath.Join(artWarn, blocked), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	var warnLogs bytes.Buffer
	resWarn := Run(context.Background(), RunParams{
		DispatchID:  "disp_art_warn",
		ArtifactDir: artWarn,
		WorkDir:     t.TempDir(),
		WallTimeout: 5 * time.Second,
		LogWriter:   &warnLogs,
		Driver:      stubTurnDriver{script: "echo MSG; echo TURN_DONE"},
	})
	logText := warnLogs.String()
	if resWarn.ExecStatus != protocol.ExecCompleted || resWarn.LastMessage == "" ||
		strings.Count(logText, "artifact_write_failed dispatch=disp_art_warn file=prompt.txt") != 1 ||
		strings.Count(logText, "artifact_write_failed dispatch=disp_art_warn file=final_message.md") != 1 {
		t.Fatalf("expected one-time artifact write warnings without blocking completion: res=%+v logs=%q", resWarn, logText)
	}
}
