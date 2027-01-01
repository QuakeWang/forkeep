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
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/QuakeWang/forkeep/internal/driver"
	"github.com/QuakeWang/forkeep/internal/protocol"
)

func TestParseWorkerFooter(t *testing.T) {
	out, src, q, sum := ParseWorkerFooter("Cannot decide timeout behavior.\nOUTCOME: needs_clarification\nQUESTION: Fail open or fail closed?")
	if out != protocol.OutcomeNeedsClarification || src != protocol.OutcomeSourceExplicit || q != "Fail open or fail closed?" || sum != "Cannot decide timeout behavior." {
		t.Fatalf("unexpected parse: outcome=%s src=%s q=%q sum=%q", out, src, q, sum)
	}
	if out, src, q, sum := ParseWorkerFooter("Added Sub in calc.go.\n`OUTCOME: done`"); out != protocol.OutcomeDone || src != protocol.OutcomeSourceExplicit || q != "" || sum != "Added Sub in calc.go." {
		t.Fatalf("unexpected fenced parse: outcome=%s src=%s q=%q sum=%q", out, src, q, sum)
	}
	for _, body := range []string{
		"Example:\nOUTCOME: blocked\nQUESTION: In the body?\nMore details.",
		"Example:\n```text\nOUTCOME: blocked\nQUESTION: In a fence?\n```",
	} {
		out, src, q, sum := ParseWorkerFooter(body)
		if out != protocol.OutcomeDone || src != protocol.OutcomeSourceInferred || q != "" || sum != body {
			t.Errorf("body without footer: outcome=%s src=%s q=%q sum=%q", out, src, q, sum)
		}
		out, src, q, sum = ParseWorkerFooter(body + "\nOUTCOME: needs_clarification\nQUESTION: Proceed?\n\n")
		if out != protocol.OutcomeNeedsClarification || src != protocol.OutcomeSourceExplicit || q != "Proceed?" || sum != body {
			t.Errorf("body with footer: outcome=%s src=%s q=%q sum=%q", out, src, q, sum)
		}
	}
	body := "Example:\nOUTCOME: blocked\nQUESTION: Example?"
	if out, src, q, sum := ParseWorkerFooter(body + "\n\nOUTCOME: findings_reported"); out != protocol.OutcomeFindingsReported || src != protocol.OutcomeSourceExplicit || q != "" || sum != body {
		t.Errorf("blank line boundary: outcome=%s src=%s q=%q sum=%q", out, src, q, sum)
	}
}

func TestBuildWorkerEnvSanitization(t *testing.T) {
	t.Setenv("CLAUDECODE", "parent")
	t.Setenv("CODEX_CI", "parent")
	for _, k := range []string{"GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_COMMON_DIR"} {
		t.Setenv(k, "/bad")
	}
	env := buildWorkerEnv(RunParams{}, driver.CommandSpec{Env: []string{"CODEX_CI=worker", "GIT_DIR=/driver/.git"}})
	if slices.Contains(env, "CLAUDECODE=parent") || slices.Contains(env, "CODEX_CI=parent") || !slices.Contains(env, "CODEX_CI=worker") {
		t.Fatal("expected only explicit agent state in worker environment")
	}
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
	if len(got) > MaxSummaryBytes || !utf8.ValidString(got) || !strings.Contains(got, "truncated at 4 KiB") || !strings.Contains(got, "final_message_path") {
		t.Fatalf("expected valid UTF-8 truncated summary, valid=%v got=%q", utf8.ValidString(got), got[max(0, len(got)-120):])
	}
	gotStderr := truncateStderrTail(input, false)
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

type stubDriver struct {
	id         string
	binary     string
	args       []string
	script     string
	stdin      string
	env        []string
	cumulative bool
	parse      func([]byte) []protocol.NormalizedEvent
}

func (d stubDriver) ID() string {
	if d.id != "" {
		return d.id
	}
	return "stub"
}
func (stubDriver) BinaryName() string { return "sh" }
func (d stubDriver) Capabilities() driver.Capabilities {
	return driver.Capabilities{CumulativeUsage: d.cumulative}
}
func (stubDriver) ProbeHealth(context.Context) protocol.HealthReport {
	return protocol.HealthReport{}
}
func (stubDriver) ListModels(context.Context) ([]protocol.ModelInfo, error) { return nil, nil }
func (stubDriver) ResumeHint(string, string) string                         { return "" }
func (d stubDriver) BuildCommand(driver.LaunchSpec) (driver.CommandSpec, error) {
	if d.binary != "" {
		return driver.CommandSpec{Binary: d.binary, Args: d.args, Stdin: d.stdin, Env: d.env}, nil
	}
	return driver.CommandSpec{Binary: "sh", Args: []string{"-c", d.script}, Stdin: d.stdin, Env: d.env}, nil
}
func (d stubDriver) ParseLine(line []byte) []protocol.NormalizedEvent {
	if d.parse != nil {
		return d.parse(line)
	}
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

func codexStub(script string) stubDriver {
	return stubDriver{id: "codex", script: script, cumulative: true, parse: driver.CodexDriver{}.ParseLine}
}

func agyStub(script string) stubDriver {
	return stubDriver{id: "agy", script: script, cumulative: true, parse: driver.AgyDriver{}.ParseLine}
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
		drv := codexStub(script)
		drv.cumulative = tc.cumulative
		res := Run(context.Background(), RunParams{ArtifactDir: t.TempDir(), WorkDir: t.TempDir(), Driver: drv})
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
			Driver:      stubDriver{script: "exit 0"},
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
				Driver: stubDriver{script: tc.script}, LogWriter: &buf,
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
				ArtifactDir: t.TempDir(), WorkDir: t.TempDir(), Driver: stubDriver{script: tc.script},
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
		res := Run(context.Background(), RunParams{
			ArtifactDir: t.TempDir(), WorkDir: t.TempDir(),
			Driver:      stubDriver{script: "sleep 0.3; echo MSG"},
			IdleTimeout: idle, WallTimeout: 4 * time.Second,
			awakeSince: func() time.Duration { return 0 },
		})
		if res.ExecStatus != protocol.ExecCompleted || res.ErrorMessage != "" || res.LastMessage == "" {
			t.Fatalf("expected completion after paused clock: %+v", res)
		}
	})
	t.Run("resumed", func(t *testing.T) {
		var awakeNs atomic.Int64
		var logs bytes.Buffer
		res := Run(context.Background(), RunParams{
			ArtifactDir: t.TempDir(), WorkDir: t.TempDir(), LogWriter: &logs,
			Driver:      stubDriver{script: "echo MSG; exec sleep 10"},
			IdleTimeout: idle, WallTimeout: 4 * time.Second,
			awakeSince: func() time.Duration { return time.Duration(awakeNs.Load()) },
			OnEvent: func(protocol.NormalizedEvent) {
				// Pause halfway through the idle window, then resume without new output.
				awakeNs.Store(int64(idle / 2))
				time.Sleep(2 * idle)
				awakeNs.Store(int64(time.Second))
			},
		})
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
			res := Run(ctx, RunParams{
				ArtifactDir: dir, WorkDir: t.TempDir(),
				Driver:      stubDriver{script: "printf x" + tc.redirect + "; exec sleep 10 >&- 2>&-"},
				IdleTimeout: idle, WallTimeout: 4 * time.Second,
				awakeSince: awakeSince,
			})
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
	res := Run(context.Background(), RunParams{
		DispatchID: "disp_stall", ArtifactDir: t.TempDir(), WorkDir: dir, LogWriter: &logs,
		Driver:        stubDriver{script: "while [ ! -f ready ]; do sleep 0.01; done; echo MSG; exec sleep 20"},
		IdleWarnAfter: time.Second, IdleTimeout: 2 * time.Second, WallTimeout: 8 * time.Second,
		awakeSince: awakeSince,
		OnEvent:    func(protocol.NormalizedEvent) { received.Store(true) },
	})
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
	for _, tc := range []struct {
		value   int64
		updated bool
		want    int64
	}{
		{0, false, 0}, {-1, false, 0}, {10, true, 10},
		{10, false, 10}, {5, false, 10}, {15, true, 15},
	} {
		updated := StoreMaxInt64(&last, tc.value)
		if got := last.Load(); updated != tc.updated || got != tc.want {
			t.Fatalf("StoreMaxInt64(%d): updated=%t value=%d, want %t, %d", tc.value, updated, got, tc.updated, tc.want)
		}
	}
}

func TestRunBufferedCompletionResetsIdle(t *testing.T) {
	t.Parallel()
	const idle = 300 * time.Millisecond
	var beforeCompleted time.Time
	var sawCompleted bool
	res := Run(context.Background(), RunParams{
		ArtifactDir: t.TempDir(), WorkDir: t.TempDir(),
		Driver:      stubDriver{script: `printf 'started a\ncompleted a\n'; exec sleep 10`},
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
	resA := Run(context.Background(), RunParams{
		ArtifactDir: t.TempDir(), WorkDir: t.TempDir(),
		Driver:      stubDriver{script: "echo MSG; echo TURN_DONE; sleep 0.5"},
		WallTimeout: 200 * time.Millisecond, IdleTimeout: 200 * time.Millisecond, TeardownGrace: 2 * time.Second,
	})
	if resA.ExecStatus != protocol.ExecCompleted || resA.ErrorMessage != "" || !strings.Contains(resA.LastMessage, "All checks passed.") {
		t.Fatalf("expected clean completed turn with disarmed wall timer, got %+v", resA)
	}

	var logs bytes.Buffer
	start := time.Now()
	resB := Run(context.Background(), RunParams{
		DispatchID: "disp_b", LogWriter: &logs, ArtifactDir: t.TempDir(), WorkDir: t.TempDir(),
		Driver:      stubDriver{script: "echo MSG; echo TURN_DONE; sleep 30"},
		WallTimeout: 5 * time.Second, IdleTimeout: 5 * time.Second, TeardownGrace: 300 * time.Millisecond,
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

func TestRunSkipsOversizedNormalizedEventBeforePublication(t *testing.T) {
	dir := t.TempDir()
	drv := stubDriver{script: "printf 'first\\nlarge\\nlast\\n'", parse: func(line []byte) []protocol.NormalizedEvent {
		switch string(line) {
		case "first":
			return []protocol.NormalizedEvent{{Kind: protocol.EventMessage, Text: "stale"}}
		case "large":
			// Each line separator becomes six bytes when JSON-encoded.
			return []protocol.NormalizedEvent{{Kind: protocol.EventMessage, Text: "large" + strings.Repeat("\u2028", MaxNormalizedEventBytes/6+1), TurnCompleted: true}}
		default:
			return []protocol.NormalizedEvent{{Kind: protocol.EventThought, Text: "last"}}
		}
	}}
	var live []int64
	res := Run(context.Background(), RunParams{
		ArtifactDir: dir, WorkDir: t.TempDir(), Driver: drv,
		OnEvent: func(ev protocol.NormalizedEvent) { live = append(live, ev.Seq) },
	})
	if res.ExecStatus != protocol.ExecCompleted || !res.SkippedOversizedStdout || res.TurnCompleted ||
		res.LastMessage != "" || res.PartialMessage != "" || !slices.Equal(live, []int64{1, 2}) {
		t.Fatalf("status=%s skipped=%v completed=%v live=%v", res.ExecStatus, res.SkippedOversizedStdout, res.TurnCompleted, live)
	}
	data, err := os.ReadFile(filepath.Join(dir, "events.ndjson"))
	if err != nil || bytes.Count(data, []byte("\n")) != 2 || !bytes.Contains(data, []byte(`"text":"last"`)) || bytes.Contains(data, []byte("large")) {
		t.Fatalf("unexpected disk events: bytes=%d err=%v", len(data), err)
	}
}

func TestRunOversizedFinalLineInvalidatesStaleProgressMessage(t *testing.T) {
	for _, tc := range []struct {
		name, script string
		wantMsg      bool
	}{
		{"trailing_oversized", `echo MSG; head -c 16777217 /dev/zero; echo`, false},
		{"leading_oversized", `head -c 16777217 /dev/zero; echo; echo MSG`, true},
	} {
		res := Run(context.Background(), RunParams{
			ArtifactDir: t.TempDir(), WorkDir: t.TempDir(), Driver: stubDriver{script: tc.script},
			WallTimeout: 15 * time.Second, IdleTimeout: 10 * time.Second,
		})
		if res.ExecStatus != protocol.ExecCompleted || !res.SkippedOversizedStdout || (res.LastMessage != "") != tc.wantMsg {
			t.Fatalf("%s: unexpected result: %+v", tc.name, res)
		}
	}
}

func TestRunDriverEnv(t *testing.T) {
	t.Setenv("AGY_CLI_DISABLE_AUTO_UPDATE", "false")
	t.Setenv("FORKEEP_TASK_ID", "parent")
	drv := agyStub(`printf '{"event":"result","result":{"status":"SUCCESS","response":"%s %s %s %s %s %s"}}\n' \
		"$AGY_CLI_DISABLE_AUTO_UPDATE" "$FORKEEP_TASK_ID" "$FORKEEP_DISPATCH_ID" "$FORKEEP_DEPTH" "$FORKEEP_SOCK" "$FORKEEP_HOME"`)
	drv.env = []string{"AGY_CLI_DISABLE_AUTO_UPDATE=true", "FORKEEP_TASK_ID=driver", "FORKEEP_DISPATCH_ID=driver",
		"FORKEEP_DEPTH=9", "FORKEEP_SOCK=driver", "FORKEEP_HOME=driver"}
	res := Run(context.Background(), RunParams{
		TaskID: "task_1", DispatchID: "disp_1", Depth: 2, SocketPath: "/tmp/s.sock", DataDir: "/tmp/home",
		ArtifactDir: t.TempDir(), WorkDir: t.TempDir(), Driver: drv,
	})
	if res.ExecStatus != protocol.ExecCompleted || res.LastMessage != "true task_1 disp_1 2 /tmp/s.sock /tmp/home" {
		t.Fatalf("worker environment: %+v", res)
	}
}

func TestRunSurfacesStderrOnEmptyExitZero(t *testing.T) {
	bigErr := strings.Repeat("错", 2000)
	for _, tc := range []struct {
		name, script string
		wantStatus   protocol.ExecStatus
		wantErr      string
		wantTrunc    bool
		wantMsg      bool
	}{
		{"empty_exit0_stderr", `echo "jetski: permission denied" >&2; echo "check settings.json" >&2`, protocol.ExecCompleted, "jetski: permission denied\ncheck settings.json", false, false},
		{"oversized_utf8_stderr", `printf '%s\n' '` + bigErr + `' >&2`, protocol.ExecCompleted, "", true, false},
		{"benign_stderr_with_msg", `echo "benign warning" >&2; echo MSG; echo TURN_DONE`, protocol.ExecCompleted, "", false, true},
		{"blank_stderr", `printf "   \n\t\n" >&2`, protocol.ExecCompleted, "", false, false},
		{"empty_event_error_uses_stderr", `echo ERR_EMPTY; echo "stderr root cause" >&2`, protocol.ExecCrashed, "stderr root cause", false, false},
	} {
		res := Run(context.Background(), RunParams{
			ArtifactDir: t.TempDir(), WorkDir: t.TempDir(), Driver: stubDriver{script: tc.script}, WallTimeout: 10 * time.Second,
		})
		if res.ExecStatus != tc.wantStatus || (res.LastMessage != "") != tc.wantMsg {
			t.Fatalf("%s: got %+v", tc.name, res)
		}
		if tc.wantTrunc {
			if !utf8.ValidString(res.ErrorMessage) || !strings.Contains(res.ErrorMessage, "raw.stderr.log") || strings.Contains(res.ErrorMessage, "final_message_path") {
				t.Fatalf("%s: unexpected truncated stderr %q", tc.name, res.ErrorMessage)
			}
		} else if res.ErrorMessage != tc.wantErr {
			t.Fatalf("%s: got err=%q, want %q", tc.name, res.ErrorMessage, tc.wantErr)
		}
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
		{"recovery_clears_prior_fallback", `printf '%s\n%s\n%s\n' '{"event":"error","error":{"code":"UNAVAILABLE"}}' '{"event":"result","result":{"status":"SUCCESS","response":"Recovered"}}' '` + cancelled + `'`, 5 * time.Second, protocol.ExecCrashed, "agy reported status CANCELLED"},
		{"denied_actions_exit0", `printf '%s\n' '{"event":"result","result":{"conversation_id":"conv-denied","status":"SUCCESS","response":"","denied_actions":[{"action":"read_file","display_name":"ReadFile"}]}}'`, 5 * time.Second, protocol.ExecCrashed, "agy headless permission denied: read_file (ReadFile)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			res := Run(context.Background(), RunParams{
				ArtifactDir: t.TempDir(), WorkDir: t.TempDir(),
				Driver:      agyStub(tc.script),
				WallTimeout: tc.wallTimeout, IdleTimeout: 5 * time.Second,
			})
			if res.ExecStatus != tc.wantStatus || res.ErrorMessage != tc.wantErr {
				t.Fatalf("want status=%s err=%q, got %+v", tc.wantStatus, tc.wantErr, res)
			}
		})
	}
}

func TestRunPreservesProviderErrorOnTimeoutAndTeardownHang(t *testing.T) {
	var boundSession string
	for _, tc := range []struct {
		name          string
		drv           driver.Driver
		wall, grace   time.Duration
		wantSubstrs   []string
		wantBoundSess string
	}{
		{
			name: "agy_denied_wall_timeout",
			drv: agyStub(`printf '%s\n' '{"event":"init","conversation_id":"conv-denied-hang"}'
printf '%s\n' '{"event":"result","result":{"conversation_id":"conv-denied-hang","status":"SUCCESS","response":"","denied_actions":[{"action":"read_file","display_name":"ReadFile"}]}}'
sleep 30`),
			wall: 400 * time.Millisecond, wantSubstrs: []string{"wall timeout", "agy headless permission denied: read_file (ReadFile)"}, wantBoundSess: "conv-denied-hang",
		},
		{
			name: "teardown_grace_provider_error",
			drv:  stubDriver{script: `echo TURN_DONE; echo ERR_MSG; sleep 30`},
			wall: 5 * time.Second, grace: 300 * time.Millisecond, wantSubstrs: []string{"teardown grace", "flush failed"},
		},
	} {
		boundSession = ""
		res := Run(context.Background(), RunParams{
			ArtifactDir: t.TempDir(), WorkDir: t.TempDir(), Driver: tc.drv,
			WallTimeout: tc.wall, IdleTimeout: 5 * time.Second, TeardownGrace: tc.grace,
			OnSessionBound: func(s string) { boundSession = s },
		})
		if res.ExecStatus != protocol.ExecTimedOut || (tc.wantBoundSess != "" && boundSession != tc.wantBoundSess) {
			t.Fatalf("%s: bound=%q res=%+v", tc.name, boundSession, res)
		}
		for _, sub := range tc.wantSubstrs {
			if !strings.Contains(res.ErrorMessage, sub) {
				t.Fatalf("%s: error %q missing %q", tc.name, res.ErrorMessage, sub)
			}
		}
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
		stderr string
		exit   int
		status protocol.ExecStatus
		want   string
		kind   protocol.FailureKind
	}{
		{[]string{hard, message, reconnect, `{"type":"turn.completed"}`}, "", 0, protocol.ExecCrashed, flagged, protocol.FailureSafetyPolicy},
		{[]string{hard, message}, "", 1, protocol.ExecCrashed, flagged, protocol.FailureSafetyPolicy},
		{[]string{reconnect, message, `{"type":"turn.completed"}`}, "", 0, protocol.ExecCompleted, "", ""},
		{[]string{reconnect, message}, "real crash cause", 1, protocol.ExecCrashed, "real crash cause", protocol.FailureProcessCrashed},
		{[]string{message, reconnect}, "", 0, protocol.ExecCrashed, "Reconnecting... 1/5", protocol.FailureProcessCrashed},
		{[]string{transient, failed("unknown error. ")}, "", 0, protocol.ExecCrashed, policy, protocol.FailureSafetyPolicy},
		{[]string{hard, failed("Turn failed!\n")}, "", 0, protocol.ExecCrashed, flagged, protocol.FailureSafetyPolicy},
		{[]string{transient, fallback}, "", 0, protocol.ExecCrashed, policy, protocol.FailureSafetyPolicy},
		{[]string{transient, failed("upstream 500")}, "", 0, protocol.ExecCrashed, "upstream 500", protocol.FailureProcessCrashed},
		{[]string{hard, failed("backend crash")}, "", 0, protocol.ExecCrashed, "backend crash", protocol.FailureProcessCrashed},
		{[]string{transient, message, failed("unknown error")}, "", 0, protocol.ExecCrashed, "unknown error", protocol.FailureProcessCrashed},
		{[]string{failed("reset"), transient, fallback}, "", 0, protocol.ExecCrashed, "reset", protocol.FailureProcessCrashed},
		{[]string{transient, reconnect}, "", 0, protocol.ExecCrashed, "Reconnecting... 1/5", protocol.FailureProcessCrashed},
	} {
		script := fmt.Sprintf(`printf '%%s\n' '%s'`, strings.Join(tc.events, "' '"))
		if tc.stderr != "" {
			script += fmt.Sprintf(`; echo '%s' >&2`, tc.stderr)
		}
		script += fmt.Sprintf(`; exit %d`, tc.exit)
		res := Run(context.Background(), RunParams{
			ArtifactDir: t.TempDir(), WorkDir: t.TempDir(), WallTimeout: 5 * time.Second, Driver: codexStub(script),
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
	const endMarker = "END_MARKER_42"
	headMsg := "Request violates our usage policy " + strings.Repeat("\u20ac", 1700) + " " + endMarker
	overRingHeadMsg := "Request violates our usage policy " + strings.Repeat("x", maxStderrTailBytes+2048) + " " + endMarker
	const policy, denied = protocol.FailureSafetyPolicy, protocol.FailurePermissionDenied
	codex := `{"type":"turn.failed","error":{"message":"` + msg + `"}}`
	agy := `{"event":"result","result":{"status":"ERROR","error":"` + msg + `"`
	for _, tc := range []struct {
		agent, line  string
		status       protocol.ExecStatus
		want         protocol.FailureKind
		stderrTail   bool
		stderrPrefix bool
	}{
		{"codex", codex, protocol.ExecCrashed, policy, false, false},
		{"codex", codex, protocol.ExecTimedOut, policy, false, false},
		{"codex", `{"type":"turn.failed"}'; echo '` + msg + `' >&2; true '`, protocol.ExecCrashed, policy, true, false},
		{"codex", `{"type":"turn.failed"}'; echo '` + headMsg + `' >&2; true '`, protocol.ExecCrashed, policy, false, true},
		{"codex", `{"type":"turn.failed"}'; echo '` + overRingHeadMsg + `' >&2; true '`, protocol.ExecCrashed, policy, false, true},
		{"codex", `{"type":"turn.failed"}'; echo '` + overRingHeadMsg + `' >&2; true '`, protocol.ExecTimedOut, policy, false, true},
		{"agy", agy + `}}`, protocol.ExecCrashed, policy, false, false},
		{"agy", agy + `,"denied_actions":["command"]}}`, protocol.ExecCrashed, denied, false, false},
		{"agy", agy + `,"denied_actions":["command"]}}`, protocol.ExecTimedOut, denied, false, false},
	} {
		script, timeout := "echo '"+tc.line+"'", 5*time.Second
		if tc.status == protocol.ExecTimedOut {
			script, timeout = script+"; exec sleep 10", 500*time.Millisecond
		}
		drv := agyStub(script)
		if tc.agent == "codex" {
			drv = codexStub(script)
		}
		res := Run(context.Background(), RunParams{Driver: drv, ArtifactDir: t.TempDir(), WorkDir: t.TempDir(), WallTimeout: timeout})
		kind, retry := protocol.ClassifyFailure(res.ExecStatus, tc.agent, res.ErrorMessage)
		hasNotice := strings.HasSuffix(res.ErrorMessage, summaryTruncationNotice)
		hasPrefix := strings.HasPrefix(res.ErrorMessage, protocol.SafetyPolicyRejectedPrefix) == (tc.want == policy)
		switch {
		case tc.stderrTail:
			// Tail-truncated stderr preserves the policy phrase at the end directly.
			hasNotice = strings.HasPrefix(res.ErrorMessage, stderrTruncationNotice)
			hasPrefix = strings.Contains(res.ErrorMessage, "violates our usage policy")
		case tc.stderrPrefix:
			// Policy prefix reserves budget before stderr tail truncation so both the stderr hint and final marker survive.
			hasNotice = strings.Contains(res.ErrorMessage, stderrTruncationNotice) &&
				!strings.Contains(res.ErrorMessage, summaryTruncationNotice) &&
				strings.HasSuffix(res.ErrorMessage, endMarker)
		}
		if res.ExecStatus != tc.status || kind != tc.want || retry == nil || *retry ||
			!utf8.ValidString(res.ErrorMessage) || !hasNotice || !hasPrefix ||
			(tc.want == policy && len(res.ErrorMessage) > MaxSummaryBytes) ||
			(tc.status == protocol.ExecTimedOut && !strings.Contains(res.ErrorMessage, "wall timeout after provider error: ")) {
			t.Errorf("%s %s: want %s, got %s/%s: %.160s ... %.60s", tc.agent, tc.status, tc.want, res.ExecStatus, kind, res.ErrorMessage, res.ErrorMessage[max(0, len(res.ErrorMessage)-60):])
		}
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
			name: "untagged_pre_tool_demoted",
			script: `printf '%s\n' '{"type":"item.completed","item":{"type":"agent_message","text":"Let me inspect files first."}}'
printf '%s\n' '{"type":"item.started","item":{"id":"c1","type":"command_execution","command":"ls"}}'
printf '%s\n' '{"type":"item.completed","item":{"id":"c1","type":"command_execution","exit_code":0}}'
printf '%s\n' '{"type":"turn.completed"}'`,
			wantPartial: "Let me inspect files first.",
			wantArchive: "Let me inspect files first.",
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
	} {
		t.Run(tc.name, func(t *testing.T) {
			art := t.TempDir()
			res := Run(context.Background(), RunParams{
				ArtifactDir: art, WorkDir: t.TempDir(), WallTimeout: 5 * time.Second, Driver: codexStub(tc.script),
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
		WallTimeout: 5 * time.Second, IdleTimeout: 5 * time.Second, TeardownGrace: 100 * time.Millisecond,
		OnSessionBound: func(sid string) { boundSession = sid },
		Driver: stubDriver{
			id: "claude", parse: driver.ClaudeDriver{}.ParseLine,
			script: `printf '%s\n' '{"type":"system","session_id":"sess-root"}'
printf '%s\n' '{"type":"result","session_id":"sess-child","parent_tool_use_id":"tu_1","is_error":false,"result":"subagent done"}'
printf '%s\n' '{"type":"result","session_id":"sess-child","parent_tool_use_id":"tu_2","is_error":true,"result":"subagent failed"}'
sleep 0.3
printf '%s\n' '{"type":"result","session_id":"sess-root","is_error":false,"result":"Root answer.\nOUTCOME: done"}'`,
		},
	})
	if res.ExecStatus != protocol.ExecCompleted || res.ErrorMessage != "" || boundSession != "sess-root" ||
		res.LastMessage != "Root answer.\nOUTCOME: done" || !res.TurnCompleted {
		t.Fatalf("child result interfered with root turn: bound=%q res=%+v", boundSession, res)
	}
}

func TestRunClaudeAndCursorActiveToolsPauseAndRearmIdleWatchdog(t *testing.T) {
	const idle = 200 * time.Millisecond
	for _, tc := range []struct {
		name, agentID, toolID string
		parse                 func([]byte) []protocol.NormalizedEvent
		rearmTimeout          bool
		buildScript           func(releaseToolPath string) string
	}{
		{
			name:    "claude_active_tool_pauses_idle_and_ignores_unclosed_child",
			agentID: "claude",
			toolID:  "tu_1",
			parse:   driver.ClaudeDriver{}.ParseLine,
			buildScript: func(releaseToolPath string) string {
				return fmt.Sprintf(`printf '%%s\n' '{"type":"assistant","message":{"content":[{"type":"tool_use","id":"tu_1","name":"Agent"}]}}'
printf '%%s\n' '{"type":"assistant","parent_tool_use_id":"tu_1","message":{"content":[{"type":"tool_use","id":"tu_child_unclosed","name":"Bash"}]}}'
while [ ! -f %q ]; do sleep 0.01; done
printf '%%s\n' '{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"tu_1","content":"PASS"}]}}'
printf '%%s\n' '{"type":"result","session_id":"s1","is_error":false,"result":"Done.\nOUTCOME: done"}'`, releaseToolPath)
			},
		},
		{
			name:         "claude_completed_tool_rearms_idle_despite_unclosed_child",
			agentID:      "claude",
			toolID:       "tu_1",
			parse:        driver.ClaudeDriver{}.ParseLine,
			rearmTimeout: true,
			buildScript: func(releaseToolPath string) string {
				return fmt.Sprintf(`printf '%%s\n' '{"type":"assistant","message":{"content":[{"type":"tool_use","id":"tu_1","name":"Agent"}]}}'
printf '%%s\n' '{"type":"assistant","parent_tool_use_id":"tu_1","message":{"content":[{"type":"tool_use","id":"tu_child_unclosed","name":"Bash"}]}}'
while [ ! -f %q ]; do sleep 0.01; done
printf '%%s\n' '{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"tu_1","content":"PASS"}]}}'
exec sleep 20`, releaseToolPath)
			},
		},
		{
			name:    "cursor_active_tool_pauses_idle",
			agentID: "cursor",
			toolID:  "call_1",
			parse:   driver.CursorDriver{}.ParseLine,
			buildScript: func(releaseToolPath string) string {
				return fmt.Sprintf(`printf '%%s\n' '{"type":"tool_call","subtype":"started","call_id":"call_1","tool_call":{"shellToolCall":{"args":{"command":"go test ./..."}}}}'
while [ ! -f %q ]; do sleep 0.01; done
printf '%%s\n' '{"type":"tool_call","subtype":"completed","call_id":"call_1","tool_call":{"shellToolCall":{"result":{}}}}'
printf '%%s\n' '{"type":"result","session_id":"u1","is_error":false,"result":"Done.\nOUTCOME: done"}'`, releaseToolPath)
			},
		},
		{
			name:         "cursor_completed_tool_rearms_idle",
			agentID:      "cursor",
			toolID:       "call_1",
			parse:        driver.CursorDriver{}.ParseLine,
			rearmTimeout: true,
			buildScript: func(releaseToolPath string) string {
				return fmt.Sprintf(`printf '%%s\n' '{"type":"tool_call","subtype":"started","call_id":"call_1","tool_call":{"shellToolCall":{"args":{"command":"go test ./..."}}}}'
while [ ! -f %q ]; do sleep 0.01; done
printf '%%s\n' '{"type":"tool_call","subtype":"completed","call_id":"call_1","tool_call":{"shellToolCall":{"result":{}}}}'
exec sleep 20`, releaseToolPath)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			syncDir := t.TempDir()
			releaseToolPath := filepath.Join(syncDir, "release-tool")

			var awakeNs atomic.Int64
			var toolActive, sawCompleted atomic.Bool
			var warningsWhileActive atomic.Int32

			res := Run(context.Background(), RunParams{
				ArtifactDir:   t.TempDir(),
				WorkDir:       t.TempDir(),
				Driver:        stubDriver{id: tc.agentID, script: tc.buildScript(releaseToolPath), parse: tc.parse},
				IdleWarnAfter: idle / 2,
				IdleTimeout:   idle,
				WallTimeout:   4 * time.Second,
				awakeSince:    func() time.Duration { return time.Duration(awakeNs.Load()) },
				OnStallWarning: func(int) {
					if toolActive.Load() && !sawCompleted.Load() {
						warningsWhileActive.Add(1)
					}
				},
				OnEvent: func(ev protocol.NormalizedEvent) {
					if ev.Kind != protocol.EventToolCall || ev.MessageScope == protocol.MessageScopeChild || ev.ToolID != tc.toolID {
						return
					}
					switch ev.ToolPhase {
					case protocol.ToolPhaseStarted:
						toolActive.Store(true)
						// Jump the awake clock to 3x idle while the root tool is active and hold
						// completion across multiple 50ms watchdog ticks; if activeToolCount were
						// not > 0, the first tick would terminate before completion is released.
						awakeNs.Store(int64(3 * idle))
						time.AfterFunc(180*time.Millisecond, func() {
							_ = os.WriteFile(releaseToolPath, nil, 0o600)
						})
					case protocol.ToolPhaseCompleted:
						// publishToolCount already reset lastActivityAwakeNs to 3x idle.
						sawCompleted.Store(true)
						if tc.rearmTimeout {
							awakeNs.Store(int64(5 * idle))
						}
					}
				},
			})

			if !sawCompleted.Load() {
				t.Fatalf("worker terminated before processing root tool completion: %+v", res)
			}
			if warningsWhileActive.Load() != 0 {
				t.Fatalf("unexpected stall warnings while root tool was active: %d", warningsWhileActive.Load())
			}
			if tc.rearmTimeout {
				if res.ExecStatus != protocol.ExecTimedOut || res.ErrorMessage != "worker exceeded idle timeout" {
					t.Fatalf("expected re-armed idle timeout after completion, got %+v", res)
				}
			} else if res.ExecStatus != protocol.ExecCompleted || res.ErrorMessage != "" || res.StallWarningCount != 0 || !res.TurnCompleted {
				t.Fatalf("expected clean completion with zero stall warnings, got %+v", res)
			}
		})
	}
}

func TestRunNormalizedToolEditedFiles(t *testing.T) {
	workDir, outsideDir := t.TempDir(), t.TempDir()
	if err := os.MkdirAll(filepath.Join(workDir, "pkg"), 0o755); err != nil {
		t.Fatal(err)
	}
	linkDir := filepath.Join(t.TempDir(), "link-work")
	if err := os.Symlink(workDir, linkDir); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outsideDir, filepath.Join(workDir, "escape-link")); err != nil {
		t.Fatal(err)
	}
	const tail = `printf '%s\n' '{"type":"item.completed","item":{"type":"agent_message","phase":"final_answer","text":"Done"}}' '{"type":"turn.completed"}'`
	for _, tc := range []struct {
		name, events string
		wantFiles    []string
		wantFailed   bool
	}{
		{
			name: "normalize_and_confine",
			events: fmt.Sprintf(`printf '%%s\n' '{"type":"item.completed","item":{"id":"f1","type":"file_change","changes":[{"path":%q},{"path":"./pkg/a.go"},{"path":%q},{"path":%q},{"path":"../outside.go"},{"path":"pkg/../../outside2.go"},{"path":"escape-link/secret.txt"},{"path":"escape-link/missing/../secret2.txt"},{"path":"."}]}}'`,
				filepath.Join(workDir, "pkg", "a.go"), filepath.Join(linkDir, "sub", "b.go"), filepath.Join(outsideDir, "temp.go")),
			wantFiles: []string{"pkg/a.go", "sub/b.go"},
		},
		{
			name:       "failed_change",
			events:     `printf '%s\n' '{"type":"item.completed","item":{"id":"f1","type":"file_change","status":"failed","changes":[{"path":"pkg/fail.go"}]}}'`,
			wantFailed: true,
		},
		{
			name: "failed_then_retried",
			events: `printf '%s\n' '{"type":"item.completed","item":{"id":"f1","type":"file_change","status":"failed","changes":[{"path":"pkg/retry.go"}]}}'
printf '%s\n' '{"type":"item.completed","item":{"id":"f2","type":"file_change","status":"completed","changes":[{"path":"pkg/retry.go"}]}}'`,
			wantFiles: []string{"pkg/retry.go"},
		},
		{
			name:       "failed_empty",
			events:     `printf '%s\n' '{"type":"item.completed","item":{"id":"f1","type":"file_change","status":"failed","changes":[]}}'`,
			wantFailed: true,
		},
	} {
		res := Run(context.Background(), RunParams{
			ArtifactDir: t.TempDir(), WorkDir: workDir, WallTimeout: 5 * time.Second, Driver: codexStub(tc.events + "\n" + tail),
		})
		if res.ExecStatus != protocol.ExecCompleted || !slices.Equal(res.ToolEditedFiles, tc.wantFiles) || res.HasFailedFileChange != tc.wantFailed {
			t.Fatalf("%s: ToolEditedFiles=%v HasFailedFileChange=%v, want %v/%t", tc.name, res.ToolEditedFiles, res.HasFailedFileChange, tc.wantFiles, tc.wantFailed)
		}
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
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := cmd.Start(); err != nil {
		os.Exit(3)
	}
	_ = os.WriteFile(pidFile, []byte(strconv.Itoa(cmd.Process.Pid)), 0o600)
	fmt.Println("MSG")
	fmt.Println("TURN_DONE")
	os.Exit(0)
}

func TestRunDiagnosticsStdinForcedPipeCloseAndArtifactWarnings(t *testing.T) {
	// 1. AwakeDurationSec derives from the monotonic awake clock, not wall time.
	resAwake := Run(context.Background(), RunParams{
		ArtifactDir: t.TempDir(), WorkDir: t.TempDir(), Driver: stubDriver{script: "echo MSG; echo TURN_DONE"},
		awakeSince: func() time.Duration { return 42 * time.Second },
	})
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
		Driver:         stubDriver{script: `printf 'e1\ne2\ne3\n' >&2; sleep 0.22; echo MSG; echo TURN_DONE`},
	})
	if resStall.ExecStatus != protocol.ExecCompleted || resStall.StderrLines != 3 || maxStderr.Load() != 3 ||
		resStall.StallWarningCount < 1 || maxStall.Load() < 1 {
		t.Fatalf("expected stderr_lines=3 and stall_warning_count>=1, got %+v (cb stderr=%d stall=%d)", resStall, maxStderr.Load(), maxStall.Load())
	}
	if resSig := Run(context.Background(), RunParams{
		ArtifactDir: t.TempDir(), WorkDir: t.TempDir(), WallTimeout: 5 * time.Second, Driver: stubDriver{script: "kill -KILL $$"},
	}); resSig.ExecStatus != protocol.ExecCrashed || resSig.ExitSignal != "SIGKILL" {
		t.Fatalf("expected ExitSignal=SIGKILL, got %+v", resSig)
	}

	// 3. Stdin short-write / EPIPE: must NOT mask real provider stderr error, and exit-0 without turn.completed marks StdinTruncated + OutputIncomplete.
	bigStdin := strings.Repeat("prompt-data-", 64*1024)
	resEpipeErr := Run(context.Background(), RunParams{
		ArtifactDir: t.TempDir(), WorkDir: t.TempDir(), WallTimeout: 5 * time.Second,
		Driver: stubDriver{script: `echo "provider auth failed" >&2; exit 1`, stdin: bigStdin},
	})
	if resEpipeErr.ExecStatus != protocol.ExecCrashed || resEpipeErr.ErrorMessage != "provider auth failed" ||
		!resEpipeErr.StdinTruncated || !resEpipeErr.OutputIncomplete {
		t.Fatalf("expected provider stderr preserved over EPIPE with OutputIncomplete, got %+v", resEpipeErr)
	}
	resEpipeExit0 := Run(context.Background(), RunParams{
		ArtifactDir: t.TempDir(), WorkDir: t.TempDir(), WallTimeout: 5 * time.Second,
		Driver: stubDriver{script: `echo MSG; exit 0`, stdin: bigStdin},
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
		ArtifactDir: t.TempDir(), WorkDir: t.TempDir(), WallTimeout: 5 * time.Second,
		pipeGraceTimeout: 50 * time.Millisecond, pipeDrainTimeout: 100 * time.Millisecond,
		Driver: stubDriver{binary: exe, args: []string{"-test.run=^TestDetachedPipeHelper$"}, env: []string{"FORKEEP_TEST_DETACHED_PID_FILE=" + pidFile}},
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
		DispatchID: "disp_art_warn", ArtifactDir: artWarn, WorkDir: t.TempDir(), WallTimeout: 5 * time.Second, LogWriter: &warnLogs,
		Driver: stubDriver{script: "echo MSG; echo TURN_DONE"},
	})
	logText := warnLogs.String()
	if resWarn.ExecStatus != protocol.ExecCompleted || resWarn.LastMessage == "" ||
		strings.Count(logText, "artifact_write_failed dispatch=disp_art_warn file=prompt.txt") != 1 ||
		strings.Count(logText, "artifact_write_failed dispatch=disp_art_warn file=final_message.md") != 1 {
		t.Fatalf("expected one-time artifact write warnings without blocking completion: res=%+v logs=%q", resWarn, logText)
	}
}

func TestCollapseAndTruncateUTF8AndQuestion(t *testing.T) {
	if got := CollapseAndTruncateUTF8("  bash:\n\t  echo   hi \r\n ", 64); got != "bash: echo hi" {
		t.Fatalf("CollapseAndTruncateUTF8 whitespace = %q", got)
	}
	longUTF8 := "cmd: " + strings.Repeat("中", 120)
	got := CollapseAndTruncateUTF8(longUTF8, 256)
	if len(got) > 256 || !utf8.ValidString(got) || !strings.HasSuffix(got, "...") {
		t.Fatalf("CollapseAndTruncateUTF8 utf8: len=%d valid=%v got=%q", len(got), utf8.ValidString(got), got)
	}
	// Non-whitespace control bytes (e.g. ANSI escape) must be stripped so JSON encoding cannot explode.
	if ctrl := CollapseAndTruncateUTF8("bash: \x1b[31merr\x1b[0m\x00", 256); ctrl != "bash: [31merr[0m" {
		t.Fatalf("CollapseAndTruncateUTF8 control strip = %q", ctrl)
	}

	longQ := strings.Repeat("问", 500) // 1500 bytes > MaxQuestionBytes (1024)
	gotQ := TruncateQuestion(longQ)
	if len(gotQ) > MaxQuestionBytes || !utf8.ValidString(gotQ) || !strings.Contains(gotQ, "final_message_path") {
		t.Fatalf("TruncateQuestion: len=%d valid=%v got=%q", len(gotQ), utf8.ValidString(gotQ), gotQ)
	}
}

func TestStderrTailBufferPreservesFinalErrorLine(t *testing.T) {
	// Emit >12 KiB of early stderr noise across multiple lines (including multi-byte UTF-8)
	// followed by a distinct final error line, and verify the true tail is preserved.
	res := Run(context.Background(), RunParams{
		TaskID:      "task_stderr_tail",
		DispatchID:  "disp_stderr_tail",
		ArtifactDir: t.TempDir(),
		WorkDir:     t.TempDir(),
		Driver: stubDriver{
			script: `python3 -c 'import sys; sys.stderr.write(("噪声日志line " + "x"*200 + "\n")*60); sys.stderr.write("FATAL: final root cause line\n")'; exit 1`,
		},
		WallTimeout: 10 * time.Second,
		IdleTimeout: 10 * time.Second,
	})
	if res.ExecStatus != protocol.ExecCrashed {
		t.Fatalf("expected crashed, got %+v", res)
	}
	if !utf8.ValidString(res.ErrorMessage) {
		t.Fatalf("expected valid UTF-8 error message, got %q", res.ErrorMessage)
	}
	if !strings.Contains(res.ErrorMessage, "FATAL: final root cause line") {
		t.Fatalf("expected stderr tail to preserve final error line, got %q", res.ErrorMessage)
	}
	if !strings.Contains(res.ErrorMessage, "truncated at 4 KiB") || !strings.Contains(res.ErrorMessage, "raw.stderr.log") {
		t.Fatalf("expected stderr truncation notice, got %q", res.ErrorMessage)
	}
}

func TestOversizedStderrPolicyTailAcrossRecovery(t *testing.T) {
	const limit = 1 << 20
	input := strings.Repeat("x", limit) + " Request violates our usage policy\n"
	b := byteTailBuffer{max: maxStderrTailBytes}
	var line stderrLine
	streamLines(strings.NewReader(input), limit, func(chunk []byte) {
		first := !line.started
		line.appendChunk(&b, chunk)
		if first {
			b.ClearPolicyEvidence()
		}
	}, func(prefix []byte, oversized bool) {
		if !oversized || protocol.IsSafetyPolicyRejection(string(prefix)) || !line.matched {
			t.Fatal("expected policy evidence only beyond the buffered prefix")
		}
		line.finish(&b, oversized)
	})
	if tail, _, policy := b.Snapshot(); policy || protocol.IsSafetyPolicyRejection(tail) {
		t.Fatal("oversized pre-recovery line left stale policy evidence")
	}
}

func TestOversizedStderrPolicySurvivesTailEviction(t *testing.T) {
	const limit = 1 << 20
	// Split the phrase across a 64 KiB chunk boundary beyond the line cap.
	input := strings.Repeat("x", limit+(64<<10)-len(" violates our")) + " violates our usage policy\n" +
		strings.Repeat("diagnostic\n", 1024)
	b := byteTailBuffer{max: maxStderrTailBytes}
	var line stderrLine
	streamLines(strings.NewReader(input), limit, func(chunk []byte) {
		line.appendChunk(&b, chunk)
	}, func(_ []byte, oversized bool) {
		line.finish(&b, oversized)
	})
	if tail, _, policy := b.Snapshot(); !policy || protocol.IsSafetyPolicyRejection(tail) {
		t.Fatal("expected retained evidence after policy text was evicted")
	}

	// Prefix phrase split across early chunks must still be detected.
	var splitLine stderrLine
	bSplit := byteTailBuffer{max: maxStderrTailBytes}
	splitLine.appendChunk(&bSplit, []byte("  safety policy "))
	splitLine.appendChunk(&bSplit, []byte("rejected: blocked\n"))
	splitLine.finish(&bSplit, false)
	if _, _, policy := bSplit.Snapshot(); !policy {
		t.Fatal("expected split line-start policy prefix to be detected")
	}

	res := Run(context.Background(), RunParams{
		ArtifactDir: t.TempDir(), WorkDir: t.TempDir(), WallTimeout: 5 * time.Second,
		Driver: stubDriver{script: `{ head -c 1048577 /dev/zero; echo " violates our usage policy"; head -c 9000 /dev/zero; } >&2; exit 1`},
	})
	kind, retry := protocol.ClassifyFailure(res.ExecStatus, "codex", res.ErrorMessage)
	if kind != protocol.FailureSafetyPolicy || retry == nil || *retry {
		t.Fatalf("expected non-retryable policy failure, got %s retry=%v", kind, retry)
	}
}

func TestClearPolicyEvidenceStripsTrimmedPrefixes(t *testing.T) {
	for _, tc := range []struct{ input, want string }{
		{"\nsafety policy rejected: old\n", "\n"},
		{"  safety policy rejected: old\n", ""},
		{"before\nsafety policy rejected: old\nafter\n", "before\nafter\n"},
	} {
		b := byteTailBuffer{max: maxStderrTailBytes}
		b.Append([]byte(tc.input))
		b.ClearPolicyEvidence()
		if tail, _, policy := b.Snapshot(); policy || tail != tc.want {
			t.Errorf("input=%q tail=%q policy=%v", tc.input, tail, policy)
		}
	}
}

func TestStderrPolicyEvidenceResetOnRecovery(t *testing.T) {
	// A nonterminal policy line on stderr followed by a non-commentary recovery message
	// and a subsequent unrelated crash (both short <8 KiB and long >8 KiB stderr) must
	// scope stderr classification and error text to the recovery boundary.
	for _, tc := range []struct {
		name, postCrashCmd, wantTail string
	}{
		{
			name:         "short_post_recovery_stderr",
			postCrashCmd: `i=1; while [ $i -le 12 ]; do echo "diag line $i" >&2; i=$((i+1)); done`,
			wantTail:     "diag line 12",
		},
		{
			name:         "long_post_recovery_stderr",
			postCrashCmd: `python3 -c 'import sys; sys.stderr.write(("unrelated diag " + "y"*200 + "\n")*50); sys.stderr.write("FATAL: unrelated OOM crash\n")'`,
			wantTail:     "FATAL: unrelated OOM crash",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			syncDir := t.TempDir()
			recoveredGate := filepath.Join(syncDir, "recovered")
			crashGate := filepath.Join(syncDir, "crash")
			script := fmt.Sprintf(`echo "Request violates our usage policy" >&2
while [ ! -f %q ]; do sleep 0.01; done
echo MSG
while [ ! -f %q ]; do sleep 0.01; done
%s
exit 1`, recoveredGate, crashGate, tc.postCrashCmd)

			res := Run(context.Background(), RunParams{
				TaskID:      "task_stderr_recover_" + tc.name,
				DispatchID:  "disp_stderr_recover_" + tc.name,
				ArtifactDir: t.TempDir(),
				WorkDir:     t.TempDir(),
				Driver:      stubDriver{script: script},
				WallTimeout: 10 * time.Second,
				IdleTimeout: 10 * time.Second,
				OnStderrLine: func(n int) {
					if n == 1 {
						_ = os.WriteFile(recoveredGate, nil, 0o600)
					}
				},
				OnEvent: func(ev protocol.NormalizedEvent) {
					if ev.Kind == protocol.EventMessage {
						_ = os.WriteFile(crashGate, nil, 0o600)
					}
				},
			})
			kind, retry := protocol.ClassifyFailure(res.ExecStatus, "codex", res.ErrorMessage)
			if res.ExecStatus != protocol.ExecCrashed || kind != protocol.FailureProcessCrashed || retry == nil || !*retry {
				t.Fatalf("expected process_crashed (retryable=true) after recovery, got status=%s kind=%s retry=%v err=%q",
					res.ExecStatus, kind, retry, res.ErrorMessage)
			}
			if strings.Contains(res.ErrorMessage, "violates our usage policy") {
				t.Fatalf("stale pre-recovery policy phrase leaked into post-recovery error: %q", res.ErrorMessage)
			}
			if !strings.Contains(res.ErrorMessage, tc.wantTail) {
				t.Fatalf("expected post-recovery crash tail %q preserved, got %q", tc.wantTail, res.ErrorMessage)
			}
		})
	}

	// Force stderr consumption before stdout processes the recovery event (synchronization barrier):
	// recovery must invalidate stale policy evidence without discarding unrelated crash diagnostics.
	for _, tc := range []struct {
		name      string
		preCmd    string
		waitLines int
	}{
		{
			name:      "stderr_consumed_before_recovery",
			preCmd:    `echo "real crash cause" >&2`,
			waitLines: 1,
		},
		{
			name:      "mixed_policy_and_diagnostic_before_recovery",
			preCmd:    `echo "Request violates our usage policy" >&2; echo "real crash cause" >&2`,
			waitLines: 2,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gate := filepath.Join(t.TempDir(), "stderr-consumed")
			script := fmt.Sprintf("%s\nwhile [ ! -f %q ]; do sleep 0.01; done\necho MSG\nexit 1", tc.preCmd, gate)
			res := Run(context.Background(), RunParams{
				TaskID:      "task_" + tc.name,
				DispatchID:  "disp_" + tc.name,
				ArtifactDir: t.TempDir(),
				WorkDir:     t.TempDir(),
				Driver:      stubDriver{script: script},
				WallTimeout: 10 * time.Second,
				IdleTimeout: 10 * time.Second,
				OnStderrLine: func(n int) {
					if n == tc.waitLines {
						_ = os.WriteFile(gate, nil, 0o600)
					}
				},
			})
			kind, retry := protocol.ClassifyFailure(res.ExecStatus, "codex", res.ErrorMessage)
			if res.ExecStatus != protocol.ExecCrashed || res.ErrorMessage != "real crash cause" ||
				kind != protocol.FailureProcessCrashed || retry == nil || !*retry {
				t.Fatalf("expected real crash cause preserved across recovery, got status=%s kind=%s retry=%v err=%q",
					res.ExecStatus, kind, retry, res.ErrorMessage)
			}
		})
	}

	t.Run("late_classification_across_recovery_boundary", func(t *testing.T) {
		b := byteTailBuffer{max: maxStderrTailBytes}
		var line stderrLine
		line.appendChunk(&b, []byte("Request violates our usage policy "+strings.Repeat("x", 10*1024)+"\n"))
		b.ClearPolicyEvidence()
		line.finish(&b, false)
		if tail, _, policy := b.Snapshot(); policy || protocol.IsSafetyPolicyRejection(tail) {
			t.Fatalf("late classification restored stale policy evidence: policy=%v tail=%q", policy, tail)
		}

		line.appendChunk(&b, []byte("prefix "))
		b.ClearPolicyEvidence()
		line.appendChunk(&b, []byte("Request violates our usage policy\n"))
		line.finish(&b, false)
		if tail, _, policy := b.Snapshot(); policy || protocol.IsSafetyPolicyRejection(tail) {
			t.Fatalf("mid-line split across recovery restored policy evidence: policy=%v tail=%q", policy, tail)
		}

		line.appendChunk(&b, []byte("  safety policy rejected: fresh\n"))
		line.finish(&b, false)
		if _, _, policy := b.Snapshot(); !policy {
			t.Fatal("expected post-recovery policy line to record safetyPolicy=true")
		}
	})

	// Wait for a ~900 KiB policy line to hit raw.stderr.log,
	// emit a recovery message, then emit 12 short diagnostic lines and exit 1.
	t.Run("large_policy_line_race_on_raw_stderr_boundary", func(t *testing.T) {
		artDir := t.TempDir()
		syncDir := t.TempDir()
		recoveredGate := filepath.Join(syncDir, "recovered")
		crashGate := filepath.Join(syncDir, "crash")
		const bigBytes = 900 * 1024
		script := fmt.Sprintf(`python3 -c 'import sys; sys.stderr.write("Request violates our usage policy " + "x"*%d + "\n"); sys.stderr.flush()'
while [ ! -f %q ]; do sleep 0.005; done
echo MSG
while [ ! -f %q ]; do sleep 0.005; done
i=1; while [ $i -le 12 ]; do echo "diag line $i" >&2; i=$((i+1)); done
exit 1`, bigBytes, recoveredGate, crashGate)

		rawStderrPath := filepath.Join(artDir, "raw.stderr.log")
		stopWatch := make(chan struct{})
		watchDone := make(chan struct{})
		go func() {
			defer close(watchDone)
			for {
				if info, err := os.Stat(rawStderrPath); err == nil && info.Size() >= bigBytes {
					_ = os.WriteFile(recoveredGate, nil, 0o600)
					return
				}
				select {
				case <-stopWatch:
					return
				case <-time.After(2 * time.Millisecond):
				}
			}
		}()

		res := Run(context.Background(), RunParams{
			TaskID:      "task_large_policy_race",
			DispatchID:  "disp_large_policy_race",
			ArtifactDir: artDir,
			WorkDir:     t.TempDir(),
			Driver:      stubDriver{script: script},
			WallTimeout: 10 * time.Second,
			IdleTimeout: 10 * time.Second,
			OnEvent: func(ev protocol.NormalizedEvent) {
				if ev.Kind == protocol.EventMessage {
					_ = os.WriteFile(crashGate, nil, 0o600)
				}
			},
		})
		close(stopWatch)
		<-watchDone

		kind, retry := protocol.ClassifyFailure(res.ExecStatus, "codex", res.ErrorMessage)
		if res.ExecStatus != protocol.ExecCrashed || kind != protocol.FailureProcessCrashed || retry == nil || !*retry {
			t.Fatalf("expected process_crashed (retryable=true) after 900 KiB policy line + recovery, got status=%s kind=%s retry=%v err=%q",
				res.ExecStatus, kind, retry, res.ErrorMessage)
		}
		if strings.Contains(res.ErrorMessage, "violates our usage policy") {
			t.Fatalf("stale policy phrase leaked into post-recovery error: %q", res.ErrorMessage)
		}
		if !strings.Contains(res.ErrorMessage, "diag line 12") {
			t.Fatalf("expected post-recovery diagnostic tail preserved, got %q", res.ErrorMessage)
		}
	})
}

func TestOversizedNormalizedTerminalErrorPreservesFailure(t *testing.T) {
	// A raw stdout line under 16 MiB can expand past MaxNormalizedEventBytes (20 MiB)
	// when encoding escapes U+2028 (3 bytes -> 6 bytes). A root turn.failed event
	// must still preserve crashed/safety_policy semantics even when followed by a
	// normal message, turn.completed, and exit 0, without persisting or publishing
	// the oversized event.
	dir := t.TempDir()
	script := filepath.Join(dir, "fake-codex")
	body := `#!/bin/sh
cat >/dev/null
python3 - <<'PY'
import sys
# 3,495,254 raw U+2028 bytes = 10,485,762 bytes (< 16 MiB raw), expands to > 20 MiB in Go JSON.
# Leading non-space prevents TrimSpace from collapsing the prefix before boundErrorDiag runs.
msg = "x" + ("\u2028" * 3495254) + " Request violates our usage policy"
sys.stdout.buffer.write(b'{"type":"turn.failed","error":{"message":"' + msg.encode("utf-8") + b'"}}\n')
sys.stdout.buffer.write(b'{"type":"item.completed","item":{"id":"m1","type":"agent_message","text":"recovered text"}}\n')
sys.stdout.buffer.write(b'{"type":"turn.completed"}\n')
sys.stdout.buffer.flush()
PY
exit 0
`
	if err := os.WriteFile(script, []byte(body), 0o700); err != nil {
		t.Fatal(err)
	}
	artDir := t.TempDir()
	var liveSeqs []int64
	res := Run(context.Background(), RunParams{
		TaskID:           "task_oversized_err",
		DispatchID:       "disp_oversized_err",
		ArtifactDir:      artDir,
		WorkDir:          dir,
		Driver:           driver.CodexDriver{Binary: script},
		LaunchSpec:       driver.LaunchSpec{WorkDir: dir, Sandbox: protocol.SandboxReadonly},
		WallTimeout:      20 * time.Second,
		IdleTimeout:      20 * time.Second,
		pipeDrainTimeout: 10 * time.Second,
		OnEvent: func(ev protocol.NormalizedEvent) {
			liveSeqs = append(liveSeqs, ev.Seq)
		},
	})
	kind, retry := protocol.ClassifyFailure(res.ExecStatus, "codex", res.ErrorMessage)
	if res.ExecStatus != protocol.ExecCrashed || kind != protocol.FailureSafetyPolicy || retry == nil || *retry {
		t.Fatalf("expected crashed/safety_policy (retryable=false), got status=%s kind=%s retry=%v err=%q",
			res.ExecStatus, kind, retry, res.ErrorMessage)
	}
	if len(res.ErrorMessage) > MaxSummaryBytes || !strings.HasPrefix(res.ErrorMessage, protocol.SafetyPolicyRejectedPrefix) {
		t.Fatalf("expected bounded ErrorMessage <= %d with safety policy prefix, got len=%d err=%q",
			MaxSummaryBytes, len(res.ErrorMessage), res.ErrorMessage)
	}
	if !res.SkippedOversizedStdout || res.TurnCompleted {
		t.Fatalf("expected SkippedOversizedStdout=true and TurnCompleted=false, got skipped=%v turnCompleted=%v",
			res.SkippedOversizedStdout, res.TurnCompleted)
	}
	// Skipped oversized event must not burn seq=1 or be persisted to events.ndjson.
	if len(liveSeqs) != 2 || liveSeqs[0] != 1 || liveSeqs[1] != 2 {
		t.Fatalf("expected subsequent persisted events [1 2], got %v", liveSeqs)
	}
	rawEvents, err := os.ReadFile(filepath.Join(artDir, "events.ndjson"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(rawEvents), "violates our usage policy") {
		t.Fatal("oversized normalized error event must not be written to events.ndjson")
	}
}

func TestBuildWorkerPromptContract(t *testing.T) {
	got := BuildWorkerPrompt("task_1", "disp_1", 0, 2, "", "Check auth flow", false)
	for _, want := range []string{
		"[Forkeep Worker Context]",
		"Task ID: task_1 | Dispatch ID: disp_1 | Nesting Depth: 0/2",
		"Do NOT spawn sub-workers via forkeep",
		"background/async subagents",
		"OUTCOME: done | findings_reported | blocked",
		"=== TASK BRIEF ===\nCheck auth flow\n",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("BuildWorkerPrompt missing %q in:\n%s", want, got)
		}
	}
}

func TestRunOnActivityThrottlingAndRawStreams(t *testing.T) {
	t.Parallel()

	run := func(script string, nowUnix func() int64, onLine func(workDir, line string)) []int64 {
		t.Helper()
		artDir, workDir := t.TempDir(), t.TempDir()
		var mu sync.Mutex
		var reported []int64
		res := Run(context.Background(), RunParams{
			ArtifactDir: artDir, WorkDir: workDir, WallTimeout: 5 * time.Second,
			nowUnix: nowUnix,
			OnActivity: func(ts int64) {
				mu.Lock()
				reported = append(reported, ts)
				mu.Unlock()
			},
			Driver: stubDriver{script: script, parse: func(line []byte) []protocol.NormalizedEvent {
				if onLine != nil {
					onLine(workDir, string(line))
				}
				return nil
			}},
		})
		if res.ExecStatus != protocol.ExecCompleted || !res.HasStarted {
			t.Fatalf("expected clean exit, got %+v", res)
		}
		if data, err := os.ReadFile(filepath.Join(artDir, "events.ndjson")); err != nil || len(data) != 0 {
			t.Fatalf("expected empty events.ndjson, got %q (err=%v)", data, err)
		}
		return reported
	}
	release := func(workDir, line string) {
		if err := os.WriteFile(filepath.Join(workDir, line), nil, 0o600); err != nil {
			t.Errorf("release %s: %v", line, err)
		}
	}

	if got := run("exit 0", func() int64 { return 500 }, nil); len(got) != 0 {
		t.Fatalf("silent exit reported activity: %v", got)
	}

	// Each read samples the clock before parsing advances it for the next read.
	var clock atomic.Int64
	next := map[string]int64{"raw0": 500, "raw1": 500, "raw2": 499, "raw3": 501, "raw4": 502}
	got := run(`
for line in raw0 raw1 raw2 raw3 raw4; do
    echo "$line"
    while [ ! -f "$line" ]; do sleep 0.01; done
done
echo err1 >&2
`, clock.Load, func(workDir, line string) {
		clock.Store(next[line])
		release(workDir, line)
	})
	if !slices.Equal(got, []int64{500, 501, 502}) {
		t.Fatalf("OnActivity timestamps = %v, want [500 501 502]", got)
	}

	startSec := time.Now().Unix()
	got = run(`
echo tick1
while [ ! -f tick1 ]; do sleep 0.01; done
echo tick2
`, nil, func(workDir, line string) {
		if line != "tick1" {
			return
		}
		firstSec := time.Now().Unix()
		for time.Now().Unix() <= firstSec {
			delay := time.Second - time.Duration(time.Now().Nanosecond())
			time.Sleep(min(delay+20*time.Millisecond, 1050*time.Millisecond))
		}
		release(workDir, line)
	})
	endSec := time.Now().Unix()
	if len(got) != 2 || got[1] <= got[0] || got[0] < startSec || got[1] > endSec {
		t.Fatalf("OnActivity timestamps = %v, want two increasing Unix seconds in [%d, %d]", got, startSec, endSec)
	}
}
