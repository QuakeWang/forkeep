package supervisor

import (
	"context"
	"strings"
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

func TestBuildWorkerEnvStripsGitOverrides(t *testing.T) {
	t.Setenv("GIT_DIR", "/bad/.git")
	t.Setenv("GIT_WORK_TREE", "/bad")
	t.Setenv("GIT_INDEX_FILE", "/bad/index")
	t.Setenv("GIT_COMMON_DIR", "/bad/common")
	env := buildWorkerEnv("task_1", "disp_1", 0, "/tmp/s.sock", "/tmp/home")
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
	if !utf8.ValidString(got) || !strings.Contains(got, "truncated at 4 KiB") {
		t.Fatalf("expected valid UTF-8 truncated summary, valid=%v", utf8.ValidString(got))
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

func (stubTurnDriver) ID() string                                         { return "stub" }
func (stubTurnDriver) BinaryName() string                                 { return "sh" }
func (stubTurnDriver) ProbeHealth(context.Context) protocol.HealthReport  { return protocol.HealthReport{} }
func (stubTurnDriver) ListModels(context.Context) ([]protocol.ModelInfo, error) { return nil, nil }
func (stubTurnDriver) ResumeHint(string, string) string                   { return "" }
func (d stubTurnDriver) BuildCommand(driver.LaunchSpec) (driver.CommandSpec, error) {
	return driver.CommandSpec{Binary: "sh", Args: []string{"-c", d.script}}, nil
}
func (stubTurnDriver) ParseLine(line []byte) []protocol.NormalizedEvent {
	switch string(line) {
	case "MSG":
		return []protocol.NormalizedEvent{{Kind: protocol.EventMessage, Text: "All checks passed.\nOUTCOME: done"}}
	case "TURN_DONE":
		return []protocol.NormalizedEvent{{Kind: protocol.EventTurnCompleted, TurnCompleted: true}}
	}
	return nil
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
	start := time.Now()
	resB := Run(context.Background(), RunParams{
		TaskID:        "task_b",
		DispatchID:    "disp_b",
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
