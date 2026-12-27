package supervisor

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/QuakeWang/forkeep/internal/driver"
	"github.com/QuakeWang/forkeep/internal/protocol"
	"github.com/QuakeWang/forkeep/internal/workspace"
)

const (
	MaxSummaryBytes      = 4096
	DefaultTeardownGrace = 30 * time.Second
)

type RunParams struct {
	TaskID             string
	DispatchID         string
	Depth              int
	SocketPath         string
	DataDir            string
	ArtifactDir        string
	WorkDir            string
	Driver             driver.Driver
	LaunchSpec         driver.LaunchSpec
	WallTimeout        time.Duration
	IdleTimeout        time.Duration
	IdleWarnAfter      time.Duration
	DisableIdleTimeout bool
	TeardownGrace      time.Duration
	OnStarted          func(pid, pgid int)
	OnSessionBound     func(sessionID string)
	OnEvent            func(ev protocol.NormalizedEvent)

	// LogWriter receives supervisor lifecycle logs, including the exit summary, and defaults to os.Stderr.
	// Callers sharing a writer across concurrent Run calls must ensure it is safe for concurrent use.
	LogWriter io.Writer
}

type RunResult struct {
	ExecStatus             protocol.ExecStatus
	ExitCode               int
	HasExitCode            bool
	LastMessage            string
	ErrorMessage           string
	Usage                  *protocol.TokenUsage
	SkippedOversizedStdout bool
}

// BuildWorkerPrompt wraps the user brief with a compact, unambiguous preamble so workers know their identity and report contract.
func BuildWorkerPrompt(taskID, dispatchID string, depth, maxDepth int, deltaNotice, body string, isFollowup bool) string {
	var b strings.Builder
	if isFollowup {
		b.WriteString("Please carry out this follow-up instruction from your Forkeep coordinator.\n")
	} else {
		b.WriteString("Please carry out the engineering task below assigned by your Forkeep coordinator.\n")
	}
	fmt.Fprintf(&b, "[Forkeep Worker Context]\n")
	fmt.Fprintf(&b, "- Task ID: %s | Dispatch ID: %s | Nesting Depth: %d/%d\n", taskID, dispatchID, depth, maxDepth)
	b.WriteString("- Role: Direct Executor. Do NOT spawn sub-workers via forkeep unless the brief explicitly asks.\n")
	b.WriteString("- Ambiguity Rule: Do NOT guess on ambiguous requirements. If blocked by a missing decision, stop and end your message with:\n")
	b.WriteString("  OUTCOME: needs_clarification\n  QUESTION: <concise question for coordinator>\n")
	b.WriteString("- Completion Rule: Put your complete findings/summary and verification results directly in your final response (responses over 4 KiB are automatically archived in full by Forkeep; avoid writing stray /tmp report files unless asked) and end with a final line:\n")
	b.WriteString("  OUTCOME: done | findings_reported | blocked\n")
	b.WriteString("  A failing test or bug found during review/investigation is a valid result to report (findings_reported or done with evidence), not blocked, unless it prevents you from finishing.\n\n")
	if strings.TrimSpace(deltaNotice) != "" {
		b.WriteString(deltaNotice)
		b.WriteByte('\n')
	}
	b.WriteString("=== TASK BRIEF ===\n")
	b.WriteString(strings.TrimSpace(body))
	b.WriteByte('\n')
	return b.String()
}

func Run(ctx context.Context, p RunParams) RunResult {
	return runWithAwakeClock(ctx, p, nil)
}

func runWithAwakeClock(ctx context.Context, p RunParams, awakeSince func() time.Duration) (result RunResult) {
	startedAt := time.Now()
	if awakeSince == nil {
		// Keep the monotonic reading so system sleep does not count as idle time.
		awakeSince = func() time.Duration { return max(0, time.Since(startedAt)) }
	}
	logW := p.LogWriter
	if logW == nil {
		logW = os.Stderr
	}
	agentID := p.Driver.ID()
	var stderrLineCount int
	logExit := func() {
		exitCode := "none"
		if result.HasExitCode {
			exitCode = strconv.Itoa(result.ExitCode)
		}
		exitedAt := time.Now()
		fmt.Fprintf(logW, "%s [supervisor] exit dispatch=%s agent=%s status=%s exit_code=%s duration_ms=%d stderr_lines=%d\n",
			exitedAt.UTC().Format(time.RFC3339), p.DispatchID, agentID, result.ExecStatus, exitCode, max(0, exitedAt.Sub(startedAt).Milliseconds()), stderrLineCount)
	}
	defer logExit()

	if err := os.MkdirAll(p.ArtifactDir, 0o700); err != nil {
		return RunResult{ExecStatus: protocol.ExecStartFailed, ErrorMessage: fmt.Sprintf("create artifact dir: %v", err)}
	}
	cmdSpec, err := p.Driver.BuildCommand(p.LaunchSpec)
	if err != nil {
		return RunResult{ExecStatus: protocol.ExecStartFailed, ErrorMessage: err.Error()}
	}
	binPath, err := exec.LookPath(cmdSpec.Binary)
	if err != nil {
		return RunResult{ExecStatus: protocol.ExecStartFailed, ErrorMessage: fmt.Sprintf("binary %q not found: %v", cmdSpec.Binary, err)}
	}

	_ = os.WriteFile(filepath.Join(p.ArtifactDir, "prompt.txt"), []byte(p.LaunchSpec.Prompt), 0o600)

	cmd := exec.Command(binPath, cmdSpec.Args...)
	cmd.Dir = p.WorkDir
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Env = buildWorkerEnv(p, cmdSpec)

	var stdinPipe io.WriteCloser
	if cmdSpec.Stdin != "" {
		stdinPipe, err = cmd.StdinPipe()
		if err != nil {
			return RunResult{ExecStatus: protocol.ExecStartFailed, ErrorMessage: err.Error()}
		}
	}
	// Use explicit OS pipes so cmd.Wait() can return as soon as the worker leader exits
	// without closing read ends prematurely or deadlocking on stray children inheriting stdio.
	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		return RunResult{ExecStatus: protocol.ExecStartFailed, ErrorMessage: err.Error()}
	}
	defer stdoutR.Close()
	stderrR, stderrW, err := os.Pipe()
	if err != nil {
		_ = stdoutW.Close()
		return RunResult{ExecStatus: protocol.ExecStartFailed, ErrorMessage: err.Error()}
	}
	defer stderrR.Close()
	cmd.Stdout = stdoutW
	cmd.Stderr = stderrW
	closeWritePipes := func() {
		_ = stdoutW.Close()
		_ = stderrW.Close()
	}

	rawStdoutFile, err := os.OpenFile(filepath.Join(p.ArtifactDir, "raw.stdout.log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		closeWritePipes()
		return RunResult{ExecStatus: protocol.ExecStartFailed, ErrorMessage: err.Error()}
	}
	defer rawStdoutFile.Close()

	rawStderrFile, err := os.OpenFile(filepath.Join(p.ArtifactDir, "raw.stderr.log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		closeWritePipes()
		return RunResult{ExecStatus: protocol.ExecStartFailed, ErrorMessage: err.Error()}
	}
	defer rawStderrFile.Close()

	eventsFile, err := os.OpenFile(filepath.Join(p.ArtifactDir, "events.ndjson"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		closeWritePipes()
		return RunResult{ExecStatus: protocol.ExecStartFailed, ErrorMessage: err.Error()}
	}
	defer eventsFile.Close()

	if ctx.Err() != nil {
		closeWritePipes()
		return RunResult{ExecStatus: protocol.ExecStopped, ErrorMessage: "stopped"}
	}
	disableMCP := p.LaunchSpec.MCPPolicy != nil
	disabledMCPCount := 0
	if disableMCP {
		disabledMCPCount = len(p.LaunchSpec.MCPPolicy.DisabledServers)
	}
	wall, idle := p.WallTimeout, p.IdleTimeout
	if wall <= 0 {
		wall = 40 * time.Minute
	}
	if p.DisableIdleTimeout {
		idle = 0
	} else if idle <= 0 {
		idle = 5 * time.Minute
	}
	fmt.Fprintf(logW, "%s [supervisor] launch dispatch=%s agent=%s binary=%s sandbox=%s writable_dirs=%d disable_mcp=%t disabled_mcp_count=%d wall_timeout_sec=%d idle_timeout_sec=%d\n",
		time.Now().UTC().Format(time.RFC3339), p.DispatchID, agentID, binPath, p.LaunchSpec.Sandbox, len(p.LaunchSpec.WritableDirs), disableMCP, disabledMCPCount, wall/time.Second, idle/time.Second)
	if err := cmd.Start(); err != nil {
		closeWritePipes()
		return RunResult{ExecStatus: protocol.ExecStartFailed, ErrorMessage: fmt.Sprintf("start %s: %v", binPath, err)}
	}
	closeWritePipes()

	pid := cmd.Process.Pid
	pgid := pid
	if pg, gerr := syscall.Getpgid(pid); gerr == nil && pg > 0 {
		pgid = pg
	}
	if p.OnStarted != nil {
		p.OnStarted(pid, pgid)
	}

	if stdinPipe != nil {
		go func() {
			_, _ = io.WriteString(stdinPipe, cmdSpec.Stdin)
			_ = stdinPipe.Close()
		}()
	}

	var (
		seq                    int64
		lastMsg                string
		lastErr                string
		fallbackErr            string
		terminalErr            bool
		hardTerminalErr        bool
		skippedOversizedStdout bool
		oversizedAfterLastMsg  bool
		boundSession           string
		totalUsage             protocol.TokenUsage
		hasUsage               bool
		lastActivityAwakeNs    atomic.Int64
		activeToolCount        atomic.Int32
		turnCompleted          atomic.Bool
		teardownKilled         atomic.Bool
		timedOutKind           string
	)
	recordActivity := func() { storeMaxInt64(&lastActivityAwakeNs, int64(awakeSince())) }
	recordActivity()
	turnDoneCh := make(chan struct{})
	var turnDoneOnce sync.Once

	// Only the stdout reader mutates activeTools. Publish a fresh idle window
	// before the watchdog can observe the last tool leaving.
	activeTools := make(map[string]struct{})
	publishToolCount := func() {
		if len(activeTools) == 0 {
			recordActivity()
		}
		activeToolCount.Store(int32(len(activeTools)))
	}
	providerFailureKind := func(msg string) protocol.FailureKind {
		kind, _ := protocol.ClassifyFailure(protocol.ExecCrashed, agentID, msg)
		return kind
	}
	isClassified := func(msg string) bool {
		kind := providerFailureKind(msg)
		return kind == protocol.FailureSafetyPolicy || kind == protocol.FailurePermissionDenied
	}
	cumulativeUsage := driver.ReportsCumulativeUsage(p.Driver)
	recordEvent := func(ev protocol.NormalizedEvent) {
		seq++
		ev.Seq = seq
		if ev.Timestamp == 0 {
			ev.Timestamp = time.Now().Unix()
		}
		if ev.ProviderSessionID != "" && boundSession == "" {
			boundSession = ev.ProviderSessionID
			if p.OnSessionBound != nil {
				p.OnSessionBound(boundSession)
			}
		}
		if ev.Usage != nil {
			if cumulativeUsage {
				totalUsage = *ev.Usage
			} else {
				totalUsage.InputTokens += ev.Usage.InputTokens
				totalUsage.CachedInputTokens += ev.Usage.CachedInputTokens
				totalUsage.OutputTokens += ev.Usage.OutputTokens
				totalUsage.ReasoningOutputTokens += ev.Usage.ReasoningOutputTokens
			}
			hasUsage = true
		}
		switch ev.Kind {
		case protocol.EventToolCall:
			if ev.ToolID == "" {
				break
			}
			switch ev.ToolPhase {
			case protocol.ToolPhaseStarted:
				activeTools[ev.ToolID] = struct{}{}
				publishToolCount()
			case protocol.ToolPhaseCompleted:
				if _, ok := activeTools[ev.ToolID]; ok {
					delete(activeTools, ev.ToolID)
					publishToolCount()
				}
			}
		case protocol.EventMessage:
			if strings.TrimSpace(ev.Text) != "" {
				lastMsg = ev.Text
				oversizedAfterLastMsg = false
				if !hardTerminalErr {
					terminalErr = false
					lastErr = ""
					fallbackErr = ""
				}
			}
		case protocol.EventError:
			terminalErr = true
			if ev.TerminalError {
				hardTerminalErr = true
			} else if hardTerminalErr {
				// A later transient error cannot replace a failed turn's cause.
				break
			}
			if strings.TrimSpace(ev.Text) != "" {
				if ev.ErrorFallback {
					if fallbackErr == "" {
						fallbackErr = ev.Text
					}
				} else if ev.TerminalError && isGenericTurnFailureMessage(ev.Text) && !isClassified(ev.Text) && isClassified(lastErr) {
					// A generic failed turn can wrap an earlier classified provider error.
					break
				} else {
					lastErr = ev.Text
				}
			}
		}
		if ev.TurnCompleted && !terminalErr {
			turnCompleted.Store(true)
			turnDoneOnce.Do(func() { close(turnDoneCh) })
		}
		// raw.stdout.log already preserves every raw stdout line; avoid duplicating large payloads in events.ndjson.
		if ev.Text != "" || len(ev.Raw) > 64*1024 {
			ev.Raw = nil
		}
		var evBuf bytes.Buffer
		evEnc := json.NewEncoder(&evBuf)
		evEnc.SetEscapeHTML(false)
		if err := evEnc.Encode(ev); err == nil {
			_, _ = eventsFile.Write(evBuf.Bytes())
		}
		if p.OnEvent != nil {
			p.OnEvent(ev)
		}
	}

	// Dual timeout & parent cancellation watchdog.
	doneCh := make(chan struct{})
	watchdogDone := make(chan struct{})
	go func() {
		defer close(watchdogDone)
		wallTimer := time.NewTimer(wall)
		defer wallTimer.Stop()
		var idleTickC <-chan time.Time
		if idle > 0 {
			checkEvery := min(2*time.Second, max(50*time.Millisecond, idle/4))
			idleTick := time.NewTicker(checkEvery)
			defer idleTick.Stop()
			idleTickC = idleTick.C
		}
		idleAge := func() (time.Duration, int64) {
			now := awakeSince()
			activity := lastActivityAwakeNs.Load()
			return max(0, now-time.Duration(activity)), activity
		}
		var warnedAtAwakeNs int64 = -1

		for {
			select {
			case <-doneCh:
				return
			case <-ctx.Done():
				KillProcessGroup(pgid)
				return
			case <-turnDoneCh:
				// Protocol turn completed: disarm wall/idle timeouts and grant a bounded
				// teardown grace period for the CLI process to flush and exit cleanly.
				grace := p.TeardownGrace
				if grace <= 0 {
					grace = DefaultTeardownGrace
				}
				graceTimer := time.NewTimer(grace)
				defer graceTimer.Stop()
				select {
				case <-doneCh:
					return
				case <-ctx.Done():
					KillProcessGroup(pgid)
					return
				case <-graceTimer.C:
					teardownKilled.Store(true)
					fmt.Fprintf(logW, "%s [supervisor] teardown_grace_exceeded dispatch=%s pgid=%d grace=%s\n",
						time.Now().UTC().Format(time.RFC3339), p.DispatchID, pgid, grace)
					KillProcessGroup(pgid)
					return
				}
			case <-wallTimer.C:
				if turnCompleted.Load() {
					continue
				}
				timedOutKind = "wall"
				awakeIdle, _ := idleAge()
				ageSec := int64(awakeIdle / time.Second)
				fmt.Fprintf(logW, "%s [supervisor] timeout dispatch=%s kind=wall pgid=%d turn_completed=false last_activity_age=%ds\n",
					time.Now().UTC().Format(time.RFC3339), p.DispatchID, pgid, ageSec)
				KillProcessGroup(pgid)
				return
			case <-idleTickC:
				if turnCompleted.Load() || activeToolCount.Load() > 0 {
					continue
				}
				awakeIdle, curActivityNs := idleAge()
				if p.IdleWarnAfter > 0 && p.IdleWarnAfter < idle && awakeIdle >= p.IdleWarnAfter && warnedAtAwakeNs != curActivityNs {
					fmt.Fprintf(logW, "%s [supervisor] stall_warning dispatch=%s pgid=%d idle_age=%ds idle_timeout=%ds\n",
						time.Now().UTC().Format(time.RFC3339), p.DispatchID, pgid, awakeIdle/time.Second, idle/time.Second)
					warnedAtAwakeNs = curActivityNs
				}
				if awakeIdle >= idle {
					timedOutKind = "idle"
					ageSec := int64(awakeIdle / time.Second)
					fmt.Fprintf(logW, "%s [supervisor] timeout dispatch=%s kind=idle pgid=%d turn_completed=false last_activity_age=%ds\n",
						time.Now().UTC().Format(time.RFC3339), p.DispatchID, pgid, ageSec)
					KillProcessGroup(pgid)
					return
				}
			}
		}
	}()

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		streamLines(&activityReader{r: stdoutR, recordActivity: recordActivity}, 16*1024*1024, func(chunk []byte) {
			_, _ = rawStdoutFile.Write(chunk)
		}, func(line []byte, oversized bool) {
			if oversized {
				skippedOversizedStdout = true
				oversizedAfterLastMsg = true
				return
			}
			if len(line) == 0 {
				return
			}
			for _, ev := range p.Driver.ParseLine(line) {
				recordEvent(ev)
			}
		})
	}()

	var stderrTail []string
	go func() {
		defer wg.Done()
		streamLines(&activityReader{r: stderrR, recordActivity: recordActivity}, 1024*1024, func(chunk []byte) {
			_, _ = rawStderrFile.Write(chunk)
		}, func(line []byte, oversized bool) {
			text := string(line)
			if oversized {
				text += " ... [truncated oversized stderr line]"
			}
			stderrLineCount++
			stderrTail = append(stderrTail, text)
			if len(stderrTail) > 10 {
				stderrTail = stderrTail[len(stderrTail)-10:]
			}
		})
	}()

	pipesDone := make(chan struct{})
	go func() {
		wg.Wait()
		close(pipesDone)
	}()

	waitErr := cmd.Wait()
	close(doneCh)
	<-watchdogDone
	// Allow pipes to drain normally; if a stray child inherited stdio or outlived the leader, reap the PGID.
	select {
	case <-pipesDone:
		if !ProcessGroupGone(pgid) {
			KillProcessGroup(pgid)
		}
	case <-time.After(200 * time.Millisecond):
		if !ProcessGroupGone(pgid) {
			KillProcessGroup(pgid)
		}
		select {
		case <-pipesDone:
		case <-time.After(time.Second):
			_ = stdoutR.Close()
			_ = stderrR.Close()
			<-pipesDone
		}
	}

	finalMsg := strings.TrimSpace(lastMsg)
	if oversizedAfterLastMsg {
		// An oversized (>16 MiB) stdout line arrived after the last parsed message, so lastMsg may be stale.
		finalMsg = ""
	}
	result = RunResult{
		ExecStatus:             protocol.ExecCompleted,
		HasExitCode:            true,
		LastMessage:            finalMsg,
		ErrorMessage:           TruncateSummary(lastErr),
		SkippedOversizedStdout: skippedOversizedStdout,
	}
	if hasUsage {
		u := totalUsage
		result.Usage = &u
	}
	if result.LastMessage != "" {
		_ = os.WriteFile(filepath.Join(p.ArtifactDir, "final_message.md"), []byte(result.LastMessage), 0o600)
	}
	if waitErr != nil {
		var exitErr *exec.ExitError
		result.HasExitCode = errors.As(waitErr, &exitErr)
		if result.HasExitCode {
			result.ExitCode = exitErr.ExitCode()
		}
	}
	stderrJoined := strings.Join(stderrTail, "\n")
	settledClean := turnCompleted.Load() && result.LastMessage != "" && !terminalErr
	switch {
	case ctx.Err() != nil:
		result.ExecStatus = protocol.ExecStopped
		result.ErrorMessage = "stopped"
	case teardownKilled.Load():
		if settledClean {
			result.ExecStatus = protocol.ExecCompleted
			result.ErrorMessage = "process terminated after teardown grace period following completed turn"
		} else if terminalErr {
			result.ExecStatus = protocol.ExecTimedOut
			result.ErrorMessage = formatTimeoutWithError("worker exceeded teardown grace period", lastErr, fallbackErr, stderrJoined)
		} else {
			result.ExecStatus = protocol.ExecTimedOut
			result.ErrorMessage = "worker exceeded teardown grace period without final message"
		}
	case timedOutKind != "":
		if settledClean {
			result.ExecStatus = protocol.ExecCompleted
			result.ErrorMessage = fmt.Sprintf("completed turn preserved after %s timeout during exit teardown", timedOutKind)
		} else if terminalErr {
			result.ExecStatus = protocol.ExecTimedOut
			result.ErrorMessage = formatTimeoutWithError(fmt.Sprintf("worker exceeded %s timeout", timedOutKind), lastErr, fallbackErr, stderrJoined)
		} else {
			result.ExecStatus = protocol.ExecTimedOut
			result.ErrorMessage = fmt.Sprintf("worker exceeded %s timeout", timedOutKind)
		}
	case waitErr != nil:
		result.ExecStatus = protocol.ExecCrashed
		if result.ErrorMessage == "" {
			result.ErrorMessage = truncateStderr(stderrJoined)
		}
		if result.ErrorMessage == "" {
			result.ErrorMessage = TruncateSummary(fallbackErr)
		}
		if result.ErrorMessage == "" {
			result.ErrorMessage = TruncateSummary(waitErr.Error())
		}
	case terminalErr:
		result.ExecStatus = protocol.ExecCrashed
		if result.ErrorMessage == "" {
			result.ErrorMessage = truncateStderr(stderrJoined)
		}
		if result.ErrorMessage == "" {
			result.ErrorMessage = TruncateSummary(fallbackErr)
		}
		if result.ErrorMessage == "" {
			result.ErrorMessage = "provider reported an error event"
		}
	default:
		if result.LastMessage == "" && result.ErrorMessage == "" && len(stderrTail) > 0 {
			result.ErrorMessage = truncateStderr(stderrJoined)
		}
	}
	rawErr := strings.TrimSpace(lastErr)
	if rawErr == "" {
		rawErr = strings.TrimSpace(stderrJoined)
	}
	if rawErr == "" {
		rawErr = strings.TrimSpace(fallbackErr)
	}
	// Truncation can remove the only policy phrase used to classify stored failures.
	if (result.ExecStatus == protocol.ExecCrashed || (result.ExecStatus == protocol.ExecTimedOut && terminalErr)) &&
		providerFailureKind(rawErr) == protocol.FailureSafetyPolicy && !protocol.IsSafetyPolicyRejection(result.ErrorMessage) {
		msg := protocol.SafetyPolicyRejectedPrefix + " " + result.ErrorMessage
		result.ErrorMessage = truncateAtLimit(msg, summaryTruncationNotice, MaxSummaryBytes-len(summaryTruncationNotice))
	}
	return result
}

// Concurrent pipe reads and tool completions can publish timestamps out of order.
func storeMaxInt64(dst *atomic.Int64, value int64) {
	for old := dst.Load(); old < value; old = dst.Load() {
		if dst.CompareAndSwap(old, value) {
			return
		}
	}
}

type activityReader struct {
	r              io.Reader
	recordActivity func()
}

func (a *activityReader) Read(p []byte) (int, error) {
	n, err := a.r.Read(p)
	if n > 0 && a.recordActivity != nil {
		a.recordActivity()
	}
	return n, err
}

// streamLines drains r until EOF so oversized lines never block a child's stdio pipe.
// Raw chunks are forwarded verbatim; buffered line slices are capped at maxLineBytes.
func streamLines(r io.Reader, maxLineBytes int, onRaw func([]byte), onLine func(line []byte, oversized bool)) {
	br := bufio.NewReaderSize(r, 64*1024)
	var buf []byte
	oversized := false
	flush := func() {
		if len(buf) == 0 && !oversized {
			return
		}
		line := bytes.TrimRight(buf, "\r\n")
		onLine(append([]byte(nil), line...), oversized)
		buf = buf[:0]
		oversized = false
	}
	for {
		frag, err := br.ReadSlice('\n')
		if len(frag) > 0 {
			onRaw(frag)
			if !oversized {
				if len(buf)+len(frag) > maxLineBytes {
					rem := maxLineBytes - len(buf)
					if rem > 0 {
						buf = append(buf, frag[:rem]...)
					}
					oversized = true
				} else {
					buf = append(buf, frag...)
				}
			}
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if err == nil {
			flush()
			continue
		}
		flush()
		return
	}
}

func buildWorkerEnv(p RunParams, cmdSpec driver.CommandSpec) []string {
	var env []string
	parent := driver.SanitizeParentEnv(os.Environ())
	for _, kv := range workspace.SanitizeGitEnv(append(parent, cmdSpec.Env...)) {
		if strings.HasPrefix(kv, "FORKEEP_DISPATCH_ID=") ||
			strings.HasPrefix(kv, "FORKEEP_TASK_ID=") ||
			strings.HasPrefix(kv, "FORKEEP_DEPTH=") ||
			strings.HasPrefix(kv, "FORKEEP_SOCK=") ||
			strings.HasPrefix(kv, "FORKEEP_HOME=") {
			continue
		}
		env = append(env, kv)
	}
	return append(env,
		"FORKEEP_TASK_ID="+p.TaskID,
		"FORKEEP_DISPATCH_ID="+p.DispatchID,
		"FORKEEP_DEPTH="+strconv.Itoa(p.Depth),
		"FORKEEP_SOCK="+p.SocketPath,
		"FORKEEP_HOME="+p.DataDir,
	)
}

// KillProcess terminates a dispatch's process group (or PID fallback when PGID is absent)
// and confirms both PID and PGID are gone.
func KillProcess(pid, pgid int) bool {
	if pgid > 0 {
		return KillProcessGroup(pgid) && !IsProcessAlive(pid)
	}
	if pid <= 0 {
		return true
	}
	return killTarget(pid, func() bool { return !IsProcessAlive(pid) })
}

func ProcessGone(pid, pgid int) bool {
	return !IsProcessAlive(pid) && ProcessGroupGone(pgid)
}

// KillProcessGroup sends SIGTERM to -pgid, waits up to 5s, then escalates to SIGKILL.
func KillProcessGroup(pgid int) bool {
	if pgid <= 0 {
		return true
	}
	return killTarget(-pgid, func() bool { return ProcessGroupGone(pgid) })
}

func killTarget(target int, gone func() bool) bool {
	if err := syscall.Kill(target, syscall.SIGTERM); err != nil && errors.Is(err, syscall.ESRCH) {
		return true
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if gone() {
			return true
		}
		time.Sleep(100 * time.Millisecond)
	}
	_ = syscall.Kill(target, syscall.SIGKILL)
	time.Sleep(150 * time.Millisecond)
	return gone()
}

func ProcessGroupGone(pgid int) bool {
	return pgid <= 0 || errors.Is(syscall.Kill(-pgid, 0), syscall.ESRCH)
}

func IsProcessAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := syscall.Kill(pid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}

const (
	summaryTruncationNotice = "\n... [truncated at 4 KiB; see final_message_path or `forkeep logs` for full output]"
	stderrTruncationNotice  = "\n... [truncated at 4 KiB; see raw.stderr.log in artifact_dir for full stderr]"
)

func isGenericTurnFailureMessage(msg string) bool {
	switch strings.ToLower(strings.TrimSpace(strings.TrimRight(strings.TrimSpace(msg), ".!"))) {
	case "unknown error", "turn failed", "turn.failed", "request failed", "error":
		return true
	default:
		return false
	}
}

func formatTimeoutWithError(prefix, lastErr, fallbackErr, stderrJoined string) string {
	if msg := strings.TrimSpace(lastErr); msg != "" {
		return TruncateSummary(fmt.Sprintf("%s after provider error: %s", prefix, msg))
	}
	if msg := strings.TrimSpace(stderrJoined); msg != "" {
		return truncateStderr(fmt.Sprintf("%s after provider error: %s", prefix, msg))
	}
	if msg := strings.TrimSpace(fallbackErr); msg != "" {
		return TruncateSummary(fmt.Sprintf("%s after provider error: %s", prefix, msg))
	}
	return prefix + " after provider error"
}

func TruncateSummary(s string) string {
	return truncateAtLimit(s, summaryTruncationNotice, MaxSummaryBytes)
}

func truncateStderr(s string) string {
	return truncateAtLimit(s, stderrTruncationNotice, MaxSummaryBytes)
}

func truncateAtLimit(s, notice string, limit int) string {
	s = strings.TrimSpace(s)
	if len(s) <= limit {
		return s
	}
	cut := limit
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut] + notice
}

// ParseWorkerFooter extracts optional OUTCOME / QUESTION lines and returns the untruncated summary.
func ParseWorkerFooter(msg string) (protocol.WorkOutcome, string, string) {
	var outcome protocol.WorkOutcome
	var question string
	lines := strings.Split(strings.TrimSpace(msg), "\n")
	end := len(lines)
	for ; end > 0; end-- {
		trimmed := strings.TrimSpace(strings.Trim(lines[end-1], "`* \r"))
		upper := strings.ToUpper(trimmed)
		if strings.HasPrefix(upper, "OUTCOME:") {
			val := strings.ToLower(strings.TrimSpace(trimmed[len("OUTCOME:"):]))
			switch protocol.WorkOutcome(val) {
			case protocol.OutcomeDone, protocol.OutcomeFindingsReported, protocol.OutcomeNeedsClarification, protocol.OutcomeBlocked:
				if outcome == "" {
					outcome = protocol.WorkOutcome(val)
				}
				continue
			}
		}
		if strings.HasPrefix(upper, "QUESTION:") {
			q := strings.TrimSpace(trimmed[len("QUESTION:"):])
			if q != "" {
				if question == "" {
					question = q
				}
				continue
			}
		}
		break
	}
	if outcome == "" {
		outcome = protocol.OutcomeDone
	}
	summary := strings.TrimSpace(strings.Join(lines[:end], "\n"))
	if summary == "" && question != "" {
		summary = question
	}
	return outcome, question, summary
}
