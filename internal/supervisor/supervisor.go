package supervisor

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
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
	pipeGraceTimeout   time.Duration
	pipeDrainTimeout   time.Duration
	CleanupGroup       func(int) bool
	OnStarted          func(pid, pgid int)
	OnSessionBound     func(sessionID string)
	OnEvent            func(ev protocol.NormalizedEvent)
	OnStderrLine       func(total int)
	OnStallWarning     func(total int)

	// LogWriter receives supervisor lifecycle logs, including the exit summary, and defaults to os.Stderr.
	// Callers sharing a writer across concurrent Run calls must ensure it is safe for concurrent use.
	LogWriter io.Writer
}

type RunResult struct {
	ProcessExitConfirmed   bool
	ExecStatus             protocol.ExecStatus
	ExitCode               int
	HasExitCode            bool
	ExitSignal             string
	HasStarted             bool
	LastMessage            string
	PartialMessage         string
	TurnCompleted          bool
	ErrorMessage           string
	Usage                  *protocol.TokenUsage
	ToolEditedFiles        []string
	HasFailedFileChange    bool
	SkippedOversizedStdout bool
	AwakeDurationSec       int64
	StderrLines            int
	StallWarningCount      int
	OutputIncomplete       bool
	StdinTruncated         bool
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
	var logMu sync.Mutex
	logf := func(format string, args ...any) {
		logMu.Lock()
		defer logMu.Unlock()
		_, _ = fmt.Fprintf(logW, format, args...)
	}
	warnedArtifacts := make(map[string]struct{})
	warnArtifactWrite := func(name string, err error) {
		if err == nil {
			return
		}
		logMu.Lock()
		defer logMu.Unlock()
		if _, seen := warnedArtifacts[name]; seen {
			return
		}
		warnedArtifacts[name] = struct{}{}
		_, _ = fmt.Fprintf(logW, "%s [supervisor] warning: artifact_write_failed dispatch=%s file=%s error=%q\n",
			time.Now().UTC().Format(time.RFC3339), p.DispatchID, name, err)
	}

	agentID := p.Driver.ID()
	var stderrLineCount atomic.Int64
	var stallWarningCount atomic.Int64
	logExit := func() {
		exitCode := "none"
		if result.HasExitCode {
			exitCode = strconv.Itoa(result.ExitCode)
		}
		exitedAt := time.Now()
		logf("%s [supervisor] exit dispatch=%s agent=%s status=%s exit_code=%s duration_ms=%d stderr_lines=%d\n",
			exitedAt.UTC().Format(time.RFC3339), p.DispatchID, agentID, result.ExecStatus, exitCode, max(0, exitedAt.Sub(startedAt).Milliseconds()), stderrLineCount.Load())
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

	if err := os.WriteFile(filepath.Join(p.ArtifactDir, "prompt.txt"), []byte(p.LaunchSpec.Prompt), 0o600); err != nil {
		warnArtifactWrite("prompt.txt", err)
	}

	cmd := exec.Command(binPath, cmdSpec.Args...)
	cmd.Dir = p.WorkDir
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Env = buildWorkerEnv(p, cmdSpec)

	const stdinPrefillBytes = 4096
	var stdinR, stdinW *os.File
	var stdinTruncated bool
	var stdinErr error
	closeFiles := func(files ...*os.File) {
		for _, f := range files {
			if f != nil {
				_ = f.Close()
			}
		}
	}
	if cmdSpec.Stdin != "" {
		stdinR, stdinW, err = os.Pipe()
		if err != nil {
			return RunResult{ExecStatus: protocol.ExecStartFailed, ErrorMessage: err.Error()}
		}
		cmd.Stdin = stdinR
		if len(cmdSpec.Stdin) <= stdinPrefillBytes {
			// Prefill small prompts within POSIX PIPE_BUF before starting the child so a fast-exiting
			// process cannot race ahead of an async writer goroutine and trigger spurious EPIPE.
			n, werr := io.WriteString(stdinW, cmdSpec.Stdin)
			cerr := stdinW.Close()
			stdinW = nil
			if werr == nil {
				werr = cerr
			}
			if werr != nil || n < len(cmdSpec.Stdin) {
				stdinTruncated = true
				stdinErr = cmp.Or(werr, fmt.Errorf("short stdin write (%d/%d bytes)", n, len(cmdSpec.Stdin)))
			}
		}
	}
	// Use explicit OS pipes so cmd.Wait() can return as soon as the worker leader exits
	// without closing read ends prematurely or deadlocking on stray children inheriting stdio.
	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		closeFiles(stdinR, stdinW)
		return RunResult{ExecStatus: protocol.ExecStartFailed, ErrorMessage: err.Error()}
	}
	defer stdoutR.Close()
	stderrR, stderrW, err := os.Pipe()
	if err != nil {
		closeFiles(stdinR, stdinW, stdoutW)
		return RunResult{ExecStatus: protocol.ExecStartFailed, ErrorMessage: err.Error()}
	}
	defer stderrR.Close()
	cmd.Stdout = stdoutW
	cmd.Stderr = stderrW

	rawStdoutFile, err := os.OpenFile(filepath.Join(p.ArtifactDir, "raw.stdout.log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		closeFiles(stdinR, stdinW, stdoutW, stderrW)
		return RunResult{ExecStatus: protocol.ExecStartFailed, ErrorMessage: err.Error()}
	}
	defer rawStdoutFile.Close()

	rawStderrFile, err := os.OpenFile(filepath.Join(p.ArtifactDir, "raw.stderr.log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		closeFiles(stdinR, stdinW, stdoutW, stderrW)
		return RunResult{ExecStatus: protocol.ExecStartFailed, ErrorMessage: err.Error()}
	}
	defer rawStderrFile.Close()

	eventsFile, err := os.OpenFile(filepath.Join(p.ArtifactDir, "events.ndjson"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		closeFiles(stdinR, stdinW, stdoutW, stderrW)
		return RunResult{ExecStatus: protocol.ExecStartFailed, ErrorMessage: err.Error()}
	}
	defer eventsFile.Close()

	if ctx.Err() != nil {
		closeFiles(stdinR, stdinW, stdoutW, stderrW)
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
	logf("%s [supervisor] launch dispatch=%s agent=%s binary=%s sandbox=%s writable_dirs=%d disable_mcp=%t disabled_mcp_count=%d wall_timeout_sec=%d idle_timeout_sec=%d\n",
		time.Now().UTC().Format(time.RFC3339), p.DispatchID, agentID, binPath, p.LaunchSpec.Sandbox, len(p.LaunchSpec.WritableDirs), disableMCP, disabledMCPCount, wall/time.Second, idle/time.Second)
	if err := cmd.Start(); err != nil {
		closeFiles(stdinR, stdinW, stdoutW, stderrW)
		return RunResult{ExecStatus: protocol.ExecStartFailed, ErrorMessage: fmt.Sprintf("start %s: %v", binPath, err)}
	}
	closeFiles(stdinR, stdoutW, stderrW)

	pid := cmd.Process.Pid
	pgid := pid
	if pg, gerr := syscall.Getpgid(pid); gerr == nil && pg > 0 {
		pgid = pg
	}
	if p.OnStarted != nil {
		p.OnStarted(pid, pgid)
	}

	type stdinWriteResult struct {
		written int
		total   int
		err     error
	}
	var stdinDone chan stdinWriteResult
	if stdinW != nil {
		stdinDone = make(chan stdinWriteResult, 1)
		go func() {
			n, werr := io.WriteString(stdinW, cmdSpec.Stdin)
			cerr := stdinW.Close()
			if werr == nil && cerr != nil {
				werr = cerr
			}
			stdinDone <- stdinWriteResult{written: n, total: len(cmdSpec.Stdin), err: werr}
		}()
	}

	workRoot := ""
	if p.WorkDir != "" {
		if c, cerr := workspace.CanonicalPath(p.WorkDir); cerr == nil {
			workRoot = c
		} else if abs, aerr := filepath.Abs(p.WorkDir); aerr == nil {
			workRoot = filepath.Clean(abs)
		}
	}

	var (
		seq                       int64
		finalAnswerMsg            string
		untaggedMsg               string
		partialMsg                string
		lastErr                   string
		fallbackErr               string
		terminalErr               bool
		hardTerminalErr           bool
		skippedOversizedStdout    bool
		boundSession              string
		totalUsage                protocol.TokenUsage
		hasUsage                  bool
		editedFilesSet            = make(map[string]struct{})
		editedFiles               []string
		failedEditedSet           = make(map[string]struct{})
		anonymousFailedFileChange bool
		lastActivityAwakeNs       atomic.Int64
		activeToolCount           atomic.Int32
		turnCompleted             atomic.Bool
		teardownKilled            atomic.Bool
		timedOutKind              string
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
		isChild := ev.MessageScope == protocol.MessageScopeChild
		if ev.ProviderSessionID != "" && boundSession == "" && !isChild {
			boundSession = ev.ProviderSessionID
			if p.OnSessionBound != nil {
				p.OnSessionBound(boundSession)
			}
		}
		if ev.Usage != nil && !isChild {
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
			if !isChild {
				// Any substantive root tool call after an earlier message (including an intermediate
				// final_answer or an untagged message) demotes that earlier message from being treated
				// as the turn's confirmed final answer.
				finalAnswerMsg = ""
				untaggedMsg = ""
				for _, rawPath := range ev.EditedPaths {
					if norm := normalizeEditedPath(workRoot, rawPath); norm != "" {
						delete(failedEditedSet, norm)
						if _, seen := editedFilesSet[norm]; !seen {
							editedFilesSet[norm] = struct{}{}
							editedFiles = append(editedFiles, norm)
						}
					}
				}
				for _, rawPath := range ev.FailedEditedPaths {
					if norm := normalizeEditedPath(workRoot, rawPath); norm != "" {
						failedEditedSet[norm] = struct{}{}
					}
				}
				if ev.FileChangeFailed {
					anonymousFailedFileChange = true
				}
			}
			if ev.ToolID == "" || isChild {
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
			if !isChild && strings.TrimSpace(ev.Text) != "" {
				partialMsg = ev.Text
				switch ev.MessagePhase {
				case protocol.MessagePhaseFinalAnswer:
					finalAnswerMsg = ev.Text
				case protocol.MessagePhaseCommentary:
					// Keep commentary separate from final answer candidates.
				default:
					untaggedMsg = ev.Text
				}
				if ev.MessagePhase != protocol.MessagePhaseCommentary && !hardTerminalErr {
					terminalErr = false
					lastErr = ""
					fallbackErr = ""
				}
			}
		case protocol.EventError:
			if isChild {
				break
			}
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
		if ev.TurnCompleted && !isChild && !terminalErr {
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
		if err := evEnc.Encode(ev); err != nil {
			warnArtifactWrite("events.ndjson", err)
		} else if _, err := eventsFile.Write(evBuf.Bytes()); err != nil {
			warnArtifactWrite("events.ndjson", err)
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
					logf("%s [supervisor] teardown_grace_exceeded dispatch=%s pgid=%d grace=%s\n",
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
				logf("%s [supervisor] timeout dispatch=%s kind=wall pgid=%d turn_completed=false last_activity_age=%ds\n",
					time.Now().UTC().Format(time.RFC3339), p.DispatchID, pgid, ageSec)
				KillProcessGroup(pgid)
				return
			case <-idleTickC:
				if turnCompleted.Load() || activeToolCount.Load() > 0 {
					continue
				}
				awakeIdle, curActivityNs := idleAge()
				if p.IdleWarnAfter > 0 && p.IdleWarnAfter < idle && awakeIdle >= p.IdleWarnAfter && warnedAtAwakeNs != curActivityNs {
					n := int(stallWarningCount.Add(1))
					logf("%s [supervisor] stall_warning dispatch=%s pgid=%d idle_age=%ds idle_timeout=%ds\n",
						time.Now().UTC().Format(time.RFC3339), p.DispatchID, pgid, awakeIdle/time.Second, idle/time.Second)
					if p.OnStallWarning != nil {
						p.OnStallWarning(n)
					}
					warnedAtAwakeNs = curActivityNs
				}
				if awakeIdle >= idle {
					timedOutKind = "idle"
					ageSec := int64(awakeIdle / time.Second)
					logf("%s [supervisor] timeout dispatch=%s kind=idle pgid=%d turn_completed=false last_activity_age=%ds\n",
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
			if _, err := rawStdoutFile.Write(chunk); err != nil {
				warnArtifactWrite("raw.stdout.log", err)
			}
		}, func(line []byte, oversized bool) {
			if oversized {
				skippedOversizedStdout = true
				finalAnswerMsg, untaggedMsg, partialMsg = "", "", ""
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
			if _, err := rawStderrFile.Write(chunk); err != nil {
				warnArtifactWrite("raw.stderr.log", err)
			}
		}, func(line []byte, oversized bool) {
			text := string(line)
			if oversized {
				text += " ... [truncated oversized stderr line]"
			}
			n := int(stderrLineCount.Add(1))
			if p.OnStderrLine != nil {
				p.OnStderrLine(n)
			}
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
	pipeGrace := cmp.Or(p.pipeGraceTimeout, 200*time.Millisecond)
	pipeDrain := cmp.Or(p.pipeDrainTimeout, time.Second)
	var pipesForceClosed, confirmed bool
	cleanup := p.CleanupGroup
	if cleanup == nil {
		cleanup = func(group int) bool { return ProcessGroupGone(group) || KillProcessGroup(group) }
	}
	select {
	case <-pipesDone:
		confirmed = cleanup(pgid)
	case <-time.After(pipeGrace):
		confirmed = cleanup(pgid)
		select {
		case <-pipesDone:
		case <-time.After(pipeDrain):
			pipesForceClosed = true
			_ = stdoutR.Close()
			_ = stderrR.Close()
			<-pipesDone
		}
	}

	if stdinDone != nil {
		select {
		case sr := <-stdinDone:
			if sr.err != nil || sr.written < sr.total {
				stdinTruncated = true
				stdinErr = cmp.Or(sr.err, fmt.Errorf("short stdin write (%d/%d bytes)", sr.written, sr.total))
			}
		case <-time.After(200 * time.Millisecond):
			_ = stdinW.Close()
			<-stdinDone
			stdinTruncated = true
			stdinErr = errors.New("stdin write did not finish after process exit")
		}
	}

	finalMsg := strings.TrimSpace(cmp.Or(finalAnswerMsg, untaggedMsg))
	var partialOut string
	if finalMsg == "" {
		partialOut = strings.TrimSpace(partialMsg)
	}

	cleanCompletion := turnCompleted.Load() && finalMsg != "" && !terminalErr && !pipesForceClosed
	stdinIncomplete := stdinTruncated && !cleanCompletion
	outputIncomplete := pipesForceClosed || stdinIncomplete
	awakeSec := max(int64(0), int64(awakeSince()/time.Second))
	if len(editedFiles) > 1 {
		sort.Strings(editedFiles)
	}

	result = RunResult{
		ProcessExitConfirmed:   confirmed,
		ExecStatus:             protocol.ExecCompleted,
		HasExitCode:            true,
		HasStarted:             true,
		LastMessage:            finalMsg,
		PartialMessage:         partialOut,
		TurnCompleted:          turnCompleted.Load(),
		ErrorMessage:           TruncateSummary(lastErr),
		ToolEditedFiles:        editedFiles,
		HasFailedFileChange:    len(failedEditedSet) > 0 || anonymousFailedFileChange,
		SkippedOversizedStdout: skippedOversizedStdout,
		AwakeDurationSec:       awakeSec,
		StderrLines:            int(stderrLineCount.Load()),
		StallWarningCount:      int(stallWarningCount.Load()),
		OutputIncomplete:       outputIncomplete,
		StdinTruncated:         stdinIncomplete,
	}
	if hasUsage {
		u := totalUsage
		result.Usage = &u
	}
	if archiveMsg := cmp.Or(finalMsg, partialOut); archiveMsg != "" {
		if err := os.WriteFile(filepath.Join(p.ArtifactDir, "final_message.md"), []byte(archiveMsg), 0o600); err != nil {
			warnArtifactWrite("final_message.md", err)
		}
	}
	if waitErr != nil {
		var exitErr *exec.ExitError
		result.HasExitCode = errors.As(waitErr, &exitErr)
		if result.HasExitCode {
			result.ExitCode = exitErr.ExitCode()
			if ws, ok := exitErr.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
				result.ExitSignal = formatSignal(ws.Signal())
			}
		}
	}
	stderrJoined := strings.Join(stderrTail, "\n")
	switch {
	case ctx.Err() != nil:
		result.ExecStatus = protocol.ExecStopped
		result.ErrorMessage = "stopped"
	case teardownKilled.Load():
		if cleanCompletion {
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
		if cleanCompletion {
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
		if stdinIncomplete && result.ErrorMessage == "" && stdinErr != nil {
			result.ErrorMessage = TruncateSummary(fmt.Sprintf("prompt stdin delivery incomplete: %v", stdinErr))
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

func stripDotSegments(p string) string {
	sep := string(filepath.Separator)
	leadingSlash := strings.HasPrefix(p, sep)
	parts := strings.Split(p, sep)
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		if part == "" || part == "." {
			continue
		}
		out = append(out, part)
	}
	res := strings.Join(out, sep)
	if leadingSlash {
		return sep + res
	}
	return res
}

func normalizeEditedPath(workRoot, raw string) string {
	p := stripDotSegments(strings.TrimSpace(raw))
	if p == "" {
		return ""
	}
	if workRoot == "" {
		if filepath.IsAbs(p) {
			return ""
		}
		cleaned := filepath.Clean(p)
		if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, ".."+string(filepath.Separator)) {
			return ""
		}
		return filepath.ToSlash(cleaned)
	}
	candidate := p
	if !filepath.IsAbs(candidate) {
		// Join without lexically collapsing ".." first so symlinks inside workRoot
		// pointing outside cannot escape via "..".
		candidate = strings.TrimRight(workRoot, string(filepath.Separator)) + string(filepath.Separator) + p
	}
	target, err := workspace.CanonicalPath(candidate)
	if err != nil {
		// Fail closed when workRoot exists on disk (e.g. broken symlink or ".." in missing tail).
		if _, statErr := os.Stat(workRoot); statErr == nil {
			return ""
		}
		target = filepath.Clean(candidate)
	}
	rel, err := filepath.Rel(workRoot, target)
	if err != nil || rel == "." || rel == ".." || filepath.IsAbs(rel) || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return ""
	}
	return filepath.ToSlash(rel)
}

var signalNames = map[syscall.Signal]string{
	syscall.SIGTERM: "SIGTERM", syscall.SIGKILL: "SIGKILL", syscall.SIGINT: "SIGINT",
	syscall.SIGQUIT: "SIGQUIT", syscall.SIGHUP: "SIGHUP", syscall.SIGABRT: "SIGABRT",
	syscall.SIGSEGV: "SIGSEGV", syscall.SIGPIPE: "SIGPIPE", syscall.SIGBUS: "SIGBUS",
	syscall.SIGALRM: "SIGALRM",
}

func formatSignal(sig syscall.Signal) string {
	if name, ok := signalNames[sig]; ok {
		return name
	}
	return cmp.Or(sig.String(), fmt.Sprintf("SIG(%d)", int(sig)))
}

// ParseWorkerFooterWithSource extracts optional trailing OUTCOME / QUESTION lines,
// reports whether the outcome was explicitly specified or inferred, and returns the untruncated summary.
func ParseWorkerFooterWithSource(msg string) (protocol.WorkOutcome, protocol.OutcomeSource, string, string) {
	var outcome protocol.WorkOutcome
	var source protocol.OutcomeSource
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
					source = protocol.OutcomeSourceExplicit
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
		source = protocol.OutcomeSourceInferred
	}
	summary := strings.TrimSpace(strings.Join(lines[:end], "\n"))
	if summary == "" && question != "" {
		summary = question
	}
	return outcome, source, question, summary
}

// ParseWorkerFooter extracts optional OUTCOME / QUESTION lines and returns the untruncated summary.
func ParseWorkerFooter(msg string) (protocol.WorkOutcome, string, string) {
	outcome, _, question, summary := ParseWorkerFooterWithSource(msg)
	return outcome, question, summary
}
