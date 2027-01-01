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
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/QuakeWang/forkeep/internal/driver"
	"github.com/QuakeWang/forkeep/internal/protocol"
	"github.com/QuakeWang/forkeep/internal/workspace"
)

const (
	MaxStdoutLineBytes = 16 << 20
	// Normalized JSON includes event metadata and may expand escaped text.
	MaxNormalizedEventBytes = 20 << 20
	MaxSummaryBytes         = 4096
	MaxQuestionBytes        = 1024
	maxStderrTailBytes      = 8 * 1024
	DefaultTeardownGrace    = 30 * time.Second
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
	awakeSince         func() time.Duration
	nowUnix            func() int64
	OnStarted          func(pid, pgid int)
	OnSessionBound     func(sessionID string)
	OnEvent            func(ev protocol.NormalizedEvent)
	// OnActivity reports Unix-second process I/O or tool-completion activity
	// (throttled to at most once per second; may be called concurrently and out of order).
	OnActivity     func(unixSec int64)
	OnStderrLine   func(total int)
	OnStallWarning func(total int)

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
	b.WriteString("- Role: Direct Executor. Do NOT spawn sub-workers via forkeep unless the brief explicitly asks, and do NOT end your turn waiting on background/async subagents (headless runs exit when your turn ends).\n")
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

func Run(ctx context.Context, p RunParams) (result RunResult) {
	startedAt := time.Now()
	awakeSince := p.awakeSince
	if awakeSince == nil {
		// Keep the monotonic reading so system sleep does not count as idle time.
		awakeSince = func() time.Duration { return max(0, time.Since(startedAt)) }
	}
	logW := p.LogWriter
	if logW == nil {
		logW = os.Stderr
	}
	var logMu sync.Mutex
	logLocked := func(event, format string, args ...any) {
		prefix := []any{time.Now().UTC().Format(time.RFC3339), event, p.DispatchID}
		_, _ = fmt.Fprintf(logW, "%s [supervisor] %s dispatch=%s "+format+"\n", append(prefix, args...)...)
	}
	logf := func(event, format string, args ...any) {
		logMu.Lock()
		defer logMu.Unlock()
		logLocked(event, format, args...)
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
		logLocked("warning: artifact_write_failed", "file=%s error=%q", name, err)
	}

	agentID := p.Driver.ID()
	var stderrLineCount atomic.Int64
	var stallWarningCount atomic.Int64
	defer func() {
		exitCode := "none"
		if result.HasExitCode {
			exitCode = strconv.Itoa(result.ExitCode)
		}
		logf("exit", "agent=%s status=%s exit_code=%s duration_ms=%d stderr_lines=%d",
			agentID, result.ExecStatus, exitCode, max(0, time.Since(startedAt).Milliseconds()), stderrLineCount.Load())
	}()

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
	var stdinR, stdinW, stdoutW, stderrW *os.File
	var stdinTruncated, started bool
	var stdinErr error
	closeFiles := func(files ...*os.File) {
		for _, f := range files {
			if f != nil {
				_ = f.Close()
			}
		}
	}
	defer func() {
		if !started {
			closeFiles(stdinR, stdinW, stdoutW, stderrW)
		}
	}()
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
	var stdoutR, stderrR *os.File
	stdoutR, stdoutW, err = os.Pipe()
	if err != nil {
		return RunResult{ExecStatus: protocol.ExecStartFailed, ErrorMessage: err.Error()}
	}
	defer stdoutR.Close()
	stderrR, stderrW, err = os.Pipe()
	if err != nil {
		return RunResult{ExecStatus: protocol.ExecStartFailed, ErrorMessage: err.Error()}
	}
	defer stderrR.Close()
	cmd.Stdout = stdoutW
	cmd.Stderr = stderrW

	openArtifact := func(name string) (*os.File, error) {
		return os.OpenFile(filepath.Join(p.ArtifactDir, name), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	}
	rawStdoutFile, err := openArtifact("raw.stdout.log")
	if err != nil {
		return RunResult{ExecStatus: protocol.ExecStartFailed, ErrorMessage: err.Error()}
	}
	defer rawStdoutFile.Close()
	rawStderrFile, err := openArtifact("raw.stderr.log")
	if err != nil {
		return RunResult{ExecStatus: protocol.ExecStartFailed, ErrorMessage: err.Error()}
	}
	defer rawStderrFile.Close()
	eventsFile, err := openArtifact("events.ndjson")
	if err != nil {
		return RunResult{ExecStatus: protocol.ExecStartFailed, ErrorMessage: err.Error()}
	}
	defer eventsFile.Close()
	var evBuf bytes.Buffer
	evEnc := json.NewEncoder(&evBuf)
	evEnc.SetEscapeHTML(false)

	if ctx.Err() != nil {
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
	logf("launch", "agent=%s binary=%s sandbox=%s writable_dirs=%d disable_mcp=%t disabled_mcp_count=%d wall_timeout_sec=%d idle_timeout_sec=%d",
		agentID, binPath, p.LaunchSpec.Sandbox, len(p.LaunchSpec.WritableDirs), disableMCP, disabledMCPCount, wall/time.Second, idle/time.Second)
	if err := cmd.Start(); err != nil {
		return RunResult{ExecStatus: protocol.ExecStartFailed, ErrorMessage: fmt.Sprintf("start %s: %v", binPath, err)}
	}
	started = true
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
		stderrTail                = byteTailBuffer{max: maxStderrTailBytes}
		timedOutKind              string
	)
	nowUnix := p.nowUnix
	if nowUnix == nil {
		nowUnix = func() int64 { return time.Now().Unix() }
	}
	var lastActivityReportSec atomic.Int64
	recordAwakeActivity := func() { StoreMaxInt64(&lastActivityAwakeNs, int64(awakeSince())) }
	recordActivity := func() {
		recordAwakeActivity()
		if p.OnActivity == nil {
			return
		}
		if nowSec := nowUnix(); StoreMaxInt64(&lastActivityReportSec, nowSec) {
			p.OnActivity(nowSec)
		}
	}
	recordAwakeActivity()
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
	cumulativeUsage := p.Driver.Capabilities().CumulativeUsage
	skipOversizedStdout := func() {
		skippedOversizedStdout = true
		finalAnswerMsg, untaggedMsg, partialMsg = "", "", ""
	}
	boundErrorDiag := func(msg string) string {
		if len(msg) <= MaxSummaryBytes {
			return msg
		}
		truncated := TruncateSummary(msg)
		if providerFailureKind(msg) == protocol.FailureSafetyPolicy && !protocol.IsSafetyPolicyRejection(truncated) {
			return TruncateSummary(protocol.SafetyPolicyRejectedPrefix + " " + truncated)
		}
		return truncated
	}
	recordError := func(ev protocol.NormalizedEvent, bound bool) {
		terminalErr = true
		if ev.TerminalError {
			hardTerminalErr = true
		} else if hardTerminalErr {
			// A later transient error cannot replace a failed turn's cause.
			return
		}
		if text := strings.TrimSpace(ev.Text); text != "" {
			if bound {
				text = boundErrorDiag(text)
			}
			if ev.ErrorFallback {
				if fallbackErr == "" {
					fallbackErr = text
				}
			} else if ev.TerminalError && isGenericTurnFailureMessage(text) && isClassified(lastErr) {
				// A generic failed turn can wrap an earlier classified provider error.
				return
			} else {
				lastErr = text
			}
		}
	}
	recordEvent := func(ev protocol.NormalizedEvent) {
		isChild := ev.MessageScope == protocol.MessageScopeChild
		ev.Seq = seq + 1
		if ev.Timestamp == 0 {
			ev.Timestamp = time.Now().Unix()
		}
		// raw.stdout.log already preserves every raw stdout line.
		if ev.Text != "" || len(ev.Raw) > 64*1024 {
			ev.Raw = nil
		}
		evBuf.Reset()
		encodeErr := evEnc.Encode(ev)
		// Exclude the encoder's newline. Skipped events must not advance the sequence,
		// persist to disk, or publish live, but root-level failure semantics still apply.
		if encodeErr == nil && evBuf.Len()-1 > MaxNormalizedEventBytes {
			skipOversizedStdout()
			if ev.Kind == protocol.EventError && !isChild {
				recordError(ev, true)
			}
			return
		}
		seq = ev.Seq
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
					stderrTail.ClearPolicyEvidence()
				}
			}
		case protocol.EventError:
			if isChild {
				break
			}
			recordError(ev, false)
		}
		if ev.TurnCompleted && !isChild && !terminalErr {
			turnCompleted.Store(true)
			turnDoneOnce.Do(func() { close(turnDoneCh) })
		}
		if encodeErr != nil {
			warnArtifactWrite("events.ndjson", encodeErr)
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
					logf("teardown_grace_exceeded", "pgid=%d grace=%s", pgid, grace)
					KillProcessGroup(pgid)
					return
				}
			case <-wallTimer.C:
				if turnCompleted.Load() {
					continue
				}
				timedOutKind = "wall"
				awakeIdle, _ := idleAge()
				logf("timeout", "kind=wall pgid=%d turn_completed=false last_activity_age=%ds", pgid, awakeIdle/time.Second)
				KillProcessGroup(pgid)
				return
			case <-idleTickC:
				if turnCompleted.Load() || activeToolCount.Load() > 0 {
					continue
				}
				awakeIdle, curActivityNs := idleAge()
				if p.IdleWarnAfter > 0 && p.IdleWarnAfter < idle && awakeIdle >= p.IdleWarnAfter && warnedAtAwakeNs != curActivityNs {
					n := int(stallWarningCount.Add(1))
					logf("stall_warning", "pgid=%d idle_age=%ds idle_timeout=%ds", pgid, awakeIdle/time.Second, idle/time.Second)
					if p.OnStallWarning != nil {
						p.OnStallWarning(n)
					}
					warnedAtAwakeNs = curActivityNs
				}
				if awakeIdle >= idle {
					timedOutKind = "idle"
					logf("timeout", "kind=idle pgid=%d turn_completed=false last_activity_age=%ds", pgid, awakeIdle/time.Second)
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
		streamLines(&activityReader{r: stdoutR, recordActivity: recordActivity}, MaxStdoutLineBytes, func(chunk []byte) {
			if _, err := rawStdoutFile.Write(chunk); err != nil {
				warnArtifactWrite("raw.stdout.log", err)
			}
		}, func(line []byte, oversized bool) {
			if oversized {
				skipOversizedStdout()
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

	go func() {
		defer wg.Done()
		var line stderrLine
		streamLines(&activityReader{r: stderrR, recordActivity: recordActivity}, 1024*1024, func(chunk []byte) {
			line.appendChunk(&stderrTail, chunk)
			if _, err := rawStderrFile.Write(chunk); err != nil {
				warnArtifactWrite("raw.stderr.log", err)
			}
		}, func(_ []byte, oversized bool) {
			line.finish(&stderrTail, oversized)
			n := int(stderrLineCount.Add(1))
			if p.OnStderrLine != nil {
				p.OnStderrLine(n)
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
	stderrRaw, stderrTruncated, stderrSafetyPolicy := stderrTail.Snapshot()
	stderrJoined := strings.TrimSpace(stderrRaw)
	var errorFromStderr bool
	var stderrErrorHead string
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
			result.ErrorMessage, stderrErrorHead, errorFromStderr = formatTimeoutWithError("worker exceeded teardown grace period", lastErr, fallbackErr, stderrJoined, stderrTruncated)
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
			result.ErrorMessage, stderrErrorHead, errorFromStderr = formatTimeoutWithError(fmt.Sprintf("worker exceeded %s timeout", timedOutKind), lastErr, fallbackErr, stderrJoined, stderrTruncated)
		} else {
			result.ExecStatus = protocol.ExecTimedOut
			result.ErrorMessage = fmt.Sprintf("worker exceeded %s timeout", timedOutKind)
		}
	case waitErr != nil || terminalErr:
		result.ExecStatus = protocol.ExecCrashed
		fallback := "provider reported an error event"
		if waitErr != nil {
			fallback = TruncateSummary(waitErr.Error())
		}
		if result.ErrorMessage == "" && stderrJoined != "" {
			result.ErrorMessage = truncateStderrTail(stderrJoined, stderrTruncated)
			errorFromStderr = true
		} else {
			result.ErrorMessage = cmp.Or(result.ErrorMessage, TruncateSummary(fallbackErr), fallback)
		}
	default:
		if result.LastMessage == "" && result.ErrorMessage == "" && stderrJoined != "" {
			result.ErrorMessage = truncateStderrTail(stderrJoined, stderrTruncated)
		}
		if stdinIncomplete && result.ErrorMessage == "" && stdinErr != nil {
			result.ErrorMessage = TruncateSummary(fmt.Sprintf("prompt stdin delivery incomplete: %v", stdinErr))
		}
	}
	rawErr := cmp.Or(strings.TrimSpace(lastErr), stderrJoined, strings.TrimSpace(fallbackErr))
	// Truncation or byte-tail eviction can remove the only policy phrase used to classify stored failures.
	isSafetyPolicy := providerFailureKind(rawErr) == protocol.FailureSafetyPolicy ||
		(strings.TrimSpace(lastErr) == "" && stderrSafetyPolicy)
	if (result.ExecStatus == protocol.ExecCrashed || (result.ExecStatus == protocol.ExecTimedOut && terminalErr)) &&
		isSafetyPolicy && !protocol.IsSafetyPolicyRejection(result.ErrorMessage) {
		prefix := protocol.SafetyPolicyRejectedPrefix + " "
		if errorFromStderr {
			head := prefix + stderrErrorHead
			result.ErrorMessage = head + truncateStderrTailAt(stderrJoined, stderrTruncated, max(256, MaxSummaryBytes-len(head)))
		} else {
			result.ErrorMessage = TruncateSummary(prefix + result.ErrorMessage)
		}
	}
	return result
}

// StoreMaxInt64 reports whether it atomically increased dst to value.
func StoreMaxInt64(dst *atomic.Int64, value int64) bool {
	for old := dst.Load(); old < value; old = dst.Load() {
		if dst.CompareAndSwap(old, value) {
			return true
		}
	}
	return false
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

// Linux signal-zero probes include unreaped children. Only accept positive
// evidence of zombies, never an empty or unreadable process listing.
func zombieGroup(root string, pgid int) bool {
	entries, err := os.ReadDir(root)
	if err != nil {
		return false
	}
	found := false
	for _, entry := range entries {
		if _, err := strconv.Atoi(entry.Name()); err != nil {
			continue
		}
		group, zombie, err := procState(root, entry.Name())
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return false
		}
		if group == pgid {
			if !zombie {
				return false
			}
			found = true
		}
	}
	return found
}

func procState(root, pid string) (int, bool, error) {
	data, err := os.ReadFile(filepath.Join(root, pid, "stat"))
	if err != nil {
		return 0, false, err
	}
	// comm can contain whitespace and closing parentheses.
	end := bytes.LastIndexByte(data, ')')
	fields := bytes.Fields(data[end+1:])
	if end < 0 || len(fields) < 18 {
		return 0, false, errors.New("invalid process stat")
	}
	group, err := strconv.Atoi(string(fields[2]))
	// A leader can be Z after pthread_exit while siblings still write.
	// Field 20 (num_threads) includes the unreaped leader. Read it from
	// the same stat record as field 3 (state) for both PID and PGID checks.
	return group, string(fields[0]) == "Z" && string(fields[17]) == "1", err
}

func ProcessGroupGone(pgid int) bool {
	if pgid <= 0 {
		return true
	}
	err := syscall.Kill(-pgid, 0)
	if errors.Is(err, syscall.ESRCH) {
		return true
	}
	return err == nil && runtime.GOOS == "linux" && zombieGroup("/proc", pgid)
}

func IsProcessAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := syscall.Kill(pid, 0)
	if err == nil && runtime.GOOS == "linux" {
		_, zombie, err := procState("/proc", strconv.Itoa(pid))
		return err != nil || !zombie
	}
	return !errors.Is(err, syscall.ESRCH)
}

const (
	summaryTruncationNotice  = "\n... [truncated at 4 KiB; see final_message_path or `forkeep logs` for full output]"
	questionTruncationNotice = "... [truncated at 1 KiB; see final_message_path for full question]"
	stderrTruncationNotice   = "[truncated at 4 KiB; showing stderr tail — use `forkeep logs --stderr` or inspect raw.stderr.log in artifact_dir for full stderr]\n"
)

type byteTailBuffer struct {
	mu           sync.Mutex
	max          int
	buf          []byte
	truncated    bool
	safetyPolicy bool
	recoveryGen  uint64
}

func (b *byteTailBuffer) Append(p []byte) uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := len(p)
	if n == 0 || b.max <= 0 {
		return b.recoveryGen
	}
	if n >= b.max {
		if n > b.max || len(b.buf) > 0 {
			b.truncated = true
		}
		b.buf = append(b.buf[:0], p[n-b.max:]...)
		return b.recoveryGen
	}
	if overflow := len(b.buf) + n - b.max; overflow > 0 {
		b.truncated = true
		copy(b.buf, b.buf[overflow:])
		b.buf = b.buf[:len(b.buf)-overflow]
	}
	b.buf = append(b.buf, p...)
	return b.recoveryGen
}

// stderrLine belongs to the stderr reader. Keep enough overlap to recognize
// policy phrases split across reads, even beyond the buffered line prefix.
type stderrLine struct {
	started  bool
	shifted  bool
	startGen uint64
	matched  bool
	overlap  string
}

func (l *stderrLine) appendChunk(b *byteTailBuffer, chunk []byte) {
	gen := b.Append(chunk)
	if l.matched {
		return
	}
	text := string(chunk)
	if !l.started {
		l.started = true
		l.startGen = gen
	} else {
		text = l.overlap + text
	}
	scan := " " + text
	if !l.shifted {
		text = strings.TrimLeftFunc(text, unicode.IsSpace)
		scan = text
	}
	if protocol.IsSafetyPolicyRejection(scan) {
		l.matched = true
		b.observePolicy(l.startGen, true)
		return
	}
	const overlapBytes = 128
	if len(text) > overlapBytes {
		text = strings.Clone(text[len(text)-overlapBytes:])
		l.shifted = true
	}
	l.overlap = text
}

func (l *stderrLine) finish(b *byteTailBuffer, oversized bool) {
	if l.matched || oversized {
		b.observePolicy(l.startGen, l.matched)
	}
	*l = stderrLine{}
}

func (b *byteTailBuffer) observePolicy(startGen uint64, isPolicy bool) {
	b.mu.Lock()
	if b.recoveryGen != startGen {
		// An oversized line may contain a policy phrase only beyond its buffered prefix.
		b.stripPolicyLinesLocked()
	} else if isPolicy {
		b.safetyPolicy = true
	}
	b.mu.Unlock()
}

// ClearPolicyEvidence invalidates pre-recovery safety-policy evidence without
// discarding unrelated diagnostic lines that may have raced ahead on stderr.
func (b *byteTailBuffer) ClearPolicyEvidence() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.recoveryGen++
	b.safetyPolicy = false
	b.stripPolicyLinesLocked()
}

func (b *byteTailBuffer) stripPolicyLinesLocked() {
	kept := b.buf[:0]
	for rem := b.buf; len(rem) > 0; {
		var seg []byte
		if nl := bytes.IndexByte(rem, '\n'); nl >= 0 {
			seg, rem = rem[:nl+1], rem[nl+1:]
		} else {
			seg, rem = rem, nil
		}
		if !protocol.IsSafetyPolicyRejection(strings.TrimSpace(string(seg))) {
			kept = append(kept, seg...)
		}
	}
	b.buf = kept
}

func (b *byteTailBuffer) Snapshot() (tail string, truncated, safetyPolicy bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	data := b.buf
	for len(data) > 0 && !utf8.RuneStart(data[0]) {
		data = data[1:]
	}
	return string(data), b.truncated, b.safetyPolicy
}

func isGenericTurnFailureMessage(msg string) bool {
	switch strings.ToLower(strings.TrimSpace(strings.TrimRight(strings.TrimSpace(msg), ".!"))) {
	case "unknown error", "turn failed", "turn.failed", "request failed", "error":
		return true
	default:
		return false
	}
}

func formatTimeoutWithError(prefix, lastErr, fallbackErr, stderrJoined string, stderrTruncated bool) (string, string, bool) {
	if msg := strings.TrimSpace(lastErr); msg != "" {
		return TruncateSummary(fmt.Sprintf("%s after provider error: %s", prefix, msg)), "", false
	}
	if msg := strings.TrimSpace(stderrJoined); msg != "" {
		head := prefix + " after provider error: "
		return head + truncateStderrTailAt(msg, stderrTruncated, max(256, MaxSummaryBytes-len(head))), head, true
	}
	if msg := strings.TrimSpace(fallbackErr); msg != "" {
		return TruncateSummary(fmt.Sprintf("%s after provider error: %s", prefix, msg)), "", false
	}
	return prefix + " after provider error", "", false
}

func TruncateSummary(s string) string {
	return TruncateUTF8(strings.TrimSpace(s), MaxSummaryBytes, summaryTruncationNotice)
}

func TruncateQuestion(s string) string {
	s = strings.TrimSpace(s)
	return TruncateUTF8(s, MaxQuestionBytes, questionTruncationNotice)
}

// TruncateUTF8 truncates s to at most maxBytes of valid UTF-8, appending suffix
// when truncated so the result stays within maxBytes (when maxBytes >= len(suffix)).
// The returned string never retains a larger backing array when truncated.
func TruncateUTF8(s string, maxBytes int, suffix string) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	if len(suffix) >= maxBytes {
		cut := maxBytes
		for cut > 0 && !utf8.RuneStart(s[cut]) {
			cut--
		}
		return strings.Clone(s[:cut])
	}
	cut := maxBytes - len(suffix)
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	var b strings.Builder
	b.Grow(cut + len(suffix))
	b.WriteString(s[:cut])
	b.WriteString(suffix)
	return b.String()
}

// CollapseAndTruncateUTF8 collapses runs of whitespace into single spaces and
// truncates to at most maxBytes of valid UTF-8, appending "..." when truncated.
// The returned string is always freshly allocated and detached from s.
func CollapseAndTruncateUTF8(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	const ellipsis = "..."
	var b strings.Builder
	b.Grow(min(len(s), maxBytes))
	inSpace := false
	started := false
	truncated := false
	cutLen := 0
	for len(s) > 0 {
		r, size := utf8.DecodeRuneInString(s)
		s = s[size:]
		if unicode.IsSpace(r) {
			if started {
				inSpace = true
			}
			continue
		}
		if unicode.IsControl(r) {
			continue
		}
		rLen := utf8.RuneLen(r)
		if rLen < 0 {
			r = utf8.RuneError
			rLen = utf8.RuneLen(r)
		}
		needed := rLen
		if inSpace {
			needed++
		}
		if b.Len()+needed > maxBytes {
			truncated = true
			break
		}
		if inSpace {
			b.WriteByte(' ')
			inSpace = false
		}
		b.WriteRune(r)
		started = true
		if b.Len() <= maxBytes-len(ellipsis) {
			cutLen = b.Len()
		}
	}
	if !truncated {
		return b.String()
	}
	if maxBytes <= len(ellipsis) {
		return b.String()
	}
	return b.String()[:cutLen] + ellipsis
}

func truncateStderrTail(s string, preTruncated bool) string {
	return truncateStderrTailAt(s, preTruncated, MaxSummaryBytes)
}

func truncateStderrTailAt(s string, preTruncated bool, limit int) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	if !preTruncated && len(s) <= limit {
		return s
	}
	tailLimit := limit - len(stderrTruncationNotice)
	if tailLimit < 0 {
		tailLimit = 0
	}
	tail := s
	if len(tail) > tailLimit {
		start := len(tail) - tailLimit
		for start < len(tail) && !utf8.RuneStart(tail[start]) {
			start++
		}
		tail = tail[start:]
	}
	return stderrTruncationNotice + tail
}

func normalizeEditedPath(workRoot, raw string) string {
	p := strings.TrimSpace(raw)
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
		return ""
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

// ParseWorkerFooter extracts optional trailing OUTCOME / QUESTION lines,
// reports whether the outcome was explicitly specified or inferred, and returns the untruncated summary.
func ParseWorkerFooter(msg string) (protocol.WorkOutcome, protocol.OutcomeSource, string, string) {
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
