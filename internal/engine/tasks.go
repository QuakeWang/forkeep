package engine

import (
	"bufio"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/QuakeWang/forkeep/internal/protocol"
	"github.com/QuakeWang/forkeep/internal/store"
	"github.com/QuakeWang/forkeep/internal/workspace"
)

func (e *Engine) resolveSandbox(mode protocol.TaskMode, requested protocol.SandboxPolicy) (protocol.SandboxPolicy, error) {
	if requested == "" {
		if mode == protocol.ModeReadonly {
			return protocol.SandboxReadonly, nil
		}
		return protocol.SandboxWorkspaceWrite, nil
	}
	switch requested {
	case protocol.SandboxReadonly:
		return requested, nil
	case protocol.SandboxWorkspaceWrite:
		if mode == protocol.ModeReadonly {
			return "", &protocol.ErrorBody{
				Code:    "invalid_argument",
				Message: "--mode readonly cannot be combined with writable sandbox policy workspace_write.",
			}
		}
		return requested, nil
	case protocol.SandboxFullAccess:
		if mode == protocol.ModeReadonly {
			return "", &protocol.ErrorBody{
				Code:    "invalid_argument",
				Message: "--mode readonly cannot be combined with writable sandbox policy full_access.",
			}
		}
		if !e.cfg.AllowFullAccess {
			return "", &protocol.ErrorBody{
				Code:      "full_access_disabled",
				Message:   "Sandbox policy full_access is disabled in ~/.forkeep/config.json.",
				NextSteps: []string{"Use workspace_write or readonly, or ask the human operator to set allow_full_access=true."},
			}
		}
		return requested, nil
	default:
		return "", &protocol.ErrorBody{
			Code:    "invalid_argument",
			Message: fmt.Sprintf("Unknown sandbox policy %q (must be readonly, workspace_write, or full_access).", requested),
		}
	}
}

func (e *Engine) findRunningTask(ctx context.Context, excludeTaskID string, match func(protocol.Task) bool) (*protocol.Task, error) {
	running, err := e.store.ListRunningTasks(ctx)
	if err != nil {
		return nil, err
	}
	for i := range running {
		if running[i].ID != excludeTaskID && match(running[i]) {
			return &running[i], nil
		}
	}
	return nil, nil
}

func (e *Engine) findRunningTaskInPath(ctx context.Context, excludeTaskID, dir string) (*protocol.Task, error) {
	return e.findRunningTask(ctx, excludeTaskID, func(t protocol.Task) bool {
		return workspace.PathWithin(t.WorktreePath, dir)
	})
}

func (e *Engine) findActiveEditOtherThan(ctx context.Context, excludeTaskID, worktreePath string) (*protocol.Task, error) {
	return e.findRunningTask(ctx, excludeTaskID, func(t protocol.Task) bool {
		return t.Mode == protocol.ModeEdit && workspace.PathsOverlap(t.WorktreePath, worktreePath)
	})
}

func (e *Engine) resumeHint(task protocol.Task, agentID, sessionID string) string {
	if sessionID == "" || task.Status == protocol.TaskClosed {
		return ""
	}
	if task.WorktreePath != "" {
		if st, err := os.Stat(task.WorktreePath); err != nil || !st.IsDir() {
			return ""
		}
	}
	drv, ok := e.registry.Get(agentID)
	if !ok {
		return ""
	}
	return drv.ResumeHint(sessionID, task.WorktreePath)
}

func (e *Engine) resolveTask(ctx context.Context, selector, cwd string) (protocol.Task, error) {
	sel := strings.TrimSpace(selector)
	if sel == "" {
		return protocol.Task{}, &protocol.ErrorBody{Code: "invalid_argument", Message: "--task <id|name> is required."}
	}
	t, err := e.store.GetTask(ctx, sel)
	if err == nil {
		return t, nil
	}
	if !errors.Is(err, store.ErrNotFound) {
		return protocol.Task{}, err
	}
	if strings.TrimSpace(cwd) != "" {
		info, ierr := workspace.InspectRepo(ctx, cwd)
		if ierr != nil {
			return protocol.Task{}, &protocol.ErrorBody{Code: "invalid_cwd", Message: ierr.Error()}
		}
		t, err = e.store.FindOpenTaskByName(ctx, info.RepoRoot, sel)
		if err == nil {
			return t, nil
		}
		if !errors.Is(err, store.ErrNotFound) {
			return protocol.Task{}, err
		}
		if others, oerr := e.store.FindOpenTasksByName(ctx, sel); oerr == nil && len(others) > 0 {
			return protocol.Task{}, &protocol.ErrorBody{
				Code:      "task_not_found",
				Message:   fmt.Sprintf("Task %q not found in repository %s (found in %s).", sel, info.RepoRoot, others[0].RepoRoot),
				NextSteps: []string{fmt.Sprintf("Pass --cwd %s or specify task id %s.", others[0].RepoRoot, others[0].ID)},
			}
		}
		return protocol.Task{}, notFoundErr("task", sel)
	}
	matches, err := e.store.FindOpenTasksByName(ctx, sel)
	if err != nil {
		return protocol.Task{}, err
	}
	if len(matches) == 1 {
		return matches[0], nil
	}
	if len(matches) > 1 {
		return protocol.Task{}, &protocol.ErrorBody{
			Code:      "task_name_ambiguous",
			Message:   fmt.Sprintf("Task name %q matches %d open tasks across repositories.", sel, len(matches)),
			NextSteps: []string{"Pass --cwd <repo_dir> or specify an exact task_id from `forkeep ps --json`."},
		}
	}
	return protocol.Task{}, notFoundErr("task", sel)
}

func (e *Engine) checkRetryBreaker(ctx context.Context, task protocol.Task) error {
	statuses, err := e.store.RecentDispatchStatuses(ctx, task.ID, retryBreakerThreshold)
	if err != nil {
		return err
	}
	if len(statuses) != retryBreakerThreshold || !allInfraFailures(statuses) {
		return nil
	}
	latestID := task.ID
	if prev, perr := e.store.LatestDispatch(ctx, task.ID); perr == nil {
		latestID = prev.ID
	}
	return &protocol.ErrorBody{
		Code:    "retry_circuit_open",
		Message: fmt.Sprintf("Task %s has %d consecutive infrastructure failures; automatic retry halted.", task.ID, retryBreakerThreshold),
		NextSteps: []string{
			fmt.Sprintf("Inspect recent failures with `forkeep logs %s --json` and report the root cause to the user.", latestID),
			fmt.Sprintf("Do NOT bypass this breaker by creating a duplicate task; only run `forkeep retry --task %s --force --spec-file <file> --json` if the user explicitly asks to retry.", task.ID),
		},
	}
}

func validateTaskRunnable(task protocol.Task) error {
	switch task.Status {
	case protocol.TaskRunning:
		return &protocol.ErrorBody{
			Code:    "task_already_running",
			Message: fmt.Sprintf("Task %s already has active dispatch %s.", task.ID, task.ActiveDispatchID),
			NextSteps: []string{
				fmt.Sprintf("Run `forkeep wait %s --json`, `forkeep stop %s`, or `forkeep send --task %s --interrupt --body-file <file> --json`.", task.ActiveDispatchID, task.ActiveDispatchID, task.ID),
			},
		}
	case protocol.TaskClosed:
		return &protocol.ErrorBody{
			Code:      "task_closed",
			Message:   fmt.Sprintf("Task %s is closed and its session is frozen.", task.ID),
			NextSteps: []string{"Start a new task with `forkeep spawn`."},
		}
	}
	return nil
}

func validateTaskName(raw string) (string, error) {
	name := strings.TrimSpace(raw)
	if name == "" {
		return "", nil
	}
	if len(name) > 64 {
		return "", &protocol.ErrorBody{Code: "invalid_argument", Message: "--name must be at most 64 characters"}
	}
	if strings.HasPrefix(name, "task_") || strings.HasPrefix(name, "disp_") {
		return "", &protocol.ErrorBody{Code: "invalid_argument", Message: "--name must not start with task_ or disp_"}
	}
	for i, r := range name {
		alnum := (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9')
		if i == 0 && !alnum {
			return "", &protocol.ErrorBody{Code: "invalid_argument", Message: "--name must start with an ASCII letter or digit"}
		}
		if !alnum && r != '.' && r != '_' && r != '-' {
			return "", &protocol.ErrorBody{Code: "invalid_argument", Message: "--name may contain only ASCII letters, digits, '.', '_', '-'"}
		}
	}
	return name, nil
}

func validateReuseCompat(existing protocol.Task, existingSandbox protocol.SandboxPolicy, req protocol.SpawnRequest) error {
	if existing.Status == protocol.TaskRunning {
		return validateTaskRunnable(existing)
	}
	if req.Agent != "" && !strings.EqualFold(req.Agent, existing.SessionAgentID) {
		return &protocol.ErrorBody{
			Code:    "reuse_conflict",
			Message: fmt.Sprintf("Task %q (%s) uses agent %q and cannot be reused with --agent %q.", existing.Name, existing.ID, existing.SessionAgentID, req.Agent),
			NextSteps: []string{
				fmt.Sprintf("Omit --agent (or use --agent %s), choose a different --name, or close %q first.", existing.SessionAgentID, existing.Name),
			},
		}
	}
	if req.Mode != "" && req.Mode != existing.Mode {
		return &protocol.ErrorBody{
			Code:      "reuse_conflict",
			Message:   fmt.Sprintf("Task %q (%s) has mode %q and cannot be reused with --mode %q.", existing.Name, existing.ID, existing.Mode, req.Mode),
			NextSteps: []string{fmt.Sprintf("Use --mode %s or choose a different --name.", existing.Mode)},
		}
	}
	if req.Worktree != "" && req.Worktree != existing.Placement {
		return &protocol.ErrorBody{
			Code:      "reuse_conflict",
			Message:   fmt.Sprintf("Task %q (%s) has placement %q and cannot be reused with --worktree %q.", existing.Name, existing.ID, existing.Placement, req.Worktree),
			NextSteps: []string{"Omit --worktree when reusing, or choose a different --name."},
		}
	}
	if req.Sandbox != "" {
		wantSandbox := existingSandbox
		if wantSandbox == "" {
			if existing.Mode == protocol.ModeReadonly {
				wantSandbox = protocol.SandboxReadonly
			} else {
				wantSandbox = protocol.SandboxWorkspaceWrite
			}
		}
		if req.Sandbox != wantSandbox {
			return &protocol.ErrorBody{
				Code:      "reuse_conflict",
				Message:   fmt.Sprintf("Task %q (%s) has sandbox %q and cannot be reused with --sandbox %q.", existing.Name, existing.ID, wantSandbox, req.Sandbox),
				NextSteps: []string{"Omit --sandbox when reusing, or choose a different --name."},
			}
		}
	}
	if strings.TrimSpace(req.BaseRef) != "" {
		return &protocol.ErrorBody{
			Code:      "reuse_conflict",
			Message:   fmt.Sprintf("--base-ref cannot be used when reusing existing task %q.", existing.Name),
			NextSteps: []string{"Omit --base-ref to reuse, or spawn a new task with a different --name."},
		}
	}
	if strings.TrimSpace(req.SetupCmd) != "" {
		return &protocol.ErrorBody{
			Code:      "reuse_conflict",
			Message:   fmt.Sprintf("--setup-cmd cannot be used when reusing existing task %q.", existing.Name),
			NextSteps: []string{"Omit --setup-cmd to reuse, or spawn a new task with a different --name."},
		}
	}
	return nil
}

func readBriefFile(path, flagName string) ([]byte, error) {
	p := strings.TrimSpace(path)
	if p == "" {
		return nil, &protocol.ErrorBody{
			Code:      "missing_brief_file",
			Message:   fmt.Sprintf("%s <path> is required.", flagName),
			NextSteps: []string{"Write the multiline brief to a file using your file tool, then pass " + flagName + " <path>. Never use shell heredocs."},
		}
	}
	if p == "-" {
		return nil, &protocol.ErrorBody{
			Code:      "stdin_brief_disallowed",
			Message:   fmt.Sprintf("%s - (stdin) is disallowed to avoid shell heredoc hangs.", flagName),
			NextSteps: []string{"Write the brief to a file (e.g. .forkeep/tmp/brief.md) and pass " + flagName + " <path>."},
		}
	}
	b, err := os.ReadFile(p)
	if err != nil {
		return nil, &protocol.ErrorBody{
			Code:    "brief_file_unreadable",
			Message: fmt.Sprintf("Cannot read %s %q: %v", flagName, p, err),
		}
	}
	if strings.TrimSpace(string(b)) == "" {
		return nil, &protocol.ErrorBody{
			Code:    "empty_brief_file",
			Message: fmt.Sprintf("%s %q is empty.", flagName, p),
		}
	}
	return b, nil
}

func workspaceBusyError(path string, lease *protocol.Task) *protocol.ErrorBody {
	holder := "another task"
	if lease != nil {
		holder = fmt.Sprintf("task %s (dispatch %s)", lease.ID, lease.ActiveDispatchID)
	}
	return &protocol.ErrorBody{
		Code:    "workspace_busy",
		Message: fmt.Sprintf("Workspace %s already has an active writer: %s.", path, holder),
		NextSteps: []string{
			"Wait for the active writer to finish, or pass --worktree new to run in an isolated git worktree.",
		},
	}
}

func notFoundErr(kind, id string) *protocol.ErrorBody {
	return &protocol.ErrorBody{
		Code:      kind + "_not_found",
		Message:   fmt.Sprintf("%s %q not found.", kind, id),
		NextSteps: []string{"Run `forkeep ps --json` to list known tasks and dispatches."},
	}
}

func nameExistsError(name, existingID string) *protocol.ErrorBody {
	return &protocol.ErrorBody{
		Code:    "task_name_exists",
		Message: fmt.Sprintf("An open task named %q already exists (%s) in this repository.", name, existingID),
		NextSteps: []string{
			fmt.Sprintf("Pass --reuse to continue %q, run `forkeep send --task %s --body-file <file>`, or `forkeep close --task %s`.", name, existingID, existingID),
		},
	}
}

func noResumableSessionErr(task protocol.Task) *protocol.ErrorBody {
	next := fmt.Sprintf("Use `forkeep retry --task %s --spec-file <path> --json` to start a fresh session in the same workspace.", task.ID)
	if task.Status == protocol.TaskRunning {
		next = fmt.Sprintf("Wait for %s to bind a session id, or run `forkeep stop %s` followed by `forkeep retry --task %s --spec-file <path> --json`.", task.ActiveDispatchID, task.ActiveDispatchID, task.ID)
	}
	return &protocol.ErrorBody{
		Code:      "no_resumable_session",
		Message:   fmt.Sprintf("Task %s has no recorded provider session id to resume.", task.ID),
		NextSteps: []string{next},
	}
}

func isErrorCode(err error, code string) bool {
	var eb *protocol.ErrorBody
	return errors.As(err, &eb) && eb.Code == code
}

func firstLineTitle(s string) string {
	lines := strings.Split(s, "\n")
	// Prefer the first Markdown heading when present so role-preamble lines do not obscure task titles.
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "#") {
			t := strings.TrimSpace(strings.TrimLeft(trimmed, "# "))
			if t != "" {
				return truncateRunes(t, 72)
			}
		}
	}
	for _, line := range lines {
		t := strings.TrimSpace(strings.TrimLeft(line, "#*- "))
		if t != "" {
			return truncateRunes(t, 72)
		}
	}
	return "untitled task"
}

func truncateRunes(s string, maxRunes int) string {
	runes := []rune(s)
	if len(runes) <= maxRunes {
		return s
	}
	return string(runes[:maxRunes])
}

func readPagedLines(path string, cursor int64, limit int) ([]string, int64, bool, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, cursor, false, err
	}
	defer f.Close()
	r := bufio.NewReaderSize(f, 64*1024)
	var out []string
	for idx := int64(0); ; idx++ {
		line, err := r.ReadString('\n')
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, cursor, false, err
		}
		if errors.Is(err, io.EOF) && line == "" {
			return out, cursor + int64(len(out)), false, nil
		}
		line = strings.TrimRight(line, "\r\n")
		if idx < cursor {
			if errors.Is(err, io.EOF) {
				return out, cursor + int64(len(out)), false, nil
			}
			continue
		}
		if len(out) == limit {
			return out, cursor + int64(limit), true, nil
		}
		out = append(out, line)
		if errors.Is(err, io.EOF) {
			return out, cursor + int64(len(out)), false, nil
		}
	}
}

func newID(prefix string) string {
	var buf [6]byte
	_, _ = rand.Read(buf[:])
	return fmt.Sprintf("%s_%x", prefix, buf)
}

func allInfraFailures(statuses []protocol.ExecStatus) bool {
	for _, s := range statuses {
		if !s.IsInfraFailure() {
			return false
		}
	}
	return len(statuses) > 0
}
