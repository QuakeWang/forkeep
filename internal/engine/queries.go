package engine

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/QuakeWang/forkeep/internal/catalog"
	"github.com/QuakeWang/forkeep/internal/config"
	"github.com/QuakeWang/forkeep/internal/driver"
	"github.com/QuakeWang/forkeep/internal/protocol"
	"github.com/QuakeWang/forkeep/internal/store"
	"github.com/QuakeWang/forkeep/internal/version"
	"github.com/QuakeWang/forkeep/internal/workspace"
)

// Wait blocks up to BudgetSec until all requested dispatches (or task selectors) reach terminal states.
func (e *Engine) Wait(ctx context.Context, req protocol.WaitRequest) (protocol.WaitResponse, error) {
	if len(req.DispatchIDs) == 0 {
		return protocol.WaitResponse{}, &protocol.ErrorBody{
			Code:    "invalid_argument",
			Message: "At least one dispatch id, task id, or task name is required.",
		}
	}
	dispatchIDs, err := e.resolveWaitTargets(ctx, req.DispatchIDs, req.Cwd)
	if err != nil {
		return protocol.WaitResponse{}, err
	}
	budget := req.BudgetSec
	if budget <= 0 {
		budget = e.cfg.DefaultWaitBudgetSec
	}
	deadline := time.NewTimer(time.Duration(budget) * time.Second)
	defer deadline.Stop()

	// Subscribe before inspecting current state to avoid lost wakeups.
	notifyCh := make(chan struct{}, len(dispatchIDs)+1)
	e.mu.Lock()
	for _, id := range dispatchIDs {
		e.waiters[id] = append(e.waiters[id], notifyCh)
	}
	e.mu.Unlock()
	defer func() {
		e.mu.Lock()
		for _, id := range dispatchIDs {
			removeSub(e.waiters, id, notifyCh)
		}
		e.mu.Unlock()
	}()

	budgetExhausted := false
	for {
		resp, anySettled, err := e.buildWaitResponse(ctx, dispatchIDs, req.Any)
		if err := ctx.Err(); err != nil {
			return protocol.WaitResponse{}, err
		}
		if err != nil {
			return protocol.WaitResponse{}, err
		}
		switch {
		case resp.AllSettled:
			resp.WaitReason = protocol.WaitReasonAllSettled
			return resp, nil
		case req.Any && anySettled:
			resp.WaitReason = protocol.WaitReasonAnySettled
			return resp, nil
		case budgetExhausted:
			resp.WaitReason = protocol.WaitReasonBudgetExhausted
			return resp, nil
		}
		select {
		case <-ctx.Done():
			return protocol.WaitResponse{}, ctx.Err()
		case <-deadline.C:
			// Refresh once more in case settlement raced the deadline.
			budgetExhausted = true
		case <-notifyCh:
		}
	}
}

func (e *Engine) resolveWaitTargets(ctx context.Context, rawSelectors []string, cwd string) ([]string, error) {
	resolved := make([]string, 0, len(rawSelectors))
	seen := make(map[string]struct{}, len(rawSelectors))
	for _, raw := range rawSelectors {
		sel := strings.TrimSpace(raw)
		if sel == "" {
			return nil, &protocol.ErrorBody{Code: "invalid_argument", Message: "Empty dispatch or task selector."}
		}
		dispID := sel
		if !strings.HasPrefix(sel, "disp_") {
			task, err := e.resolveTask(ctx, sel, cwd)
			if err != nil {
				if ctxErr := ctx.Err(); ctxErr != nil {
					return nil, ctxErr
				}
				return nil, err
			}
			if task.ActiveDispatchID != "" {
				dispID = task.ActiveDispatchID
			} else {
				d, err := e.store.LatestDispatch(ctx, task.ID)
				if ctxErr := ctx.Err(); ctxErr != nil {
					return nil, ctxErr
				}
				if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
					return nil, err
				}
				if errors.Is(err, store.ErrNotFound) {
					return nil, notFoundErr("dispatch", sel)
				}
				if err != nil {
					return nil, &protocol.ErrorBody{Code: "store_error", Message: err.Error()}
				}
				dispID = d.ID
			}
		}
		if _, dup := seen[dispID]; dup {
			continue
		}
		seen[dispID] = struct{}{}
		resolved = append(resolved, dispID)
	}
	return resolved, nil
}

const maxReportChangedFiles = 30

func capStringSlice(items []string, limit int) ([]string, int) {
	if len(items) > limit {
		return append([]string(nil), items[:limit]...), len(items)
	}
	return items, 0
}

func capReportDiff(res workspace.DiffResult, ref string) ([]string, int, string) {
	files, total := capStringSlice(res.ChangedFiles, maxReportChangedFiles)
	return files, total, capDiffStat(res.DiffStat, ref, maxReportChangedFiles)
}

func capDiffStat(stat, ref string, maxLines int) string {
	if stat == "" {
		return ""
	}
	lines := strings.Split(stat, "\n")
	if len(lines) <= maxLines+1 {
		return stat
	}
	omitted := len(lines) - maxLines
	out := append([]string(nil), lines[:maxLines]...)
	hint := "forkeep diff --task " + ref + " --stat"
	if ref == "" {
		hint = "forkeep diff --task <id|name> --stat"
	}
	last := strings.TrimSpace(lines[len(lines)-1])
	if strings.Contains(last, "file changed") || strings.Contains(last, "files changed") {
		omitted--
		out = append(out, fmt.Sprintf("... (%d more diff_stat lines omitted; run `%s`)", omitted, hint), lines[len(lines)-1])
	} else {
		out = append(out, fmt.Sprintf("... (%d more diff_stat lines omitted; run `%s`)", omitted, hint))
	}
	return strings.Join(out, "\n")
}

func (e *Engine) buildWaitResponse(ctx context.Context, ids []string, anyMode bool) (protocol.WaitResponse, bool, error) {
	now := time.Now().Unix()
	allSettled := true
	anySettled := false
	items := make([]protocol.WaitDispatchItem, 0, len(ids))
	var runningIDs []string

	for _, id := range ids {
		d, err := e.store.GetDispatch(ctx, id)
		if errors.Is(err, store.ErrNotFound) {
			return protocol.WaitResponse{}, false, notFoundErr("dispatch", id)
		}
		if err != nil {
			return protocol.WaitResponse{}, false, err
		}
		task, taskErr := e.store.GetTask(ctx, d.TaskID)
		asOf := now
		if d.ExecStatus.IsTerminal() && d.EndedAt > 0 {
			asOf = d.EndedAt
		}
		var recent []string
		var awakeDurationSec *int64
		var stderrLines, stallWarningCount int
		if d.ExecStatus == protocol.ExecRunning {
			if snap, ok := e.activeSnapshot(d.ID); ok {
				d.LastActivityAt = snap.lastActivityAt
				recent = snap.recentActions
				awake := snap.awakeDurationSec
				awakeDurationSec = &awake
				stderrLines = snap.stderrLines
				stallWarningCount = snap.stallWarningCount
			}
		} else if d.Report != nil {
			awakeDurationSec = d.Report.AwakeDurationSec
			stderrLines = d.Report.StderrLines
			stallWarningCount = d.Report.StallWarningCount
		}

		var resumeCommand string
		if d.ExecStatus.IsTerminal() {
			anySettled = true
			if taskErr == nil && task.ActiveDispatchID != d.ID {
				resumeCommand = e.resumeHint(task, d.AgentID, d.ProviderSessionID)
			}
		} else {
			allSettled = false
			runningIDs = append(runningIDs, d.ID)
		}
		items = append(items, protocol.WaitDispatchItem{
			CleanupPending:      d.ExecStatus.IsTerminal() && task.ActiveDispatchID == d.ID,
			DispatchID:          d.ID,
			TaskID:              d.TaskID,
			TaskName:            task.Name,
			AgentID:             d.AgentID,
			ResolvedModel:       d.ResolvedModel,
			ResolvedEffort:      d.ResolvedEffort,
			ResolvedServiceTier: d.ResolvedServiceTier,
			ExecStatus:          d.ExecStatus,
			WorkOutcome:         d.WorkOutcome,
			ElapsedSec:          max(0, asOf-d.StartedAt),
			LastActivityAgeSec:  max(0, asOf-d.LastActivityAt),
			TurnCount:           d.SeqNo,
			WorktreePath:        task.WorktreePath,
			BranchName:          task.BranchName,
			ArtifactDir:         d.ArtifactDir,
			ResumeCommand:       resumeCommand,
			ExitCode:            d.ExitCode,
			ErrorMessage:        d.ErrorMessage,
			FailureKind:         d.FailureKind,
			Retryable:           d.Retryable,
			RecentActions:       recent,
			AwakeDurationSec:    awakeDurationSec,
			StderrLines:         stderrLines,
			StallWarningCount:   stallWarningCount,
			Report:              d.Report,

			EffectiveWallTimeoutSec: d.EffectiveWallTimeoutSec,
			EffectiveIdleTimeoutSec: d.EffectiveIdleTimeoutSec,
		})
	}

	var nextSteps []string
	for _, it := range items {
		if !it.ExecStatus.IsTerminal() {
			continue
		}
		if it.CleanupPending {
			nextSteps = append(nextSteps, fmt.Sprintf("Process cleanup pending for %s. Check forkeep ps --json before editing this workspace.", it.DispatchID))
			continue
		}
		tk, terr := e.store.GetTask(ctx, it.TaskID)
		latestDisp, lerr := e.store.LatestDispatch(ctx, it.TaskID)
		isCurrentDormant := terr == nil && tk.Status == protocol.TaskDormant && lerr == nil && latestDisp.ID == it.DispatchID
		// Always emit immutable task IDs in machine-generated commands so cross-repo runs never hit another repo's same-named task.
		ref := it.TaskID
		if it.WorkOutcome == protocol.OutcomeNeedsClarification {
			if isCurrentDormant {
				nextSteps = append(nextSteps, fmt.Sprintf("Task %s needs clarification. Write your answer to a file and run `forkeep send --task %s --body-file <file> --json`.", ref, ref))
			}
		} else if it.ExecStatus.IsInfraFailure() {
			var parts []string
			parts = append(parts, fmt.Sprintf("Dispatch %s ended with %s.", it.DispatchID, it.ExecStatus))
			if it.ArtifactDir != "" {
				fmPath := filepath.Join(it.ArtifactDir, "final_message.md")
				if st, serr := os.Stat(fmPath); serr == nil && st.Mode().IsRegular() && st.Size() > 0 {
					parts = append(parts, fmt.Sprintf("Read partial/final output at %s.", fmPath))
				}
			}
			canResume := isCurrentDormant && it.ResumeCommand != ""
			if isCurrentDormant && it.AgentID == "agy" && it.FailureKind == protocol.FailurePermissionDenied {
				parts = append(parts, agyPermissionDeniedSteps(it, tk, latestDisp, canResume, e.paths.ConfigPath)...)
			} else if isCurrentDormant && it.FailureKind == protocol.FailureSafetyPolicy {
				parts = append(parts, fmt.Sprintf("Inspect the safety policy rejection with `forkeep logs %s --json`. Rephrase the prompt or narrow the scope before retrying. For authorized security work, check your provider's policy and access requirements.", it.DispatchID))
			} else if canResume && it.ExecStatus == protocol.ExecTimedOut {
				var timeoutFlag string
				switch it.ErrorMessage {
				case "worker exceeded idle timeout":
					timeoutFlag = " --idle-timeout 0"
				case "worker exceeded wall timeout":
					timeoutFlag = " --wall-timeout 3600"
				}
				parts = append(parts, fmt.Sprintf("Inspect `forkeep logs %s --json`, then resume the preserved session with `forkeep send --task %s --body-file <file>%s --json`.", it.DispatchID, ref, timeoutFlag))
			} else if canResume {
				parts = append(parts, fmt.Sprintf("Inspect `forkeep logs %s --json`, then resume with `forkeep send --task %s --body-file <file> --json` or start fresh with `forkeep retry --task %s --spec-file <file> --json`.", it.DispatchID, ref, ref))
			} else if isCurrentDormant {
				parts = append(parts, fmt.Sprintf("Inspect with `forkeep logs %s --json` before deciding to retry (`forkeep retry --task %s --spec-file <file> --json`).", it.DispatchID, ref))
			} else {
				parts = append(parts, fmt.Sprintf("Inspect historical output with `forkeep logs %s --json`.", it.DispatchID))
			}
			nextSteps = append(nextSteps, strings.Join(parts, " "))
		}
	}
	if !allSettled {
		waitCmd := "forkeep wait"
		if anyMode {
			waitCmd += " --any"
		}
		nextSteps = append(nextSteps, fmt.Sprintf("Dispatches still running (%s). Call `%s %s --json` to continue waiting.",
			strings.Join(runningIDs, ", "), waitCmd, strings.Join(runningIDs, " ")))
	}
	return protocol.WaitResponse{
		AllSettled: allSettled,
		Dispatches: items,
		NextSteps:  nextSteps,
	}, anySettled, nil
}

func agyPermissionDeniedSteps(it protocol.WaitDispatchItem, tk protocol.Task, latestDisp protocol.Dispatch, canResume bool, configPath string) []string {
	steps := []string{fmt.Sprintf("Inspect the denied actions with `forkeep logs %s --json`.", it.DispatchID)}
	sandbox := latestDisp.SandboxPolicy
	if sandbox == "" {
		if tk.Mode == protocol.ModeReadonly {
			sandbox = protocol.SandboxReadonly
		} else {
			sandbox = protocol.SandboxWorkspaceWrite
		}
	}
	switch sandbox {
	case protocol.SandboxReadonly:
		if tk.Mode == protocol.ModeReadonly && canResume && tk.BaseCommit != "" {
			steps = append(steps, fmt.Sprintf("Limit follow-ups to file reads, or run `forkeep send --task %s --promote-edit --body-file <file> --json` if edits or shell commands are needed.", it.TaskID))
		} else {
			cwdFlag := ""
			if cwd := cmp.Or(tk.RepoRoot, tk.WorktreePath); cwd != "" {
				cwdFlag = " --cwd " + driver.ShellQuote(cwd)
			}
			switch {
			case tk.BaseCommit == "":
				steps = append(steps, fmt.Sprintf("Limit follow-ups to file reads, or opt in to in-place editing in this non-Git directory with `forkeep spawn --agent agy --mode edit --worktree current --allow-in-place-no-git%s --spec-file <file> --json`.", cwdFlag))
			case workspace.IsEmptyTreeSHA(tk.BaseCommit):
				steps = append(steps, fmt.Sprintf("Limit follow-ups to file reads, or spawn an in-place edit task (isolated worktrees require an initial commit) with `forkeep spawn --agent agy --mode edit --worktree current%s --spec-file <file> --json`.", cwdFlag))
			default:
				steps = append(steps, fmt.Sprintf("Limit follow-ups to file reads, or spawn an edit task with `forkeep spawn --agent agy --mode edit%s --spec-file <file> --json`.", cwdFlag))
			}
		}
	case protocol.SandboxWorkspaceWrite:
		steps = append(steps, fmt.Sprintf("Check workspace scope and `writable_dirs` in `%s`.", cmp.Or(configPath, "~/.forkeep/config.json")))
	}
	if canResume {
		steps = append(steps, fmt.Sprintf("To take over interactively, run `%s` from `resume_command`.", it.ResumeCommand))
	}
	return steps
}

func (e *Engine) Logs(ctx context.Context, req protocol.LogsRequest) (protocol.LogsResponse, error) {
	d, err := e.store.GetDispatch(ctx, req.DispatchID)
	if errors.Is(err, store.ErrNotFound) {
		return protocol.LogsResponse{}, notFoundErr("dispatch", req.DispatchID)
	}
	if err != nil {
		return protocol.LogsResponse{}, err
	}
	if req.Limit <= 0 || req.Limit > 200 {
		req.Limit = 50
	}
	name := "events.ndjson"
	if req.Raw {
		name = "raw.stdout.log"
	}
	lines, next, more, err := readPagedLines(filepath.Join(d.ArtifactDir, name), max(0, req.Cursor), req.Limit)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return protocol.LogsResponse{}, &protocol.ErrorBody{Code: "read_failed", Message: err.Error()}
	}
	resp := protocol.LogsResponse{DispatchID: d.ID, ExecStatus: d.ExecStatus, NextCursor: next, HasMore: more}
	if errors.Is(err, os.ErrNotExist) && d.ExecStatus.IsTerminal() {
		resp.Note = "Log file is not present on disk (may have been reclaimed by `forkeep gc --artifacts` or never written)."
	}
	if req.Raw {
		resp.RawLines = lines
	} else {
		for _, line := range lines {
			var ev protocol.NormalizedEvent
			if json.Unmarshal([]byte(line), &ev) == nil {
				resp.Events = append(resp.Events, ev)
			}
		}
	}
	return resp, nil
}

func (e *Engine) Diff(ctx context.Context, req protocol.DiffRequest) (protocol.DiffResponse, error) {
	task, err := e.resolveTask(ctx, req.TaskID, req.Cwd)
	if err != nil {
		return protocol.DiffResponse{}, err
	}
	res, err := workspace.Diff(ctx, task.WorktreePath, task.BaseCommit, req.StatOnly)
	if err != nil {
		code := "diff_failed"
		if errors.Is(err, workspace.ErrNotGitRepo) {
			code = "not_a_git_repo"
		}
		return protocol.DiffResponse{}, &protocol.ErrorBody{Code: code, Message: err.Error()}
	}
	return protocol.DiffResponse{
		TaskID:       task.ID,
		WorktreePath: task.WorktreePath,
		BranchName:   task.BranchName,
		BaseCommit:   task.BaseCommit,
		ChangedFiles: res.ChangedFiles,
		DiffStat:     res.DiffStat,
		Patch:        res.Patch,
		Truncated:    res.Truncated,
	}, nil
}

func (e *Engine) PS(ctx context.Context, cwd string, openOnly, verbose bool, limit int) (protocol.PSResponse, error) {
	if limit < 0 {
		return protocol.PSResponse{}, &protocol.ErrorBody{Code: "invalid_argument", Message: "--limit must be >= 0"}
	}
	repoRoot := ""
	if strings.TrimSpace(cwd) != "" {
		root, err := resolveRepoRoot(ctx, cwd)
		if err != nil {
			return protocol.PSResponse{}, err
		}
		repoRoot = root
	}
	tasks, total, err := e.store.ListTasksWithLatestDispatch(ctx, repoRoot, openOnly, limit)
	if err != nil {
		return protocol.PSResponse{}, err
	}
	for i := range tasks {
		t := tasks[i].Task
		d := tasks[i].LatestDispatch
		if d != nil && d.ExecStatus.IsTerminal() && t.ActiveDispatchID == d.ID {
			tasks[i].CleanupPending = true
			continue
		}
		if d != nil {
			if d.ExecStatus == protocol.ExecRunning {
				if snap, ok := e.activeSnapshot(d.ID); ok {
					d.LastActivityAt = snap.lastActivityAt
					if len(snap.recentActions) > 0 {
						tasks[i].RecentActions = snap.recentActions
					}
				}
			}
			if !verbose {
				d.Report = nil
			}
		}
		sessID := t.ProviderSessionID
		if sessID == "" && d != nil {
			sessID = d.ProviderSessionID
		}
		tasks[i].ResumeCommand = e.resumeHint(t, t.SessionAgentID, sessID)
	}
	return protocol.PSResponse{
		DaemonPID:     os.Getpid(),
		DaemonUptimeS: e.UptimeSec(),
		Tasks:         tasks,
		TotalTasks:    total,
		Truncated:     total > len(tasks),
	}, nil
}

func (e *Engine) Models(ctx context.Context, req protocol.ModelsRequest) (protocol.ModelsResponse, error) {
	models, warnings, err := e.catalog.ListModels(ctx, req.Agent, req.Refresh)
	if err != nil {
		return protocol.ModelsResponse{}, err
	}
	resp := protocol.ModelsResponse{Models: models, Warnings: warnings}
	if req.Query != "" {
		agent := req.Agent
		if strings.TrimSpace(agent) == "" {
			return protocol.ModelsResponse{}, &protocol.ErrorBody{
				Code:    "invalid_argument",
				Message: "--query requires --agent.",
			}
		}
		if drv, ok := e.registry.Get(agent); ok {
			agent = drv.ID()
		}
		res, err := catalog.ResolveDiscovered(models, warnings, agent, req.Query, req.Effort)
		if err != nil {
			return protocol.ModelsResponse{}, err
		}
		resp.Resolved = &res
	}
	return resp, nil
}

func (e *Engine) Doctor(ctx context.Context) protocol.DoctorResponse {
	drivers := e.registry.All()
	agents := make([]protocol.HealthReport, 0, len(drivers))
	for _, d := range drivers {
		report := d.ProbeHealth(ctx)
		if d.ID() == "codex" {
			disableMCP := e.cfg.CodexDisableMCP()
			report.DisableMCP = &disableMCP
		}
		agents = append(agents, report)
	}
	var dirs []protocol.WritableDirReport
	for _, dir := range e.cfg.WritableDirs {
		status, note := config.InspectWritableDir(dir, e.paths)
		dirs = append(dirs, protocol.WritableDirReport{Path: dir, Status: status, Note: note})
	}
	resp := protocol.DoctorResponse{
		DaemonRunning: true,
		DaemonPID:     os.Getpid(),
		DaemonVersion: version.Current(),
		DataDir:       e.paths.DataDir,
		DBPath:        e.paths.DBPath,
		SocketPath:    e.paths.SocketPath,
		Agents:        agents,
		WritableDirs:  dirs,
	}
	dormant, err := e.store.CountDormantTasks(ctx)
	if err != nil {
		resp.NextSteps = []string{fmt.Sprintf("Cannot count dormant tasks (%v). Check the state database.", err)}
		return resp
	}
	if dormant >= 20 {
		resp.NextSteps = append(resp.NextSteps, "Preview dormant task cleanup with `forkeep close --older-than 24h --readonly-only --dry-run`.")
	}
	storage := &protocol.DoctorStorageSummary{DormantTasks: dormant}
	storage.ReclaimableArtifactBytes, err = e.visitGCArtifacts(ctx, defaultArtifactOlderThanSec, true, func(item protocol.GCArtifactItem) {
		if item.Action == "would_remove" {
			storage.ReclaimableArtifactDispatches++
		}
	})
	if err != nil {
		resp.NextSteps = append(resp.NextSteps, fmt.Sprintf("Cannot inspect dispatch logs (%v). Check the dispatches directory.", err))
		return resp
	}
	resp.Storage = storage
	if storage.ReclaimableArtifactBytes >= 50<<20 {
		resp.NextSteps = append(resp.NextSteps, "Preview log cleanup with `forkeep gc --artifacts --dry-run`.")
	}
	return resp
}

func (e *Engine) GC(ctx context.Context, req protocol.GCRequest) (protocol.GCResponse, error) {
	maxHr := req.MaxAgeHr
	if maxHr == 0 {
		maxHr = e.cfg.WorktreeTTLHours
	}
	if err := config.ValidateWorktreeTTLHours(maxHr); err != nil {
		return protocol.GCResponse{}, &protocol.ErrorBody{Code: "invalid_argument", Message: "max_age_hours " + err.Error()}
	}
	cutoff := time.Now().Add(-time.Duration(maxHr) * time.Hour).Unix()
	tasks, err := e.store.ListGCTargetTasks(ctx, cutoff)
	if err != nil {
		return protocol.GCResponse{}, err
	}
	items := make([]protocol.GCItem, 0)
	for _, t := range tasks {
		item, err := e.gcWorktree(ctx, t, cutoff, req.DryRun)
		if err != nil {
			return protocol.GCResponse{}, err
		}
		if item.Action != "" {
			items = append(items, item)
		}
	}
	return protocol.GCResponse{Items: items}, nil
}

func (e *Engine) gcWorktree(ctx context.Context, t protocol.Task, cutoff int64, dry bool) (protocol.GCItem, error) {
	item := protocol.GCItem{TaskID: t.ID, WorktreePath: t.WorktreePath, Action: "retained_active"}
	release, err := e.reservePath(t.WorktreePath, "")
	if err != nil {
		item.Reason = "workspace reserved"
		return item, nil
	}
	defer release()
	if t.Status == protocol.TaskClosed {
		if _, err := os.Stat(t.WorktreePath); errors.Is(err, os.ErrNotExist) {
			pending, err := workspace.HasPendingWorktreeCleanup(ctx, t.RepoRoot, t.WorktreePath, t.BranchName)
			if err != nil {
				item.Action = "retained_dirty"
				item.Reason = "worktree_lookup_failed: " + err.Error()
				return item, nil
			}
			if !pending {
				return protocol.GCItem{}, nil
			}
		}
	}
	plan, safe, reason := workspace.PlanRemoval(ctx, t.RepoRoot, t.WorktreePath, t.BranchName, t.BaseCommit, false)
	item.Reason = reason
	if !safe {
		item.Action = "retained_dirty"
		return item, nil
	}
	// Re-run the shared-path TTL filter after inspection, while admissions are fenced.
	eligible, err := e.store.ListGCTargetTasks(ctx, cutoff)
	if err != nil {
		return item, err
	}
	found := false
	for _, candidate := range eligible {
		if candidate.ID == t.ID && candidate.UpdatedAt == t.UpdatedAt && candidate.WorktreePath == t.WorktreePath {
			found = true
			break
		}
	}
	if !found {
		item.Reason = "workspace recently used"
		return item, nil
	}
	active, err := e.findRunningTaskInPath(ctx, "", t.WorktreePath)
	if err != nil {
		return item, err
	}
	if active != nil {
		item.Reason = "in use by running task " + active.ID
		return item, nil
	}
	if dry {
		item.Action = "would_remove"
		return item, nil
	}
	if err := plan.Remove(ctx, false); err != nil {
		item.Action, item.Reason = "retained_dirty", err.Error()
		if errors.Is(err, workspace.ErrBranchDeleteFailed) {
			item.Action = "partial_cleanup"
		}
	} else if err := e.store.UpdateTaskStatus(ctx, t.ID, protocol.TaskClosed); err != nil {
		return item, &protocol.ErrorBody{Code: "store_error", Message: fmt.Sprintf("Worktree %s removed but failed to close task %s: %v", t.WorktreePath, t.ID, err)}
	} else {
		item.Action = "removed"
	}
	return item, nil
}
