package engine

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/QuakeWang/forkeep/internal/catalog"
	"github.com/QuakeWang/forkeep/internal/config"
	"github.com/QuakeWang/forkeep/internal/driver"
	"github.com/QuakeWang/forkeep/internal/protocol"
	"github.com/QuakeWang/forkeep/internal/store"
	"github.com/QuakeWang/forkeep/internal/supervisor"
	"github.com/QuakeWang/forkeep/internal/workspace"
)

type activeProcess struct {
	taskID            string
	startedAt         time.Time
	cancel            context.CancelFunc
	lastActivityAt    atomic.Int64
	stderrLines       atomic.Int64
	stallWarningCount atomic.Int64
	done              chan struct{}
	pid, pgid         int  // Read only after done closes.
	exitPending       bool // Also published by closing done.
	recentActions     []string
	mu                sync.Mutex
}

type activeDispatchSnapshot struct {
	lastActivityAt    int64
	awakeDurationSec  int64
	stderrLines       int
	stallWarningCount int
	recentActions     []string
}

type Engine struct {
	store                  *store.Store
	registry               *driver.Registry
	catalog                *catalog.Resolver
	cfg                    config.Config
	paths                  config.Paths
	startedAt              time.Time
	settleWorkspaceTimeout time.Duration

	artifactGCMu  sync.Mutex
	cleanupGroup  func(int) bool
	processGone   func(int, int) bool
	beforePersist func()
	reservations  map[string]string

	lifecycle    sync.Mutex // Serialize workspace admission, stopping, and cleanup.
	mu           sync.Mutex
	lifeCtx      context.Context
	active       map[string]*activeProcess
	orphans      map[string]string // dispatch ID -> task ID
	pendingNames map[string]struct{}
	waiters      map[string][]chan struct{}
	logSubs      map[string][]chan protocol.NormalizedEvent
	gcDispatchID string        // Dispatch currently unlinking artifacts.
	gcDone       chan struct{} // Closed when gcDispatchID finishes unlinking.
}

func New(st *store.Store, reg *driver.Registry, cfg config.Config, paths config.Paths) *Engine {
	return &Engine{
		store:        st,
		registry:     reg,
		catalog:      catalog.NewResolver(reg, cfg),
		cfg:          cfg,
		paths:        paths,
		startedAt:    time.Now(),
		lifeCtx:      context.Background(),
		active:       make(map[string]*activeProcess),
		orphans:      make(map[string]string),
		pendingNames: make(map[string]struct{}),
		waiters:      make(map[string][]chan struct{}),
		logSubs:      make(map[string][]chan protocol.NormalizedEvent),
	}
}

func (e *Engine) UptimeSec() int64 {
	return int64(time.Since(e.startedAt).Seconds())
}

func (e *Engine) ActiveCount() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.active) + len(e.orphans)
}

func (e *Engine) liveTaskIDs() map[string]struct{} {
	e.mu.Lock()
	defer e.mu.Unlock()
	ids := make(map[string]struct{}, len(e.active)+len(e.orphans))
	for _, ap := range e.active {
		if ap.taskID != "" {
			ids[ap.taskID] = struct{}{}
		}
	}
	for _, id := range e.orphans {
		if id != "" {
			ids[id] = struct{}{}
		}
	}
	return ids
}

func (e *Engine) lifetimeCtx() context.Context {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.lifeCtx != nil {
		return e.lifeCtx
	}
	return context.Background()
}

// ReconcileOnStartup settles dead dispatches immediately and watches any surviving orphan PIDs/PGIDs until exit.
func (e *Engine) ReconcileOnStartup(ctx context.Context) error {
	e.mu.Lock()
	e.lifeCtx = ctx
	e.mu.Unlock()
	running, err := e.store.ListRunningDispatches(ctx)
	if err != nil {
		return err
	}
	var settledDead, releasedDead, watchingOrphans int
	watched := make(map[string]struct{}, len(running))
	for _, d := range running {
		if supervisor.ProcessGone(d.PID, d.PGID) {
			if _, err := e.store.SettleDispatch(
				ctx,
				d.ID,
				protocol.ExecCrashed,
				nil,
				nil,
				"process not found during daemon startup reconciliation",
				"",
				"",
				0,
			); err != nil {
				return err
			}
			settledDead++
			continue
		}
		watched[d.ID] = struct{}{}
		watchingOrphans++
		e.watchOrphanDispatch(ctx, d)
	}
	// Also reconcile tasks left running after an unconfirmed stop before daemon restart.
	runningTasks, err := e.store.ListRunningTasks(ctx)
	if err != nil {
		return err
	}
	for _, t := range runningTasks {
		if t.ActiveDispatchID == "" {
			continue
		}
		if _, ok := watched[t.ActiveDispatchID]; ok {
			continue
		}
		d, derr := e.store.GetDispatch(ctx, t.ActiveDispatchID)
		if derr != nil || d.ExecStatus == protocol.ExecRunning {
			continue
		}
		if supervisor.ProcessGone(d.PID, d.PGID) {
			if err := e.store.ReleaseTaskDispatch(ctx, t.ID, d.ID); err != nil {
				return err
			}
			releasedDead++
		} else {
			watchingOrphans++
			e.watchOrphanDispatch(ctx, d)
		}
	}
	if settledDead > 0 || releasedDead > 0 || watchingOrphans > 0 {
		fmt.Fprintf(os.Stderr, "%s [engine] startup_reconcile settled_dead=%d released_dead=%d watching_orphans=%d\n",
			time.Now().UTC().Format(time.RFC3339), settledDead, releasedDead, watchingOrphans)
	}
	return nil
}

func (e *Engine) watchOrphanDispatch(ctx context.Context, d protocol.Dispatch) {
	e.watchProcess(ctx, d, nil)
}

func (e *Engine) watchProcess(ctx context.Context, d protocol.Dispatch, ap *activeProcess) {
	e.mu.Lock()
	if _, exists := e.orphans[d.ID]; exists {
		e.mu.Unlock()
		return
	}
	e.orphans[d.ID] = d.TaskID
	e.mu.Unlock()

	go func() {
		defer func() {
			e.mu.Lock()
			delete(e.orphans, d.ID)
			e.mu.Unlock()
			e.notifyWaiters(d.ID)
		}()
		if ap != nil {
			select {
			case <-ctx.Done():
				return
			case <-ap.done:
			}
			if ap.pid > 0 {
				d.PID, d.PGID = ap.pid, ap.pgid
			}
		}
		gone := e.processGone
		if gone == nil {
			gone = supervisor.ProcessGone
		}
		t := time.NewTicker(500 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				if !gone(d.PID, d.PGID) {
					continue
				}
				// Re-read authoritative status so a concurrent Stop that flipped
				// the dispatch to 'stopped' still releases the task lease cleanly.
				readCtx, readCancel := context.WithTimeout(context.Background(), 5*time.Second)
				cur, err := e.store.GetDispatch(readCtx, d.ID)
				readCancel()
				if err != nil {
					if errors.Is(err, store.ErrNotFound) {
						return
					}
					continue
				}
				if cur.ExecStatus == protocol.ExecRunning {
					var head, dirty string
					snapCtx, snapCancel := context.WithTimeout(context.Background(), 5*time.Second)
					if task, terr := e.store.GetTask(snapCtx, cur.TaskID); terr == nil {
						snap := workspace.Snapshot(snapCtx, task.WorktreePath)
						head, dirty = snap.HeadSHA, snap.DirtyHash
					}
					snapCancel()
					settleCtx, settleCancel := context.WithTimeout(context.Background(), 5*time.Second)
					settled, serr := e.store.SettleDispatch(
						settleCtx,
						cur.ID,
						protocol.ExecCrashed,
						nil,
						nil,
						"orphaned process exited after daemon restart",
						head,
						dirty,
						0,
					)
					settleCancel()
					if serr != nil {
						continue
					}
					if settled {
						return
					}
				}
				if rerr := e.releaseTaskDispatch(cur.TaskID, cur.ID); rerr != nil {
					continue
				}
				return
			}
		}
	}()
}

func (e *Engine) activeForStop(id string) (*activeProcess, int64) {
	e.mu.Lock()
	ap := e.active[id]
	e.mu.Unlock()
	if ap == nil {
		return nil, 0
	}
	return ap, ap.lastActivityAt.Load()
}

// StopAllActive terminates and settles all running dispatches concurrently before a forced daemon shutdown.
func (e *Engine) StopAllActive(ctx context.Context, reason string) error {
	e.lifecycle.Lock()
	defer e.lifecycle.Unlock()

	running, err := e.store.ListRunningDispatches(ctx)
	if err != nil {
		return err
	}
	return e.stopAllActiveLocked(ctx, running, reason)
}

func (e *Engine) stopAllActiveLocked(ctx context.Context, running []protocol.Dispatch, reason string) error {
	type stopTarget struct {
		dispatch protocol.Dispatch
		ap       *activeProcess
	}
	targets := make([]stopTarget, 0, len(running))
	seen := make(map[string]struct{}, len(running))
	var errs []error
	for _, d := range running {
		ap, lastAct := e.activeForStop(d.ID)
		stoppedDisp, stopped, serr := e.store.StopDispatch(ctx, d.ID, reason, lastAct)
		if serr != nil {
			errs = append(errs, fmt.Errorf("stop dispatch %s: %w", d.ID, serr))
			continue
		}
		if !stopped {
			// Natural settlement can win after the running snapshot was taken.
			if stoppedDisp.ExecStatus != protocol.ExecStopped {
				seen[d.ID] = struct{}{}
			}
			continue
		}
		seen[d.ID] = struct{}{}
		targets = append(targets, stopTarget{dispatch: stoppedDisp, ap: ap})
	}
	// Also include tasks left running after an earlier unconfirmed stop.
	if runningTasks, terr := e.store.ListRunningTasks(ctx); terr != nil {
		errs = append(errs, fmt.Errorf("list running tasks: %w", terr))
	} else {
		for _, t := range runningTasks {
			if t.ActiveDispatchID == "" {
				continue
			}
			if _, ok := seen[t.ActiveDispatchID]; ok {
				continue
			}
			if d, derr := e.store.GetDispatch(ctx, t.ActiveDispatchID); derr != nil {
				errs = append(errs, fmt.Errorf("get dispatch %s: %w", t.ActiveDispatchID, derr))
			} else if d.ExecStatus == protocol.ExecStopped {
				ap, _ := e.activeForStop(d.ID)
				targets = append(targets, stopTarget{dispatch: d, ap: ap})
			}
		}
	}

	confirmed := make([]bool, len(targets))
	var wg sync.WaitGroup
	for i, tgt := range targets {
		wg.Add(1)
		go func(idx int, t stopTarget) {
			defer wg.Done()
			confirmed[idx] = terminateDispatch(t.ap, t.dispatch.PID, t.dispatch.PGID)
		}(i, tgt)
	}
	wg.Wait()

	for i, tgt := range targets {
		if !confirmed[i] {
			e.watchProcess(e.lifetimeCtx(), tgt.dispatch, tgt.ap)
			errs = append(errs, fmt.Errorf("terminate dispatch %s: process exit unconfirmed", tgt.dispatch.ID))
		} else if rerr := e.releaseTaskDispatch(tgt.dispatch.TaskID, tgt.dispatch.ID); rerr != nil {
			errs = append(errs, fmt.Errorf("release task %s dispatch %s: %w", tgt.dispatch.TaskID, tgt.dispatch.ID, rerr))
		}
		e.notifyWaiters(tgt.dispatch.ID)
	}
	return errors.Join(errs...)
}

func (e *Engine) releaseTaskDispatch(taskID, dispatchID string) error {
	releaseCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return e.store.ReleaseTaskDispatch(releaseCtx, taskID, dispatchID)
}

func (e *Engine) reserveName(repoRoot, name string) bool {
	key := repoRoot + "\x00" + name
	e.mu.Lock()
	defer e.mu.Unlock()
	if _, exists := e.pendingNames[key]; exists {
		return false
	}
	e.pendingNames[key] = struct{}{}
	return true
}

func (e *Engine) releaseName(repoRoot, name string) {
	key := repoRoot + "\x00" + name
	e.mu.Lock()
	delete(e.pendingNames, key)
	e.mu.Unlock()
}

func (e *Engine) prepareDispatch(ctx context.Context, agent, model, effort, serviceTier string) (driver.Driver, protocol.Dispatch, error) {
	drv, ok := e.registry.Get(agent)
	if !ok {
		return nil, protocol.Dispatch{}, &protocol.ErrorBody{
			Code:      "unknown_agent",
			Message:   fmt.Sprintf("Unknown agent %q.", agent),
			NextSteps: []string{"Use one of: " + strings.Join(e.registry.IDs(), ", ")},
		}
	}
	if _, err := exec.LookPath(drv.BinaryName()); err != nil {
		return nil, protocol.Dispatch{}, &protocol.ErrorBody{
			Code:      "agent_not_installed",
			Message:   fmt.Sprintf("Agent %q binary (%s) is not installed or not in PATH.", drv.ID(), drv.BinaryName()),
			NextSteps: []string{fmt.Sprintf("Install %s or run `forkeep doctor --json` to see available agents.", drv.BinaryName())},
		}
	}

	resolved, err := e.catalog.Resolve(ctx, drv.ID(), model, effort, false)
	if err != nil {
		return nil, protocol.Dispatch{}, err
	}
	tier, err := catalog.ResolveServiceTier(drv.ID(), drv.Capabilities().ServiceTier, serviceTier, resolved.SupportedServiceTiers)
	if err != nil {
		return nil, protocol.Dispatch{}, err
	}
	id := newID("disp")
	return drv, protocol.Dispatch{
		ID: id, AgentID: drv.ID(),
		ResolvedModel: resolved.ModelID, ResolvedEffort: resolved.Effort, ResolvedServiceTier: tier,
		ExecStatus: protocol.ExecRunning, WorkOutcome: protocol.OutcomeUnreported,
		ArtifactDir: filepath.Join(e.paths.DispatchesDir, id),
	}, nil
}

func (e *Engine) runtimeWritableDirs(drv driver.Driver, sandbox protocol.SandboxPolicy) ([]string, error) {
	if sandbox != protocol.SandboxWorkspaceWrite || !drv.Capabilities().WritableDirs || len(e.cfg.WritableDirs) == 0 {
		return nil, nil
	}
	dirs, err := config.FilterRuntimeWritableDirs(e.cfg.WritableDirs, e.paths)
	if err != nil {
		return nil, &protocol.ErrorBody{
			Code: "invalid_writable_dir", Message: err.Error(),
			NextSteps: []string{"Inspect writable_dirs in ~/.forkeep/config.json and run `forkeep doctor`."},
		}
	}
	return dirs, nil
}

func (e *Engine) prepareLaunchSpec(ctx context.Context, drv driver.Driver, workDir string, sandbox protocol.SandboxPolicy, resumeSessionID, effort, serviceTier string) (driver.LaunchSpec, error) {
	spec := driver.LaunchSpec{WorkDir: workDir, Sandbox: sandbox, ResumeSessionID: resumeSessionID, Effort: effort, ServiceTier: serviceTier}
	var err error
	if prep, ok := drv.(driver.LaunchPreparer); ok {
		spec, err = prep.PrepareLaunch(ctx, spec)
		if err != nil {
			var body *protocol.ErrorBody
			if errors.As(err, &body) {
				return driver.LaunchSpec{}, body
			}
			return driver.LaunchSpec{}, &protocol.ErrorBody{Code: "launch_prepare_failed", Message: err.Error()}
		}
	}
	spec.WritableDirs, err = e.runtimeWritableDirs(drv, sandbox)
	return spec, err
}

func validateTimeoutOverrides(wall int, idle *int) error {
	if err := config.ValidateWallTimeoutOverride(wall); err != nil {
		return &protocol.ErrorBody{Code: "invalid_argument", Message: err.Error()}
	}
	if idle == nil {
		return nil
	}
	if err := config.ValidateIdleTimeoutSec(*idle); err != nil {
		return &protocol.ErrorBody{Code: "invalid_argument", Message: err.Error()}
	}
	return nil
}

func (e *Engine) Spawn(ctx context.Context, req protocol.SpawnRequest) (protocol.SpawnResponse, error) {
	if err := validateTimeoutOverrides(req.WallTimeoutSec, req.IdleTimeoutSec); err != nil {
		return protocol.SpawnResponse{}, err
	}
	depth := 0
	if req.CallerDepth != nil {
		depth = *req.CallerDepth + 1
	}
	if depth > e.cfg.MaxDepth || (req.CallerDepth != nil && depth <= 0) {
		return protocol.SpawnResponse{}, &protocol.ErrorBody{
			Code:      "depth_limit_exceeded",
			Message:   fmt.Sprintf("Worker nesting limit (%d) exceeded (attempted depth %d).", e.cfg.MaxDepth, depth),
			NextSteps: []string{"Complete the task directly instead of spawning a sub-worker."},
		}
	}
	briefBytes, err := readBriefFile(req.SpecFile, "--spec-file")
	if err != nil {
		return protocol.SpawnResponse{}, err
	}
	name, err := validateTaskName(req.Name)
	if err != nil {
		return protocol.SpawnResponse{}, err
	}
	if req.Reuse && name == "" {
		return protocol.SpawnResponse{}, &protocol.ErrorBody{Code: "invalid_argument", Message: "--reuse requires --name"}
	}

	mode := req.Mode
	if mode == "" {
		mode = protocol.ModeReadonly
	}
	sandbox, err := e.resolveSandbox(mode, req.Sandbox)
	if err != nil {
		return protocol.SpawnResponse{}, err
	}

	placement := req.Worktree
	if mode != protocol.ModeEdit && mode != protocol.ModeReadonly {
		return protocol.SpawnResponse{}, &protocol.ErrorBody{Code: "invalid_argument", Message: "--mode must be readonly or edit"}
	}
	if placement != "" && placement != protocol.PlacementCurrent && placement != protocol.PlacementNewWorktree {
		return protocol.SpawnResponse{}, &protocol.ErrorBody{Code: "invalid_argument", Message: "--worktree must be current or new_worktree"}
	}
	if mode == protocol.ModeReadonly {
		placement = protocol.PlacementCurrent
	} else if placement == "" {
		placement = protocol.PlacementNewWorktree
	}

	cwd := req.Cwd
	if cwd == "" {
		cwd = "."
	}
	cwd, err = workspace.ResolveExistingDir(cwd)
	if err != nil {
		return protocol.SpawnResponse{}, &protocol.ErrorBody{
			Code:    "invalid_cwd",
			Message: fmt.Sprintf("Working directory %s does not exist or is not a directory: %v", req.Cwd, err),
		}
	}
	repoRoot, isGit, err := workspace.ResolveGitRoot(ctx, cwd)
	if err != nil {
		return protocol.SpawnResponse{}, &protocol.ErrorBody{
			Code:    "invalid_cwd",
			Message: err.Error(),
		}
	}

	// Reserve (repo_root, name) before looking up or creating a worktree so concurrent spawns
	// cannot double-create worktrees or double-run --setup-cmd. Release before reusing an
	// already-persisted task so reuseTask's own lifecycle lock arbitrates follow-ups.
	if name != "" {
		if !e.reserveName(repoRoot, name) {
			code := "task_name_exists"
			if req.Reuse {
				code = "task_already_running"
			}
			return protocol.SpawnResponse{}, &protocol.ErrorBody{
				Code:      code,
				Message:   fmt.Sprintf("Task %q is currently being initialized by another spawn.", name),
				NextSteps: []string{"Run `forkeep ps --cwd . --open --json` to inspect the task once initialization finishes."},
			}
		}
		nameReserved := true
		defer func() {
			if nameReserved {
				e.releaseName(repoRoot, name)
			}
		}()
		existing, ferr := e.store.FindOpenTaskByName(ctx, repoRoot, name)
		if ferr == nil {
			nameReserved = false
			e.releaseName(repoRoot, name)
			if !req.Reuse {
				return protocol.SpawnResponse{}, nameExistsError(name, existing.ID)
			}
			return e.reuseTask(ctx, existing, req, cwd)
		}
		if !errors.Is(ferr, store.ErrNotFound) {
			return protocol.SpawnResponse{}, &protocol.ErrorBody{Code: "store_error", Message: ferr.Error()}
		}
	}

	if req.BaseRef != "" && placement != protocol.PlacementNewWorktree {
		return protocol.SpawnResponse{}, &protocol.ErrorBody{Code: "invalid_argument", Message: "--base-ref requires a new isolated edit worktree"}
	}
	if strings.TrimSpace(req.SetupCmd) != "" && (mode != protocol.ModeEdit || placement != protocol.PlacementNewWorktree) {
		return protocol.SpawnResponse{}, &protocol.ErrorBody{
			Code:    "invalid_argument",
			Message: "--setup-cmd only applies when creating a new worktree (--mode edit --worktree new).",
		}
	}
	if req.AllowSharedEdit && (mode != protocol.ModeEdit || placement != protocol.PlacementCurrent) {
		return protocol.SpawnResponse{}, &protocol.ErrorBody{
			Code:    "invalid_argument",
			Message: "--allow-shared-edit only applies to in-place edit tasks (--mode edit --worktree current).",
		}
	}
	if mode == protocol.ModeEdit && placement == protocol.PlacementNewWorktree && !isGit {
		return protocol.SpawnResponse{}, &protocol.ErrorBody{
			Code:      "not_a_git_repo",
			Message:   "Cannot create an isolated git worktree outside a git repository.",
			NextSteps: []string{"Pass --mode readonly, or pass --worktree current --allow-in-place-no-git for non-git folders."},
		}
	}
	if mode == protocol.ModeEdit && !isGit && !req.AllowInPlaceNoGit {
		return protocol.SpawnResponse{}, &protocol.ErrorBody{
			Code:      "non_git_edit_requires_opt_in",
			Message:   "Editing outside a git repository requires explicit --allow-in-place-no-git.",
			NextSteps: []string{"Re-run with --allow-in-place-no-git or use --mode readonly."},
		}
	}

	drv, disp, err := e.prepareDispatch(ctx, req.Agent, req.Model, req.Effort, req.ServiceTier)
	if err != nil {
		return protocol.SpawnResponse{}, err
	}
	taskID := newID("task")
	worktreePath := cwd
	if placement == protocol.PlacementCurrent && isGit {
		worktreePath = repoRoot
	}
	var branchName, baseCommit string
	var warnings []string
	rollback := func() {}

	if placement == protocol.PlacementNewWorktree && mode == protocol.ModeEdit {
		target := workspace.WorktreePath(e.paths.WorktreesDir, repoRoot, taskID)
		release, err := e.reservePath(target, taskID)
		if err != nil {
			return protocol.SpawnResponse{}, err
		}
		defer release()
		wt, werr := workspace.CreateWorktree(ctx, repoRoot, e.paths.WorktreesDir, taskID, req.BaseRef, req.SetupCmd, e.verifyRollback)
		if werr != nil {
			return protocol.SpawnResponse{}, &protocol.ErrorBody{
				Code:    "worktree_create_failed",
				Message: werr.Error(),
			}
		}
		worktreePath = wt.WorktreePath
		branchName = wt.BranchName
		baseCommit = wt.BaseCommit
		warnings = append(warnings, wt.Warnings...)
		rollback = func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if err := e.verifyRollback(cleanup, wt.WorktreePath); err != nil {
				fmt.Fprintf(os.Stderr, "preserved %s: %v\n", wt.WorktreePath, err)
			} else if err := wt.Rollback(cleanup); err != nil {
				fmt.Fprintf(os.Stderr, "rollback worktree %s: %v\n", wt.WorktreePath, err)
			}
		}
		if ctx.Err() != nil {
			rollback()
			return protocol.SpawnResponse{}, ctx.Err()
		}
	} else if isGit {
		baseCommit, err = workspace.HeadCommit(ctx, repoRoot)
		if err != nil {
			return protocol.SpawnResponse{}, &protocol.ErrorBody{Code: "invalid_cwd", Message: err.Error()}
		}
		if ctx.Err() != nil {
			return protocol.SpawnResponse{}, ctx.Err()
		}
		if baseCommit == "" {
			baseCommit = workspace.EmptyTreeSHA(ctx, repoRoot)
		}
	}

	launchSpec, err := e.prepareLaunchSpec(ctx, drv, worktreePath, sandbox, "", disp.ResolvedEffort, disp.ResolvedServiceTier)
	if err != nil {
		rollback()
		return protocol.SpawnResponse{}, err
	}

	now := time.Now().Unix()
	title := strings.TrimSpace(req.Title)
	if title == "" {
		title = firstLineTitle(string(briefBytes))
	}

	task := protocol.Task{
		ID: taskID, Name: name, RepoRoot: repoRoot, Title: title, Mode: mode, Placement: placement,
		WorktreePath: worktreePath, BranchName: branchName, BaseCommit: baseCommit,
		Status: protocol.TaskRunning, ActiveDispatchID: disp.ID, SessionAgentID: drv.ID(), CreatedAt: now, UpdatedAt: now,
	}
	var initialNotice string
	if req.AllowSharedEdit {
		initialNotice = sharedWorkspaceNotice
		warnings = append(warnings, sharedWorkspaceWarning)
	}
	disp.Kind, disp.SeqNo, disp.Depth, disp.SandboxPolicy = protocol.DispatchInitial, 1, depth, sandbox
	e.lifecycle.Lock()
	resp, err := e.startDispatchLocked(ctx, drv, task, disp, launchSpec, string(briefBytes), initialNotice, warnings, req.WallTimeoutSec, req.IdleTimeoutSec, false, req.AllowSharedEdit)
	e.lifecycle.Unlock()
	if err != nil {
		rollback()
	}
	return resp, err
}

func (e *Engine) resolveReuseDispatch(task protocol.Task, sandbox protocol.SandboxPolicy, req protocol.SpawnRequest) (protocol.DispatchKind, error) {
	kind := protocol.DispatchRetry
	if task.ProviderSessionID != "" {
		kind = protocol.DispatchFollowup
		drv, ok := e.registry.Get(task.SessionAgentID)
		supportsTier := ok && drv.Capabilities().ServiceTier
		if err := catalog.ValidateFollowupServiceTier(task.SessionAgentID, supportsTier, req.ServiceTier); err != nil {
			return "", err
		}
	}
	return kind, validateReuseCompat(task, sandbox, req)
}

func (e *Engine) reuseTask(ctx context.Context, existing protocol.Task, req protocol.SpawnRequest, cwd string) (protocol.SpawnResponse, error) {
	var existingSandbox protocol.SandboxPolicy
	if prev, perr := e.store.LatestDispatch(ctx, existing.ID); perr == nil {
		existingSandbox = prev.SandboxPolicy
	}
	kind, err := e.resolveReuseDispatch(existing, existingSandbox, req)
	if err != nil {
		return protocol.SpawnResponse{}, err
	}
	resp, err := e.continueTask(ctx, kind, protocol.RetryRequest{
		TaskID: existing.ID, SpecFile: req.SpecFile, Cwd: cwd,
		Agent: existing.SessionAgentID, Model: req.Model, Effort: req.Effort, ServiceTier: req.ServiceTier,
		WallTimeoutSec: req.WallTimeoutSec, IdleTimeoutSec: req.IdleTimeoutSec,
	}, false, "", false, req.AllowSharedEdit, &req)
	if err != nil {
		return protocol.SpawnResponse{}, err
	}
	resp.Reused = true
	return resp, nil
}

func (e *Engine) Send(ctx context.Context, req protocol.SendRequest) (protocol.SendResponse, error) {
	if err := validateTimeoutOverrides(req.WallTimeoutSec, req.IdleTimeoutSec); err != nil {
		return protocol.SendResponse{}, err
	}
	return e.continueTask(ctx, protocol.DispatchFollowup, protocol.RetryRequest{
		TaskID: req.TaskID, SpecFile: req.BodyFile, Cwd: req.Cwd, Model: req.Model, Effort: req.Effort,
		WallTimeoutSec: req.WallTimeoutSec, IdleTimeoutSec: req.IdleTimeoutSec,
	}, req.Interrupt, strings.TrimSpace(req.IfDispatchID), req.PromoteEdit, req.AllowSharedEdit, nil)
}

func (e *Engine) Retry(ctx context.Context, req protocol.RetryRequest) (protocol.SpawnResponse, error) {
	if err := validateTimeoutOverrides(req.WallTimeoutSec, req.IdleTimeoutSec); err != nil {
		return protocol.SpawnResponse{}, err
	}
	return e.continueTask(ctx, protocol.DispatchRetry, req, false, "", false, false, nil)
}

const retryBreakerThreshold = 3

func checkTaskWorkspace(path string) error {
	if st, err := os.Stat(path); err != nil || !st.IsDir() {
		return &protocol.ErrorBody{
			Code:    "invalid_cwd",
			Message: fmt.Sprintf("Task workspace %s is missing or no longer a directory.", path),
		}
	}
	return nil
}

func (e *Engine) continuationPolicy(mode protocol.TaskMode, sandbox protocol.SandboxPolicy, promoteEdit bool) (protocol.TaskMode, protocol.SandboxPolicy, error) {
	if promoteEdit && mode == protocol.ModeReadonly {
		return protocol.ModeEdit, protocol.SandboxWorkspaceWrite, nil
	}
	resolved, err := e.resolveSandbox(mode, sandbox)
	return mode, resolved, err
}

func activeDispatchChangedErr(task protocol.Task, expectedID, currentID string) *protocol.ErrorBody {
	next := fmt.Sprintf("Inspect current state with `forkeep ps --json` before retrying `forkeep send --task %s`.", task.ID)
	if currentID != "" {
		next = fmt.Sprintf("Inspect current dispatch %s with `forkeep wait %s --json` or `forkeep ps --json` before retrying `forkeep send --task %s`.", currentID, currentID, task.ID)
	}
	msg := fmt.Sprintf("Task %s active dispatch changed concurrently (current: %q).", task.ID, currentID)
	if expectedID != "" {
		msg = fmt.Sprintf("Task %s current dispatch is %q, expected %q.", task.ID, currentID, expectedID)
	}
	return &protocol.ErrorBody{
		Code:    "active_dispatch_changed",
		Message: msg,
		Data: map[string]any{
			"task_id":              task.ID,
			"expected_dispatch_id": expectedID,
			"current_dispatch_id":  currentID,
			"active_dispatch_id":   task.ActiveDispatchID,
			"task_status":          task.Status,
		},
		NextSteps: []string{next},
	}
}

func (e *Engine) continueTask(ctx context.Context, kind protocol.DispatchKind, req protocol.RetryRequest, interrupt bool, ifDispatchID string, promoteEdit, allowSharedEdit bool, reuseReq *protocol.SpawnRequest) (protocol.SpawnResponse, error) {
	flagName := "--spec-file"
	if kind == protocol.DispatchFollowup && reuseReq == nil {
		flagName = "--body-file"
	}
	body, err := readBriefFile(req.SpecFile, flagName)
	if err != nil {
		return protocol.SpawnResponse{}, err
	}
	task, err := e.resolveTask(ctx, req.TaskID, req.Cwd)
	if err != nil {
		return protocol.SpawnResponse{}, err
	}
	if task.Status == protocol.TaskClosed {
		return protocol.SpawnResponse{}, validateTaskRunnable(task)
	}
	checkIfDispatch := func(t protocol.Task, latest protocol.Dispatch) error {
		if ifDispatchID == "" {
			return nil
		}
		if currentID := cmp.Or(t.ActiveDispatchID, latest.ID); currentID != ifDispatchID {
			return activeDispatchChangedErr(t, ifDispatchID, currentID)
		}
		return nil
	}
	prev, err := e.store.LatestDispatch(ctx, task.ID)
	if err != nil {
		return protocol.SpawnResponse{}, err
	}
	if err := checkIfDispatch(task, prev); err != nil {
		return protocol.SpawnResponse{}, err
	}
	if task.Status == protocol.TaskRunning && !interrupt {
		return protocol.SpawnResponse{}, validateTaskRunnable(task)
	}
	if kind == protocol.DispatchFollowup && task.ProviderSessionID == "" {
		return protocol.SpawnResponse{}, noResumableSessionErr(task)
	}
	if kind == protocol.DispatchRetry && !req.Force {
		if berr := e.checkRetryBreaker(ctx, task); berr != nil {
			return protocol.SpawnResponse{}, berr
		}
	}

	agent := req.Agent
	if agent == "" {
		agent = task.SessionAgentID
	}
	model, effort := req.Model, req.Effort
	agent = strings.TrimSpace(agent)
	sameAgent := strings.EqualFold(agent, prev.AgentID)
	if sameAgent && model == "" {
		model = prev.ResolvedModel
		if effort == "" {
			effort = prev.ResolvedEffort
		}
	}
	serviceTier := req.ServiceTier
	if sameAgent && kind == protocol.DispatchRetry && strings.TrimSpace(serviceTier) == "" {
		serviceTier = prev.ResolvedServiceTier
		if serviceTier == "" && prev.Kind == protocol.DispatchFollowup && prev.ProviderSessionID != "" {
			serviceTier, err = e.store.SessionServiceTier(ctx, prev.TaskID, prev.AgentID, prev.ProviderSessionID)
			if err != nil {
				return protocol.SpawnResponse{}, err
			}
		}
	}
	expectedActiveID := task.ActiveDispatchID
	expectedSessionID := task.ProviderSessionID
	// Resolve binary & model outside lifecycle.Lock so network catalog probes never block other operations.
	drv, disp, err := e.prepareDispatch(ctx, agent, model, effort, serviceTier)
	if err != nil {
		return protocol.SpawnResponse{}, err
	}
	if err := checkTaskWorkspace(task.WorktreePath); err != nil {
		return protocol.SpawnResponse{}, err
	}
	_, wantSandbox, err := e.continuationPolicy(task.Mode, prev.SandboxPolicy, promoteEdit)
	if err != nil {
		// A concurrent --promote-edit may have committed between reading task and prev.
		if fresh, gerr := e.store.GetTask(ctx, task.ID); gerr == nil {
			_, wantSandbox, err = e.continuationPolicy(fresh.Mode, prev.SandboxPolicy, promoteEdit)
		}
		if err != nil {
			return protocol.SpawnResponse{}, err
		}
	}
	resumeID := ""
	if kind == protocol.DispatchFollowup {
		resumeID = expectedSessionID
	}
	launchSpec, err := e.prepareLaunchSpec(ctx, drv, task.WorktreePath, wantSandbox, resumeID, disp.ResolvedEffort, disp.ResolvedServiceTier)
	if err != nil {
		return protocol.SpawnResponse{}, err
	}

	e.lifecycle.Lock()
	defer e.lifecycle.Unlock()

	task, err = e.store.GetTask(ctx, task.ID)
	if err == nil && e.reservedLocked(task.WorktreePath, "") {
		return protocol.SpawnResponse{}, workspaceBusyError(task.WorktreePath, nil)
	}
	if err != nil {
		return protocol.SpawnResponse{}, notFoundErr("task", task.ID)
	}
	if task.Status == protocol.TaskClosed {
		return protocol.SpawnResponse{}, validateTaskRunnable(task)
	}

	previous, err := e.store.LatestDispatch(ctx, task.ID)
	if err != nil {
		return protocol.SpawnResponse{}, err
	}
	if err := checkIfDispatch(task, previous); err != nil {
		return protocol.SpawnResponse{}, err
	}
	if reuseReq != nil {
		kind, err = e.resolveReuseDispatch(task, previous.SandboxPolicy, *reuseReq)
		if err != nil {
			return protocol.SpawnResponse{}, err
		}
	}
	if kind == protocol.DispatchRetry && !req.Force {
		if berr := e.checkRetryBreaker(ctx, task); berr != nil {
			return protocol.SpawnResponse{}, berr
		}
	}
	if kind == protocol.DispatchFollowup && task.SessionAgentID != drv.ID() {
		return protocol.SpawnResponse{}, &protocol.ErrorBody{
			Code:      "session_agent_changed",
			Message:   fmt.Sprintf("Task %s switched agent from %q to %q concurrently; refusing cross-driver resume.", task.ID, drv.ID(), task.SessionAgentID),
			NextSteps: []string{fmt.Sprintf("Re-run `forkeep send --task %s --body-file <file> --json`.", task.ID)},
		}
	}

	if kind == protocol.DispatchFollowup && expectedSessionID != "" && task.ProviderSessionID != expectedSessionID {
		return protocol.SpawnResponse{}, &protocol.ErrorBody{
			Code:      "session_changed",
			Message:   fmt.Sprintf("Task %s session changed concurrently before send; refusing stale follow-up.", task.ID),
			NextSteps: []string{fmt.Sprintf("Inspect current state with `forkeep ps --json` before retrying `forkeep send --task %s`.", task.ID)},
		}
	}

	// Refuse before stopping an active process if there is no session ID to resume,
	// or if --promote-edit / --allow-shared-edit options are invalid for this task.
	if kind == protocol.DispatchFollowup && task.ProviderSessionID == "" {
		return protocol.SpawnResponse{}, noResumableSessionErr(task)
	}
	if err := checkTaskWorkspace(task.WorktreePath); err != nil {
		return protocol.SpawnResponse{}, err
	}
	targetMode, sandbox, err := e.continuationPolicy(task.Mode, previous.SandboxPolicy, promoteEdit)
	if err != nil {
		return protocol.SpawnResponse{}, err
	}
	promoted := targetMode != task.Mode
	if targetMode == protocol.ModeEdit && (promoted || task.BaseCommit != "") {
		curRoot, isGit, ierr := workspace.ResolveGitRoot(ctx, task.WorktreePath)
		if ierr != nil {
			return protocol.SpawnResponse{}, &protocol.ErrorBody{Code: "invalid_cwd", Message: ierr.Error()}
		}
		sameRepo := isGit
		if sameRepo && task.BaseCommit != "" {
			wantRoot := task.WorktreePath
			if task.Placement == protocol.PlacementCurrent {
				wantRoot = task.RepoRoot
			}
			sameRepo = workspace.PathWithin(wantRoot, curRoot) && workspace.PathWithin(curRoot, wantRoot)
		}
		if !sameRepo {
			msg := fmt.Sprintf("Workspace %s is no longer the original git repository; refusing in-place edit.", task.WorktreePath)
			if promoted {
				msg = "Promoting a readonly task to edit requires a git repository."
			}
			return protocol.SpawnResponse{}, &protocol.ErrorBody{
				Code:      "non_git_edit_requires_opt_in",
				Message:   msg,
				NextSteps: []string{"Spawn a new task with `--mode edit --worktree current --allow-in-place-no-git` for non-git folders."},
			}
		}
	}
	if allowSharedEdit && (targetMode != protocol.ModeEdit || task.Placement != protocol.PlacementCurrent) {
		return protocol.SpawnResponse{}, &protocol.ErrorBody{
			Code:    "invalid_argument",
			Message: "--allow-shared-edit only applies to in-place edit tasks (--mode edit --worktree current).",
		}
	}
	// Pre-check write lease before stopping an active dispatch so a conflicting writer
	// never causes --interrupt to kill the running task without a replacement.
	if task.Status == protocol.TaskRunning && interrupt && targetMode == protocol.ModeEdit && !allowSharedEdit {
		if other, lerr := e.findActiveEditOtherThan(ctx, task.ID, task.WorktreePath); lerr != nil {
			return protocol.SpawnResponse{}, &protocol.ErrorBody{Code: "store_error", Message: lerr.Error()}
		} else if other != nil {
			return protocol.SpawnResponse{}, workspaceBusyError(task.WorktreePath, other)
		}
	}
	if task.Status == protocol.TaskRunning && interrupt {
		if _, err := e.runtimeWritableDirs(drv, sandbox); err != nil {
			return protocol.SpawnResponse{}, err
		}
	}

	interrupted := false
	interruptedDispatchID := ""
	if task.Status == protocol.TaskRunning {
		if !interrupt {
			return protocol.SpawnResponse{}, validateTaskRunnable(task)
		}
		if task.ActiveDispatchID != expectedActiveID {
			return protocol.SpawnResponse{}, activeDispatchChangedErr(task, expectedActiveID, task.ActiveDispatchID)
		}
		stopRes, serr := e.stopLocked(ctx, task.ActiveDispatchID, "interrupted_by_send")
		if serr != nil {
			return protocol.SpawnResponse{}, serr
		}
		if !stopRes.Confirmed {
			return protocol.SpawnResponse{}, &protocol.ErrorBody{
				Code:    "interrupt_stop_unconfirmed",
				Message: fmt.Sprintf("Previous dispatch %s could not confirm process exit; refusing to resume session.", stopRes.DispatchID),
				NextSteps: []string{
					fmt.Sprintf("Verify the process exited with `forkeep ps --json` before retrying `forkeep send --task %s`.", task.ID),
				},
			}
		}
		task, err = e.store.GetTask(ctx, task.ID)
		if err != nil {
			return protocol.SpawnResponse{}, err
		}
		if stopRes.ExecStatus == protocol.ExecStopped {
			interrupted = true
			interruptedDispatchID = stopRes.DispatchID
		}
	}

	task.Mode = targetMode
	disp.Depth, disp.Kind, disp.SandboxPolicy = previous.Depth, kind, sandbox
	var delta string
	var warnings []string
	if (kind == protocol.DispatchFollowup) != (resumeID != "") {
		// Fall back to -c if fresh vs resume flipped while waiting for the lifecycle lock.
		launchSpec.UseEffortFlag = false
	}
	if kind == protocol.DispatchFollowup {
		// A named retry may have become a resume while launch preparation ran.
		disp.ResolvedServiceTier = ""
		disp.ProviderSessionID = task.ProviderSessionID
		if interrupted {
			disp.DeltaInjected = true
			delta = "[Forkeep Interrupt Notice]\nYour previous turn was interrupted mid-flight by the coordinator. Check current workspace state (`git status` / `git diff`) before editing so you account for any partial changes.\n"
			warnings = append(warnings, "interrupted_previous_dispatch")
		} else {
			disp.DeltaInjected, delta = workspace.ComputeDelta(ctx, task.WorktreePath, task.LastHeadSHA, task.LastDirtyHash)
			if disp.DeltaInjected {
				warnings = append(warnings, "external_delta_injected: workspace changed since previous turn; worker was notified to re-read files")
			}
		}
	}
	if promoted {
		disp.DeltaInjected = true
		delta = "[Forkeep Mode Promotion]\nThis task has been promoted from readonly to edit (workspace_write). You may now modify files in this workspace as instructed below.\n\n" + delta
		warnings = append(warnings, "promoted_to_edit: task mode upgraded from readonly to edit (workspace_write)")
	}
	if allowSharedEdit {
		disp.DeltaInjected = true
		delta = sharedWorkspaceNotice + "\n" + delta
		warnings = append(warnings, sharedWorkspaceWarning)
	}
	resp, err := e.startDispatchLocked(ctx, drv, task, disp, launchSpec, string(body), delta, warnings, req.WallTimeoutSec, req.IdleTimeoutSec, promoted, allowSharedEdit)
	if err != nil {
		return protocol.SpawnResponse{}, err
	}
	resp.InterruptedDispatchID = interruptedDispatchID
	return resp, nil
}

func (e *Engine) startDispatchLocked(ctx context.Context, drv driver.Driver, task protocol.Task, disp protocol.Dispatch, launchSpec driver.LaunchSpec, body, delta string, warnings []string, wallSec int, idleSec *int, promoteToEdit, allowSharedEdit bool) (protocol.SpawnResponse, error) {
	creator := ""
	if disp.Kind == protocol.DispatchInitial {
		creator = task.ID
	}
	if e.reservedLocked(task.WorktreePath, creator) {
		return protocol.SpawnResponse{}, workspaceBusyError(task.WorktreePath, nil)
	}
	if err := checkTaskWorkspace(task.WorktreePath); err != nil {
		return protocol.SpawnResponse{}, err
	}
	// Paths may have changed while waiting for the lifecycle lock or an interrupted worker.
	if err := checkTaskWorkspace(task.WorktreePath); err != nil {
		return protocol.SpawnResponse{}, err
	}
	dirs, err := e.runtimeWritableDirs(drv, disp.SandboxPolicy)
	if err != nil {
		return protocol.SpawnResponse{}, err
	}
	launchSpec.WritableDirs = dirs
	disp.TaskID = task.ID
	disp.StartedAt = time.Now().Unix()
	disp.LastActivityAt = disp.StartedAt
	if wallSec == 0 {
		wallSec = e.cfg.WallTimeoutSec
	}
	wallTimeout := time.Duration(wallSec) * time.Second
	idleTimeout, disableIdleTimeout, idleWarnAfter := resolveIdleTimeout(e.cfg.IdleTimeoutSec, disp.ResolvedEffort, idleSec)
	effectiveIdleSec := int(idleTimeout / time.Second)
	disp.EffectiveWallTimeoutSec = &wallSec
	disp.EffectiveIdleTimeoutSec = &effectiveIdleSec
	acquireLease := task.Mode == protocol.ModeEdit && !allowSharedEdit
	if disp.Kind == protocol.DispatchInitial {
		err = e.store.CreateTaskAndDispatch(ctx, task, disp, acquireLease)
	} else {
		err = e.store.StartFollowupOrRetryDispatch(ctx, task.ID, disp, disp.Kind == protocol.DispatchRetry, acquireLease, promoteToEdit)
	}
	if errors.Is(err, store.ErrLeaseBusy) {
		holder, _ := e.findActiveEditOtherThan(ctx, "", task.WorktreePath)
		return protocol.SpawnResponse{}, workspaceBusyError(task.WorktreePath, holder)
	}
	if errors.Is(err, store.ErrNameExists) {
		existing, _ := e.store.FindOpenTaskByName(ctx, task.RepoRoot, task.Name)
		return protocol.SpawnResponse{}, nameExistsError(task.Name, existing.ID)
	}
	if err != nil {
		return protocol.SpawnResponse{}, &protocol.ErrorBody{Code: "store_error", Message: err.Error()}
	}
	launchSpec.Prompt = supervisor.BuildWorkerPrompt(task.ID, disp.ID, disp.Depth, e.cfg.MaxDepth, delta, body, disp.Kind == protocol.DispatchFollowup)
	e.launchBackground(drv, task, disp, launchSpec, wallTimeout, idleTimeout, disableIdleTimeout, idleWarnAfter)
	return protocol.SpawnResponse{
		TaskID: task.ID, TaskName: task.Name, DispatchID: disp.ID, AgentID: disp.AgentID,
		ResolvedModel: disp.ResolvedModel, ResolvedEffort: disp.ResolvedEffort, ResolvedServiceTier: disp.ResolvedServiceTier,
		SandboxPolicy: disp.SandboxPolicy, WorktreePath: task.WorktreePath, BranchName: task.BranchName, ExecStatus: disp.ExecStatus, Warnings: warnings,
		NextSteps: []string{fmt.Sprintf("Run `forkeep wait %s --json` to await completion.", disp.ID)},
	}, nil
}

const (
	persistentDefaultIdleTimeoutSec = 900
	persistentIdleWarnAfter         = 5 * time.Minute
)

func resolveIdleTimeout(cfgSec int, resolvedEffort string, override *int) (idle time.Duration, disable bool, warnAfter time.Duration) {
	if override != nil {
		cfgSec = *override
	} else if strings.EqualFold(resolvedEffort, "persistent") && cfgSec == config.DefaultConfig().IdleTimeoutSec {
		return persistentDefaultIdleTimeoutSec * time.Second, false, persistentIdleWarnAfter
	}
	return time.Duration(cfgSec) * time.Second, cfgSec == 0, 0
}

func resolveCumulativeUsage(current, prev *protocol.TokenUsage) (delta, total *protocol.TokenUsage) {
	if current == nil {
		return nil, nil
	}
	tot := *current
	d := tot
	if prev != nil {
		if tot.InputTokens < prev.InputTokens || tot.CachedInputTokens < prev.CachedInputTokens ||
			tot.OutputTokens < prev.OutputTokens || tot.ReasoningOutputTokens < prev.ReasoningOutputTokens {
			// A reset invalidates this delta, but the snapshot seeds the next dispatch.
			return nil, &tot
		}
		d.InputTokens -= prev.InputTokens
		d.CachedInputTokens -= prev.CachedInputTokens
		d.OutputTokens -= prev.OutputTokens
		d.ReasoningOutputTokens -= prev.ReasoningOutputTokens
	}
	d.CachedInputTokens = min(d.CachedInputTokens, d.InputTokens)
	d.ReasoningOutputTokens = min(d.ReasoningOutputTokens, d.OutputTokens)
	if d == (protocol.TokenUsage{}) {
		return nil, &tot
	}
	return &d, &tot
}

const (
	maxRecentActions          = 5
	maxRecentActionBytes      = 256
	maxRecentActionsTotalByte = 1024
)

func appendRecentAction(existing []string, rawText string) []string {
	action := supervisor.CollapseAndTruncateUTF8(rawText, maxRecentActionBytes)
	if action == "" {
		return existing
	}
	start := max(0, len(existing)-(maxRecentActions-1))
	candidates := append(existing[start:len(existing):len(existing)], action)
	total := 2 // "[]"
	keepFrom := len(candidates)
	for i := len(candidates) - 1; i >= 0; i-- {
		entrySize := encodedJSONSize(candidates[i])
		sep := 0
		if keepFrom < len(candidates) {
			sep = 1
		}
		if keepFrom < len(candidates) && total+sep+entrySize > maxRecentActionsTotalByte {
			break
		}
		total += sep + entrySize
		keepFrom = i
	}
	out := make([]string, len(candidates)-keepFrom)
	copy(out, candidates[keepFrom:])
	return out
}

func (e *Engine) dispatchWriterDone(dispatchID string) <-chan struct{} {
	e.mu.Lock()
	ap := e.active[dispatchID]
	e.mu.Unlock()
	if ap == nil {
		return nil
	}
	select {
	case <-ap.done:
		return nil
	default:
		return ap.done
	}
}

func unconfirmedStopNextSteps(dispatchID, taskID string) []string {
	check := "Inspect task and process status with `forkeep ps --json` before reusing the workspace or closing the task."
	if taskID != "" {
		check = fmt.Sprintf("Inspect task %s with `forkeep ps --json` before reusing the workspace or closing it.", taskID)
	}
	return []string{
		check,
		fmt.Sprintf("Re-run `forkeep stop %s` to re-check exit status, and verify process identity for dispatch %s before taking manual action.", dispatchID, dispatchID),
	}
}

func (e *Engine) launchBackground(drv driver.Driver, task protocol.Task, disp protocol.Dispatch, launchSpec driver.LaunchSpec,
	wallTimeout, idleTimeout time.Duration, disableIdleTimeout bool, idleWarnAfter time.Duration) {
	launchSpec.WorkDir = task.WorktreePath
	launchSpec.Model = disp.ResolvedModel
	launchSpec.Effort = disp.ResolvedEffort
	launchSpec.ServiceTier = disp.ResolvedServiceTier
	launchSpec.Sandbox = disp.SandboxPolicy
	launchSpec.ResumeSessionID = disp.ProviderSessionID

	runCtx, cancel := context.WithCancel(context.Background())
	ap := &activeProcess{taskID: task.ID, startedAt: time.Now(), cancel: cancel, done: make(chan struct{})}
	ap.lastActivityAt.Store(disp.StartedAt)
	e.mu.Lock()
	e.active[disp.ID] = ap
	e.mu.Unlock()

	go func() {
		defer func() {
			cancel()
			e.mu.Lock()
			delete(e.active, disp.ID)
			e.mu.Unlock()
			e.notifyWaiters(disp.ID)
		}()

		res := supervisor.Run(runCtx, supervisor.RunParams{
			TaskID:             task.ID,
			DispatchID:         disp.ID,
			Depth:              disp.Depth,
			SocketPath:         e.paths.SocketPath,
			DataDir:            e.paths.DataDir,
			ArtifactDir:        disp.ArtifactDir,
			WorkDir:            task.WorktreePath,
			Driver:             drv,
			LaunchSpec:         launchSpec,
			WallTimeout:        wallTimeout,
			IdleTimeout:        idleTimeout,
			IdleWarnAfter:      idleWarnAfter,
			DisableIdleTimeout: disableIdleTimeout,
			CleanupGroup:       e.cleanupGroup,
			OnStarted: func(pid, pgid int) {
				ap.pid, ap.pgid = pid, pgid
				if e.beforePersist != nil {
					e.beforePersist()
				}
				if err := e.store.UpdateDispatchProcess(context.Background(), disp.ID, pid, pgid); err != nil {
					fmt.Fprintf(os.Stderr, "%s [engine] warning: update_dispatch_process dispatch=%s pid=%d pgid=%d error=%q\n",
						time.Now().UTC().Format(time.RFC3339), disp.ID, pid, pgid, err)
				}
			},
			OnSessionBound: func(sessionID string) {
				_ = e.store.BindDispatchSession(context.Background(), disp.ID, task.ID, sessionID)
			},
			OnEvent: func(ev protocol.NormalizedEvent) {
				if ev.Timestamp > 0 {
					supervisor.StoreMaxInt64(&ap.lastActivityAt, ev.Timestamp)
				}
				if ev.Kind == protocol.EventToolCall && ev.ToolPhase != protocol.ToolPhaseCompleted && ev.Text != "" {
					ap.mu.Lock()
					ap.recentActions = appendRecentAction(ap.recentActions, ev.Text)
					ap.mu.Unlock()
				}
				e.publishLogEvent(disp.ID, ev)
			},
			OnActivity: func(ts int64) {
				supervisor.StoreMaxInt64(&ap.lastActivityAt, ts)
			},
			OnStderrLine: func(total int) {
				supervisor.StoreMaxInt64(&ap.stderrLines, int64(total))
			},
			OnStallWarning: func(total int) {
				supervisor.StoreMaxInt64(&ap.stallWarningCount, int64(total))
			},
		})

		ap.exitPending = res.HasStarted && !res.ProcessExitConfirmed
		close(ap.done)
		if runCtx.Err() != nil {
			return
		}

		wsCtx, wsCancel := context.WithTimeout(context.Background(), cmp.Or(e.settleWorkspaceTimeout, 10*time.Second))
		// Readonly workers (and dispatches that never started) cannot mutate the repo;
		// skipping workspace diff avoids attaching unrelated pre-existing dirty files.
		includeDiff := task.Mode != protocol.ModeReadonly && res.HasStarted
		wsRes := workspace.SettleWorkspace(wsCtx, task.WorktreePath, task.BaseCommit, includeDiff)
		wsCancel()
		snap := wsRes.Snapshot
		changedFiles, changedTotal := capStringSlice(wsRes.Diff.ChangedFiles, maxReportChangedFiles)
		diffStat := capDiffStat(wsRes.Diff.DiffStat, task.ID, maxReportChangedFiles)

		var diffScope, diffState string
		if !includeDiff {
			diffState = protocol.DiffStateSkipped
		} else if wsRes.IsGit {
			switch {
			case wsRes.DiffErr == nil:
				diffScope = protocol.DiffScopeWorkspaceSinceTaskBase
				diffState = protocol.DiffStateOK
			case wsRes.DiffPartial:
				diffScope = protocol.DiffScopeWorkspaceSinceTaskBase
				diffState = protocol.DiffStatePartial
			default:
				diffState = protocol.DiffStateUnavailable
			}
		} else {
			diffState = protocol.DiffStateUnavailable
		}

		caps := drv.Capabilities()
		toolEditedFiles, toolEditedTotal := capStringSlice(res.ToolEditedFiles, maxReportChangedFiles)
		var editEvidence string
		if task.Mode != protocol.ModeReadonly {
			incompleteEvidence := res.OutputIncomplete || res.SkippedOversizedStdout ||
				(res.HasFailedFileChange && (diffState != protocol.DiffStateOK || len(wsRes.Diff.ChangedFiles) > 0))
			switch {
			case (len(res.ToolEditedFiles) > 0 || caps.StructuredFileChanges) && incompleteEvidence:
				editEvidence = protocol.EditEvidencePartial
			case len(res.ToolEditedFiles) > 0 || (caps.StructuredFileChanges && diffState == protocol.DiffStateOK && len(wsRes.Diff.ChangedFiles) == 0):
				editEvidence = protocol.EditEvidenceProviderEvents
			default:
				editEvidence = protocol.EditEvidenceUnavailable
			}
		}

		usage, usageTotal := res.Usage, (*protocol.TokenUsage)(nil)
		if res.Usage != nil && caps.CumulativeUsage {
			usageCtx, usageCancel := context.WithTimeout(context.Background(), 10*time.Second)
			prev, perr := e.store.PreviousSessionUsage(usageCtx, disp.ID)
			usageCancel()
			if perr != nil {
				if !errors.Is(perr, store.ErrMissingUsageBaseline) {
					fmt.Fprintf(os.Stderr, "previous session usage %s: %v\n", disp.ID, perr)
				}
				tot := *res.Usage
				usage, usageTotal = nil, &tot
			} else {
				usage, usageTotal = resolveCumulativeUsage(res.Usage, prev)
			}
		}

		awakeSec := res.AwakeDurationSec
		var awakePtr *int64
		if res.HasStarted {
			awakePtr = &awakeSec
		}
		archiveMsg := cmp.Or(res.LastMessage, res.PartialMessage)

		var report *protocol.WorkerReport
		summaryReplaced := false
		if res.HasStarted {
			outcome, summary := protocol.OutcomeUnreported, archiveMsg
			var outcomeSource protocol.OutcomeSource
			var question string
			if res.ExecStatus == protocol.ExecCompleted {
				switch {
				case res.StdinTruncated && !res.TurnCompleted:
					summary = "(completed without confirmed turn completion after incomplete stdin delivery; inspect final_message_path or `forkeep logs`)"
					summaryReplaced = true
				case res.LastMessage == "":
					summaryReplaced = true
					switch {
					case res.SkippedOversizedStdout:
						summary = "(completed with an oversized stdout line or normalized event skipped; inspect raw.stdout.log in artifact_dir)"
					case res.PartialMessage != "":
						summary = "(completed without a confirmed final answer; only pre-tool/commentary text was observed — inspect final_message_path or `forkeep logs`)"
					default:
						summary = "(completed with empty final message; inspect logs with `forkeep logs`)"
					}
				default:
					outcome, outcomeSource, question, summary = supervisor.ParseWorkerFooter(res.LastMessage)
					if summary == "" {
						summary = "(completed with empty final message; inspect logs with `forkeep logs`)"
					}
				}
			}
			report = &protocol.WorkerReport{
				Outcome:              outcome,
				OutcomeSource:        outcomeSource,
				Summary:              summary,
				Question:             question,
				ChangedFiles:         changedFiles,
				ChangedFilesTotal:    changedTotal,
				DiffStat:             diffStat,
				DiffScope:            diffScope,
				DiffState:            diffState,
				ToolEditedFiles:      toolEditedFiles,
				ToolEditedFilesTotal: toolEditedTotal,
				EditEvidence:         editEvidence,
				Usage:                usage,
				UsageTotal:           usageTotal,
				AwakeDurationSec:     awakePtr,
				StderrLines:          res.StderrLines,
				StallWarningCount:    res.StallWarningCount,
				ExitSignal:           res.ExitSignal,
				OutputIncomplete:     res.OutputIncomplete,
			}
		}
		var reportTruncated bool
		if report != nil && len(report.Summary) > supervisor.MaxSummaryBytes {
			report.Summary = supervisor.TruncateSummary(report.Summary)
			reportTruncated = true
		}
		if report != nil && len(report.Question) > supervisor.MaxQuestionBytes {
			report.Question = supervisor.TruncateQuestion(report.Question)
			reportTruncated = true
		}
		if report != nil && archiveMsg != "" && (reportTruncated || len(archiveMsg) > supervisor.MaxSummaryBytes || summaryReplaced) {
			path := filepath.Join(disp.ArtifactDir, "final_message.md")
			if info, err := os.Stat(path); err == nil && info.Mode().IsRegular() && info.Size() == int64(len(archiveMsg)) {
				report.FinalMessagePath = path
			}
		}

		var exitCodePtr *int
		if res.HasExitCode {
			exitCodePtr = &res.ExitCode
		}
		confirmed := !ap.exitPending
		_, err := e.store.SettleDispatchWithExit(
			context.Background(),
			disp.ID,
			res.ExecStatus,
			report,
			exitCodePtr,
			res.ErrorMessage,
			snap.HeadSHA,
			snap.DirtyHash,
			ap.lastActivityAt.Load(), confirmed,
		)
		if !confirmed {
			disp.PID, disp.PGID = ap.pid, ap.pgid
			e.watchOrphanDispatch(e.lifetimeCtx(), disp)
		}
		if err != nil {
			fmt.Fprintf(os.Stderr, "settle dispatch %s: %v\n", disp.ID, err)
		}
	}()
}

func (e *Engine) Stop(ctx context.Context, req protocol.StopRequest) (protocol.StopResponse, error) {
	reason := req.Reason
	if reason == "" {
		reason = "stopped_by_operator"
	}
	e.lifecycle.Lock()
	defer e.lifecycle.Unlock()
	return e.stopLocked(ctx, req.DispatchID, reason)
}

func (e *Engine) stopLocked(ctx context.Context, dispatchID, reason string) (protocol.StopResponse, error) {
	ap, lastAct := e.activeForStop(dispatchID)
	d, stopped, err := e.store.StopDispatch(ctx, dispatchID, reason, lastAct)
	if errors.Is(err, store.ErrNotFound) {
		return protocol.StopResponse{}, notFoundErr("dispatch", dispatchID)
	}
	if err != nil {
		return protocol.StopResponse{}, err
	}
	var confirmed bool
	if stopped {
		// The supervisor owns termination, including cancellation during startup.
		confirmed = terminateDispatch(ap, d.PID, d.PGID)
	} else {
		e.mu.Lock()
		_, watching := e.orphans[d.ID]
		e.mu.Unlock()
		confirmed = ap == nil && !watching && supervisor.ProcessGone(d.PID, d.PGID)
	}
	if confirmed {
		if rerr := e.releaseTaskDispatch(d.TaskID, d.ID); rerr != nil {
			return protocol.StopResponse{}, rerr
		}
	} else {
		e.watchProcess(e.lifetimeCtx(), d, ap)
	}
	if stopped {
		e.notifyWaiters(d.ID)
	}
	resp := protocol.StopResponse{DispatchID: d.ID, TaskID: d.TaskID, ExecStatus: d.ExecStatus, Confirmed: confirmed}
	if !confirmed {
		resp.NextSteps = unconfirmedStopNextSteps(d.ID, d.TaskID)
	}
	return resp, nil
}

func (e *Engine) CloseTask(ctx context.Context, req protocol.CloseRequest) (protocol.CloseResponse, error) {
	e.lifecycle.Lock()
	defer e.lifecycle.Unlock()
	task, err := e.resolveTask(ctx, req.TaskID, req.Cwd)
	if err != nil {
		return protocol.CloseResponse{}, err
	}
	if task.Status == protocol.TaskRunning {
		return protocol.CloseResponse{}, &protocol.ErrorBody{
			Code:      "task_still_running",
			Message:   fmt.Sprintf("Task %s has active dispatch %s.", task.ID, task.ActiveDispatchID),
			NextSteps: []string{fmt.Sprintf("Stop or wait for %s before closing.", task.ActiveDispatchID)},
		}
	}
	if e.reservedLocked(task.WorktreePath, "") {
		return protocol.CloseResponse{}, workspaceBusyError(task.WorktreePath, nil)
	}
	removed := false
	note := ""
	if req.CleanupWorktree && task.Placement == protocol.PlacementNewWorktree {
		if active, aerr := e.findRunningTaskInPath(ctx, task.ID, task.WorktreePath); aerr != nil {
			return protocol.CloseResponse{}, &protocol.ErrorBody{Code: "store_error", Message: aerr.Error()}
		} else if active != nil {
			return protocol.CloseResponse{}, &protocol.ErrorBody{
				Code:      "worktree_in_use",
				Message:   fmt.Sprintf("Refusing to remove worktree %s: in use by running task %s (dispatch %s).", task.WorktreePath, active.ID, active.ActiveDispatchID),
				NextSteps: []string{fmt.Sprintf("Wait for or stop %s before cleaning up %s.", active.ActiveDispatchID, task.ID)},
			}
		}
		plan, safe, reason := workspace.PlanRemoval(ctx, task.RepoRoot, task.WorktreePath, task.BranchName, task.BaseCommit, req.DiscardChanges)
		if !safe && reason != "uncommitted_changes" && !strings.HasPrefix(reason, "ignored_") && !strings.HasPrefix(reason, "unmerged_commits(") {
			return protocol.CloseResponse{}, &protocol.ErrorBody{
				Code:      "worktree_cleanup_blocked",
				Message:   fmt.Sprintf("Refusing to remove worktree %s: %s.", task.WorktreePath, reason),
				NextSteps: []string{"Check the worktree path, lock and branch with `git worktree list --porcelain` in the source repository, or close without --cleanup-worktree."},
			}
		}
		if !safe && !req.DiscardChanges {
			return protocol.CloseResponse{}, &protocol.ErrorBody{
				Code:      "worktree_has_unmerged_changes",
				Message:   fmt.Sprintf("Refusing to remove worktree %s: %s.", task.WorktreePath, reason),
				NextSteps: []string{"Merge or inspect changes with `forkeep diff --task " + task.ID + "`, or pass --discard-changes to force removal."},
			}
		}
		if err := plan.Remove(ctx, req.DiscardChanges); err != nil {
			if errors.Is(err, workspace.ErrBranchDeleteFailed) {
				return protocol.CloseResponse{}, &protocol.ErrorBody{Code: "partial_cleanup", Message: err.Error()}
			}
			return protocol.CloseResponse{}, &protocol.ErrorBody{Code: "worktree_remove_failed", Message: err.Error()}
		}
		removed = true
	} else if req.CleanupWorktree && task.Placement == protocol.PlacementCurrent {
		note = "placement is current; main workspace is never deleted"
	}
	if err := e.store.UpdateTaskStatus(ctx, task.ID, protocol.TaskClosed); err != nil {
		return protocol.CloseResponse{}, &protocol.ErrorBody{Code: "store_error", Message: err.Error()}
	}
	return protocol.CloseResponse{
		TaskID:          task.ID,
		Status:          protocol.TaskClosed,
		WorktreeRemoved: removed,
		Note:            note,
	}, nil
}

const (
	sharedWorkspaceNotice  = "[Forkeep Shared Workspace Notice]\nMultiple edit workers are intentionally sharing this checkout on disjoint modules/files. Modify ONLY files strictly within your assigned scope and never run destructive workspace-wide commands (`git reset`, `git checkout .`, `git clean`).\n"
	sharedWorkspaceWarning = "shared_workspace_edit: concurrent edit allowed; keep modifications strictly within assigned files"
)

func terminateDispatch(ap *activeProcess, pid, pgid int) bool {
	if ap != nil {
		ap.cancel()
		select {
		case <-ap.done:
			return !ap.exitPending && supervisor.ProcessGone(cmp.Or(ap.pid, pid), ap.pgid)
		case <-time.After(6 * time.Second):
			return false
		}
	}
	return supervisor.KillProcess(pid, pgid)
}

func (e *Engine) activeSnapshot(dispatchID string) (activeDispatchSnapshot, bool) {
	e.mu.Lock()
	ap := e.active[dispatchID]
	e.mu.Unlock()
	if ap == nil {
		return activeDispatchSnapshot{}, false
	}
	ap.mu.Lock()
	recent := append([]string(nil), ap.recentActions...)
	ap.mu.Unlock()
	var awakeSec int64
	if !ap.startedAt.IsZero() {
		awakeSec = max(int64(0), int64(time.Since(ap.startedAt)/time.Second))
	}
	return activeDispatchSnapshot{
		lastActivityAt:    ap.lastActivityAt.Load(),
		awakeDurationSec:  awakeSec,
		stderrLines:       int(ap.stderrLines.Load()),
		stallWarningCount: int(ap.stallWarningCount.Load()),
		recentActions:     recent,
	}, true
}

func removeSub[T comparable](m map[string][]T, key string, target T) {
	list := m[key]
	for i, item := range list {
		if item == target {
			if len(list) == 1 {
				delete(m, key)
			} else {
				m[key] = append(list[:i], list[i+1:]...)
			}
			return
		}
	}
}

func (e *Engine) SubscribeLogs(dispatchID string) (<-chan protocol.NormalizedEvent, func()) {
	ch := make(chan protocol.NormalizedEvent, 64)
	for {
		e.mu.Lock()
		if e.gcDone == nil || e.gcDispatchID != dispatchID {
			e.logSubs[dispatchID] = append(e.logSubs[dispatchID], ch)
			e.mu.Unlock()
			break
		}
		done := e.gcDone
		e.mu.Unlock()
		<-done
	}
	return ch, func() {
		e.mu.Lock()
		removeSub(e.logSubs, dispatchID, ch)
		e.mu.Unlock()
	}
}

func (e *Engine) publishLogEvent(dispatchID string, ev protocol.NormalizedEvent) {
	e.mu.Lock()
	subs := append([]chan protocol.NormalizedEvent(nil), e.logSubs[dispatchID]...)
	e.mu.Unlock()
	for _, ch := range subs {
		select {
		case ch <- ev:
		default:
		}
	}
}

func (e *Engine) notifyWaiters(dispatchID string) {
	e.mu.Lock()
	ws := append([]chan struct{}(nil), e.waiters[dispatchID]...)
	e.mu.Unlock()
	for _, ch := range ws {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}
