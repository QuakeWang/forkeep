package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/QuakeWang/forkeep/internal/config"
	"github.com/QuakeWang/forkeep/internal/daemon"
	"github.com/QuakeWang/forkeep/internal/protocol"
	"github.com/QuakeWang/forkeep/internal/skill"
	"github.com/QuakeWang/forkeep/internal/version"
	"github.com/QuakeWang/forkeep/internal/workspace"
)

const rootHelp = `forkeep - Fork local CLI coding agents, keep their sessions and workspaces under control.

Usage:
  forkeep <command> [options]

Agent Discovery & Models:
  guide [core]                      Print version-matched coordinator guide
  models                            List or resolve available models & efforts
  doctor                            Check daemon, storage, and installed agent CLIs

Orchestration:
  spawn                             Start a new Task and initial Dispatch asynchronously
  send                              Resume a dormant Task session with follow-up input
  retry                             Start a fresh session on an existing Task workspace
  wait <id|name>...                 Wait by dispatch id, task id, or name (default 180s)
  diff                              Show changed files and diff for a Task workspace
  stop <disp_id>                    Stop dispatch and terminate its process group
  close                             Close one dormant Task or archive dormant in-place (--worktree current) Tasks in bulk

Operator & Daemon:
  version, --version, -v            Print the CLI version
  ps                                List tasks, latest dispatches, and active status
  logs <dispatch_id> [-f | --raw] [--cursor N] [--limit N] [--json]
                                    Page events or stdout, or follow live events
  gc                                Reclaim clean expired worktrees, or closed dispatch logs with --artifacts
  daemon <serve|status|stop|restart> Manage local background daemon
  install-skill                     Install global SKILL.md discovery stub
`

type command struct {
	*flag.FlagSet
	args           []string
	stdout, stderr io.Writer
	asJSON         bool
	client         *daemon.Client
	encoder        *json.Encoder
}

func Run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		io.WriteString(stdout, rootHelp)
		return 0
	}
	if args[0] == "-v" || args[0] == "--version" {
		fmt.Fprintf(stdout, "forkeep %s\n", version.Current())
		return 0
	}
	c := &command{
		FlagSet: flag.NewFlagSet(args[0], flag.ContinueOnError),
		args:    args[1:],
		stdout:  stdout, stderr: stderr, encoder: json.NewEncoder(stdout),
	}
	c.encoder.SetEscapeHTML(false)
	c.SetOutput(io.Discard)
	c.BoolVar(&c.asJSON, "json", false, "output JSON")
	if c.Name() == "version" {
		if err := c.parseNoPositional(); err != nil {
			return c.parseError(err)
		}
		v := version.Current()
		return c.output(map[string]string{"version": v}, "forkeep %s\n", v)
	}
	paths, err := config.ResolvePaths()
	if err != nil {
		fmt.Fprintf(stderr, "error: %v\n", err)
		return 1
	}
	c.client = daemon.NewClient(paths)
	switch c.Name() {
	case "guide":
		return c.guide()
	case "daemon":
		return c.daemon(paths)
	case "install-skill":
		return c.installSkill()
	case "doctor":
		return c.doctor()
	case "ps":
		return c.ps()
	case "models":
		var req protocol.ModelsRequest
		c.StringVar(&req.Agent, "agent", "", "agent id")
		c.StringVar(&req.Query, "query", "", "resolve model query")
		c.StringVar(&req.Effort, "effort", "", "explicit reasoning effort")
		c.BoolVar(&req.Refresh, "refresh", false, "bypass cache and query live")
		return runRPC(c, &req, c.printModels)
	case "spawn":
		return c.spawn()
	case "send":
		var req protocol.SendRequest
		ifDispatchFlag := &singleStringFlag{target: &req.IfDispatchID}
		c.Var(&singleStringFlag{target: &req.TaskID}, "task", "task id or name")
		c.StringVar(&req.BodyFile, "body-file", "", "path to follow-up message file")
		c.StringVar(&req.Cwd, "cwd", "", "repo directory for task name lookup")
		c.BoolVar(&req.Interrupt, "interrupt", false, "stop active dispatch first and resume session")
		c.Var(ifDispatchFlag, "if-dispatch", "require active or latest dispatch id to match before sending or interrupting")
		c.BoolVar(&req.PromoteEdit, "promote-edit", false, "upgrade a readonly task to edit (workspace_write) in the same session")
		c.BoolVar(&req.AllowSharedEdit, "allow-shared-edit", false, "allow concurrent in-place edits on disjoint modules/files")
		c.dispatchFlags(&req.Model, &req.Effort, &req.WallTimeoutSec, &req.IdleTimeoutSec)
		if err := c.parseNoPositional(); err != nil {
			return c.parseError(err)
		}
		if ifDispatchFlag.set && strings.TrimSpace(req.IfDispatchID) == "" {
			return c.invalid("--if-dispatch cannot be empty")
		}
		if err := resolveBriefPath(&req.BodyFile); err != nil {
			return c.fail(&protocol.ErrorBody{Code: "brief_file_unreadable", Message: err.Error()})
		}
		if err := resolveTaskCwd(req.TaskID, &req.Cwd); err != nil {
			return c.fail(&protocol.ErrorBody{Code: "invalid_cwd", Message: err.Error()})
		}
		if ifDispatchFlag.set {
			return runRPCWithCapability(c, &req, "if_dispatch", c.printDispatch)
		}
		return runRPC(c, &req, c.printDispatch)
	case "retry":
		var req protocol.RetryRequest
		c.Var(&singleStringFlag{target: &req.TaskID}, "task", "task id or name")
		c.StringVar(&req.SpecFile, "spec-file", "", "path to fresh retry brief file")
		c.StringVar(&req.Cwd, "cwd", "", "repo directory for task name lookup")
		c.BoolVar(&req.Force, "force", false, "override soft retry circuit breaker")
		c.StringVar(&req.Agent, "agent", "", "optional new agent id")
		c.StringVar(&req.ServiceTier, "service-tier", "", "override the inherited service tier for a fresh Codex session")
		c.dispatchFlags(&req.Model, &req.Effort, &req.WallTimeoutSec, &req.IdleTimeoutSec)
		if err := c.parseNoPositional(); err != nil {
			return c.parseError(err)
		}
		if err := resolveBriefPath(&req.SpecFile); err != nil {
			return c.fail(&protocol.ErrorBody{Code: "brief_file_unreadable", Message: err.Error()})
		}
		if err := resolveTaskCwd(req.TaskID, &req.Cwd); err != nil {
			return c.fail(&protocol.ErrorBody{Code: "invalid_cwd", Message: err.Error()})
		}
		return c.runSpawnOrRetry(&req, req.ServiceTier)
	case "wait":
		var req protocol.WaitRequest
		c.IntVar(&req.BudgetSec, "budget-sec", 0, "soft wait budget in seconds")
		c.BoolVar(&req.Any, "any", false, "return as soon as any dispatch settles")
		c.StringVar(&req.Cwd, "cwd", "", "repo directory for task name lookup")
		req.DispatchIDs, err = c.parsePositionals()
		if err != nil {
			return c.parseError(err)
		}
		if err := resolveWaitCwd(req.DispatchIDs, &req.Cwd); err != nil {
			return c.fail(&protocol.ErrorBody{Code: "invalid_cwd", Message: err.Error()})
		}
		return runRPC(c, req, c.printWait)
	case "diff":
		var req protocol.DiffRequest
		c.BoolVar(&req.StatOnly, "stat", false, "diff stat only")
		c.StringVar(&req.Cwd, "cwd", "", "repo directory for task name lookup")
		return runTaskIDRPC(c, &req.TaskID, &req.Cwd, &req, func(resp protocol.DiffResponse) {
			fmt.Fprintf(stdout, "Task %s (%s)\n%s\n", resp.TaskID, resp.WorktreePath, resp.DiffStat)
			if !req.StatOnly && resp.Patch != "" {
				fmt.Fprintln(stdout, resp.Patch)
			}
		})
	case "stop":
		return c.stop()
	case "close":
		return c.close()
	case "logs":
		return c.logs()
	case "gc":
		return c.gc()
	default:
		c.asJSON = hasJSONFlag(c.args)
		return c.fail(&protocol.ErrorBody{
			Code: "unknown_command", Message: fmt.Sprintf("Unknown command %q.", c.Name()),
			NextSteps: []string{"Run `forkeep --help` or `forkeep guide`."},
		})
	}
}

// Commands with positional arguments or extra validation parse their flags first.
func runRPC[Resp any](c *command, req any, printText func(Resp)) int {
	return runRPCWithCapability(c, req, "", printText)
}

func runRPCWithCapability[Resp any](c *command, req any, capability string, printText func(Resp)) int {
	if !c.Parsed() {
		if err := c.parseNoPositional(); err != nil {
			return c.parseError(err)
		}
	}
	var resp Resp
	path := "/v1/" + c.Name()
	var err error
	if capability != "" {
		err = c.client.CallWithCapability(context.Background(), capability, path, req, &resp)
	} else {
		err = c.client.Call(context.Background(), path, req, &resp)
	}
	if err != nil {
		return c.fail(err)
	}
	if c.asJSON {
		return c.success(resp)
	}
	printText(resp)
	return 0
}

type singleStringFlag struct {
	target *string
	set    bool
}

func (f *singleStringFlag) String() string {
	if f.target == nil {
		return ""
	}
	return *f.target
}

func (f *singleStringFlag) Set(v string) error {
	if f.set {
		return errors.New("flag may only be specified once")
	}
	*f.target = v
	f.set = true
	return nil
}

func (c *command) stop() int {
	var req protocol.StopRequest
	c.StringVar(&req.Reason, "reason", "", "stop reason")
	flagVal := &singleStringFlag{target: &req.DispatchID}
	c.Var(flagVal, "dispatch", "dispatch id")
	if err := c.bindSingleTarget("dispatch", flagVal); err != nil {
		return c.parseError(err)
	}
	var resp protocol.StopResponse
	if err := c.client.Call(context.Background(), "/v1/stop", &req, &resp); err != nil {
		return c.fail(err)
	}
	code := c.output(resp, "Stopped %s (exec=%s confirmed=%v)\n", resp.DispatchID, resp.ExecStatus, resp.Confirmed)
	if !resp.Confirmed {
		return 1
	}
	return code
}

func runTaskIDRPC[Resp any](c *command, id, cwd *string, req any, printText func(Resp)) int {
	flagVal := &singleStringFlag{target: id}
	c.Var(flagVal, "task", "task id or name")
	if err := c.bindSingleTarget("task", flagVal); err != nil {
		return c.parseError(err)
	}
	if err := resolveTaskCwd(*id, cwd); err != nil {
		return c.fail(&protocol.ErrorBody{Code: "invalid_cwd", Message: err.Error()})
	}
	return runRPC(c, req, printText)
}

func (c *command) bindSingleTarget(name string, flagVal *singleStringFlag) error {
	pos, err := c.parsePositionals()
	if err != nil {
		return err
	}
	return c.bindParsedTarget(name, flagVal, pos)
}

func (c *command) bindParsedTarget(name string, flagVal *singleStringFlag, pos []string) error {
	if flagVal.set {
		if len(pos) > 0 {
			return fmt.Errorf("unexpected positional arguments with --%s: %s", name, strings.Join(pos, " "))
		}
		return nil
	}
	if len(pos) > 1 {
		return fmt.Errorf("%s accepts a single %s target, got %d: %s", c.Name(), name, len(pos), strings.Join(pos, " "))
	}
	if len(pos) == 1 {
		*flagVal.target = pos[0]
	}
	return nil
}

func resolveTaskCwd(selector string, cwd *string) error {
	return resolveWaitCwd([]string{selector}, cwd)
}

func resolveWaitCwd(selectors []string, cwd *string) error {
	if strings.TrimSpace(*cwd) == "" {
		needsCwd := false
		for _, raw := range selectors {
			sel := strings.TrimSpace(raw)
			if sel != "" && !strings.HasPrefix(sel, "disp_") && !strings.HasPrefix(sel, "task_") {
				needsCwd = true
				break
			}
		}
		if !needsCwd {
			return nil
		}
	}
	abs, err := workspace.CanonicalPath(*cwd)
	if err != nil {
		return err
	}
	*cwd = abs
	return nil
}

func (c *command) parseNoPositional() error {
	if err := c.Parse(c.args); err != nil {
		c.asJSON = c.asJSON || hasJSONFlag(c.args)
		return err
	}
	if c.NArg() > 0 {
		c.asJSON = c.asJSON || hasJSONFlag(c.args)
		return fmt.Errorf("unexpected positional arguments: %s", strings.Join(c.Args(), " "))
	}
	return nil
}

func resolveBriefPath(p *string) error {
	trimmed := strings.TrimSpace(*p)
	if trimmed == "" || trimmed == "-" {
		return nil
	}
	abs, err := workspace.AbsPath(*p)
	if err != nil {
		return err
	}
	*p = abs
	return nil
}

func (c *command) close() int {
	var single protocol.CloseRequest
	var bulk protocol.CloseBulkRequest
	var olderThan string
	taskFlag := &singleStringFlag{target: &single.TaskID}
	olderThanFlag := &singleStringFlag{target: &olderThan}
	c.Var(taskFlag, "task", "task id or name (also accepted as a positional argument)")
	c.StringVar(&single.Cwd, "cwd", "", "repo directory for name lookup or to restrict --older-than")
	c.BoolVar(&single.CleanupWorktree, "cleanup-worktree", false, "remove a single task's temporary worktree if clean")
	c.BoolVar(&single.DiscardChanges, "discard-changes", false, "force removal of a single worktree even with unmerged changes")
	c.BoolVar(&bulk.MissingWorkspace, "missing-workspace", false, "archive dormant in-place (--worktree current) tasks with missing workspaces across all repos (ANDs with --older-than; use --dry-run first, especially for unmounted external volumes)")
	c.Var(olderThanFlag, "older-than", "archive dormant in-place (--worktree current) tasks across all repos unless --cwd is set (includes readonly and edit; 1m to 3650d, e.g. 24h or 1d12h; use --dry-run first)")
	c.BoolVar(&bulk.ReadonlyOnly, "readonly-only", false, "restrict bulk close to readonly tasks")
	c.BoolVar(&bulk.DryRun, "dry-run", false, "preview bulk close without changing tasks")
	pos, err := c.parsePositionals()
	if err != nil {
		return c.parseError(err)
	}
	visited := make(map[string]bool)
	c.Visit(func(f *flag.Flag) { visited[f.Name] = true })
	bulkVisited := visited["missing-workspace"] || visited["older-than"] || visited["readonly-only"] || visited["dry-run"]
	singleVisited := taskFlag.set || len(pos) > 0 || visited["cleanup-worktree"] || visited["discard-changes"]
	if bulkVisited && singleVisited {
		return c.invalid("Bulk close flags cannot be combined with a task target or worktree cleanup flags.")
	}
	if !bulkVisited {
		if err := c.bindParsedTarget("task", taskFlag, pos); err != nil {
			return c.parseError(err)
		}
		if err := resolveTaskCwd(single.TaskID, &single.Cwd); err != nil {
			return c.fail(&protocol.ErrorBody{Code: "invalid_cwd", Message: err.Error()})
		}
		return runRPC(c, &single, func(resp protocol.CloseResponse) {
			fmt.Fprintf(c.stdout, "Closed %s (worktree_removed=%v)\n", resp.TaskID, resp.WorktreeRemoved)
		})
	}

	if !bulk.MissingWorkspace && !olderThanFlag.set {
		return c.invalid("Specify --missing-workspace or --older-than.")
	}
	if visited["cwd"] {
		if bulk.MissingWorkspace {
			return c.invalid("--cwd cannot be combined with --missing-workspace")
		}
		if strings.TrimSpace(single.Cwd) == "" {
			return c.invalid("--cwd cannot be empty")
		}
		abs, err := workspace.ResolveExistingDir(single.Cwd)
		if err != nil {
			return c.fail(&protocol.ErrorBody{Code: "invalid_cwd", Message: err.Error()})
		}
		bulk.Cwd = &abs
	}
	if olderThanFlag.set {
		seconds, err := parseOlderThanDuration(olderThan)
		if err != nil {
			return c.invalid(err.Error())
		}
		bulk.OlderThanSec = &seconds
	}
	var resp protocol.CloseBulkResponse
	if err := c.client.Call(context.Background(), "/v1/close/bulk", bulk, &resp); err != nil {
		return c.fail(err)
	}
	if c.asJSON {
		return c.success(resp)
	}
	if len(resp.Items) == 0 {
		fmt.Fprintln(c.stdout, "Nothing to close.")
	}
	for _, item := range resp.Items {
		name := item.TaskName
		if name == "" {
			name = "-"
		}
		fmt.Fprintf(c.stdout, "%-18s %-18s %-24s %s (%s)\n", item.Action, item.TaskID, name, item.WorktreePath, item.Reason)
	}
	return 0
}

func parseOlderThanDuration(raw string) (int64, error) {
	return parseDurationSeconds(raw, 60, 3650*86400)
}

func parseDurationSeconds(raw string, minSec, maxSec int64) (int64, error) {
	invalid := errors.New("--older-than requires positive d/h/m/s components with no repeated units and a total between 1m and 3650d")
	if minSec == 0 {
		invalid = errors.New("--older-than requires 0, 0s/0m/0h/0d, or positive d/h/m/s components with no repeated units up to 3650d")
		switch raw {
		case "0", "0s", "0m", "0h", "0d":
			return 0, nil
		}
	}
	if raw == "" {
		return 0, invalid
	}
	units := map[byte]int64{'d': 86400, 'h': 3600, 'm': 60, 's': 1}
	var total int64
	for raw != "" {
		i := 0
		for i < len(raw) && raw[i] >= '0' && raw[i] <= '9' {
			i++
		}
		if i == 0 || i == len(raw) {
			return 0, invalid
		}
		unit := units[raw[i]]
		n, err := strconv.ParseInt(raw[:i], 10, 64)
		if err != nil || n == 0 || unit == 0 || n > (maxSec-total)/unit {
			return 0, invalid
		}
		total += n * unit
		delete(units, raw[i])
		raw = raw[i+1:]
	}
	if total < minSec {
		return 0, invalid
	}
	return total, nil
}

func (c *command) gc() int {
	var worktrees protocol.GCRequest
	var olderThan string
	c.BoolVar(&worktrees.DryRun, "dry-run", false, "preview cleanup")
	c.IntVar(&worktrees.MaxAgeHr, "max-age-hours", 0, "override worktree TTL in hours")
	artifacts := c.Bool("artifacts", false, "permanently remove closed tasks' logs across all repos (inspect result.items[].action even on success)")
	c.Var(&singleStringFlag{target: &olderThan}, "older-than", "minimum dispatch age for --artifacts (default 24h, 0 for immediate cleanup)")
	if err := c.parseNoPositional(); err != nil {
		return c.parseError(err)
	}
	visited := make(map[string]bool)
	c.Visit(func(f *flag.Flag) { visited[f.Name] = true })
	switch {
	case visited["artifacts"] && !*artifacts:
		return c.invalid("Omit --artifacts for worktree cleanup instead of specifying --artifacts=false.")
	case *artifacts && visited["max-age-hours"]:
		return c.invalid("--max-age-hours cannot be combined with --artifacts.")
	case !*artifacts && visited["older-than"]:
		return c.invalid("--older-than requires --artifacts.")
	case visited["max-age-hours"]:
		if err := config.ValidateWorktreeTTLHours(worktrees.MaxAgeHr); err != nil {
			return c.invalid("--max-age-hours " + err.Error())
		}
	}
	if !*artifacts {
		return runRPC(c, &worktrees, func(resp protocol.GCResponse) {
			if len(resp.Items) == 0 {
				fmt.Fprintln(c.stdout, "Nothing to reclaim.")
			}
			for _, it := range resp.Items {
				fmt.Fprintf(c.stdout, "%-16s %-18s %s (%s)\n", it.Action, it.TaskID, it.WorktreePath, it.Reason)
			}
		})
	}

	req := protocol.GCArtifactsRequest{DryRun: worktrees.DryRun}
	if visited["older-than"] {
		seconds, err := parseDurationSeconds(olderThan, 0, 3650*86400)
		if err != nil {
			return c.invalid(err.Error())
		}
		req.OlderThanSec = &seconds
	}
	var resp protocol.GCArtifactsResponse
	if err := c.client.Call(context.Background(), "/v1/gc/artifacts", req, &resp); err != nil {
		return c.fail(err)
	}
	if c.asJSON {
		return c.success(resp)
	}
	c.printGCArtifacts(resp)
	return 0
}

func (c *command) printGCArtifacts(resp protocol.GCArtifactsResponse) {
	if len(resp.Items) == 0 {
		fmt.Fprintln(c.stdout, "Nothing to reclaim.")
		return
	}
	var affected, retained, failed int
	for _, item := range resp.Items {
		if len(item.Files) > 0 {
			affected++
		}
		switch item.Action {
		case "retained_active", "retained_unsafe":
			retained++
		case "remove_failed":
			failed++
		}
		detail := strings.Join(item.Files, ", ")
		if item.Reason != "" {
			detail = strings.TrimSpace(detail + " (" + item.Reason + ")")
		}
		fmt.Fprintf(c.stdout, "%-16s %-18s %-18s %9s  %s\n", item.Action, item.DispatchID, item.TaskID, formatBytes(item.ReclaimedBytes), detail)
	}
	verb := "Reclaimed"
	if resp.DryRun {
		verb = "Would reclaim"
	}
	noun := "dispatches"
	if affected == 1 {
		noun = "dispatch"
	}
	fmt.Fprintf(c.stdout, "%s %s across %d %s", verb, formatBytes(resp.ReclaimedBytes), affected, noun)
	var counts []string
	if retained > 0 {
		counts = append(counts, fmt.Sprintf("%d retained", retained))
	}
	if failed > 0 {
		counts = append(counts, fmt.Sprintf("%d failed", failed))
	}
	if len(counts) > 0 {
		fmt.Fprintf(c.stdout, " (%s)", strings.Join(counts, ", "))
	}
	fmt.Fprintln(c.stdout)
}

func formatBytes(n int64) string {
	if n < 1024 {
		return fmt.Sprintf("%d B", n)
	}
	size := float64(n)
	unit := 0
	for size >= 1024 {
		size /= 1024
		unit++
	}
	return fmt.Sprintf("%.1f %ciB", size, " KMGTPE"[unit])
}

func (c *command) ps() int {
	cwd := c.String("cwd", "", "filter tasks by repository containing directory")
	openOnly := c.Bool("open", false, "show only non-closed tasks")
	verbose := c.Bool("verbose", false, "include latest dispatch reports in JSON output")
	limit := c.Int("limit", protocol.DefaultPSLimit, "max tasks to return (0 for unlimited)")
	if err := c.parseNoPositional(); err != nil {
		return c.parseError(err)
	}
	if *limit < 0 {
		return c.invalid("--limit must be >= 0")
	}
	var limitSet bool
	c.Visit(func(f *flag.Flag) {
		if f.Name == "limit" {
			limitSet = true
		}
	})
	q := url.Values{}
	q.Set("limit", strconv.Itoa(*limit))
	if strings.TrimSpace(*cwd) != "" {
		abs, err := workspace.CanonicalPath(*cwd)
		if err != nil {
			return c.fail(&protocol.ErrorBody{Code: "invalid_cwd", Message: err.Error()})
		}
		q.Set("cwd", abs)
	}
	if *openOnly {
		q.Set("open", "1")
	}
	if *verbose {
		q.Set("verbose", "1")
	}
	resp := protocol.PSResponse{TotalTasks: -1}
	if err := c.client.Get(context.Background(), "/v1/ps?"+q.Encode(), &resp); err != nil {
		return c.fail(err)
	}
	if resp.TotalTasks < 0 {
		// Older daemons always cap results at 50 and ignore the limit query.
		if limitSet || len(resp.Tasks) >= protocol.DefaultPSLimit {
			return c.fail(&protocol.ErrorBody{
				Code:    "daemon_outdated",
				Message: "Running forkeepd does not support ps --limit or truncation metadata.",
				NextSteps: []string{
					"Wait for active dispatches to finish, then run `forkeep daemon restart` and retry.",
				},
			})
		}
		resp.TotalTasks = len(resp.Tasks)
		resp.Truncated = false
	}
	if c.asJSON {
		return c.success(resp)
	}
	c.printPS(resp)
	return 0
}

// Permit flags after positional IDs, as in forkeep wait disp_1 --json.
func (c *command) parsePositionals() ([]string, error) {
	var pos []string
	for args := c.args; ; args = c.Args()[1:] {
		if err := c.Parse(args); err != nil {
			c.asJSON = c.asJSON || hasJSONFlag(c.args)
			return nil, err
		}
		if c.NArg() == 0 {
			return pos, nil
		}
		pos = append(pos, c.Arg(0))
	}
}

func (c *command) dispatchFlags(model, effort *string, wall *int, idle **int) {
	c.StringVar(model, "model", "", "model id or human name")
	c.StringVar(effort, "effort", "", "reasoning effort")
	c.Func("wall-timeout", "wall timeout seconds (0 inherits the configured timeout)", func(value string) error {
		n, err := strconv.Atoi(value)
		if err != nil {
			return err
		}
		if err := config.ValidateWallTimeoutOverride(n); err != nil {
			return err
		}
		*wall = n
		return nil
	})
	c.Func("idle-timeout", "idle timeout seconds (0 disables idle timeout)", func(value string) error {
		n, err := strconv.Atoi(value)
		if err != nil {
			return err
		}
		if err := config.ValidateIdleTimeoutSec(n); err != nil {
			return err
		}
		*idle = &n
		return nil
	})
}

func (c *command) runSpawnOrRetry(req any, serviceTier string) int {
	if strings.TrimSpace(serviceTier) != "" {
		return runRPCWithCapability(c, req, "service_tier", c.printDispatch)
	}
	var tierSet bool
	c.Visit(func(f *flag.Flag) {
		if f.Name == "service-tier" {
			tierSet = true
		}
	})
	if tierSet {
		return c.invalid("--service-tier cannot be empty")
	}
	return runRPC(c, req, c.printDispatch)
}

func (c *command) spawn() int {
	var req protocol.SpawnRequest
	c.StringVar(&req.Agent, "agent", "", "target agent id (codex, agy, claude, cursor)")
	c.StringVar(&req.ServiceTier, "service-tier", "", "service tier for a fresh Codex session (e.g. fast or default)")
	mode := c.String("mode", "", "readonly or edit (defaults to readonly for new tasks)")
	worktree := c.String("worktree", "", "current or new")
	c.StringVar(&req.Name, "name", "", "optional unique partner name within repo")
	c.BoolVar(&req.Reuse, "reuse", false, "reuse dormant task with --name if it exists")
	c.StringVar(&req.SetupCmd, "setup-cmd", "", "shell command to initialize a new worktree")
	c.StringVar(&req.Title, "title", "", "short task title")
	c.StringVar(&req.SpecFile, "spec-file", "", "path to task brief file")
	c.StringVar(&req.Cwd, "cwd", "", "working directory (defaults to current directory)")
	c.StringVar(&req.BaseRef, "base-ref", "", "base git ref for a new isolated edit worktree only")
	sandbox := c.String("sandbox", "", "sandbox policy override")
	c.BoolVar(&req.AllowInPlaceNoGit, "allow-in-place-no-git", false, "allow edit outside git repo")
	c.BoolVar(&req.AllowSharedEdit, "allow-shared-edit", false, "allow concurrent in-place edits on disjoint modules/files")
	c.dispatchFlags(&req.Model, &req.Effort, &req.WallTimeoutSec, &req.IdleTimeoutSec)
	if err := c.parseNoPositional(); err != nil {
		return c.parseError(err)
	}
	if err := resolveBriefPath(&req.SpecFile); err != nil {
		return c.fail(&protocol.ErrorBody{Code: "brief_file_unreadable", Message: err.Error()})
	}
	req.Mode = protocol.TaskMode(*mode)
	req.Sandbox = protocol.SandboxPolicy(*sandbox)
	switch strings.ToLower(strings.TrimSpace(*worktree)) {
	case "":
	case "current":
		req.Worktree = protocol.PlacementCurrent
	case "new", "new_worktree":
		req.Worktree = protocol.PlacementNewWorktree
	default:
		return c.invalid("--worktree must be current or new")
	}
	// Resolve against the caller's directory before crossing the daemon boundary.
	cwdArg := req.Cwd
	if cwdArg == "" {
		cwdArg = "."
	}
	cwd, err := workspace.ResolveExistingDir(cwdArg)
	if err != nil {
		return c.fail(&protocol.ErrorBody{Code: "invalid_cwd", Message: err.Error()})
	}
	req.Cwd = cwd
	if d, err := strconv.Atoi(os.Getenv("FORKEEP_DEPTH")); err == nil {
		req.CallerDepth = &d
	}
	return c.runSpawnOrRetry(&req, req.ServiceTier)
}

func (c *command) logs() int {
	var req protocol.LogsRequest
	follow := c.Bool("f", false, "follow normalized events")
	c.BoolVar(&req.Raw, "raw", false, "read raw stdout")
	c.Int64Var(&req.Cursor, "cursor", 0, "line cursor")
	c.IntVar(&req.Limit, "limit", 50, "max lines")
	pos, err := c.parsePositionals()
	if err != nil {
		c.asJSON = c.asJSON || hasJSONFlag(c.args)
		return c.parseError(err)
	}
	if len(pos) != 1 {
		return c.invalid("Usage: forkeep logs <dispatch_id> [-f | --raw] [--cursor N] [--limit N] [--json]")
	}
	if *follow && req.Raw {
		return c.invalid("-f streams normalized events and cannot be combined with --raw.")
	}
	var paginationSet bool
	c.Visit(func(f *flag.Flag) {
		if f.Name == "cursor" || f.Name == "limit" {
			paginationSet = true
		}
	})
	if *follow && paginationSet {
		return c.invalid("-f streams all live events and cannot be combined with --cursor or --limit.")
	}
	req.DispatchID = pos[0]
	if *follow {
		if err := c.client.StreamLogs(context.Background(), req.DispatchID, c.printEvent); err != nil {
			return c.fail(err)
		}
		return 0
	}
	return runRPC(c, req, func(resp protocol.LogsResponse) {
		if resp.Note != "" {
			fmt.Fprintf(c.stderr, "note: %s\n", resp.Note)
		}
		for _, line := range resp.RawLines {
			fmt.Fprintln(c.stdout, line)
		}
		for _, ev := range resp.Events {
			c.printEvent(ev)
		}
	})
}

func (c *command) printEvent(ev protocol.NormalizedEvent) {
	if c.asJSON {
		_ = c.encoder.Encode(ev)
		return
	}
	text := ev.Text
	if ev.Kind == protocol.EventToolCall && ev.ToolPhase != "" {
		if ev.ToolID != "" {
			prefix := ev.ToolPhase + " (" + ev.ToolID + ")"
			if text != "" {
				text = prefix + " " + text
			} else {
				text = prefix
			}
		} else if text == "" {
			text = ev.ToolPhase
		} else if ev.ToolPhase == protocol.ToolPhaseCompleted {
			text = ev.ToolPhase + " " + text
		}
		if ev.ToolPhase == protocol.ToolPhaseCompleted && ev.ExitCode != nil {
			text = fmt.Sprintf("%s exit=%d", text, *ev.ExitCode)
		}
	}
	if text == "" && ev.ProviderSessionID != "" {
		text = "session=" + ev.ProviderSessionID
	}
	if text == "" && ev.Usage != nil {
		text = formatUsage(ev.Usage)
	}
	fmt.Fprintf(c.stdout, "%s [#%d %-13s] %s\n", time.Unix(ev.Timestamp, 0).Format("15:04:05"), ev.Seq, ev.Kind, text)
}

func (c *command) printDispatch(resp protocol.SpawnResponse) {
	namePart := ""
	if resp.TaskName != "" {
		namePart = " name=" + resp.TaskName
	}
	tierPart := ""
	if resp.ResolvedServiceTier != "" {
		tierPart = " service_tier=" + resp.ResolvedServiceTier
	}
	switch c.Name() {
	case "spawn":
		verb := "Spawned"
		if resp.Reused {
			verb = "Reused"
		}
		fmt.Fprintf(c.stdout, "%s task=%s%s dispatch=%s agent=%s model=%s effort=%s worktree=%s%s\n", verb, resp.TaskID, namePart, resp.DispatchID, resp.AgentID, resp.ResolvedModel, resp.ResolvedEffort, resp.WorktreePath, tierPart)
	case "send":
		interruptedPart := ""
		if resp.InterruptedDispatchID != "" {
			interruptedPart = " interrupted=" + resp.InterruptedDispatchID
		}
		fmt.Fprintf(c.stdout, "Resumed task=%s%s dispatch=%s agent=%s%s\n", resp.TaskID, namePart, resp.DispatchID, resp.AgentID, interruptedPart)
	case "retry":
		fmt.Fprintf(c.stdout, "Retried task=%s%s with fresh session dispatch=%s agent=%s%s\n", resp.TaskID, namePart, resp.DispatchID, resp.AgentID, tierPart)
	}
}

func isLegacyDaemon(h protocol.HealthCheckResponse) bool {
	// Pre-release daemons advertised the same version as the first release.
	return h.Version == "0.1.0" && !slices.Contains(h.Capabilities, "effective_timeouts")
}

func checkVersion(daemonVersion string, outdated bool, steps []string) (string, bool, []string) {
	const restart = "Wait for active dispatches to finish, then run `forkeep daemon restart`."
	cliVersion := version.Current()
	mismatch := daemonVersion != "" && daemonVersion != cliVersion
	if (mismatch || outdated) && !slices.Contains(steps, restart) {
		steps = append(steps, restart)
	}
	return cliVersion, mismatch, steps
}

func (c *command) printVersions(daemonVersion, cliVersion string, mismatch, outdated bool) {
	if daemonVersion == "" {
		daemonVersion = "unknown"
	}
	if mismatch || outdated {
		fmt.Fprint(c.stdout, "Warning: ")
	}
	fmt.Fprintf(c.stdout, "daemon_version=%s cli_version=%s version_mismatch=%t", daemonVersion, cliVersion, mismatch)
	if outdated {
		fmt.Fprint(c.stdout, " daemon_outdated=true")
	}
	fmt.Fprintln(c.stdout)
}

func (c *command) doctor() int {
	if err := c.parseNoPositional(); err != nil {
		return c.parseError(err)
	}
	ctx := context.Background()
	var resp protocol.DoctorResponse
	if err := c.client.Get(ctx, "/v1/doctor", &resp); err != nil {
		return c.fail(err)
	}
	if resp.DaemonVersion == "" {
		// Older daemons report their version only in /v1/health.
		h, err := c.client.Health(ctx)
		if err == nil && (resp.DaemonPID == 0 || h.PID == resp.DaemonPID) {
			resp.DaemonVersion = h.Version
			resp.DaemonOutdated = isLegacyDaemon(h) || resp.Storage == nil
		}
	}
	resp.CLIVersion, resp.VersionMismatch, resp.NextSteps = checkVersion(resp.DaemonVersion, resp.DaemonOutdated, resp.NextSteps)
	if c.asJSON {
		return c.success(resp)
	}
	c.printDoctor(resp)
	return 0
}

func (c *command) printDoctor(resp protocol.DoctorResponse) {
	fmt.Fprintf(c.stdout, "Daemon: running (pid=%d)\n", resp.DaemonPID)
	c.printVersions(resp.DaemonVersion, resp.CLIVersion, resp.VersionMismatch, resp.DaemonOutdated)
	fmt.Fprintf(c.stdout, "DataDir: %s\nSocket: %s\n", resp.DataDir, resp.SocketPath)
	if s := resp.Storage; s != nil {
		fmt.Fprintf(c.stdout, "Storage: dormant tasks=%d, reclaimable logs=%s (dispatches=%d)\n",
			s.DormantTasks, formatBytes(s.ReclaimableArtifactBytes), s.ReclaimableArtifactDispatches)
	}
	fmt.Fprintln(c.stdout, "\nAgents:")
	for _, a := range resp.Agents {
		if a.Installed {
			fmt.Fprintf(c.stdout, "  %-8s OK       %s (%s)", a.AgentID, a.Version, a.Binary)
		} else if a.Binary != "" {
			fmt.Fprintf(c.stdout, "  %-8s FAILED   %s (%s)", a.AgentID, a.Note, a.Binary)
		} else {
			fmt.Fprintf(c.stdout, "  %-8s MISSING  %s", a.AgentID, a.Note)
		}
		if a.DisableMCP != nil {
			fmt.Fprintf(c.stdout, " disable_mcp=%t", *a.DisableMCP)
		}
		fmt.Fprintln(c.stdout)
	}
	if len(resp.WritableDirs) > 0 {
		fmt.Fprintln(c.stdout, "\nWritable directories:")
	}
	for _, dir := range resp.WritableDirs {
		fmt.Fprintf(c.stdout, "  %-8s %s", strings.ToUpper(dir.Status), dir.Path)
		if dir.Note != "" {
			fmt.Fprintf(c.stdout, " (%s)", dir.Note)
		}
		fmt.Fprintln(c.stdout)
	}
	c.printNextSteps(resp.NextSteps)
}

func (c *command) printModels(resp protocol.ModelsResponse) {
	formatTiers := func(tiers []string) string {
		if len(tiers) == 0 {
			return ""
		}
		return " tiers=[" + strings.Join(tiers, ",") + "]"
	}
	if resp.Resolved != nil {
		fmt.Fprintf(c.stdout, "Resolved: agent=%s model=%s effort=%s (%s)%s\n",
			resp.Resolved.AgentID, resp.Resolved.ModelID, resp.Resolved.Effort, resp.Resolved.DisplayName, formatTiers(resp.Resolved.SupportedServiceTiers))
		return
	}
	for _, m := range resp.Models {
		eff := "-"
		if len(m.SupportedEfforts) > 0 {
			eff = strings.Join(m.SupportedEfforts, ",")
		}
		fmt.Fprintf(c.stdout, "%-8s %-28s %-28s efforts=[%s]%s\n", m.AgentID, m.ID, m.DisplayName, eff, formatTiers(m.SupportedServiceTiers))
	}
	for _, w := range resp.Warnings {
		fmt.Fprintf(c.stderr, "warning: %s\n", w)
	}
}

func (c *command) printWait(resp protocol.WaitResponse) {
	for _, d := range resp.Dispatches {
		namePart := ""
		if d.TaskName != "" {
			namePart = " name=" + d.TaskName
		}
		fmt.Fprintf(c.stdout, "%s (task=%s%s agent=%s) exec=%s outcome=%s elapsed=%ds idle=%ds\n",
			d.DispatchID, d.TaskID, namePart, d.AgentID, d.ExecStatus, d.WorkOutcome, d.ElapsedSec, d.LastActivityAgeSec)
		if d.CleanupPending {
			fmt.Fprintln(c.stdout, "  cleanup_pending")
		}
		if d.ErrorMessage != "" {
			fmt.Fprintf(c.stdout, "  error: %s\n", d.ErrorMessage)
		}
		if d.Report != nil && d.Report.Summary != "" {
			fmt.Fprintf(c.stdout, "  summary: %s\n", d.Report.Summary)
		}
		if d.Report != nil && d.Report.FinalMessagePath != "" {
			fmt.Fprintf(c.stdout, "  full_report: %s\n", d.Report.FinalMessagePath)
		}
		if d.Report != nil && d.Report.ChangedFilesTotal > len(d.Report.ChangedFiles) {
			fmt.Fprintf(c.stdout, "  changed_files: %d (showing first %d; run `forkeep diff --task %s --stat`)\n",
				d.Report.ChangedFilesTotal, len(d.Report.ChangedFiles), d.TaskID)
		}
		if d.Report != nil && d.Report.Question != "" {
			fmt.Fprintf(c.stdout, "  question: %s\n", d.Report.Question)
		}
		if d.Report != nil && d.Report.Usage != nil {
			fmt.Fprintf(c.stdout, "  usage: %s\n", formatUsage(d.Report.Usage))
		}
		if r := d.Report; r != nil && r.UsageTotal != nil && (r.Usage == nil || *r.UsageTotal != *r.Usage) {
			fmt.Fprintf(c.stdout, "  usage_total: %s\n", formatUsage(r.UsageTotal))
		}
		if d.ResumeCommand != "" {
			fmt.Fprintf(c.stdout, "  resume: %s\n", d.ResumeCommand)
		}
	}
	c.printNextSteps(resp.NextSteps)
}

func (c *command) printNextSteps(steps []string) {
	for _, step := range steps {
		fmt.Fprintf(c.stdout, "Next: %s\n", step)
	}
}

func formatUsage(u *protocol.TokenUsage) string {
	var pct, reasoning string
	if u.InputTokens > 0 && u.CachedInputTokens > 0 {
		pct = fmt.Sprintf(" (%.1f%%)", float64(u.CachedInputTokens)*100/float64(u.InputTokens))
	}
	if u.ReasoningOutputTokens > 0 {
		reasoning = fmt.Sprintf(" reasoning=%d", u.ReasoningOutputTokens)
	}
	return fmt.Sprintf("in=%d cached=%d%s out=%d%s", u.InputTokens, u.CachedInputTokens, pct, u.OutputTokens, reasoning)
}

func (c *command) printPS(resp protocol.PSResponse) {
	fmt.Fprintf(c.stdout, "Daemon PID %d (uptime %ds)\n", resp.DaemonPID, resp.DaemonUptimeS)
	if len(resp.Tasks) == 0 {
		io.WriteString(c.stdout, "No tasks recorded.\n")
		return
	}
	now := time.Now().Unix()
	fmt.Fprintf(c.stdout, "%-18s %-14s %-9s %-7s %-18s %-10s %-16s %s\n", "TASK", "NAME", "STATUS", "AGENT", "LATEST_DISPATCH", "EXEC", "AGE", "TITLE")
	for _, row := range resp.Tasks {
		dispID, execSt, age := "-", "-", "-"
		if d := row.LatestDispatch; d != nil {
			dispID = d.ID
			execSt = string(d.ExecStatus)
			if row.CleanupPending {
				execSt += " (cleanup_pending)"
			}
			if d.ExecStatus == protocol.ExecRunning && d.StartedAt > 0 {
				elapsed := max(0, now-d.StartedAt)
				idle := max(0, now-d.LastActivityAt)
				age = fmt.Sprintf("%ds (idle %ds)", elapsed, idle)
			} else if d.StartedAt > 0 && d.EndedAt >= d.StartedAt {
				age = fmt.Sprintf("%ds", d.EndedAt-d.StartedAt)
			}
		}
		name := row.Task.Name
		if name == "" {
			name = "-"
		}
		fmt.Fprintf(c.stdout, "%-18s %-14s %-9s %-7s %-18s %-10s %-16s %s\n",
			row.Task.ID, name, row.Task.Status, row.Task.SessionAgentID, dispID, execSt, age, row.Task.Title)
	}
	if resp.Truncated {
		fmt.Fprintf(c.stdout, "Showing %d of %d tasks (truncated; use --limit 0 to show all).\n", len(resp.Tasks), resp.TotalTasks)
	}
}

func (c *command) guide() int {
	pos, err := c.parsePositionals()
	if err != nil {
		return c.parseError(err)
	}
	if len(pos) > 1 {
		return c.invalid("unexpected positional arguments: " + strings.Join(pos[1:], " "))
	}
	topic := ""
	if len(pos) > 0 {
		topic = pos[0]
	}
	txt, err := skill.Guide(topic)
	if err != nil {
		return c.invalid(err.Error())
	}
	return c.output(map[string]string{"topic": topic, "guide": txt}, "%s", txt)
}

func (c *command) daemon(paths config.Paths) int {
	args, ctx := c.args, context.Background()
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		io.WriteString(c.stdout, "Usage: forkeep daemon <serve|status|stop|restart> [--force] [--json]\n")
		return 0
	}
	action := args[0]
	force := c.Bool("force", false, "stop active dispatches before stopping or restarting daemon")
	if err := c.Parse(args[1:]); err != nil {
		c.asJSON = c.asJSON || hasJSONFlag(args[1:])
		return c.parseError(err)
	}
	if c.NArg() > 0 {
		c.asJSON = c.asJSON || hasJSONFlag(args[1:])
		return c.invalid("unexpected positional arguments: " + strings.Join(c.Args(), " "))
	}

	switch action {
	case "serve":
		if err := daemon.Serve(ctx, paths); err != nil {
			fmt.Fprintf(c.stderr, "daemon error: %v\n", err)
			return 1
		}
		return 0
	case "status":
		h, err := c.client.Health(ctx)
		if err != nil {
			cliVersion := version.Current()
			return c.output(map[string]any{"running": false, "socket": paths.SocketPath, "cli_version": cliVersion},
				"forkeepd: stopped (socket %s) cli_version=%s\n", paths.SocketPath, cliVersion)
		}
		outdated := isLegacyDaemon(h)
		cliVersion, mismatch, steps := checkVersion(h.Version, outdated, nil)
		if c.asJSON {
			result := map[string]any{
				"running": true, "health": h, "socket": paths.SocketPath,
				"daemon_version": h.Version, "cli_version": cliVersion, "version_mismatch": mismatch,
			}
			if outdated {
				result["daemon_outdated"] = true
			}
			if len(steps) > 0 {
				result["next_steps"] = steps
			}
			return c.success(result)
		}
		fmt.Fprintf(c.stdout, "forkeepd: running (pid=%d, uptime=%ds, active=%d)\n", h.PID, h.UptimeSec, h.Active)
		c.printVersions(h.Version, cliVersion, mismatch, outdated)
		c.printNextSteps(steps)
		return 0
	case "stop":
		wasRunning, err := c.stopDaemon(ctx, paths, *force)
		if err != nil {
			return c.fail(err)
		}
		if !wasRunning {
			return c.output(map[string]any{"stopped": true, "note": "not running"}, "forkeepd is not running.\n")
		}
		return c.output(map[string]any{"stopped": true}, "forkeepd stopped.\n")
	case "restart":
		if _, err := config.Load(paths); err != nil {
			return c.fail(&protocol.ErrorBody{
				Code:      "invalid_config",
				Message:   fmt.Sprintf("Invalid config %s: %v", paths.ConfigPath, err),
				NextSteps: []string{"Fix " + paths.ConfigPath + " before running `forkeep daemon restart`."},
			})
		}
		if _, err := c.stopDaemon(ctx, paths, *force); err != nil {
			return c.fail(err)
		}
		if err := c.client.EnsureStarted(ctx); err != nil {
			return c.fail(err)
		}
		h, _ := c.client.Health(ctx)
		return c.output(h, "forkeepd restarted (pid=%d).\n", h.PID)
	default:
		return c.invalid("unknown daemon action: " + action)
	}
}

func (c *command) stopDaemon(ctx context.Context, paths config.Paths, force bool) (bool, error) {
	deadline := time.Now().Add(daemonStopWaitTimeout)
	shutCtx, cancel := context.WithDeadline(ctx, deadline)
	err := c.client.Shutdown(shutCtx, force)
	cancel()
	if err != nil {
		var eb *protocol.ErrorBody
		if errors.As(err, &eb) {
			return false, eb
		}
		if runLockFree(paths.RunLockPath) {
			return false, nil
		}
	}
	if !c.waitDaemonStopped(ctx, paths, time.Until(deadline)) {
		return false, daemonStopTimeoutErr(paths)
	}
	return true, nil
}

const daemonStopWaitTimeout = 26 * time.Second

func daemonStopTimeoutErr(paths config.Paths) *protocol.ErrorBody {
	return &protocol.ErrorBody{
		Code:    "daemon_stop_timeout",
		Message: fmt.Sprintf("Timed out waiting for forkeepd to exit after %s.", daemonStopWaitTimeout),
		NextSteps: []string{
			"Inspect " + paths.DaemonLog + " or run `forkeep daemon status`.",
		},
	}
}

func (c *command) waitDaemonStopped(ctx context.Context, paths config.Paths, timeout time.Duration) bool {
	runLockPath := paths.RunLockPath
	if runLockPath == "" {
		runLockPath = filepath.Join(paths.DataDir, "daemon.run.lock")
	}
	deadline := time.Now().Add(timeout)
	probeStopped := func() bool {
		rem := time.Until(deadline)
		if rem <= 0 {
			rem = 200 * time.Millisecond
		} else if rem > 2*time.Second {
			rem = 2 * time.Second
		}
		pctx, cancel := context.WithTimeout(ctx, rem)
		defer cancel()
		_, err := c.client.Health(pctx)
		return err != nil && runLockFree(runLockPath)
	}
	for time.Now().Before(deadline) {
		if probeStopped() {
			return true
		}
		time.Sleep(50 * time.Millisecond)
	}
	return probeStopped()
}

func runLockFree(path string) bool {
	if path == "" {
		return true
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		return errors.Is(err, os.ErrNotExist)
	}
	defer f.Close()
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return false
	}
	_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	return true
}

func (c *command) installSkill() int {
	targetsRaw := c.String("target", "", "comma-separated targets: claude,codex,agy")
	dryRun := c.Bool("dry-run", false, "preview files without writing")
	force := c.Bool("force", false, "overwrite existing modified skill files")
	if err := c.parseNoPositional(); err != nil {
		return c.parseError(err)
	}
	targetFlagSet := false
	c.Visit(func(f *flag.Flag) {
		if f.Name == "target" {
			targetFlagSet = true
		}
	})
	home, err := os.UserHomeDir()
	if err != nil {
		return c.fail(err)
	}
	var targets []string
	if targetFlagSet {
		if strings.TrimSpace(*targetsRaw) == "" {
			return c.invalid("--target cannot be empty (supported: claude, codex, agy)")
		}
		targets = strings.Split(*targetsRaw, ",")
	}
	res, err := skill.InstallTargets(home, targets, *dryRun, *force)
	if err != nil {
		if errors.Is(err, skill.ErrInvalidTarget) {
			return c.invalid(err.Error())
		}
		if errors.Is(err, skill.ErrNonRegularTarget) {
			return c.fail(&protocol.ErrorBody{
				Code:      "install_conflict",
				Message:   err.Error(),
				NextSteps: []string{"Inspect or remove the non-regular target path manually before re-running `forkeep install-skill`."},
			})
		}
		if errors.Is(err, skill.ErrSkillConflict) {
			retryCmd := "forkeep install-skill --force"
			if targetFlagSet {
				var clean []string
				for _, t := range targets {
					if s := strings.TrimSpace(t); s != "" {
						clean = append(clean, s)
					}
				}
				retryCmd = fmt.Sprintf("forkeep install-skill --target %s --force", strings.Join(clean, ","))
			}
			return c.fail(&protocol.ErrorBody{
				Code:      "install_conflict",
				Message:   err.Error(),
				NextSteps: []string{fmt.Sprintf("Inspect existing SKILL.md files or re-run with `%s`.", retryCmd)},
			})
		}
		return c.fail(err)
	}
	if c.asJSON {
		return c.success(map[string]any{"dry_run": *dryRun, "installed": res})
	}
	for _, r := range res {
		fmt.Fprintf(c.stdout, "[%s] %s -> %s\n", r.Action, r.Target, r.Path)
	}
	return 0
}

func (c *command) parseError(err error) int {
	if errors.Is(err, flag.ErrHelp) {
		fmt.Fprintf(c.stdout, "Usage: forkeep %s [flags]\n", c.Name())
		c.SetOutput(c.stdout)
		c.PrintDefaults()
		c.SetOutput(io.Discard)
		return 0
	}
	return c.invalid(err.Error())
}

func hasJSONFlag(args []string) bool {
	return slices.Contains(args, "--json") || slices.Contains(args, "-json")
}

func (c *command) output(result any, format string, args ...any) int {
	if c.asJSON {
		return c.success(result)
	}
	fmt.Fprintf(c.stdout, format, args...)
	return 0
}

func (c *command) success(result any) int {
	var rawBuf bytes.Buffer
	rawEnc := json.NewEncoder(&rawBuf)
	rawEnc.SetEscapeHTML(false)
	_ = rawEnc.Encode(result)
	c.encoder.SetIndent("", "  ")
	_ = c.encoder.Encode(protocol.Envelope{OK: true, Result: bytes.TrimSpace(rawBuf.Bytes())})
	return 0
}

func (c *command) invalid(message string) int {
	return c.fail(&protocol.ErrorBody{Code: "invalid_argument", Message: message})
}

func (c *command) fail(err error) int {
	var body *protocol.ErrorBody
	if !errors.As(err, &body) {
		body = &protocol.ErrorBody{Code: "error", Message: err.Error()}
	}
	if c.asJSON {
		c.encoder.SetIndent("", "  ")
		_ = c.encoder.Encode(protocol.Envelope{Error: body})
		return 1
	}
	fmt.Fprintf(c.stderr, "Error [%s]: %s\n", body.Code, body.Message)
	for _, step := range body.NextSteps {
		fmt.Fprintf(c.stderr, "Next: %s\n", step)
	}
	return 1
}
