package skill

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

var (
	ErrInvalidTarget    = errors.New("invalid install target")
	ErrSkillConflict    = errors.New("skill install conflict")
	ErrNonRegularTarget = errors.New("non-regular skill target")
)

const StubSkillMD = `---
name: forkeep
description: >-
  Orchestrate and delegate coding, review, or research tasks to other CLI coding
  agents (codex, agy, claude, cursor) via the lightweight forkeep background
  daemon. Use when the user asks you to use forkeep or direct another coding
  agent as an executor or reviewer.
---

# Forkeep Multi-Agent Orchestration

Before running any forkeep command, load the concise version-matched guide (without ` + "`--json`" + ` so it stays Markdown; use ` + "`--json`" + ` for operational commands):

` + "```bash" + `
forkeep guide
` + "```" + `

Rules:
- Never substitute your own built-in subagent tool or create manual ` + "`git worktree`" + ` checkouts when the user asks you to use forkeep or direct another named agent.
- Pass user-requested model names directly to ` + "`spawn`" + ` / ` + "`send`" + ` / ` + "`retry`" + ` (e.g. ` + "`--model \"<model name>\"`" + `); forkeep strictly resolves and validates model + effort. Run ` + "`forkeep models --agent <id> --json`" + ` when browsing options or fixing a ` + "`model_not_found`" + ` / ` + "`model_ambiguous`" + ` error.
- Write multiline prompts to a file using your file tool and pass ` + "`--spec-file <path>`" + ` or ` + "`--body-file <path>`" + `. Never use shell heredocs (` + "`<<EOF`" + `).
- If ` + "`spawn`" + `, ` + "`send`" + `, or ` + "`retry`" + ` fails or disconnects, keep the brief file unchanged, inspect ` + "`forkeep ps --cwd . --open --json`" + `, and follow ` + "`next_steps`" + `; never retry blindly with a new ` + "`--name`" + `.
- If you are a dispatched worker (your prompt contains ` + "`[Forkeep Worker Context]`" + `), follow the preamble and end your final response with ` + "`OUTCOME: done|findings_reported|needs_clarification|blocked`" + `; do not spawn sub-workers unless explicitly instructed.
`

const CoreGuide = `# Forkeep coordinator guide

1. Write a self-contained brief file (goal, editable scope, constraints, verification checks) and spawn directly (omit --model to use the provider default, or pass --model "<name>" from forkeep models; spawn validates binary availability and model + effort strictly).
   forkeep spawn --agent codex --name coder --reuse --mode edit --worktree new --spec-file /tmp/brief.md --json
   For fresh Codex sessions only, spawn and retry accept --service-tier <id> (e.g. fast or default). Omit it on send or when --reuse resumes a session. A same-agent retry inherits the previous dispatch's tier override unless you supply a new one. After send, retry inherits the override set when the session began.
   On effort_conflict, use an exact model ID and one supported --effort from forkeep models --agent <id> --json.
   With the default idle_timeout_sec of 300 and no --idle-timeout, persistent effort warns at 300s (stall_warning) and times out at 900s. An explicit 0 disables idle checks.
   With the default wall_timeout_sec of 2400 and no nonzero --wall-timeout override, persistent effort uses a 5400s wall timeout.
   Use readonly for review, current for in-place editing (add --allow-shared-edit only when intentionally partitioning disjoint modules/files across parallel workers), new for isolated parallel editors (add --setup-cmd if needed).
   --worktree new branches from HEAD; pass --base-ref <branch> (e.g. main) for independent work off the current branch.
   In strict readonly briefs, inline needed diffs, file lists, or search indexes. Don't assume shell/IDE search. For --worktree new, use --setup-cmd for host Git prep (e.g. git merge --no-commit). If .git is blocked, keep commits and Git-dependent tests in the coordinator.
   Named tasks (--name) work across wait/send/retry/diff/close; filter per repo with forkeep ps --cwd . --open --json (compact by default; pass --verbose for embedded reports, or wait <name> --json for one task's latest report).
   Start independent parallel workers (up to ~4) in one batch before waiting.
2. Wait accepts dispatch IDs, task IDs, or partner names; add --any to act on the first settled worker (default budget 180s).
   forkeep wait [--any] [--budget-sec 600] coder reviewer --json
   For deep 5-15 min tasks, prefer running wait with --budget-sec 600 in your host's async/background command runner so you wake automatically when it finishes without polling loops.
   Check wait_reason (all_settled, any_settled, budget_exhausted). If all_settled is false, wait again on the remaining running IDs.
   Check exec_status and work_outcome separately. For done with outcome_source=inferred, check the summary for early exit. Inspect failure_kind and retryable before retrying. ps and wait report effective_wall_timeout_sec and effective_idle_timeout_sec when known.
   wait --json and ps --json include resume_command for human takeover in the native CLI if needed.
   Summarize worker verification evidence; re-run checks only for a gap or contradiction.
3. Inspect a page, follow live events, or review changes.
   forkeep logs <dispatch_id> [--raw] [--cursor N] [--limit N] --json
   forkeep logs <dispatch_id> -f [--json]
   forkeep diff --task <id|name> [--stat]
4. Follow up, interrupt, or retry existing tasks.
   forkeep send --task <id|name> [--interrupt [--if-dispatch <disp_id>]] [--promote-edit] --body-file /tmp/answer.md --json
   forkeep retry --task <id|name> --spec-file /tmp/brief.md --json
   forkeep stop <dispatch_id>
   Use send to follow up in the same session (--interrupt stops an in-flight worker and resumes the session in a new dispatch rather than live in-turn steering; add --if-dispatch <disp_id> to guard against interrupting a newer dispatch; --promote-edit upgrades a readonly task to edit).
   Keep tasks dormant for follow-ups. On errors or retry_circuit_open, inspect logs and follow next_steps instead of creating a duplicate task.
5. Close and clean up finished tasks.
   forkeep close --task <id|name> --cleanup-worktree
   Reuse stable --name partners (coder, reviewer); close finished one-off reviews with forkeep close <name> (close is final).
   Preview bulk archival with forkeep close --older-than 24h --cwd . --readonly-only --dry-run or forkeep close --missing-workspace --dry-run.
   Preview permanent log cleanup across all repos with forkeep gc --artifacts --dry-run (closed tasks only, default age 24h, preserves prompts and final messages).
6. Diagnose local setup with forkeep doctor --json. Check storage for dormant tasks and reclaimable logs, then review next_steps.
   forkeep version (--version or -v) prints the CLI version. doctor and daemon status flag version_mismatch. Wait for active work to finish before forkeep daemon restart.
   Omit numeric config keys to use defaults. Unknown keys, null numeric values and out-of-range values fail validation. worktree_ttl_hours accepts 1-87600 and idle_timeout_sec accepts 0 or 10-9223372036.
`

func Guide(topic string) (string, error) {
	if name := strings.ToLower(strings.TrimSpace(topic)); name != "" && name != "core" {
		return "", fmt.Errorf("unknown guide topic %q (available: core)", topic)
	}
	return CoreGuide, nil
}

type InstallResult struct {
	Target string `json:"target"`
	Path   string `json:"path"`
	Action string `json:"action"` // "written" | "overwritten" | "unchanged" | "would_write" | "would_overwrite" | "conflict"
}

type installPlan struct {
	target string
	dest   string
	action string
	write  bool
}

func InstallTargets(homeDir string, targets []string, dryRun, force bool) ([]InstallResult, error) {
	if len(targets) == 0 {
		targets = []string{"claude", "codex", "agy"}
	}
	seen := make(map[string]struct{}, len(targets))
	var plans []installPlan
	for _, raw := range targets {
		t := strings.ToLower(strings.TrimSpace(raw))
		if t == "" {
			continue
		}
		var dest string
		switch t {
		case "claude":
			dest = filepath.Join(homeDir, ".claude", "skills", "forkeep", "SKILL.md")
		case "codex":
			dest = filepath.Join(homeDir, ".codex", "skills", "forkeep", "SKILL.md")
		case "agy", "antigravity":
			t = "agy"
			dest = filepath.Join(homeDir, ".gemini", "config", "skills", "forkeep", "SKILL.md")
		default:
			return nil, fmt.Errorf("%w: unknown install target %q (supported: claude, codex, agy)", ErrInvalidTarget, raw)
		}
		if _, dup := seen[dest]; dup {
			continue
		}
		seen[dest] = struct{}{}
		plans = append(plans, installPlan{target: t, dest: dest})
	}
	if len(plans) == 0 {
		return nil, fmt.Errorf("%w: no valid install targets specified (supported: claude, codex, agy)", ErrInvalidTarget)
	}

	// Inspect every destination before writing so partial installs cannot happen on conflict or bad file type.
	var conflicts []string
	for i := range plans {
		fi, err := os.Lstat(plans[i].dest)
		if errors.Is(err, os.ErrNotExist) {
			if dryRun {
				plans[i].action = "would_write"
			} else {
				plans[i].action = "written"
				plans[i].write = true
			}
			continue
		}
		if err != nil {
			return nil, err
		}
		if !fi.Mode().IsRegular() {
			return nil, fmt.Errorf("%w: refusing to overwrite non-regular file %s (%s)", ErrNonRegularTarget, plans[i].dest, fi.Mode().Type())
		}
		existing, err := os.ReadFile(plans[i].dest)
		if err != nil {
			return nil, err
		}
		if string(existing) == StubSkillMD {
			plans[i].action = "unchanged"
			continue
		}
		if !force {
			if dryRun {
				plans[i].action = "conflict"
				continue
			}
			conflicts = append(conflicts, plans[i].dest)
			continue
		}
		if dryRun {
			plans[i].action = "would_overwrite"
		} else {
			plans[i].action = "overwritten"
			plans[i].write = true
		}
	}
	if len(conflicts) > 0 {
		return nil, fmt.Errorf("%w: modified skill file(s) already exist: %s (re-run with --force to overwrite)", ErrSkillConflict, strings.Join(conflicts, ", "))
	}

	results := make([]InstallResult, 0, len(plans))
	for _, p := range plans {
		if p.write {
			if err := writeFileAtomic(p.dest, []byte(StubSkillMD), 0o644); err != nil {
				return nil, err
			}
		}
		results = append(results, InstallResult{Target: p.target, Path: p.dest, Action: p.action})
	}
	return results, nil
}

func writeFileAtomic(dest string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(dest)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".SKILL.md.*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := func() { _ = os.Remove(tmpPath) }
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		cleanup()
		return err
	}
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		cleanup()
		return err
	}
	if err := tmp.Close(); err != nil {
		cleanup()
		return err
	}
	if err := os.Rename(tmpPath, dest); err != nil {
		cleanup()
		return err
	}
	return nil
}
