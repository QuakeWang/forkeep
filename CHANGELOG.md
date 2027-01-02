# Changelog

All notable changes to `forkeep` are documented in this file.

## Unreleased

- Raised the default wall timeout for `persistent` effort from 2400s to 5400s. After a wall timeout, `forkeep wait` now suggests a longer limit when possible.

## v0.1.0

Initial public release of `forkeep`, a lightweight background daemon and CLI for delegating coding, review, and research tasks to local coding-agent CLIs (`codex`, `agy`, `claude`, `cursor`).

### Highlights

- **Multi-agent orchestration**: `spawn`, `wait` (`--any`, `--budget-sec`, structured `wait_reason`), `send` (`--interrupt`, `--promote-edit`), `retry`, `stop`, `logs` (paged and `-f` streaming), `diff` (bounded reports), `ps`, `models`, `close`, `gc`, `guide`, and `install-skill`.
- **Workspace safety & shared worktree TTL**: isolated Git worktrees (`--worktree new` with `--base-ref` and `--setup-cmd`), single-writer edit leases (`--allow-shared-edit` opt-in), worktree GC honoring `MAX(updated_at)` and running tasks across all tasks sharing a worktree path, and closed-task artifact log cleanup (`forkeep gc --artifacts`).
- **Provider contracts & failure classification**: live model/effort discovery with `effort_conflict` detection, per-task Codex `--service-tier` for fresh sessions, monotonic awake-clock idle tracking, `persistent` effort 900s default idle timeout with 300s `stall_warning`, and structured `failure_kind` / `retryable` reporting (`safety_policy`, `permission_denied`, `start_failed`, `timed_out`, `process_crashed`).
- **Release-grade diagnostics & storage**:
  - Single-source build version (`forkeep version` / `--version` / `-v`) with `-ldflags -X`, Go module version, and local `0.1.0-dev+<rev>[-dirty]` resolution.
  - CLI/daemon version drift checks in `forkeep doctor` and `forkeep daemon status` (text and `--json`, with legacy daemon `/v1/health` fallback and no automatic daemon restarts).
  - Lightweight `doctor` storage summary (`dormant_tasks`, `reclaimable_artifact_dispatches`, `reclaimable_artifact_bytes`) without walking `worktrees/`.
  - Frozen SQLite `PRAGMA user_version = 1` schema with idempotent legacy `user_version = 0` upgrades, pending-WAL protection against future schema versions, and persisted `effective_wall_timeout_sec` / `effective_idle_timeout_sec` on dispatches.
  - Strict JSON configuration validation rejecting unknown keys, out-of-range numeric bounds, and explicit `null` for numeric fields, plus `--wall-timeout` override validation before side effects.

### Upgrade notes

- After upgrading `forkeep` from a pre-release build, let active dispatches finish and run `forkeep daemon restart && forkeep doctor`.
- Existing `user_version = 0` databases upgrade automatically to `user_version = 1`; historical dispatches keep `NULL` for unknown effective timeouts.
- Check `~/.forkeep/config.json` for explicit `null` or out-of-range numeric fields before restarting.
