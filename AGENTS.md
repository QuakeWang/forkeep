# Repository Guidelines

This document is the single source of truth for contributors and coding agents working **on** `forkeep` (`swarmesh`). For user-facing delegation instructions used when **calling** `forkeep`, see [skills/forkeep/SKILL.md](skills/forkeep/SKILL.md). For architectural axioms and capability boundaries, see [DESIGN.md](DESIGN.md).

## Workspace Layout

| Path | Purpose |
| --- | --- |
| `cmd/forkeep` | CLI binary entrypoint. |
| `internal/protocol` | Wire envelopes, domain models, status enums, and structured errors. |
| `internal/config` | `config.json` loading, validation, path layout, and `writable_dirs` host protection. |
| `internal/store` | Single-writer SQLite persistence, schema versioning, leases, and queries. |
| `internal/workspace` | Canonical path/symlink resolution, Git worktree lifecycle, snapshots, and bounded diffs. |
| `internal/driver` | Provider CLI adapters (`codex`, `agy`, `claude`, `cursor`), command builders, and parsers. |
| `internal/catalog` | Model/effort/service-tier caching and resolution. |
| `internal/supervisor` | Subprocess execution, POSIX process-group teardown, awake-clock watchdog, and event logging. |
| `internal/engine` | Core orchestration state machine (`spawn`, `send`, `retry`, `wait`, `stop`, `close`, `gc`, `doctor`). |
| `internal/daemon` | Unix-socket HTTP server, `flock` lifecycle, strict JSON decoding, and auto-start client. |
| `internal/cli` | Flag parsing, capability checks, JSON/text output, and daemon management commands. |
| `internal/skill` | Embedded coordinator guide and global skill installer. |
| `internal/version` | Build and module version resolution. |

## Verification Commands

Run these checks before submitting changes:

```sh
gofmt -l .
git diff --check
go vet ./...
go test -race -count=1 ./...
go build -o /dev/null ./cmd/forkeep
```

When touching `install.sh`, also run `sh -n install.sh` (and `shellcheck install.sh` when available).

## Engineering Disciplines

### 1. Single Source of Truth and Replace-in-Place

- Keep one authoritative implementation per cross-cutting mechanism: symlink-safe path resolution in `internal/workspace`, strict JSON decoding in one shared helper, bounded CLI flag probing in `internal/driver`, and CLI-to-daemon capability negotiation via `/v1/health` `capabilities` (do not add new sentinel-value or HTTP-status compatibility probes).
- **Replace-in-place**: Whenever a PR introduces a safer, lighter, or richer internal helper (such as a read-only Git root lookup, a strict JSON decoder, or an extended footer parser), migrate existing callers and remove the superseded helper in the same PR rather than leaving both side by side.
- **Rule of Three**: When the same cross-cutting pattern appears a second time, evaluate consolidation; by the third occurrence, unify it around the shared invariant before adding another variant.
- **Pure command construction**: Keep `Driver.BuildCommand` pure (no filesystem I/O or subprocesses). Perform all external binary/flag/MCP probes inside `context.Context`-aware `PrepareLaunch` or catalog discovery paths.
- **Explicit retirement of upgrade shims**: Any temporary compatibility shim for older daemons or older SQLite schemas must carry a comment stating its retirement milestone or removal condition.

### 2. Contract-First Testing and Hygiene

- Test observable contracts (state transitions, error codes, concurrency leases, idempotent recovery, CLI JSON envelopes) through public package entrypoints (`cli`, `daemon`, `engine`).
- Keep package-internal unit tests focused on private state machines, parsers, and boundary invariants that black-box tests cannot reach cleanly.
- When replacing or consolidating an internal helper, update its tests in the same change. Never retain a zero-caller wrapper function solely to avoid editing an old unit test.
- Coordinate concurrent tests deterministically with channels, barriers, or fake clocks rather than arbitrary `time.Sleep` delays.
- **Test restraint**: Avoid tests that mirror constant structs verbatim or assert brittle full English error sentences; when touching a package, prefer structured error-code checks and local/instance dependency injection over mutating package globals or root-fragile `chmod` permission tricks.
- Keep `go.mod` minimal and CGO-free; do not add third-party dependencies without clear justification.

### 3. Invariant-Gated `deslopify` Cadence

- Use the shared [deslopify skill](.agents/skills/deslopify/SKILL.md) to run a periodic read-only simplification survey every 5-8 feature/fix PRs or before a release.
- Keep concurrency and state-machine PRs scoped to one cohesive subsystem at a time rather than bundling independent lifecycle mechanisms in a single large diff.
- Never merge or delete safety, symlink, lease, SQLite WAL, process-group, or GC guardrails without first verifying their git history and confirming regression tests cover the underlying attack or race boundary.

## Style and Conventions

- Write all code, comments, identifiers, commit messages, and documentation in English (except localized translations such as `README.zh-CN.md`).
- Prefer linear control flow, guard clauses, and small cohesive types over deeply nested closures. Split monolithic functions when I/O, event reduction, and watchdog concerns begin entangling.
- Avoid provider-name conditionals (`"codex"`, `"agy"`, `"claude"`, `"cursor"`) outside `internal/driver` and host credential-tree protection in `internal/config`.
- Return structured `*protocol.ErrorBody` values with stable machine-readable `code` and concise, actionable `next_steps` for operator and agent callers.
- Keep `CHANGELOG.md` focused on user-visible behavior changes relative to the latest release tag rather than internal refactors or unreleased intermediate fixes.
