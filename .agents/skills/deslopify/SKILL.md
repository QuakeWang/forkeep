---
name: deslopify
description: Run a read-only global simplification survey of forkeep (swarmesh) against DESIGN.md and AGENTS.md, or implement maintainer-selected findings in reviewable per-item commits.
---

# Deslopify

## Survey (Default, Read-Only)

Default to a read-only survey for simplification requests (including "run a deslopify round") without modifying the working tree or creating report files. Inspect the latest target commit (defaulting to current `HEAD`, or upstream `main` via git without switching branches when requested) and record the exact inspected short SHA. Check recent commits, relevant open PRs/issues, and prior review decisions before reviving or duplicating an already-tracked proposal. Look beyond the previous round's modules when evidence points elsewhere.

Step back from the per-PR history that produced the code and read the repository as a whole against the five architectural axioms, intentional non-guarantees, and priority order in [DESIGN.md](../../../DESIGN.md) and the engineering disciplines in [AGENTS.md](../../../AGENTS.md). Rapid incremental PRs naturally leave behind patchwork states, duplicated helpers, parallel validators, split CLI probes, zero-caller wrapper shells, and provider leaks that only stand out from a global view.

Aim for a cleaner mental model and less accidental complexity without weakening safety, 5-state consistency, or observable CLI/JSON contracts. Both targeted cleanups and structural consolidations are in scope when they remove real friction or enforce a stronger invariant. Skip purely cosmetic churn.

### Starting Lenses (Non-Exhaustive)

- **State representations and caller symmetry (Axioms 1 and 2)**: Look for parallel boolean flags or patchwork states that can collapse into tighter state representations, and inspect CLI/JSON contracts from both LLM coordinator and human operator perspectives.
- **Provider boundary leaks (Axiom 4)**: Look for hardcoded provider-name branches in `protocol`, `store`, `workspace`, `supervisor`, `engine`, or `catalog`, single-method driver micro-interfaces that belong in a declarative `Capabilities` struct, and driver capability gaps in the `DESIGN.md` matrix.
- **5-state consistency seams (Axiom 2)**: Check SQLite, OS process groups, Git worktrees, on-disk artifacts, and provider session stores for duplicated checks, lock-held expensive I/O (such as unnecessary `git status`), timeout-budget inversions, or non-idempotent recovery paths.
- **Duplicate cross-cutting mechanisms (Discipline 1)**: Check for parallel implementations of symlink-safe path resolution, strict JSON decoding, CLI `--help` / capability probing, CLI-to-daemon capability negotiation, or cross-package copied utilities.
- **Dead shells, test restraint, and testable boundaries (Discipline 2)**: Look for zero-production-caller wrappers, redundant constant-mirroring or brittle full-sentence error assertions, monolithic closures mixing I/O/state reduction/watchdogs, and tests whose global-state mutation or `time.Sleep` reveals an untestable production boundary.
- **Security and attribution guardrails (Axioms 3 and 5)**: Before recommending deletion or merging of any safety, symlink, lease, SQLite WAL, process-group, or GC guardrail, **inspect its `git log` / `git blame` history** and verify the exact invariant it protects so real defenses are never stripped as boilerplate. Respect documented intentional non-guarantees in `DESIGN.md` rather than proposing defensive glue for out-of-scope boundaries, and never downgrade a stricter security contract when merging overlapping helpers.

### Survey Output

Open the report in the conversation with the inspected short SHA, scope, and any round-specific focus. Rank worthwhile findings, separating straightforward internal simplifications and low-value test cleanups from broader structural or contract proposals. For each finding, cite exact file paths, line ranges, symbols, relevant commits, why the change helps, the proposed simplification, any behavior/API impact, and the invariant or regression test that distinguishes a correct change. Surface suspected correctness bugs separately and mark what is verified vs source-inferred. An empty or short list is a valid result. Stop after reporting the survey.

## Implement Selected Findings

When the maintainer selects items to implement:

1. Use one reviewable commit per selected item in a single PR by default.
2. Before merging or refactoring any security or 5-state boundary code, confirm existing regression tests cover the underlying attack or race boundary (add a focused regression test first if missing).
3. Confirm any suspected correctness bug with a reproducing regression test before fixing it.
4. Update `DESIGN.md` (including the Driver Capability Matrix) and `AGENTS.md` if the change alters documented capabilities or invariants, and update `CHANGELOG.md` only for user-visible behavior changes relative to the latest release tag.
5. Run the full verification suite and report exact commands and outcomes:
   - `gofmt -l .`
   - `git diff --check`
   - `go vet ./...`
   - `go test -race -count=1 ./...`
   - `go build -o /dev/null ./cmd/forkeep`
