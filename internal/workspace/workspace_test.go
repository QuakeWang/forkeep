package workspace

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"
)

func initTempGitRepo(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	mustGit(t, dir, "init", "-b", "main")
	mustGit(t, dir, "config", "user.email", "t@e.com")
	mustGit(t, dir, "config", "user.name", "T")
	if err := os.WriteFile(filepath.Join(dir, "main.go"), []byte("package main\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	mustGit(t, dir, "add", "main.go")
	mustGit(t, dir, "commit", "-m", "initial")
	return dir
}

func TestResolveExistingDir(t *testing.T) {
	a, b := t.TempDir(), t.TempDir()
	sub := filepath.Join(b, "sub")
	if err := os.Mkdir(sub, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(a, "deleted"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(sub, filepath.Join(a, "link")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(a, "missing"), filepath.Join(a, "broken")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(a, "file"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	want, err := CanonicalPath(b)
	if err != nil {
		t.Fatal(err)
	}
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(a); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chdir(wd) })
	for _, dir := range []string{a + "/link/..", "link/.."} {
		if got, err := ResolveExistingDir(dir); err != nil || got != want {
			t.Errorf("ResolveExistingDir(%q) = %q, %v, want %q", dir, got, err, want)
		}
		if got, err := CanonicalPath(dir); err != nil || got != want {
			t.Errorf("CanonicalPath(%q) = %q, %v, want %q", dir, got, err, want)
		}
	}
	// Missing tails must preserve longest existing physical prefix (B/deleted, not A/deleted).
	wantDeleted := filepath.Join(want, "deleted")
	for _, dir := range []string{filepath.Join(b, "deleted"), a + "/link/../deleted", "link/../deleted"} {
		if got, err := CanonicalPath(dir); err != nil || got != wantDeleted {
			t.Errorf("CanonicalPath(%q) = %q, %v, want %q", dir, got, err, wantDeleted)
		}
	}
	for _, dir := range []string{a + "/missing/..", a + "/missing/../deleted", a + "/file/..", a + "/file/child", a + "/broken", a + "/broken/sub"} {
		if got, err := CanonicalPath(dir); err == nil {
			t.Errorf("CanonicalPath(%q) = %q, want error", dir, got)
		}
	}
	for _, dir := range []string{"", "   ", a + "/missing/..", a + "/file/..", a + "/file", a + "/broken"} {
		if got, err := ResolveExistingDir(dir); err == nil {
			t.Errorf("ResolveExistingDir(%q) = %q, want error", dir, got)
		}
	}
	briefA, briefB := filepath.Join(a, "brief.md"), filepath.Join(want, "brief.md")
	_ = os.WriteFile(briefA, []byte("from A"), 0o644)
	_ = os.WriteFile(briefB, []byte("from B"), 0o644)
	for _, p := range []string{a + "/link/../brief.md", "link/../brief.md"} {
		if got, err := AbsPath(p); err != nil {
			t.Errorf("AbsPath(%q): %v", p, err)
		} else if data, rerr := os.ReadFile(got); rerr != nil || string(data) != "from B" {
			t.Errorf("ReadFile(AbsPath(%q) = %q) = %q, %v; want from B", p, got, data, rerr)
		}
	}
	if got, err := AbsPath(a + "/missing/../brief.md"); err != nil {
		t.Fatalf("AbsPath missing parent: %v", err)
	} else if _, rerr := os.ReadFile(got); !os.IsNotExist(rerr) {
		t.Errorf("AbsPath(%q) = %q should not read %q (err=%v)", a+"/missing/../brief.md", got, briefA, rerr)
	}
}

func TestResolvePathChainSecurityBoundaries(t *testing.T) {
	root, err := CanonicalPath(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	existing := filepath.Join(root, "existing")
	if err := os.Mkdir(existing, 0o755); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(root, "file")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	// Valid symlink + caller missing tail (not dangling).
	validLink := filepath.Join(root, "valid-link")
	if err := os.Symlink(existing, validLink); err != nil {
		t.Fatal(err)
	}
	got, links, err := ResolvePathChain(filepath.Join(validLink, "missing"), false)
	if err != nil || got != filepath.Join(existing, "missing") || !slices.Equal(links, []string{validLink}) {
		t.Fatalf("valid symlink + missing tail: got=%q links=%q err=%v", got, links, err)
	}

	// Nested symlink whose outer target ends in a missing component IS dangling.
	innerLink := filepath.Join(root, "inner-link")
	outerLink := filepath.Join(root, "outer-link")
	if err := os.Symlink(existing, innerLink); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(innerLink, "missing"), outerLink); err != nil {
		t.Fatal(err)
	}
	if got, _, err := ResolvePathChain(outerLink, false); err == nil {
		t.Errorf("nested dangling symlink allowed with allowDangling=false: %q", got)
	}
	got, links, err = ResolvePathChain(filepath.Join(outerLink, "leaf"), true)
	if err != nil || got != filepath.Join(existing, "missing", "leaf") || !slices.Equal(links, []string{outerLink, innerLink}) {
		t.Errorf("nested dangling symlink with allowDangling=true: got=%q links=%q err=%v", got, links, err)
	}

	// Symlink target with missing component followed by ".." fails closed in both modes.
	dotDotLink := filepath.Join(root, "dotdot-link")
	if err := os.Symlink(root+"/nope/../existing", dotDotLink); err != nil {
		t.Fatal(err)
	}
	for _, allowDangling := range []bool{false, true} {
		if got, _, err := ResolvePathChain(dotDotLink, allowDangling); err == nil {
			t.Errorf("allowDangling=%t accepted missing/.. in symlink target: %q", allowDangling, got)
		}
	}

	// Symlink loop fails closed while still returning traversed links collected before the cap.
	loopA, loopB := filepath.Join(root, "loop-a"), filepath.Join(root, "loop-b")
	if err := os.Symlink(loopB, loopA); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(loopA, loopB); err != nil {
		t.Fatal(err)
	}
	if _, links, err := ResolvePathChain(loopA, true); err == nil || len(links) == 0 {
		t.Errorf("symlink loop: expected error with collected links, got links=%q err=%v", links, err)
	}

	// Regular file parent traversal fails closed (including trailing slash and dot segment).
	for _, p := range []string{file + "/", file + "/.", file + "/sub"} {
		for _, allowDangling := range []bool{false, true} {
			if got, _, err := ResolvePathChain(p, allowDangling); err == nil {
				t.Errorf("ResolvePathChain(%q, %t) = %q, want error", p, allowDangling, got)
			}
		}
	}
}

func TestResolveRepoRoot(t *testing.T) {
	ctx := context.Background()
	repo := initTempGitRepo(t)
	sub := filepath.Join(repo, "sub")
	_ = os.Mkdir(sub, 0o755)
	plain := t.TempDir()
	link := filepath.Join(plain, "link")
	if err := os.Symlink(sub, link); err != nil {
		t.Fatal(err)
	}
	wt := filepath.Join(plain, "linked")
	if _, err := runGit(ctx, repo, "worktree", "add", "--detach", wt); err != nil {
		t.Fatal(err)
	}
	index := filepath.Join(repo, ".git", "index")
	old := time.Unix(100, 0)
	if err := os.Chtimes(index, old, old); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GIT_DIR", filepath.Join(repo, ".git"))
	t.Setenv("GIT_OPTIONAL_LOCKS", "1")
	missing := filepath.Join(plain, "deleted")
	for _, tc := range []struct {
		dir, root string
		isGit     bool
	}{
		{repo, repo, true}, {sub, repo, true}, {link, repo, true}, {wt, wt, true}, {plain, plain, false}, {missing, missing, false},
	} {
		want, _ := CanonicalPath(tc.root)
		if got, isGit, err := ResolveGitRoot(ctx, tc.dir); err != nil || got != want || isGit != tc.isGit {
			t.Errorf("ResolveGitRoot(%q) = %q, %t, %v, want %q, %t", tc.dir, got, isGit, err, want, tc.isGit)
		}
	}
	if err := os.Chtimes(filepath.Join(repo, "main.go"), old, old); err != nil {
		t.Fatal(err)
	}
	if snap := Snapshot(ctx, repo); len(snap.ChangedFiles) != 0 {
		t.Fatalf("snapshot after timestamp change: %+v", snap)
	}
	if st, err := os.Stat(index); err != nil || !st.ModTime().Equal(old) {
		t.Fatalf("index changed: %v, %v", st, err)
	}
	// Trailing space in a repository directory name must not collapse onto a sibling repo.
	spaced := filepath.Join(plain, "repo ")
	mustGit(t, plain, "init", "-b", "main", "repo ")
	wantSpaced, _ := CanonicalPath(spaced)
	if got, isGit, err := ResolveGitRoot(ctx, spaced); err != nil || !isGit || got != wantSpaced {
		t.Errorf("ResolveGitRoot(%q) = %q, %t, %v, want %q", spaced, got, isGit, err, wantSpaced)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if got, isGit, err := ResolveGitRoot(cancelled, sub); got != "" || isGit || err != context.Canceled {
		t.Fatalf("cancelled ResolveGitRoot = %q, %t, %v", got, isGit, err)
	}
}

func TestWorktreeSetupRollbackDeltaAndSafeGC(t *testing.T) {
	ctx := context.Background()
	repo := initTempGitRepo(t)
	wtBase := filepath.Join(t.TempDir(), "worktrees")

	// Setup-cmd success + dirty main checkout warning.
	_ = os.WriteFile(filepath.Join(repo, "uncommitted.txt"), []byte("wip"), 0o644)
	res, err := CreateWorktree(ctx, repo, wtBase, "task_01", "HEAD", "echo setup-ok > .env.local")
	if err != nil || len(res.Warnings) == 0 {
		t.Fatalf("CreateWorktree: %+v err=%v", res, err)
	}
	if got, err := os.ReadFile(filepath.Join(res.WorktreePath, ".env.local")); err != nil || strings.TrimSpace(string(got)) != "setup-ok" {
		t.Fatalf("setup-cmd artifact missing: %q err=%v", got, err)
	}

	// Failed setup-cmd must roll back both worktree directory and temporary branch.
	badPath := filepath.Join(filepath.Dir(res.WorktreePath), "task_bad")
	for _, setup := range []string{"exit 7", "git switch --detach && exit 1"} {
		if _, err := CreateWorktree(ctx, repo, wtBase, "task_bad", "HEAD", setup); err == nil || !strings.Contains(err.Error(), "setup command failed") {
			t.Fatalf("setup %q: %v", setup, err)
		}
		if _, err := os.Stat(badPath); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("worktree left after %q: %v", setup, err)
		}
		if branches, err := runGitReadOnly(ctx, repo, "branch", "--list", "forkeep/task_bad"); err != nil || branches != "" {
			t.Fatalf("branch after %q: %q, %v", setup, branches, err)
		}
	}
	if _, err := CreateWorktree(ctx, repo, wtBase, "task_bad", "HEAD", "git worktree lock . && exit 1"); err == nil ||
		!strings.Contains(err.Error(), "setup command failed") || !strings.Contains(err.Error(), "worktree_locked") || !strings.Contains(err.Error(), badPath) {
		t.Fatalf("expected setup and rollback errors with path, got %v", err)
	}

	// Hide untracked files in git config: SafeRemoveWorktree & RemoveWorktree(!force) must STILL protect untracked files.
	_ = os.Remove(filepath.Join(res.WorktreePath, ".env.local"))
	if _, err := runGit(ctx, res.WorktreePath, "config", "status.showUntrackedFiles", "no"); err != nil {
		t.Fatal(err)
	}
	nested := filepath.Join(res.WorktreePath, "nested", "work.txt")
	_ = os.MkdirAll(filepath.Dir(nested), 0o755)
	_ = os.WriteFile(nested, []byte("precious\n"), 0o644)
	if safe, _ := CanSafeRemoveWorktree(ctx, repo, res.WorktreePath, res.BranchName, res.BaseCommit); safe {
		t.Fatal("CanSafeRemoveWorktree must refuse untracked files even when showUntrackedFiles=no")
	}
	if err := RemoveWorktree(ctx, repo, res.WorktreePath, res.BranchName, false); err == nil {
		t.Fatal("non-force RemoveWorktree must refuse untracked files")
	}

	// Snapshot + ComputeDelta must detect nested untracked file modifications.
	snap1 := Snapshot(ctx, res.WorktreePath)
	_ = os.WriteFile(nested, []byte("precious-v2\n"), 0o644)
	if changed, _ := ComputeDelta(ctx, res.WorktreePath, snap1.HeadSHA, snap1.DirtyHash); !changed {
		t.Fatal("ComputeDelta missed nested untracked file edit")
	}
	_ = os.RemoveAll(filepath.Join(res.WorktreePath, "nested"))
	if safe, reason := CanSafeRemoveWorktree(ctx, repo, res.WorktreePath, res.BranchName, res.BaseCommit); !safe {
		t.Fatalf("expected clean worktree safe to remove, got %s", reason)
	}
	if err := RemoveWorktree(ctx, repo, res.WorktreePath, res.BranchName, false); err != nil {
		t.Fatalf("RemoveWorktree failed: %v", err)
	}
}

func mustGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	out, err := runGit(context.Background(), dir, args...)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func mustWorktree(t *testing.T, repo, base, id string) WorktreeResult {
	t.Helper()
	wt, err := CreateWorktree(context.Background(), repo, base, id, "", "")
	if err != nil {
		t.Fatal(err)
	}
	return wt
}

func checkWorktreeIntact(t *testing.T, wt WorktreeResult, file, want string) {
	t.Helper()
	ctx := context.Background()
	if data, err := os.ReadFile(filepath.Join(wt.WorktreePath, file)); err != nil || string(data) != want {
		t.Fatalf("%s: %q, %v", file, data, err)
	}
	if entry, err := lookupWorktree(ctx, wt.RepoRoot, wt.WorktreePath); err != nil || entry == nil || entry.branch != "refs/heads/"+wt.BranchName {
		t.Fatalf("registration: %+v, %v", entry, err)
	}
	if head, err := resolveCommit(ctx, wt.RepoRoot, wt.BranchName); err != nil || head != wt.BaseCommit {
		t.Fatalf("branch %s: %q, %v", wt.BranchName, head, err)
	}
}

func TestCreateWorktreeGuardsAndRollback(t *testing.T) {
	ctx := context.Background()
	repo, base := initTempGitRepo(t), t.TempDir()
	wt := mustWorktree(t, repo, base, "task_existing")
	if err := os.WriteFile(filepath.Join(wt.WorktreePath, "main.go"), []byte("uncommitted"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := CreateWorktree(ctx, repo, base, "task_existing", "", ""); err == nil {
		t.Fatal("accepted duplicate worktree")
	}
	checkWorktreeIntact(t, wt, "main.go", "uncommitted")

	mustGit(t, repo, "branch", "--", "forkeep/task_taken", wt.BaseCommit)
	if _, err := CreateWorktree(ctx, repo, base, "task_taken", "", ""); err == nil {
		t.Fatal("accepted an existing branch")
	}
	if head, err := resolveCommit(ctx, repo, "forkeep/task_taken"); err != nil || head != wt.BaseCommit {
		t.Fatalf("existing branch changed: %q, %v", head, err)
	}

	hooks := t.TempDir()
	mustGit(t, repo, "config", "core.hooksPath", hooks)
	if err := os.WriteFile(filepath.Join(hooks, "post-checkout"), []byte("#!/bin/sh\nexit 1\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := CreateWorktree(ctx, repo, base, "task_failed", "", ""); err == nil || !strings.Contains(err.Error(), "git worktree add") {
		t.Fatalf("expected add failure, got %v", err)
	}
	for _, id := range []string{"task_taken", "task_failed"} {
		if _, err := os.Lstat(filepath.Join(filepath.Dir(wt.WorktreePath), id)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("leftover directory %s: %v", id, err)
		}
	}
	if strings.Contains(mustGit(t, repo, "worktree", "list", "--porcelain", "-z"), "task_failed") ||
		mustGit(t, repo, "branch", "--list", "forkeep/task_failed") != "" {
		t.Fatal("failed add left a registration or branch")
	}
}

func TestSetupRollbackRefusesReplacedWorktree(t *testing.T) {
	repo, base := initTempGitRepo(t), t.TempDir()
	other := mustWorktree(t, repo, base, "task_other")
	t.Setenv("OTHER_WT", other.WorktreePath)
	setup := `src=$PWD && cd .. && git -C "$OTHER_WT" worktree move "$src" "$src.moved" && ln -s "$OTHER_WT" "$src" && exit 1`
	if _, err := CreateWorktree(context.Background(), repo, base, "task_swap", "", setup); err == nil || !strings.Contains(err.Error(), "worktree replaced") {
		t.Fatalf("expected refusal to roll back replaced worktree, got %v", err)
	}
	checkWorktreeIntact(t, other, "main.go", "package main\n")
}

func checkRemovalBlocked(t *testing.T, repo, path, branch, reason string) {
	t.Helper()
	ctx := context.Background()
	if safe, why := CanSafeRemoveWorktree(ctx, repo, path, branch, ""); safe || why != reason {
		t.Fatalf("check %q: %t, %s, want %s", path, safe, why, reason)
	}
	if err := RemoveWorktree(ctx, repo, path, branch, true); err == nil || !strings.Contains(err.Error(), reason) {
		t.Fatalf("force removal of %q: %v, want %s", path, err, reason)
	}
}

func TestWorktreeRemovalIdentity(t *testing.T) {
	ctx := context.Background()
	repo, base := initTempGitRepo(t), t.TempDir()
	a := mustWorktree(t, repo, base, "task_a")
	alias := filepath.Join(t.TempDir(), "alias")
	if err := os.Symlink(a.WorktreePath, alias); err != nil {
		t.Fatal(err)
	}
	if safe, why := CanSafeRemoveWorktree(ctx, repo, alias, a.BranchName, a.BaseCommit); !safe || why != "clean" {
		t.Fatalf("alias: %t, %s", safe, why)
	}
	mustGit(t, repo, "worktree", "lock", "--reason", "keep\nthis", a.WorktreePath)
	checkRemovalBlocked(t, repo, alias, a.BranchName, "worktree_locked")
	mustGit(t, repo, "worktree", "unlock", a.WorktreePath)
	mustGit(t, a.WorktreePath, "switch", "-c", "other")
	checkRemovalBlocked(t, repo, a.WorktreePath, a.BranchName, "branch_mismatch")
	mustGit(t, a.WorktreePath, "switch", "--detach")
	checkRemovalBlocked(t, repo, a.WorktreePath, a.BranchName, "branch_mismatch")
	checkRemovalBlocked(t, repo, t.TempDir(), a.BranchName, "worktree_not_registered")

	b := mustWorktree(t, repo, base, "task_b")
	mustGit(t, repo, "worktree", "move", a.WorktreePath, a.WorktreePath+".moved")
	if err := os.Symlink(b.WorktreePath, a.WorktreePath); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(b.WorktreePath, "untracked"), []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	checkRemovalBlocked(t, repo, a.WorktreePath, a.BranchName, "branch_mismatch")
	checkWorktreeIntact(t, b, "untracked", "keep")

	// Two registrations resolving to the same directory are ambiguous.
	if err := os.Rename(b.WorktreePath, b.WorktreePath+".old"); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(repo, b.WorktreePath); err != nil {
		t.Fatal(err)
	}
	if safe, why := CanSafeRemoveWorktree(ctx, repo, b.WorktreePath, b.BranchName, b.BaseCommit); safe || why != "worktree_lookup_failed" {
		t.Fatalf("ambiguous registration: %t, %s", safe, why)
	}
}

func TestMissingWorktreeDoesNotPrune(t *testing.T) {
	ctx := context.Background()
	repo, base := initTempGitRepo(t), t.TempDir()
	other := mustWorktree(t, repo, base, "task_other")
	wt := mustWorktree(t, repo, base, "task_missing")
	mustGit(t, repo, "worktree", "lock", wt.WorktreePath)
	for _, path := range []string{other.WorktreePath, wt.WorktreePath} {
		if err := os.RemoveAll(path); err != nil {
			t.Fatal(err)
		}
	}
	checkRemovalBlocked(t, repo, wt.WorktreePath, wt.BranchName, "worktree_locked")
	mustGit(t, repo, "worktree", "unlock", wt.WorktreePath)
	checkRemovalBlocked(t, repo, wt.WorktreePath, other.BranchName, "branch_mismatch")
	if safe, why := CanSafeRemoveWorktree(ctx, repo, wt.WorktreePath, wt.BranchName, wt.BaseCommit); !safe || why != "already_missing" {
		t.Fatalf("stale registration: %t, %s", safe, why)
	}
	if err := RemoveWorktree(ctx, repo, wt.WorktreePath, wt.BranchName, false); err != nil {
		t.Fatal(err)
	}
	invalid := filepath.Join(repo, "main.go", "child")
	if safe, why := CanSafeRemoveWorktree(ctx, repo, invalid, "", ""); safe || why != "worktree_stat_failed" {
		t.Fatalf("stat failure: %t, %s", safe, why)
	}
	if err := RemoveWorktree(ctx, repo, invalid, "", true); !errors.Is(err, syscall.ENOTDIR) {
		t.Fatalf("expected stat error, got %v", err)
	}
	out := mustGit(t, repo, "worktree", "list", "--porcelain", "-z")
	if !strings.Contains(out, other.WorktreePath) || strings.Contains(out, wt.WorktreePath) || mustGit(t, repo, "branch", "--list", wt.BranchName) != "" {
		t.Fatalf("unexpected cleanup: %q", out)
	}
	mustGit(t, repo, "init", other.WorktreePath)
	if err := RemoveWorktree(ctx, repo, other.WorktreePath, "", true); err == nil {
		t.Fatal("force removed a replacement checkout")
	}
}

func TestDirtySubmodule(t *testing.T) {
	ctx := context.Background()
	repo := initTempGitRepo(t)
	mustGit(t, repo, "-c", "protocol.file.allow=always", "submodule", "add", initTempGitRepo(t), "dep")
	mustGit(t, repo, "commit", "-m", "add submodule")
	mustGit(t, repo, "config", "submodule.dep.ignore", "all")
	wt := mustWorktree(t, repo, t.TempDir(), "task_sub")
	mustGit(t, wt.WorktreePath, "-c", "protocol.file.allow=always", "submodule", "update", "--init")
	if err := os.WriteFile(filepath.Join(wt.WorktreePath, "dep", "main.go"), []byte("dirty\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if snap := Snapshot(ctx, wt.WorktreePath); len(snap.ChangedFiles) != 1 || snap.ChangedFiles[0] != "dep" {
		t.Fatalf("Snapshot missed submodule: %+v", snap)
	}
	if safe, why := CanSafeRemoveWorktree(ctx, repo, wt.WorktreePath, wt.BranchName, wt.BaseCommit); safe || why != "uncommitted_changes" {
		t.Fatalf("dirty submodule: %t, %s", safe, why)
	}
	for _, statOnly := range []bool{true, false} {
		diff, err := Diff(ctx, wt.WorktreePath, wt.BaseCommit, statOnly)
		if err != nil || len(diff.ChangedFiles) != 1 || diff.ChangedFiles[0] != "dep" ||
			!strings.Contains(diff.DiffStat, "dep") || (!statOnly && !strings.Contains(diff.Patch, "-dirty")) {
			t.Errorf("Diff(statOnly=%t) missed submodule: %+v, %v", statOnly, diff, err)
		}
	}
}

func TestDiffBoundedTrackedPatch(t *testing.T) {
	repo := initTempGitRepo(t)
	chunk := []byte(strings.Repeat("large change\n", 6000))
	var preview patchPreview
	for i := 0; i < 2; i++ {
		if n, err := preview.Write(chunk); err != nil || n != len(chunk) || preview.buf.Len() != maxDiffBytes+1 {
			t.Fatalf("preview write: n=%d buffered=%d err=%v", n, preview.buf.Len(), err)
		}
	}
	if err := os.WriteFile(filepath.Join(repo, "main.go"), chunk, 0o644); err != nil {
		t.Fatal(err)
	}
	diff, err := Diff(context.Background(), repo, "HEAD", false)
	const suffix = "\n... [diff truncated at 64 KiB] ..."
	if err != nil || !diff.Truncated || len(diff.Patch) != maxDiffBytes+len(suffix) ||
		!strings.HasSuffix(diff.Patch, suffix) || !strings.Contains(diff.Patch, "+large change") {
		t.Fatalf("tracked preview: len=%d truncated=%t err=%v", len(diff.Patch), diff.Truncated, err)
	}
}

func TestRejectInvalidBaseRef(t *testing.T) {
	ctx := context.Background()
	repo := initTempGitRepo(t)
	for _, ref := range []string{"--help", "HEAD^{tree}"} {
		const verify = "rev-parse --verify --end-of-options"
		if _, err := CreateWorktree(ctx, repo, t.TempDir(), "task_bad", ref, ""); err == nil || !strings.Contains(err.Error(), verify) {
			t.Errorf("CreateWorktree(%q): expected verification failure, got %v", ref, err)
		}
		if _, err := Diff(ctx, repo, ref, false); err == nil || !strings.Contains(err.Error(), verify) {
			t.Errorf("Diff(%q): expected verification failure, got %v", ref, err)
		}
	}
}

func TestDiffUnbornRevertedUnicodeAndNonGit(t *testing.T) {
	ctx := context.Background()
	if _, err := Diff(ctx, t.TempDir(), "", false); !errors.Is(err, ErrNotGitRepo) {
		t.Fatalf("expected ErrNotGitRepo, got %v", err)
	}

	// Unborn repo: EmptyTreeSHA preserves diff before and after the first commit.
	unborn := t.TempDir()
	mustGit(t, unborn, "init", "-b", "main")
	mustGit(t, unborn, "config", "user.email", "t@e.com")
	mustGit(t, unborn, "config", "user.name", "T")
	base := EmptyTreeSHA(ctx, unborn)
	_ = os.WriteFile(filepath.Join(unborn, "中文说明.txt"), []byte("hello\n"), 0o644)
	if diffPre, err := Diff(ctx, unborn, base, false); err != nil || len(diffPre.ChangedFiles) != 1 || diffPre.ChangedFiles[0] != "中文说明.txt" || !strings.Contains(diffPre.Patch, "+hello") {
		t.Fatalf("unborn UTF-8 untracked diff failed: %+v err=%v", diffPre, err)
	}
	mustGit(t, unborn, "add", "中文说明.txt")
	mustGit(t, unborn, "commit", "-m", "first")
	if head := strings.TrimSpace(mustGit(t, unborn, "rev-parse", "HEAD")); head == "" {
		t.Fatalf("expected committed HEAD")
	}
	if diffPost, err := Diff(ctx, unborn, base, false); err != nil || len(diffPost.ChangedFiles) != 1 || !strings.Contains(diffPost.Patch, "+hello") {
		t.Fatalf("unborn first commit diff lost: %+v err=%v", diffPost, err)
	}

	// Tracked file committed as v2 then reverted in working tree to v1 must not appear as (untracked).
	repo := initTempGitRepo(t)
	baseSHA := strings.TrimSpace(mustGit(t, repo, "rev-parse", "HEAD"))
	orig, _ := os.ReadFile(filepath.Join(repo, "main.go"))
	_ = os.WriteFile(filepath.Join(repo, "main.go"), []byte("package main // v2\n"), 0o644)
	mustGit(t, repo, "commit", "-am", "v2")
	_ = os.WriteFile(filepath.Join(repo, "main.go"), orig, 0o644)
	if rev, err := Diff(ctx, repo, baseSHA, true); err != nil || strings.Contains(rev.DiffStat, "(untracked)") || len(rev.ChangedFiles) != 0 {
		t.Fatalf("reverted tracked file mislabeled: %+v err=%v", rev, err)
	}
	// Normal repo with tracked modification + untracked file (including literal "-") must include all in Patch.
	_ = os.WriteFile(filepath.Join(repo, "main.go"), []byte("package main // v3\n"), 0o644)
	_ = os.WriteFile(filepath.Join(repo, "brand_new.txt"), []byte("new-line-1\n"), 0o644)
	_ = os.WriteFile(filepath.Join(repo, "-"), []byte("dash-file\n"), 0o644)
	mixed, err := Diff(ctx, repo, baseSHA, false)
	if err != nil ||
		!strings.Contains(mixed.Patch, "+package main // v3") ||
		!strings.Contains(mixed.Patch, "+new-line-1") ||
		!strings.Contains(mixed.Patch, "+dash-file") ||
		strings.Contains(mixed.Patch, "a/./brand_new.txt") {
		t.Fatalf("mixed tracked+untracked patch unexpected: %+v err=%v", mixed, err)
	}
	// Verify an ordinary untracked file patch applies cleanly in reverse without "./" path errors.
	_ = os.Remove(filepath.Join(repo, "-"))
	plain, err := Diff(ctx, repo, baseSHA, false)
	if err != nil {
		t.Fatalf("Diff plain failed: %v", err)
	}
	patchFile := filepath.Join(t.TempDir(), "plain.patch")
	_ = os.WriteFile(patchFile, []byte(plain.Patch), 0o644)
	if out, err := runGit(ctx, repo, "apply", "--check", "--reverse", patchFile); err != nil {
		t.Fatalf("generated patch failed git apply --check --reverse: %v (%s)", err, out)
	}
}

func TestGitEnvSanitizationAndPathOverlap(t *testing.T) {
	ctx := context.Background()
	repoA := initTempGitRepo(t)
	repoB := initTempGitRepo(t)

	t.Setenv("GIT_DIR", filepath.Join(repoA, ".git"))
	t.Setenv("GIT_WORK_TREE", repoA)
	t.Setenv("GIT_OBJECT_DIRECTORY", filepath.Join(repoA, ".git", "objects"))
	if got := SanitizeGitEnv([]string{"GIT_DIR=/repo"}); len(got) != 0 {
		t.Fatalf("SanitizeGitEnv leaked GIT_DIR or injected extra vars: %v", got)
	}
	if rootB, isGit, err := ResolveGitRoot(ctx, repoB); err != nil || !isGit || !PathsOverlap(rootB, repoB) {
		t.Fatalf("ResolveGitRoot(%s) hijacked by GIT_* env: root=%q isGit=%t err=%v", repoB, rootB, isGit, err)
	}

	plain := filepath.Join(t.TempDir(), "plain")
	_ = os.MkdirAll(filepath.Join(plain, "sub"), 0o755)
	upper := filepath.Join(filepath.Dir(plain), "PLAIN")
	if _, err := os.Stat(upper); err == nil {
		if !PathsOverlap(plain, upper) || !PathWithin(filepath.Join(upper, "sub"), plain) {
			t.Fatalf("case-insensitive PathsOverlap/PathWithin failed for %q and %q", plain, upper)
		}
	}

	// Symlink to FIFO inside repo must not block Snapshot or full Diff patch.
	extFIFO := filepath.Join(t.TempDir(), "ext.fifo")
	if err := syscall.Mkfifo(extFIFO, 0o600); err == nil {
		_ = os.Symlink(extFIFO, filepath.Join(repoB, "link.fifo"))
		done := make(chan SnapshotInfo, 1)
		go func() { done <- Snapshot(ctx, repoB) }()
		select {
		case snap := <-done:
			if len(snap.ChangedFiles) != 1 || snap.ChangedFiles[0] != "link.fifo" {
				t.Fatalf("unexpected FIFO snapshot: %+v", snap)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Snapshot blocked on symlink to FIFO")
		}
		diffDone := make(chan DiffResult, 1)
		go func() {
			d, _ := Diff(ctx, repoB, "HEAD", false)
			diffDone <- d
		}()
		select {
		case d := <-diffDone:
			if !strings.Contains(d.Patch, "+"+extFIFO) {
				t.Fatalf("expected symlink target in full Diff patch, got %+v", d)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("full Diff blocked on symlink to FIFO")
		}
	}
}

func TestSettleWorkspaceSingleStatusScanAndBoundedHashing(t *testing.T) {
	ctx := context.Background()
	repo := initTempGitRepo(t)
	baseSHA, err := resolveCommit(ctx, repo, "HEAD")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "main.go"), []byte("package main // edited\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "new.txt"), []byte("hello\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	realGit, err := exec.LookPath("git")
	if err != nil {
		t.Fatal(err)
	}
	shimDir := t.TempDir()
	logFile := filepath.Join(shimDir, "git.log")
	failStatFlag := filepath.Join(shimDir, "fail-stat")
	shim := fmt.Sprintf(`#!/bin/sh
echo "$*" >> %q
if [ -f %q ]; then
  case "$*" in
    *"--stat"*) echo "simulated stat error" >&2; exit 2 ;;
  esac
fi
exec %q "$@"
`, logFile, failStatFlag, realGit)
	if err := os.WriteFile(filepath.Join(shimDir, "git"), []byte(shim), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", shimDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	// 1. Edit settlement performs exactly ONE `git status` invocation.
	res := SettleWorkspace(ctx, repo, baseSHA, true)
	if !res.IsGit || res.DiffErr != nil || res.DiffPartial || !slices.Equal(res.Diff.ChangedFiles, []string{"main.go", "new.txt"}) || res.Snapshot.DirtyHash == "" {
		t.Fatalf("unexpected SettleWorkspace result: %+v", res)
	}
	rawLog, err := os.ReadFile(logFile)
	if err != nil {
		t.Fatal(err)
	}
	statusCalls := 0
	for _, line := range strings.Split(string(rawLog), "\n") {
		if strings.HasPrefix(line, "status ") {
			statusCalls++
		}
	}
	if statusCalls != 1 {
		t.Fatalf("expected exactly 1 git status call during edit settlement, got %d:\n%s", statusCalls, rawLog)
	}

	// 2. Failing `git diff --stat` after `--name-only` marks DiffPartial=true and preserves ChangedFiles.
	if err := os.WriteFile(failStatFlag, []byte("1"), 0o600); err != nil {
		t.Fatal(err)
	}
	partial := SettleWorkspace(ctx, repo, baseSHA, true)
	if !partial.IsGit || partial.DiffErr == nil || !partial.DiffPartial || !slices.Equal(partial.Diff.ChangedFiles, []string{"main.go", "new.txt"}) {
		t.Fatalf("expected partial diff on stat failure, got %+v", partial)
	}
	_ = os.Remove(failStatFlag)

	// 3. Invalid base commit marks DiffErr != nil and DiffPartial == false (unavailable).
	unavail := SettleWorkspace(ctx, repo, "deadbeefdeadbeefdeadbeefdeadbeefdeadbeef", true)
	if !unavail.IsGit || unavail.DiffErr == nil || unavail.DiffPartial {
		t.Fatalf("expected unavailable diff on invalid base commit, got %+v", unavail)
	}

	// 4. Bounded dirty-hash scanning respects file/byte caps and context cancellation without failing.
	entries := make([]statusEntry, 0, 5)
	for i := 0; i < 5; i++ {
		name := fmt.Sprintf("f%d.txt", i)
		_ = os.WriteFile(filepath.Join(repo, name), []byte(strings.Repeat("x", 64)), 0o644)
		entries = append(entries, statusEntry{code: "??", path: name})
	}
	fullSnap := buildSnapshotFromEntries(ctx, repo, baseSHA, entries, 10, 1024)
	cappedFiles := buildSnapshotFromEntries(ctx, repo, baseSHA, entries, 2, 1024)
	cappedBytes := buildSnapshotFromEntries(ctx, repo, baseSHA, entries, 10, 64)
	cappedPartialFile := buildSnapshotFromEntries(ctx, repo, baseSHA, entries[:1], 10, 32)
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	canceledSnap := buildSnapshotFromEntries(canceledCtx, repo, baseSHA, entries, 10, 1024)
	if len(cappedFiles.ChangedFiles) != 5 || len(cappedBytes.ChangedFiles) != 5 || len(canceledSnap.ChangedFiles) != 5 {
		t.Fatalf("bounded snapshot lost file entries: files=%d bytes=%d canceled=%d",
			len(cappedFiles.ChangedFiles), len(cappedBytes.ChangedFiles), len(canceledSnap.ChangedFiles))
	}
	if isIncompleteDirtyHash(fullSnap.DirtyHash) {
		t.Fatalf("expected full snapshot to be complete, got %+v", fullSnap)
	}
	for name, s := range map[string]SnapshotInfo{
		"cappedFiles":       cappedFiles,
		"cappedBytes":       cappedBytes,
		"cappedPartialFile": cappedPartialFile,
		"canceledSnap":      canceledSnap,
	} {
		if !isIncompleteDirtyHash(s.DirtyHash) || fullSnap.DirtyHash == s.DirtyHash {
			t.Fatalf("%s: expected incomplete dirty hash distinct from full=%s, got %+v", name, fullSnap.DirtyHash, s)
		}
	}

	// 5. Capped snapshots (e.g. >200 dirty files) must invalidate conservatively in ComputeDelta
	// even when editing a file past the hashed prefix produces an equal capped hash.
	bigRepo := initTempGitRepo(t)
	for i := 0; i < maxHashFiles+1; i++ {
		name := fmt.Sprintf("u_%03d.txt", i)
		if err := os.WriteFile(filepath.Join(bigRepo, name), []byte("v1\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	snap1 := Snapshot(ctx, bigRepo)
	if !isIncompleteDirtyHash(snap1.DirtyHash) {
		t.Fatalf("expected >%d dirty files snapshot to be marked incomplete, got %+v", maxHashFiles, snap1)
	}
	lastFile := filepath.Join(bigRepo, fmt.Sprintf("u_%03d.txt", maxHashFiles))
	if err := os.WriteFile(lastFile, []byte("v2-longer-content\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	changed, notice := ComputeDelta(ctx, bigRepo, snap1.HeadSHA, snap1.DirtyHash)
	if !changed || !strings.Contains(notice, "Re-read affected files") {
		t.Fatalf("expected capped snapshot ComputeDelta to invalidate conservatively, got changed=%v notice=%q", changed, notice)
	}
	// Clean up below the file cap and verify complete snapshots still return changed=false when unmodified.
	for i := 5; i < maxHashFiles+1; i++ {
		_ = os.Remove(filepath.Join(bigRepo, fmt.Sprintf("u_%03d.txt", i)))
	}
	snapClean := Snapshot(ctx, bigRepo)
	if isIncompleteDirtyHash(snapClean.DirtyHash) {
		t.Fatalf("expected small dirty set snapshot to be complete, got %+v", snapClean)
	}
	if changed, notice := ComputeDelta(ctx, bigRepo, snapClean.HeadSHA, snapClean.DirtyHash); changed {
		t.Fatalf("expected unmodified complete snapshot to report no delta, got %q", notice)
	}
}

func TestRemovalPlanRevalidation(t *testing.T) {
	ctx := context.Background()
	repo := initTempGitRepo(t)
	wt := mustWorktree(t, repo, t.TempDir(), "parent")
	plan, ok, why := PlanRemoval(ctx, repo, wt.WorktreePath, wt.BranchName, wt.BaseCommit, false)
	if !ok {
		t.Fatal(why)
	}
	mustGit(t, wt.WorktreePath, "commit", "--allow-empty", "-m", "moved")
	if err := plan.Remove(ctx, true); err == nil {
		t.Fatal("removed changed HEAD")
	}
	nested := filepath.Join(wt.WorktreePath, "nested")
	mustGit(t, repo, "worktree", "add", "--detach", nested, "HEAD")
	if err := RemoveWorktree(ctx, repo, wt.WorktreePath, wt.BranchName, true); err == nil || !strings.Contains(err.Error(), "nested_worktree") {
		t.Fatal(err)
	}
	if _, err := os.Stat(nested); err != nil {
		t.Fatal(err)
	}
}

func TestSetupEnvironmentAndDiagnosticTail(t *testing.T) {
	repo, base := initTempGitRepo(t), t.TempDir()
	for _, key := range []string{"SOURCE_ROOT", "WORKTREE_PATH", "TASK_ID", "BASE_COMMIT"} {
		t.Setenv("FORKEEP_"+key, "wrong")
	}
	t.Setenv("SOURCE", repo)
	_, err := CreateWorktree(context.Background(), repo, base, "envtest", "", `
 test "$FORKEEP_SOURCE_ROOT" -ef "$SOURCE" &&
 test "$FORKEEP_WORKTREE_PATH" -ef . &&
 test "$FORKEEP_TASK_ID" = envtest &&
 test "$FORKEEP_BASE_COMMIT" = "$(git rev-parse HEAD)" || exit 2
 yes noisy | head -c 2000000
 echo tail-marker >&2
 exit 7`)
	if err == nil || !strings.Contains(err.Error(), "tail-marker") || len(err.Error()) > 650 {
		t.Fatalf("%v", err)
	}
}

func TestHeadCommitDistinguishesUnborn(t *testing.T) {
	ctx := context.Background()
	repo := initTempGitRepo(t)
	empty := t.TempDir()
	mustGit(t, empty, "init")
	if info, err := HeadCommit(ctx, empty); err != nil || info != "" {
		t.Fatalf("%+v %v", info, err)
	}
	real, err := exec.LookPath("git")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "git"), []byte("#!/bin/sh\nif [ \"$2\" = --verify ];then exit 2;fi\nexec \""+real+"\" \"$@\"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
	if _, err := HeadCommit(ctx, repo); err == nil {
		t.Fatal("masked HEAD failure")
	}
}

func TestIgnoredLocalPatterns(t *testing.T) {
	repo := initTempGitRepo(t)
	if err := os.WriteFile(filepath.Join(repo, ".gitignore"), []byte(".env*\nnode_modules/\ntarget/\n"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{"node_modules/a", "pkg/target/b", "pkg"} {
		path := filepath.Join(repo, dir)
		if err := os.MkdirAll(path, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(path, ".env"), nil, 0600); err != nil {
			t.Fatal(err)
		}
		why := ignoredLocalFiles(context.Background(), repo)
		if dir == "pkg" && !strings.Contains(why, "pkg/.env") || dir != "pkg" && why != "" {
			t.Fatalf("%s: %s", dir, why)
		}
	}
}
