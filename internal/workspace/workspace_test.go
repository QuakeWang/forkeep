package workspace

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func initTempGitRepo(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	for _, args := range [][]string{{"init", "-b", "main"}, {"config", "user.email", "t@e.com"}, {"config", "user.name", "T"}} {
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v (%s)", args, err, out)
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "main.go"), []byte("package main\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{{"add", "main.go"}, {"commit", "-m", "initial"}} {
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v (%s)", args, err, out)
		}
	}
	return dir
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
	if _, err := CreateWorktree(ctx, repo, wtBase, "task_bad", "HEAD", "exit 7"); err == nil {
		t.Fatal("expected failed setup-cmd error")
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(res.WorktreePath), "task_bad")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected rolled-back worktree dir absent, got %v", err)
	}
	if branches, _ := runGit(ctx, repo, "branch", "--list", "forkeep/task_bad"); strings.TrimSpace(branches) != "" {
		t.Fatalf("expected temp branch removed, got %q", branches)
	}

	// Hide untracked files in git config: SafeRemoveWorktree & RemoveWorktree(!force) must STILL protect untracked files.
	_ = os.Remove(filepath.Join(res.WorktreePath, ".env.local"))
	if _, err := runGit(ctx, res.WorktreePath, "config", "status.showUntrackedFiles", "no"); err != nil {
		t.Fatal(err)
	}
	nested := filepath.Join(res.WorktreePath, "nested", "work.txt")
	_ = os.MkdirAll(filepath.Dir(nested), 0o755)
	_ = os.WriteFile(nested, []byte("precious\n"), 0o644)
	if safe, _ := CanSafeRemoveWorktree(ctx, repo, res.WorktreePath, res.BaseCommit); safe {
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
	if safe, reason := CanSafeRemoveWorktree(ctx, repo, res.WorktreePath, res.BaseCommit); !safe {
		t.Fatalf("expected clean worktree safe to remove, got %s", reason)
	}
	if err := RemoveWorktree(ctx, repo, res.WorktreePath, res.BranchName, false); err != nil {
		t.Fatalf("RemoveWorktree failed: %v", err)
	}
}

func TestDiffUnbornRevertedUnicodeAndNonGit(t *testing.T) {
	ctx := context.Background()
	if _, err := Diff(ctx, t.TempDir(), "", false); !errors.Is(err, ErrNotGitRepo) {
		t.Fatalf("expected ErrNotGitRepo, got %v", err)
	}

	// Unborn repo: EmptyTreeSHA preserves diff before and after the first commit.
	unborn := t.TempDir()
	for _, args := range [][]string{{"init", "-b", "main"}, {"config", "user.email", "t@e.com"}, {"config", "user.name", "T"}} {
		if _, err := runGit(ctx, unborn, args...); err != nil {
			t.Fatal(err)
		}
	}
	base := EmptyTreeSHA(ctx, unborn)
	_ = os.WriteFile(filepath.Join(unborn, "中文说明.txt"), []byte("hello\n"), 0o644)
	if diffPre, err := Diff(ctx, unborn, base, false); err != nil || len(diffPre.ChangedFiles) != 1 || diffPre.ChangedFiles[0] != "中文说明.txt" || !strings.Contains(diffPre.Patch, "+hello") {
		t.Fatalf("unborn UTF-8 untracked diff failed: %+v err=%v", diffPre, err)
	}
	if _, err := runGit(ctx, unborn, "add", "中文说明.txt"); err != nil {
		t.Fatal(err)
	}
	if _, err := runGit(ctx, unborn, "commit", "-m", "first"); err != nil {
		t.Fatal(err)
	}
	if head, err := runGit(ctx, unborn, "rev-parse", "HEAD"); err != nil || strings.TrimSpace(head) == "" {
		t.Fatalf("expected committed HEAD, got %q err=%v", head, err)
	}
	if diffPost, err := Diff(ctx, unborn, base, false); err != nil || len(diffPost.ChangedFiles) != 1 || !strings.Contains(diffPost.Patch, "+hello") {
		t.Fatalf("unborn first commit diff lost: %+v err=%v", diffPost, err)
	}

	// Tracked file committed as v2 then reverted in working tree to v1 must not appear as (untracked).
	repo := initTempGitRepo(t)
	baseSHA, _ := runGit(ctx, repo, "rev-parse", "HEAD")
	baseSHA = strings.TrimSpace(baseSHA)
	orig, _ := os.ReadFile(filepath.Join(repo, "main.go"))
	_ = os.WriteFile(filepath.Join(repo, "main.go"), []byte("package main // v2\n"), 0o644)
	if _, err := runGit(ctx, repo, "commit", "-am", "v2"); err != nil {
		t.Fatal(err)
	}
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
	infoB, err := InspectRepo(ctx, repoB)
	if err != nil || !infoB.IsGit || !PathsOverlap(infoB.RepoRoot, repoB) {
		t.Fatalf("InspectRepo(%s) hijacked by GIT_* env: %+v err=%v", repoB, infoB, err)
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
