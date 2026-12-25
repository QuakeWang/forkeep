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
	for _, tc := range []struct{ dir, root string }{
		{repo, repo}, {sub, repo}, {link, repo}, {wt, wt}, {plain, plain}, {missing, missing},
	} {
		want, _ := CanonicalPath(tc.root)
		if got, err := ResolveRepoRoot(ctx, tc.dir); err != nil || got != want {
			t.Errorf("ResolveRepoRoot(%q) = %q, %v, want %q", tc.dir, got, err, want)
		}
	}
	if st, err := os.Stat(index); err != nil || !st.ModTime().Equal(old) {
		t.Fatalf("index changed: %v, %v", st, err)
	}
	if got := SanitizeGitEnv([]string{"GIT_DIR=/repo"}); len(got) != 0 {
		t.Fatalf("SanitizeGitEnv leaked GIT_DIR or injected extra vars: %v", got)
	}
	// Trailing space in a repository directory name must not collapse onto a sibling repo.
	spaced := filepath.Join(plain, "repo ")
	if _, err := runGit(ctx, plain, "init", "-b", "main", "repo "); err != nil {
		t.Fatal(err)
	}
	wantSpaced, _ := CanonicalPath(spaced)
	if got, err := ResolveRepoRoot(ctx, spaced); err != nil || got != wantSpaced {
		t.Errorf("ResolveRepoRoot(%q) = %q, %v, want %q", spaced, got, err, wantSpaced)
	}
	if info, err := InspectRepo(ctx, spaced); err != nil || !info.IsGit || info.RepoRoot != wantSpaced {
		t.Errorf("InspectRepo(%q) = %+v, %v, want %q", spaced, info, err, wantSpaced)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if got, err := ResolveRepoRoot(cancelled, sub); got != "" || err != context.Canceled {
		t.Fatalf("cancelled lookup = %q, %v", got, err)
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
