package workspace

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"
)

const (
	maxHashFileBytes = 1 << 20 // 1 MiB cap per dirty file when computing delta digest
	maxDiffBytes     = 64 << 10
)

var ErrNotGitRepo = errors.New("workspace is not a git repository")

// AbsPath converts p to an absolute path without lexically collapsing ".." or following symlinks.
func AbsPath(p string) (string, error) {
	if p == "" {
		p = "."
	}
	if filepath.IsAbs(p) {
		return p, nil
	}
	wd, err := os.Getwd()
	if err != nil {
		return "", err
	}
	// Join and Abs would collapse ".." before checking the preceding component.
	sep := string(filepath.Separator)
	return strings.TrimRight(wd, sep) + sep + p, nil
}

// CanonicalPath resolves a path to its cleaned physical path.
// Existing paths follow symlinks before ".."; missing tails resolve their longest existing
// physical prefix without lexically collapsing ".." across nonexistent or broken components.
func CanonicalPath(dir string) (string, error) {
	raw, err := AbsPath(dir)
	if err != nil {
		return "", err
	}
	if resolved, err := filepath.EvalSymlinks(raw); err == nil {
		return filepath.Clean(resolved), nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	sep := string(filepath.Separator)
	cur := raw
	var tail []string
	for {
		trimmed := strings.TrimRight(cur, sep)
		if trimmed == "" {
			return "", os.ErrNotExist
		}
		if _, lerr := os.Lstat(trimmed); lerr == nil || !errors.Is(lerr, os.ErrNotExist) {
			return "", fmt.Errorf("cannot resolve %q", dir)
		}
		idx := strings.LastIndexByte(trimmed, filepath.Separator)
		base := trimmed[idx+1:]
		if base == "" || base == "." || base == ".." {
			return "", fmt.Errorf("cannot resolve %q", dir)
		}
		tail = append(tail, base)
		cur = strings.TrimRight(trimmed[:idx], sep)
		if cur == "" {
			cur = sep
		}
		resolved, err := filepath.EvalSymlinks(cur)
		if err == nil {
			st, serr := os.Stat(resolved)
			if serr != nil || !st.IsDir() {
				return "", fmt.Errorf("%q is not a directory", cur)
			}
			parts := make([]string, 0, len(tail)+1)
			parts = append(parts, filepath.Clean(resolved))
			for i := len(tail) - 1; i >= 0; i-- {
				parts = append(parts, tail[i])
			}
			return filepath.Join(parts...), nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
	}
}

// ResolveExistingDir resolves an existing directory, following symlinks before processing "..".
func ResolveExistingDir(dir string) (string, error) {
	if strings.TrimSpace(dir) == "" {
		return "", errors.New("directory cannot be empty")
	}
	raw, err := AbsPath(dir)
	if err != nil {
		return "", err
	}
	resolved, err := filepath.EvalSymlinks(raw)
	if err != nil {
		return "", err
	}
	resolved = filepath.Clean(resolved)
	st, err := os.Stat(resolved)
	if err != nil {
		return "", err
	}
	if !st.IsDir() {
		return "", fmt.Errorf("%q is not a directory", dir)
	}
	return resolved, nil
}

// PathWithin reports whether child equals parent or lies inside parent.
func PathWithin(child, parent string) bool {
	c := filepath.Clean(child)
	p := filepath.Clean(parent)
	if rc, err := filepath.EvalSymlinks(c); err == nil {
		c = rc
	}
	if rp, err := filepath.EvalSymlinks(p); err == nil {
		p = rp
	}
	if rel, err := filepath.Rel(p, c); err == nil {
		if rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))) {
			return true
		}
	}
	// Handle case-insensitive volumes (e.g. macOS APFS) by matching inode identity across ancestors.
	if pInfo, err := os.Stat(p); err == nil {
		for cur := c; ; {
			if cInfo, err := os.Stat(cur); err == nil && os.SameFile(cInfo, pInfo) {
				return true
			}
			next := filepath.Dir(cur)
			if next == cur {
				break
			}
			cur = next
		}
	}
	return false
}

// PathsOverlap reports whether two paths are equal or one is nested inside the other.
func PathsOverlap(a, b string) bool {
	return PathWithin(a, b) || PathWithin(b, a)
}

type RepoInfo struct {
	IsGit    bool
	RepoRoot string
	HeadSHA  string
	Dirty    bool
}

type WorktreeResult struct {
	WorktreePath string
	BranchName   string
	BaseCommit   string
	Warnings     []string
}

type SnapshotInfo struct {
	HeadSHA        string
	DirtyHash      string
	ChangedFiles   []string
	UntrackedFiles []string
}

type DiffResult struct {
	ChangedFiles []string
	DiffStat     string
	Patch        string
	Truncated    bool
}

// ResolveRepoRoot looks up a repository without refreshing its index or scanning files.
// Keep the canonical directory for non-Git and deleted workspaces.
func ResolveRepoRoot(ctx context.Context, dir string) (string, error) {
	abs, err := CanonicalPath(dir)
	if err != nil {
		return "", err
	}
	out, err := runGitReadOnly(ctx, abs, "rev-parse", "--show-toplevel")
	if err != nil {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		return abs, nil
	}
	return cleanGitTopLevel(out, abs), nil
}

func cleanGitTopLevel(out, fallback string) string {
	root := strings.TrimSuffix(out, "\n")
	if root == "" || !filepath.IsAbs(root) {
		return fallback
	}
	if canonical, err := CanonicalPath(root); err == nil {
		return canonical
	}
	return root
}

func InspectRepo(ctx context.Context, dir string) (RepoInfo, error) {
	abs, err := CanonicalPath(dir)
	if err != nil {
		return RepoInfo{}, err
	}
	out, err := runGit(ctx, abs, "rev-parse", "--show-toplevel")
	root := cleanGitTopLevel(out, "")
	if err != nil || root == "" {
		return RepoInfo{IsGit: false, RepoRoot: abs}, nil
	}
	head, _ := runGit(ctx, root, "rev-parse", "HEAD")
	head = strings.TrimSpace(head)
	status, _ := runGit(ctx, abs, "-c", "status.showUntrackedFiles=all", "status", "--porcelain", "-uall")
	return RepoInfo{
		IsGit:    true,
		RepoRoot: root,
		HeadSHA:  head,
		Dirty:    strings.TrimSpace(status) != "",
	}, nil
}

func CreateWorktree(
	ctx context.Context,
	repoRoot string,
	worktreesBaseDir string,
	taskID string,
	baseRef string,
	setupCmd string,
) (WorktreeResult, error) {
	info, err := InspectRepo(ctx, repoRoot)
	if err != nil {
		return WorktreeResult{}, err
	}
	if !info.IsGit {
		return WorktreeResult{}, errors.New("target directory is not inside a git repository")
	}
	if baseRef == "" {
		baseRef = "HEAD"
	}
	baseCommit, err := runGit(ctx, info.RepoRoot, "rev-parse", baseRef)
	if err != nil {
		return WorktreeResult{}, fmt.Errorf("resolve base ref %q: %w", baseRef, err)
	}
	baseCommit = strings.TrimSpace(baseCommit)

	repoHash := shortHash(info.RepoRoot)
	wtDir := filepath.Join(worktreesBaseDir, repoHash, taskID)
	if err := os.MkdirAll(filepath.Dir(wtDir), 0o700); err != nil {
		return WorktreeResult{}, err
	}
	branch := "forkeep/" + taskID
	if _, err := runGit(ctx, info.RepoRoot, "worktree", "add", "-b", branch, wtDir, baseCommit); err != nil {
		if _, statErr := os.Stat(wtDir); statErr == nil || ctx.Err() != nil {
			_ = RemoveWorktree(context.Background(), info.RepoRoot, wtDir, branch, true)
		}
		return WorktreeResult{}, fmt.Errorf("git worktree add: %w", err)
	}
	if canonicalWT, cerr := CanonicalPath(wtDir); cerr == nil {
		wtDir = canonicalWT
	}
	if ctx.Err() != nil {
		_ = RemoveWorktree(context.Background(), info.RepoRoot, wtDir, branch, true)
		return WorktreeResult{}, ctx.Err()
	}

	if cmdStr := strings.TrimSpace(setupCmd); cmdStr != "" {
		setupCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
		defer cancel()
		cmd := exec.CommandContext(setupCtx, "sh", "-c", cmdStr)
		cmd.Dir = wtDir
		cmd.Env = SanitizeGitEnv(os.Environ())
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		cmd.Cancel = func() error {
			if cmd.Process != nil {
				return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
			}
			return nil
		}
		cmd.WaitDelay = time.Second
		if out, err := cmd.CombinedOutput(); err != nil {
			_ = RemoveWorktree(context.Background(), info.RepoRoot, wtDir, branch, true)
			msg := strings.TrimSpace(string(out))
			if len(msg) > 512 {
				msg = msg[:512] + "..."
			}
			if msg != "" {
				return WorktreeResult{}, fmt.Errorf("setup command failed: %w (%s)", err, msg)
			}
			return WorktreeResult{}, fmt.Errorf("setup command failed: %w", err)
		}
	}

	var warnings []string
	if info.Dirty {
		warnings = append(warnings, "source_worktree_dirty: uncommitted changes in main checkout are not included in new worktree")
	}

	return WorktreeResult{
		WorktreePath: wtDir,
		BranchName:   branch,
		BaseCommit:   baseCommit,
		Warnings:     warnings,
	}, nil
}

func Snapshot(ctx context.Context, dir string) SnapshotInfo {
	head, _ := runGit(ctx, dir, "rev-parse", "HEAD")
	head = strings.TrimSpace(head)
	status, err := runGit(ctx, dir, "-c", "status.showUntrackedFiles=all", "status", "--porcelain", "-z", "-uall")
	if err != nil {
		return SnapshotInfo{HeadSHA: head}
	}

	type statusEntry struct {
		code string
		path string
	}
	var entries []statusEntry
	records := strings.Split(status, "\x00")
	for i := 0; i < len(records); i++ {
		rec := records[i]
		if len(rec) < 4 {
			continue
		}
		code := rec[:2]
		pathPart := rec[3:]
		// In porcelain -z format, renames/copies include the original path as the next NUL-delimited field.
		if code[0] == 'R' || code[0] == 'C' || code[1] == 'R' || code[1] == 'C' {
			i++
		}
		entries = append(entries, statusEntry{code: code, path: pathPart})
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].path != entries[j].path {
			return entries[i].path < entries[j].path
		}
		return entries[i].code < entries[j].code
	})

	h := sha256.New()
	changed := make([]string, 0, len(entries))
	var untracked []string
	for _, entry := range entries {
		changed = append(changed, entry.path)
		if entry.code == "??" {
			untracked = append(untracked, entry.path)
		}
		h.Write([]byte(entry.code))
		h.Write([]byte{' '})
		h.Write([]byte(entry.path))
		h.Write([]byte{0})

		full := filepath.Join(dir, entry.path)
		if st, err := os.Lstat(full); err == nil {
			if st.Mode().IsRegular() {
				h.Write([]byte(strconv.FormatInt(st.Size(), 10)))
				if f, err := os.Open(full); err == nil {
					_, _ = io.CopyN(h, f, maxHashFileBytes)
					_ = f.Close()
				}
			} else if st.Mode()&os.ModeSymlink != 0 {
				if tgt, lerr := os.Readlink(full); lerr == nil {
					h.Write([]byte(tgt))
				}
			}
		}
		h.Write([]byte{'\n'})
	}
	return SnapshotInfo{
		HeadSHA:        head,
		DirtyHash:      hex.EncodeToString(h.Sum(nil))[:16],
		ChangedFiles:   changed,
		UntrackedFiles: untracked,
	}
}

// ComputeDelta checks if external edits occurred since prevHead/prevDirty and builds a compact invalidation notice.
func ComputeDelta(ctx context.Context, dir, prevHead, prevDirty string) (bool, string) {
	if prevHead == "" && prevDirty == "" {
		return false, ""
	}
	curr := Snapshot(ctx, dir)
	if curr.HeadSHA == "" && curr.DirtyHash == "" {
		return false, ""
	}
	if curr.HeadSHA == prevHead && curr.DirtyHash == prevDirty {
		return false, ""
	}
	var b strings.Builder
	b.WriteString("[Forkeep Workspace Notice]\n")
	b.WriteString("Files in this workspace changed externally since your previous turn:\n")
	if prevHead != "" && curr.HeadSHA != prevHead {
		fmt.Fprintf(&b, "- HEAD moved: %s -> %s\n", shortSHA(prevHead), shortSHA(curr.HeadSHA))
	}
	if len(curr.ChangedFiles) > 0 {
		limit := len(curr.ChangedFiles)
		if limit > 15 {
			limit = 15
		}
		fmt.Fprintf(&b, "- Current modified/untracked files: %s", strings.Join(curr.ChangedFiles[:limit], ", "))
		if len(curr.ChangedFiles) > limit {
			fmt.Fprintf(&b, " (+%d more)", len(curr.ChangedFiles)-limit)
		}
		b.WriteByte('\n')
	}
	b.WriteString("Re-read affected files before making further edits so you do not overwrite external changes.\n")
	return true, b.String()
}

func Diff(ctx context.Context, dir, baseCommit string, statOnly bool) (DiffResult, error) {
	info, err := InspectRepo(ctx, dir)
	if err != nil {
		return DiffResult{}, err
	}
	if !info.IsGit {
		return DiffResult{}, ErrNotGitRepo
	}
	ref := baseCommit
	if ref == "" {
		if info.HeadSHA != "" {
			ref = "HEAD"
		} else {
			ref = EmptyTreeSHA(ctx, info.RepoRoot)
		}
	}
	snap := Snapshot(ctx, info.RepoRoot)
	// Combine tracked diff against baseCommit (or empty tree on unborn HEAD) with any untracked files.
	diffArgs := func(extra ...string) []string {
		return append(append([]string{"-c", "core.quotePath=false", "diff"}, extra...), ref)
	}
	nameOut, err := runGit(ctx, info.RepoRoot, diffArgs("--name-only", "-z")...)
	if err != nil {
		return DiffResult{}, err
	}
	fileSet := make(map[string]struct{})
	for _, f := range strings.Split(nameOut, "\x00") {
		if f != "" {
			fileSet[f] = struct{}{}
		}
	}
	var untracked []string
	for _, f := range snap.UntrackedFiles {
		fileSet[f] = struct{}{}
		untracked = append(untracked, f)
	}
	files := make([]string, 0, len(fileSet))
	for f := range fileSet {
		files = append(files, f)
	}
	sort.Strings(files)

	statOut, err := runGit(ctx, info.RepoRoot, diffArgs("--stat")...)
	if err != nil {
		return DiffResult{}, err
	}
	diffStat := strings.TrimSpace(statOut)
	if len(untracked) > 0 {
		var extra strings.Builder
		for _, f := range untracked {
			fmt.Fprintf(&extra, " %s | (untracked)\n", f)
		}
		if diffStat != "" {
			diffStat += "\n" + strings.TrimRight(extra.String(), "\n")
		} else {
			diffStat = strings.TrimRight(extra.String(), "\n")
		}
	}
	res := DiffResult{
		ChangedFiles: files,
		DiffStat:     diffStat,
	}
	if statOnly {
		return res, nil
	}
	patchOut, _ := runGit(ctx, info.RepoRoot, diffArgs()...)
	res.Patch, res.Truncated = buildFullPatch(ctx, info.RepoRoot, patchOut, untracked)
	return res, nil
}

const maxUntrackedPatchFileBytes = 2 * 1024 * 1024

func buildFullPatch(ctx context.Context, repoRoot, trackedPatch string, untracked []string) (string, bool) {
	if len(trackedPatch) > maxDiffBytes {
		return truncateUTF8(trackedPatch, maxDiffBytes) + "\n... [diff truncated at 64 KiB] ...", true
	}
	var b strings.Builder
	b.WriteString(trackedPatch)
	sort.Strings(untracked)
	truncated := false
	for _, f := range untracked {
		if b.Len() >= maxDiffBytes {
			truncated = true
			break
		}
		if b.Len() > 0 && !strings.HasSuffix(b.String(), "\n") {
			b.WriteByte('\n')
		}
		full := filepath.Join(repoRoot, f)
		st, err := os.Lstat(full)
		if err != nil {
			continue
		}
		if st.Mode()&os.ModeSymlink != 0 {
			if tgt, lerr := os.Readlink(full); lerr == nil {
				fmt.Fprintf(&b, "diff --git a/%s b/%s\nnew file mode 120000\n--- /dev/null\n+++ b/%s\n@@ -0,0 +1 @@\n+%s\n\\ No newline at end of file\n", f, f, f, tgt)
			}
			if b.Len() > maxDiffBytes {
				return truncateUTF8(b.String(), maxDiffBytes) + "\n... [diff truncated at 64 KiB] ...", true
			}
			continue
		}
		if !st.Mode().IsRegular() {
			continue
		}
		if st.Size() > maxUntrackedPatchFileBytes {
			fmt.Fprintf(&b, "diff --git a/%s b/%s\nnew file mode %06o\n--- /dev/null\n+++ b/%s\n(untracked file %d bytes omitted; exceeds diff preview limit)\n",
				f, f, st.Mode().Perm()|0o100000, f, st.Size())
			truncated = true
		} else {
			arg := f
			if arg == "-" {
				arg = "./-"
			}
			if out, err := runGitAllowExit1(ctx, repoRoot, "-c", "core.quotePath=false", "diff", "--no-index", "--", "/dev/null", arg); err == nil && out != "" {
				b.WriteString(out)
			}
		}
		if b.Len() > maxDiffBytes {
			return truncateUTF8(b.String(), maxDiffBytes) + "\n... [diff truncated at 64 KiB] ...", true
		}
	}
	return b.String(), truncated
}

func truncateUTF8(s string, limit int) string {
	if len(s) <= limit {
		return s
	}
	cut := limit
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

// CanSafeRemoveWorktree verifies no uncommitted files and no unmerged commits would be lost.
func CanSafeRemoveWorktree(ctx context.Context, repoRoot, worktreePath, baseCommit string) (bool, string) {
	if _, err := os.Stat(worktreePath); errors.Is(err, os.ErrNotExist) {
		return true, "already_missing"
	}
	status, err := runGit(ctx, worktreePath, "-c", "status.showUntrackedFiles=all", "status", "--porcelain", "-uall")
	if err != nil {
		return false, "git_status_unverifiable"
	}
	if strings.TrimSpace(status) != "" {
		return false, "uncommitted_changes"
	}
	// Check if worktree HEAD has commits not reachable from main repo HEAD or baseCommit.
	target := baseCommit
	if mainHead, err := runGit(ctx, repoRoot, "rev-parse", "HEAD"); err == nil && strings.TrimSpace(mainHead) != "" {
		target = strings.TrimSpace(mainHead)
	}
	if target != "" {
		ahead, err := runGit(ctx, worktreePath, "rev-list", "--count", target+"..HEAD")
		if err != nil {
			return false, "commit_history_unverifiable"
		}
		if n, _ := strconv.Atoi(strings.TrimSpace(ahead)); n > 0 {
			return false, fmt.Sprintf("unmerged_commits(%d)", n)
		}
	}
	return true, "clean"
}

func RemoveWorktree(ctx context.Context, repoRoot, worktreePath, branchName string, force bool) error {
	var args []string
	if !force {
		args = append(args, "-c", "status.showUntrackedFiles=all")
	}
	args = append(args, "worktree", "remove")
	if force {
		args = append(args, "--force")
	}
	args = append(args, worktreePath)
	if _, err := os.Stat(worktreePath); err == nil {
		if _, err := runGit(ctx, repoRoot, args...); err != nil {
			return err
		}
	} else {
		_, _ = runGit(ctx, repoRoot, "worktree", "prune")
	}
	if branchName != "" {
		delFlag := "-d"
		if force {
			delFlag = "-D"
		}
		_, _ = runGit(ctx, repoRoot, "branch", delFlag, branchName)
	}
	return nil
}

const (
	emptyTreeSHA1   = "4b825dc642cb6eb9a060e54bf8d69288fbee4904"
	emptyTreeSHA256 = "6ef19b41225c5369f1c104d45d8d85efa9b057b53b14b4b9b939dd74decc5321"
)

func EmptyTreeSHA(ctx context.Context, dir string) string {
	if out, err := runGit(ctx, dir, "hash-object", "-t", "tree", "/dev/null"); err == nil {
		if sha := strings.TrimSpace(out); sha != "" {
			return sha
		}
	}
	return emptyTreeSHA1
}

func IsEmptyTreeSHA(sha string) bool {
	return sha == emptyTreeSHA1 || sha == emptyTreeSHA256
}

// SanitizeGitEnv strips Git repository override variables so subprocesses resolve their repo from Dir.
func SanitizeGitEnv(env []string) []string {
	out := make([]string, 0, len(env))
	for _, kv := range env {
		if strings.HasPrefix(kv, "GIT_DIR=") ||
			strings.HasPrefix(kv, "GIT_WORK_TREE=") ||
			strings.HasPrefix(kv, "GIT_INDEX_FILE=") ||
			strings.HasPrefix(kv, "GIT_COMMON_DIR=") ||
			strings.HasPrefix(kv, "GIT_OBJECT_DIRECTORY=") ||
			strings.HasPrefix(kv, "GIT_ALTERNATE_OBJECT_DIRECTORIES=") {
			continue
		}
		out = append(out, kv)
	}
	return out
}

func runGitReadOnly(ctx context.Context, dir string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Dir = dir
	env := slices.DeleteFunc(SanitizeGitEnv(os.Environ()), func(kv string) bool {
		return strings.HasPrefix(kv, "GIT_OPTIONAL_LOCKS=")
	})
	cmd.Env = append(env, "GIT_OPTIONAL_LOCKS=0")
	out, err := cmd.Output()
	return string(out), err
}

func runGit(ctx context.Context, dir string, args ...string) (string, error) {
	return runGitCmd(ctx, dir, false, args...)
}

func runGitAllowExit1(ctx context.Context, dir string, args ...string) (string, error) {
	return runGitCmd(ctx, dir, true, args...)
}

func runGitCmd(ctx context.Context, dir string, allowExit1 bool, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Dir = dir
	cmd.Env = SanitizeGitEnv(os.Environ())
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		if allowExit1 {
			var exitErr *exec.ExitError
			if errors.As(err, &exitErr) && exitErr.ExitCode() == 1 && stderr.Len() == 0 {
				return stdout.String(), nil
			}
		}
		msg := strings.TrimSpace(stderr.String())
		if msg == "" {
			msg = err.Error()
		}
		return "", fmt.Errorf("git %s: %s", strings.Join(args, " "), msg)
	}
	return stdout.String(), nil
}

func shortHash(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])[:12]
}

func shortSHA(sha string) string {
	if len(sha) > 8 {
		return sha[:8]
	}
	return sha
}
