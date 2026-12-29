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
	maxHashFileBytes          = 1 << 20  // 1 MiB cap per dirty file when computing delta digest
	maxHashTotalBytes         = 16 << 20 // 16 MiB total dirty-file read budget per snapshot
	maxHashFiles              = 200      // Maximum dirty files to content-hash per snapshot
	maxDiffBytes              = 64 << 10
	incompleteDirtyHashPrefix = "incomplete:"
)

var (
	ErrNotGitRepo         = errors.New("workspace is not a git repository")
	ErrBranchDeleteFailed = errors.New("worktree removed but branch deletion failed")
)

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
	RepoRoot     string
	WorktreePath string
	BranchName   string
	BaseCommit   string
	Warnings     []string
	createdInfo  os.FileInfo
}

// Rollback allows setup to change HEAD but never to substitute another directory.
func (w WorktreeResult) Rollback(ctx context.Context) error {
	entry, err := lookupWorktree(ctx, w.RepoRoot, w.WorktreePath)
	if err != nil {
		return err
	}
	cur, statErr := os.Lstat(w.WorktreePath)
	if statErr != nil && !errors.Is(statErr, os.ErrNotExist) {
		return statErr
	}
	if cur != nil && !os.SameFile(w.createdInfo, cur) {
		return fmt.Errorf("worktree replaced: %s", w.WorktreePath)
	}
	if entry != nil {
		if entry.branch != "" && entry.branch != "refs/heads/"+w.BranchName {
			return errors.New("branch_mismatch")
		}
		plan := RemovalPlan{root: w.RepoRoot, path: w.WorktreePath, info: cur, entry: entry, oid: entry.head}
		err = plan.Remove(ctx, true)
	} else if cur != nil {
		// Git can fail before registering the reserved directory.
		err = os.Remove(w.WorktreePath)
	}
	if err != nil {
		return err
	}
	return deleteWorktreeBranch(ctx, w.RepoRoot, w.BranchName, w.BaseCommit)
}

type SnapshotInfo struct {
	HeadSHA        string
	DirtyHash      string
	Incomplete     bool
	ChangedFiles   []string
	UntrackedFiles []string
}

type DiffResult struct {
	ChangedFiles []string
	DiffStat     string
	Patch        string
	Truncated    bool
}

type SettleResult struct {
	Snapshot    SnapshotInfo
	Diff        DiffResult
	IsGit       bool
	DiffErr     error
	DiffPartial bool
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

func resolveCommit(ctx context.Context, dir, ref string) (string, error) {
	out, err := runGitReadOnly(ctx, dir, "rev-parse", "--verify", "--end-of-options", ref+"^{commit}")
	return strings.TrimSpace(out), err
}

func InspectRepo(ctx context.Context, dir string) (RepoInfo, error) {
	abs, err := CanonicalPath(dir)
	if err != nil {
		return RepoInfo{}, err
	}
	out, err := runGitReadOnly(ctx, abs, "rev-parse", "--show-toplevel")
	root := cleanGitTopLevel(out, "")
	if err != nil || root == "" {
		if ctx.Err() != nil {
			return RepoInfo{}, ctx.Err()
		}
		if err != nil && !strings.Contains(err.Error(), "not a git repository") {
			return RepoInfo{}, err
		}
		return RepoInfo{IsGit: false, RepoRoot: abs}, nil
	}
	head, headErr := resolveCommit(ctx, root, "HEAD")
	if headErr == nil && head == "" {
		return RepoInfo{}, errors.New("git returned empty HEAD")
	}
	if headErr != nil {
		ref, err := runGitReadOnly(ctx, root, "symbolic-ref", "-q", "HEAD")
		branch, ok := strings.CutPrefix(strings.TrimSpace(ref), "refs/heads/")
		if err != nil || !ok {
			return RepoInfo{}, headErr
		}
		if exists, err := branchExists(ctx, root, branch); err != nil || exists {
			return RepoInfo{}, headErr
		}
	}
	status, err := runGitReadOnly(ctx, abs, "status", "--porcelain", "-uall", "--ignore-submodules=none")
	if err != nil {
		return RepoInfo{}, err
	}
	return RepoInfo{
		IsGit:    true,
		RepoRoot: root,
		HeadSHA:  head,
		Dirty:    strings.TrimSpace(status) != "",
	}, nil
}

func WorktreePath(base, root, id string) string { return filepath.Join(base, shortHash(root), id) }

type diagnosticTail []byte

func (b *diagnosticTail) Write(p []byte) (int, error) {
	n := len(p)
	if n >= 512 {
		*b = append((*b)[:0], p[n-512:]...)
	} else {
		keep := min(len(*b), 512-n)
		copy(*b, (*b)[len(*b)-keep:])
		*b = append((*b)[:keep], p...)
	}
	return n, nil
}

func CreateWorktree(
	ctx context.Context,
	repoRoot string,
	worktreesBaseDir string,
	taskID string,
	baseRef string,
	setupCmd string,
	guards ...func(context.Context, string) error,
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
	baseCommit, err := resolveCommit(ctx, info.RepoRoot, baseRef)
	if err != nil {
		return WorktreeResult{}, fmt.Errorf("resolve base ref %q: %w", baseRef, err)
	}

	wtDir := WorktreePath(worktreesBaseDir, info.RepoRoot, taskID)
	branch := "forkeep/" + taskID
	if entry, err := lookupWorktree(ctx, info.RepoRoot, wtDir); err != nil {
		return WorktreeResult{}, fmt.Errorf("cannot inspect worktrees (--worktree new requires Git 2.36+): %w", err)
	} else if entry != nil {
		return WorktreeResult{}, fmt.Errorf("worktree already registered: %s", wtDir)
	}
	if err := os.MkdirAll(filepath.Dir(wtDir), 0o700); err != nil {
		return WorktreeResult{}, err
	}
	// Reserve the path so a failed add cannot roll back a concurrent creator's directory.
	if err := os.Mkdir(wtDir, 0o700); err != nil {
		return WorktreeResult{}, err
	}
	createdInfo, statErr := os.Lstat(wtDir)
	if statErr != nil {
		return WorktreeResult{}, fmt.Errorf("inspect created worktree: %w", statErr)
	}
	if _, err := runGit(ctx, info.RepoRoot, "branch", "--", branch, baseCommit); err != nil {
		if cur, statErr := os.Lstat(wtDir); statErr == nil && os.SameFile(createdInfo, cur) {
			err = errors.Join(err, os.Remove(wtDir))
		}
		return WorktreeResult{}, err
	}
	wt := WorktreeResult{
		RepoRoot: info.RepoRoot, WorktreePath: wtDir, BranchName: branch,
		BaseCommit: baseCommit, createdInfo: createdInfo,
	}
	rollback := func(cause error) error {
		cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		for _, guard := range guards {
			if err := guard(cleanup, wt.WorktreePath); err != nil {
				return fmt.Errorf("%w (preserved %s: %w)", cause, wt.WorktreePath, err)
			}
		}
		if err := wt.Rollback(cleanup); err != nil {
			return fmt.Errorf("%w (rollback failed for %s: %w)", cause, wt.WorktreePath, err)
		}
		return cause
	}
	if _, err := runGit(ctx, info.RepoRoot, "worktree", "add", "--", wtDir, branch); err != nil {
		return WorktreeResult{}, rollback(fmt.Errorf("git worktree add: %w", err))
	}
	if cur, err := os.Lstat(wtDir); err != nil || !os.SameFile(createdInfo, cur) {
		return WorktreeResult{}, fmt.Errorf("worktree replaced after add: %s", wtDir)
	}
	if canonicalWT, cerr := CanonicalPath(wtDir); cerr == nil {
		wt.WorktreePath = canonicalWT
	}
	if ctx.Err() != nil {
		return WorktreeResult{}, rollback(ctx.Err())
	}

	if cmdStr := strings.TrimSpace(setupCmd); cmdStr != "" {
		setupCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
		defer cancel()
		cmd := exec.CommandContext(setupCtx, "sh", "-c", cmdStr)
		cmd.Dir = wt.WorktreePath
		cmd.Env = append(SanitizeGitEnv(os.Environ()), "FORKEEP_SOURCE_ROOT="+info.RepoRoot, "FORKEEP_WORKTREE_PATH="+wt.WorktreePath, "FORKEEP_TASK_ID="+taskID, "FORKEEP_BASE_COMMIT="+baseCommit)
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		cmd.Cancel = func() error {
			if cmd.Process != nil {
				return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
			}
			return nil
		}
		cmd.WaitDelay = time.Second
		var tail diagnosticTail
		cmd.Stdout, cmd.Stderr = &tail, &tail
		if err := cmd.Run(); err != nil {
			msg := strings.TrimSpace(string(tail))
			if msg != "" {
				msg = " (" + msg + ")"
			}
			return WorktreeResult{}, rollback(fmt.Errorf("setup command failed: %w%s", err, msg))
		}
	}

	if cur, err := os.Lstat(wtDir); err != nil || !os.SameFile(createdInfo, cur) {
		return WorktreeResult{}, fmt.Errorf("worktree replaced during creation: %s", wtDir)
	}
	if info.Dirty {
		wt.Warnings = append(wt.Warnings, "source_worktree_dirty: uncommitted changes in main checkout are not included in new worktree")
	}
	return wt, nil
}

type statusEntry struct {
	code string
	path string
}

func parsePorcelainStatus(status string) []statusEntry {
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
	return entries
}

func buildSnapshotFromEntries(ctx context.Context, dir, head string, entries []statusEntry, maxFiles int, maxTotalBytes int64) SnapshotInfo {
	h := sha256.New()
	changed := make([]string, 0, len(entries))
	var untracked []string
	hashedFiles := 0
	var hashedBytes int64
	budgetCapped := false
	for _, entry := range entries {
		changed = append(changed, entry.path)
		if entry.code == "??" {
			untracked = append(untracked, entry.path)
		}
		h.Write([]byte(entry.code))
		h.Write([]byte{' '})
		h.Write([]byte(entry.path))
		h.Write([]byte{0})

		if ctx.Err() != nil || hashedFiles >= maxFiles || hashedBytes >= maxTotalBytes {
			budgetCapped = true
			h.Write([]byte{'\n'})
			continue
		}
		full := filepath.Join(dir, entry.path)
		if st, err := os.Lstat(full); err == nil {
			if st.Mode().IsRegular() {
				h.Write([]byte(strconv.FormatInt(st.Size(), 10)))
				rem := min(int64(maxHashFileBytes), maxTotalBytes-hashedBytes)
				if rem < int64(maxHashFileBytes) && st.Size() > rem {
					budgetCapped = true
				}
				if f, err := os.Open(full); err == nil {
					n, _ := io.CopyN(h, f, rem)
					_ = f.Close()
					hashedBytes += n
					hashedFiles++
				}
			} else if st.Mode()&os.ModeSymlink != 0 {
				if tgt, lerr := os.Readlink(full); lerr == nil {
					h.Write([]byte(tgt))
				}
				hashedFiles++
			}
		}
		h.Write([]byte{'\n'})
	}
	dirtyHash := hex.EncodeToString(h.Sum(nil))[:16]
	if budgetCapped {
		dirtyHash = incompleteDirtyHashPrefix + dirtyHash
	}
	return SnapshotInfo{
		HeadSHA:        head,
		DirtyHash:      dirtyHash,
		Incomplete:     budgetCapped,
		ChangedFiles:   changed,
		UntrackedFiles: untracked,
	}
}

func isIncompleteDirtyHash(hash string) bool {
	return strings.HasPrefix(hash, incompleteDirtyHashPrefix)
}

func gitStatusEntries(ctx context.Context, dir string) ([]statusEntry, error) {
	status, err := runGitReadOnly(ctx, dir, "status", "--porcelain", "-z", "-uall", "--ignore-submodules=none")
	if err != nil {
		return nil, err
	}
	return parsePorcelainStatus(status), nil
}

func Snapshot(ctx context.Context, dir string) SnapshotInfo {
	head, _ := resolveCommit(ctx, dir, "HEAD")
	entries, err := gitStatusEntries(ctx, dir)
	if err != nil {
		return SnapshotInfo{HeadSHA: head}
	}
	return buildSnapshotFromEntries(ctx, dir, head, entries, maxHashFiles, maxHashTotalBytes)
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
	incomplete := isIncompleteDirtyHash(prevDirty) || curr.Incomplete || isIncompleteDirtyHash(curr.DirtyHash)
	hashesMatch := curr.HeadSHA == prevHead && curr.DirtyHash == prevDirty
	if !incomplete && hashesMatch {
		return false, ""
	}
	var b strings.Builder
	b.WriteString("[Forkeep Workspace Notice]\n")
	if incomplete && hashesMatch {
		b.WriteString("Workspace snapshot exceeded the dirty-file hash budget, so external edits could not be ruled out since your previous turn:\n")
	} else {
		b.WriteString("Files in this workspace changed externally since your previous turn:\n")
	}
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

func resolveGitRoot(ctx context.Context, dir string) (string, bool, error) {
	abs, err := CanonicalPath(dir)
	if err != nil {
		return "", false, err
	}
	out, err := runGitReadOnly(ctx, abs, "rev-parse", "--show-toplevel")
	if err != nil {
		if ctx.Err() != nil {
			return "", false, ctx.Err()
		}
		return abs, false, nil
	}
	root := cleanGitTopLevel(out, "")
	if root == "" {
		return abs, false, nil
	}
	return root, true, nil
}

func resolveDiffRef(ctx context.Context, repoRoot, headSHA, baseCommit string) (string, error) {
	ref := baseCommit
	if ref == "" {
		ref = headSHA
		if ref == "" {
			ref = EmptyTreeSHA(ctx, repoRoot)
		}
		return ref, nil
	}
	if IsEmptyTreeSHA(ref) {
		return ref, nil
	}
	resolved, err := resolveCommit(ctx, repoRoot, ref)
	if err != nil {
		return "", fmt.Errorf("resolve base ref %q: %w", baseCommit, err)
	}
	return resolved, nil
}

func diffFromUntracked(ctx context.Context, repoRoot, ref string, untracked []string, statOnly bool) (DiffResult, bool, error) {
	// Combine tracked diff against baseCommit (or empty tree on unborn HEAD) with any untracked files.
	diffArgs := func(extra ...string) []string {
		return append(append([]string{"-c", "core.quotePath=false", "diff", "--ignore-submodules=none"}, extra...), ref, "--")
	}
	nameOut, err := runGitReadOnly(ctx, repoRoot, diffArgs("--name-only", "-z")...)
	if err != nil {
		return DiffResult{}, false, err
	}
	fileSet := make(map[string]struct{})
	for _, f := range strings.Split(nameOut, "\x00") {
		if f != "" {
			fileSet[f] = struct{}{}
		}
	}
	for _, f := range untracked {
		fileSet[f] = struct{}{}
	}
	files := make([]string, 0, len(fileSet))
	for f := range fileSet {
		files = append(files, f)
	}
	sort.Strings(files)

	statOut, err := runGitReadOnly(ctx, repoRoot, diffArgs("--stat")...)
	if err != nil {
		return DiffResult{ChangedFiles: files}, true, err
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
		return res, false, nil
	}
	patchOut, err := readGitPatch(ctx, repoRoot, false, diffArgs()...)
	if err != nil {
		return res, true, err
	}
	res.Patch, res.Truncated = buildFullPatch(ctx, repoRoot, patchOut, untracked)
	return res, false, nil
}

// SettleWorkspace collects the post-turn snapshot and (for edit tasks) a stat-only diff
// using a single `git status` scan.
func SettleWorkspace(ctx context.Context, dir, baseCommit string, includeDiff bool) SettleResult {
	root, isGit, err := resolveGitRoot(ctx, dir)
	if err != nil {
		return SettleResult{DiffErr: err}
	}
	if !isGit {
		if includeDiff {
			return SettleResult{IsGit: false, DiffErr: ErrNotGitRepo}
		}
		return SettleResult{IsGit: false}
	}
	head, _ := resolveCommit(ctx, root, "HEAD")
	entries, statusErr := gitStatusEntries(ctx, root)
	if statusErr != nil {
		res := SettleResult{Snapshot: SnapshotInfo{HeadSHA: head}, IsGit: true}
		if includeDiff {
			res.DiffErr = statusErr
		}
		return res
	}
	snap := buildSnapshotFromEntries(ctx, root, head, entries, maxHashFiles, maxHashTotalBytes)
	res := SettleResult{Snapshot: snap, IsGit: true}
	if !includeDiff {
		return res
	}
	ref, err := resolveDiffRef(ctx, root, head, baseCommit)
	if err != nil {
		res.DiffErr = err
		return res
	}
	res.Diff, res.DiffPartial, res.DiffErr = diffFromUntracked(ctx, root, ref, snap.UntrackedFiles, true)
	return res
}

func Diff(ctx context.Context, dir, baseCommit string, statOnly bool) (DiffResult, error) {
	root, isGit, err := resolveGitRoot(ctx, dir)
	if err != nil {
		return DiffResult{}, err
	}
	if !isGit {
		return DiffResult{}, ErrNotGitRepo
	}
	head, _ := resolveCommit(ctx, root, "HEAD")
	ref, err := resolveDiffRef(ctx, root, head, baseCommit)
	if err != nil {
		return DiffResult{}, err
	}
	entries, err := gitStatusEntries(ctx, root)
	if err != nil {
		return DiffResult{}, err
	}
	var untracked []string
	for _, entry := range entries {
		if entry.code == "??" {
			untracked = append(untracked, entry.path)
		}
	}
	res, _, err := diffFromUntracked(ctx, root, ref, untracked, statOnly)
	return res, err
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
			if out, err := readGitPatch(ctx, repoRoot, true, "-c", "core.quotePath=false", "diff", "--no-index", "--", "/dev/null", arg); err == nil && out != "" {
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

type worktreeEntry struct {
	head   string
	nested bool
	path   string
	branch string
	locked bool
}

func listWorktrees(ctx context.Context, repoRoot string) ([]worktreeEntry, error) {
	out, err := runGitReadOnly(ctx, repoRoot, "worktree", "list", "--porcelain", "-z")
	if err != nil {
		return nil, err
	}
	var entries []worktreeEntry
	for _, record := range strings.Split(out, "\x00\x00") {
		first, fields, _ := strings.Cut(record, "\x00")
		name, ok := strings.CutPrefix(first, "worktree ")
		if !ok {
			continue
		}
		registered, err := CanonicalPath(name)
		if err != nil {
			return nil, err
		}
		entry := worktreeEntry{path: registered}
		for _, field := range strings.Split(fields, "\x00") {
			key, value, _ := strings.Cut(field, " ")
			switch key {
			case "HEAD":
				entry.head = value
			case "branch":
				entry.branch = value
			case "locked":
				entry.locked = true
			}
		}
		entries = append(entries, entry)
	}
	return entries, nil
}

func lookupWorktree(ctx context.Context, repoRoot, worktreePath string) (*worktreeEntry, error) {
	path, err := CanonicalPath(worktreePath)
	if err != nil {
		return nil, err
	}
	entries, err := listWorktrees(ctx, repoRoot)
	if err != nil {
		return nil, err
	}
	var entry *worktreeEntry
	nested := false
	for i := range entries {
		if entries[i].path == path {
			if entry != nil {
				return nil, fmt.Errorf("ambiguous worktree registration: %s", path)
			}
			entry = &entries[i]
		} else if PathWithin(entries[i].path, path) {
			nested = true
		}
	}
	if entry != nil {
		entry.nested = nested
	}
	return entry, nil
}

func HasPendingWorktreeCleanup(ctx context.Context, repoRoot, worktreePath, branchName string) (bool, error) {
	if _, err := os.Stat(repoRoot); errors.Is(err, os.ErrNotExist) {
		return false, nil
	} else if err != nil {
		return false, err
	}
	entry, err := lookupWorktree(ctx, repoRoot, worktreePath)
	if err != nil || entry != nil || branchName == "" {
		return entry != nil, err
	}
	return branchExists(ctx, repoRoot, branchName)
}

func worktreeRemovalBlock(entry *worktreeEntry, branchName string, missing bool) string {
	if entry == nil {
		if missing {
			return ""
		}
		return "worktree_not_registered"
	}
	if entry.nested {
		return "nested_worktree"
	}
	if entry.locked {
		return "worktree_locked"
	}
	if branchName != "" && entry.branch != "refs/heads/"+branchName {
		return "branch_mismatch"
	}
	return ""
}

type RemovalPlan struct {
	root, path, branch, oid string
	info                    os.FileInfo
	entry                   *worktreeEntry
}

func inspectRemoval(ctx context.Context, root, path, branch string) (RemovalPlan, error) {
	p := RemovalPlan{root: root, path: path, branch: branch}
	info, err := os.Stat(path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return p, fmt.Errorf("worktree_stat_failed: %w", err)
	}
	p.info = info
	entry, err := lookupWorktree(ctx, root, path)
	if err != nil {
		return p, errors.New("worktree_lookup_failed")
	}
	if reason := worktreeRemovalBlock(entry, branch, info == nil); reason != "" {
		return p, errors.New(reason)
	}
	p.entry = entry
	if entry != nil {
		p.oid = entry.head
		if p.oid == "" {
			return p, errors.New("commit_history_unverifiable")
		}
	} else if branch != "" {
		exists, err := branchExists(ctx, root, branch)
		if err != nil {
			return p, errors.New("commit_history_unverifiable")
		}
		if exists {
			p.oid, err = resolveCommit(ctx, root, "refs/heads/"+branch)
			if err != nil {
				return p, errors.New("commit_history_unverifiable")
			}
		}
	}
	return p, nil
}

func CanSafeRemoveWorktree(ctx context.Context, root, path, branch, base string) (bool, string) {
	_, ok, reason := PlanRemoval(ctx, root, path, branch, base, false)
	return ok, reason
}

func PlanRemoval(ctx context.Context, root, path, branch, base string, force bool) (RemovalPlan, bool, string) {
	p, err := inspectRemoval(ctx, root, path, branch)
	if err != nil {
		reason, _, _ := strings.Cut(err.Error(), ":")
		return p, false, reason
	}
	if !force {
		if p.info != nil {
			status, err := runGitReadOnly(ctx, p.entry.path, "status", "--porcelain", "-uall", "--ignore-submodules=none")
			if err != nil {
				return p, false, "git_status_unverifiable"
			}
			if strings.TrimSpace(status) != "" {
				return p, false, "uncommitted_changes"
			}
			if why := ignoredLocalFiles(ctx, p.entry.path); why != "" {
				return p, false, why
			}
		}
		if p.oid != "" {
			if reason := unmergedCommitsReason(ctx, root, root, p.oid, base); reason != "" {
				return p, false, reason
			}
		}
	}
	if p.info == nil {
		return p, true, "already_missing"
	}
	return p, true, "clean"
}

// Enumerate names in bounded batches. Negative Git pathspecs alone filter
// results but do not guarantee pruning ignored dependency trees.
func envCandidates(ctx context.Context, root string) ([]string, error) {
	dirs := []string{""}
	var paths []string
	remaining := 100000
	for len(dirs) > 0 {
		dir := dirs[len(dirs)-1]
		dirs = dirs[:len(dirs)-1]
		f, err := os.Open(filepath.Join(root, dir))
		if err != nil {
			return nil, err
		}
		for {
			entries, readErr := f.ReadDir(128)
			remaining -= len(entries)
			if remaining < 0 || len(paths) > 128 || ctx.Err() != nil {
				f.Close()
				return nil, errors.New("ignored file scan exceeded budget")
			}
			for _, entry := range entries {
				name := entry.Name()
				if entry.IsDir() {
					if name != ".git" && name != "node_modules" && name != "target" {
						dirs = append(dirs, filepath.Join(dir, name))
					}
				} else if name == ".env" || strings.HasPrefix(name, ".env.") {
					paths = append(paths, ":(literal)"+filepath.ToSlash(filepath.Join(dir, name)))
				}
			}
			if readErr != nil {
				f.Close()
				if readErr != io.EOF {
					return nil, readErr
				}
				break
			}
		}
	}
	return paths, nil
}

func ignoredLocalFiles(ctx context.Context, path string) string {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	candidates, err := envCandidates(ctx, path)
	if err != nil {
		return "ignored_files_unverifiable"
	}
	if len(candidates) == 0 {
		return ""
	}
	args := []string{"ls-files", "--others", "--ignored", "--exclude-standard", "-z", "--"}
	var out patchPreview
	if err := execGit(ctx, path, true, false, &out, append(args, candidates...)...); err != nil {
		return "ignored_files_unverifiable"
	}
	if out.buf.Len() > 0 {
		sample, _, _ := strings.Cut(out.buf.String(), "\x00")
		return fmt.Sprintf("ignored_local_files: %q", truncateUTF8(sample, 512))
	}
	return ""
}

func unmergedCommitsReason(ctx context.Context, gitDir, repoRoot, headRef, baseCommit string) string {
	target, err := resolveCommit(ctx, repoRoot, "HEAD")
	if err != nil && baseCommit != "" {
		target, err = resolveCommit(ctx, gitDir, baseCommit)
	}
	if err != nil {
		return "commit_history_unverifiable"
	}
	head, err := resolveCommit(ctx, gitDir, headRef)
	if err != nil {
		return "commit_history_unverifiable"
	}
	ahead, err := runGitReadOnly(ctx, gitDir, "rev-list", "--count", target+".."+head, "--")
	if err != nil {
		return "commit_history_unverifiable"
	}
	n, err := strconv.Atoi(strings.TrimSpace(ahead))
	if err != nil {
		return "commit_history_unverifiable"
	}
	if n > 0 {
		return fmt.Sprintf("unmerged_commits(%d)", n)
	}
	return ""
}

func RemoveWorktree(ctx context.Context, root, path, branch string, force bool) error {
	p, err := inspectRemoval(ctx, root, path, branch)
	if err != nil {
		return err
	}
	return p.Remove(ctx, force)
}

func (p RemovalPlan) Remove(ctx context.Context, force bool) error {
	if !force && p.info != nil {
		if reason := ignoredLocalFiles(ctx, p.path); reason != "" {
			return errors.New(reason)
		}
	}
	if !force && p.oid != "" {
		if reason := unmergedCommitsReason(ctx, p.root, p.root, p.oid, ""); reason != "" {
			return errors.New(reason)
		}
	}
	cur, err := inspectRemoval(ctx, p.root, p.path, p.branch)
	if err != nil {
		return err
	}
	if (cur.info == nil) != (p.info == nil) || p.info != nil && !os.SameFile(p.info, cur.info) ||
		(p.entry == nil) != (cur.entry == nil) || p.entry != nil && *cur.entry != *p.entry || p.oid != cur.oid {
		return fmt.Errorf("worktree identity or HEAD changed: %s", p.path)
	}
	if p.entry != nil {
		// The registration lookup itself may have blocked while the directory changed.
		current, statErr := os.Lstat(p.entry.path)
		if p.info == nil && !errors.Is(statErr, os.ErrNotExist) || p.info != nil && (statErr != nil || !os.SameFile(p.info, current)) {
			return fmt.Errorf("worktree replaced: %s", p.entry.path)
		}
		args := []string{"-c", "status.showUntrackedFiles=all", "worktree", "remove"}
		if force {
			args = append(args, "--force")
		}
		if _, err := runGit(ctx, p.root, append(args, "--", p.entry.path)...); err != nil {
			return err
		}
	}
	return deleteWorktreeBranch(ctx, p.root, p.branch, p.oid)
}

func branchExists(ctx context.Context, repoRoot, branchName string) (bool, error) {
	_, err := runGitReadOnly(ctx, repoRoot, "show-ref", "--verify", "--quiet", "refs/heads/"+branchName)
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) && exitErr.ExitCode() == 1 {
		return false, nil
	}
	return err == nil, err
}

func deleteWorktreeBranch(ctx context.Context, root, branch, oid string) error {
	if branch == "" || oid == "" {
		return nil
	}
	ref := "refs/heads/" + branch
	entries, err := listWorktrees(ctx, root)
	if err != nil {
		return fmt.Errorf("%w: %s: %w", ErrBranchDeleteFailed, branch, err)
	}
	for _, entry := range entries {
		if entry.branch == ref {
			return fmt.Errorf("%w: %s checked out at %s", ErrBranchDeleteFailed, branch, entry.path)
		}
	}
	if _, err := runGit(ctx, root, "update-ref", "--no-deref", "-d", ref, oid); err != nil {
		return fmt.Errorf("%w: %s expected %s: %w", ErrBranchDeleteFailed, branch, oid, err)
	}
	return nil
}

const (
	emptyTreeSHA1   = "4b825dc642cb6eb9a060e54bf8d69288fbee4904"
	emptyTreeSHA256 = "6ef19b41225c5369f1c104d45d8d85efa9b057b53b14b4b9b939dd74decc5321"
)

func EmptyTreeSHA(ctx context.Context, dir string) string {
	if out, err := runGitReadOnly(ctx, dir, "hash-object", "-t", "tree", "/dev/null"); err == nil {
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
	var out strings.Builder
	if err := execGit(ctx, dir, true, false, &out, args...); err != nil {
		return "", err
	}
	return out.String(), nil
}

func runGit(ctx context.Context, dir string, args ...string) (string, error) {
	var out strings.Builder
	if err := execGit(ctx, dir, false, false, &out, args...); err != nil {
		return "", err
	}
	return out.String(), nil
}

type patchPreview struct {
	buf strings.Builder
}

func (p *patchPreview) Write(data []byte) (int, error) {
	// Drain the entire pipe so Git can report errors after the preview limit.
	p.buf.Write(data[:min(len(data), maxDiffBytes+1-p.buf.Len())])
	return len(data), nil
}

func readGitPatch(ctx context.Context, dir string, allowExit1 bool, args ...string) (string, error) {
	var out patchPreview
	if err := execGit(ctx, dir, true, allowExit1, &out, args...); err != nil {
		return "", err
	}
	return out.buf.String(), nil
}

func execGit(ctx context.Context, dir string, readOnly, allowExit1 bool, stdout io.Writer, args ...string) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.WaitDelay = time.Second
	cmd.Dir = dir
	cmd.Env = append(SanitizeGitEnv(os.Environ()), "LC_ALL=C")
	if readOnly {
		cmd.Env = slices.DeleteFunc(cmd.Env, func(kv string) bool { return strings.HasPrefix(kv, "GIT_OPTIONAL_LOCKS=") })
		cmd.Env = append(cmd.Env, "GIT_OPTIONAL_LOCKS=0")
	}
	var stderr bytes.Buffer
	cmd.Stdout = stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		if allowExit1 {
			var exitErr *exec.ExitError
			if errors.As(err, &exitErr) && exitErr.ExitCode() == 1 && stderr.Len() == 0 {
				return nil
			}
		}
		if msg := strings.TrimSpace(stderr.String()); msg != "" {
			return fmt.Errorf("git %s: %s", strings.Join(args, " "), msg)
		}
		return fmt.Errorf("git %s: %w", strings.Join(args, " "), err)
	}
	return nil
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
