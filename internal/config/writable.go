package config

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/QuakeWang/forkeep/internal/workspace"
)

// Follow even dangling links and retain each link's location before following it.
func resolvePathWithChain(path string) (resolved string, links []string, err error) {
	const maxSymlinks = 40
	abs := path
	if !filepath.IsAbs(abs) {
		wd, err := os.Getwd()
		if err != nil {
			return "", links, err
		}
		abs = wd + "/" + abs
	}
	cur := "/"
	for rest := strings.Split(abs, "/"); len(rest) > 0; {
		part := rest[0]
		rest = rest[1:]
		switch part {
		case "", ".":
			continue
		case "..":
			cur = filepath.Dir(cur)
			continue
		}
		next := filepath.Join(cur, part)
		st, err := os.Lstat(next)
		if os.IsNotExist(err) {
			if slices.Contains(rest, "..") {
				return "", links, fmt.Errorf("missing path component %q cannot be traversed with '..'", next)
			}
			return filepath.Join(append([]string{next}, rest...)...), links, nil
		}
		if err != nil {
			return "", links, err
		}
		if st.Mode()&os.ModeSymlink == 0 {
			if !st.IsDir() && len(rest) > 0 {
				return "", links, fmt.Errorf("%q is not a directory", next)
			}
			cur = next
			continue
		}
		if len(links) >= maxSymlinks {
			return "", links, fmt.Errorf("too many symbolic links resolving %q", path)
		}
		links = append(links, next)
		target, err := os.Readlink(next)
		if err != nil {
			return "", links, err
		}
		if filepath.IsAbs(target) {
			cur = "/"
		}
		rest = append(strings.Split(target, "/"), rest...)
	}
	return cur, links, nil
}

func containsProtectedPath(dir, path string) bool {
	// PathWithin follows the final link. Its parent controls replacement of the link itself.
	return workspace.PathWithin(path, dir) || workspace.PathWithin(filepath.Dir(path), dir)
}

func checkWritableDir(dir string, p Paths) error {
	if !filepath.IsAbs(dir) || dir == string(filepath.Separator) {
		return fmt.Errorf("expected an absolute directory below the filesystem root, got %q", dir)
	}
	if !utf8.ValidString(dir) || strings.ContainsFunc(dir, func(r rune) bool { return r <= 0x1f || r == 0x7f }) {
		return fmt.Errorf("control characters and invalid UTF-8 are not allowed in %q", dir)
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return err
	}
	homeRoot, _, err := resolvePathWithChain(home)
	if err != nil {
		return err
	}
	if workspace.PathWithin(homeRoot, dir) {
		return fmt.Errorf("%q includes home directory %q; configure specific cache or build directories instead", dir, homeRoot)
	}

	trees := []string{
		p.DataDir, os.Getenv("CODEX_HOME"), os.Getenv("CODEX_SQLITE_HOME"),
		os.Getenv("CLAUDE_CONFIG_DIR"), os.Getenv("CURSOR_CONFIG_DIR"),
	}
	if p.ConfigPath != "" {
		realCfg, cfgLinks, err := resolvePathWithChain(p.ConfigPath)
		if err != nil {
			return err
		}
		// A symlink target may live directly in HOME alongside valid cache directories.
		for _, protected := range append(cfgLinks, realCfg) {
			if containsProtectedPath(dir, protected) {
				return fmt.Errorf("%q contains protected config path %q", dir, protected)
			}
		}
	}
	for _, name := range []string{".forkeep", ".codex", ".gemini", ".claude", ".cursor", ".ssh", ".gnupg", ".aws"} {
		trees = append(trees, filepath.Join(home, name))
	}
	for _, path := range trees {
		if path == "" {
			continue
		}
		tree, links, err := resolvePathWithChain(path)
		if err != nil {
			// An unused agent home may have a symlink loop.
			tree, err = filepath.Abs(path)
			if err != nil {
				return err
			}
		}
		if workspace.PathsOverlap(dir, tree) {
			return fmt.Errorf("%q overlaps protected directory %q", dir, tree)
		}
		for _, link := range links {
			if containsProtectedPath(dir, link) {
				return fmt.Errorf("%q contains protected symlink %q", dir, link)
			}
		}
	}
	return nil
}

// ValidateWritableDir accepts missing directories and returns a canonical path.
func ValidateWritableDir(raw string, p Paths) (string, error) {
	path, err := normalizePath(raw, false)
	if err != nil {
		return "", err
	}
	dir, _, err := resolvePathWithChain(path)
	if err != nil {
		return "", err
	}
	if err := checkWritableDir(dir, p); err != nil {
		return "", err
	}
	return dir, nil
}

// Only a missing directory at Stat time may be silently skipped.
func runtimeWritableDir(dir string, p Paths) (string, error) {
	st, err := os.Stat(dir)
	if os.IsNotExist(err) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if !st.IsDir() {
		return "", fmt.Errorf("%q is not a directory", dir)
	}
	resolved, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return "", err
	}
	if err := checkWritableDir(resolved, p); err != nil {
		return "", err
	}
	return resolved, nil
}

func FilterRuntimeWritableDirs(dirs []string, p Paths) ([]string, error) {
	var result []string
	for _, dir := range dirs {
		resolved, err := runtimeWritableDir(dir, p)
		if err != nil {
			return nil, err
		}
		if resolved != "" && !slices.Contains(result, resolved) {
			result = append(result, resolved)
		}
	}
	return result, nil
}

func InspectWritableDir(dir string, p Paths) (status string, note string) {
	resolved, err := runtimeWritableDir(dir, p)
	if err != nil {
		return "invalid", err.Error()
	}
	if resolved == "" {
		return "missing", "directory does not exist"
	}
	return "ok", ""
}
