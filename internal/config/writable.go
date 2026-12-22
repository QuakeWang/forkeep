package config

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"

	"github.com/QuakeWang/forkeep/internal/workspace"
)

// Resolve the existing prefix even when a cache has not been created yet.
func resolveCanonicalWithMissingTail(path string) (string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	ancestor := abs
	for {
		_, err := os.Lstat(ancestor)
		if err == nil {
			break
		}
		parent := filepath.Dir(ancestor)
		if !os.IsNotExist(err) || parent == ancestor {
			return "", err
		}
		ancestor = parent
	}
	resolved, err := filepath.EvalSymlinks(ancestor)
	if err != nil {
		return "", err
	}
	tail, err := filepath.Rel(ancestor, abs)
	if err != nil {
		return "", err
	}
	return filepath.Join(resolved, tail), nil
}

func checkWritableDir(dir string, p Paths) error {
	if !filepath.IsAbs(dir) || dir == string(filepath.Separator) {
		return fmt.Errorf("expected an absolute directory below the filesystem root, got %q", dir)
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return err
	}
	homeRoot, err := resolveCanonicalWithMissingTail(home)
	if err != nil {
		return err
	}
	if workspace.PathWithin(homeRoot, dir) {
		return fmt.Errorf("%q includes home directory %q; configure specific cache or build directories instead", dir, homeRoot)
	}

	trees := []string{p.DataDir, os.Getenv("CODEX_HOME")}
	if p.ConfigPath != "" {
		realCfg, err := resolveCanonicalWithMissingTail(p.ConfigPath)
		if err != nil {
			return err
		}
		// A symlink target may live directly in HOME alongside valid cache directories.
		if workspace.PathWithin(realCfg, dir) {
			return fmt.Errorf("%q contains protected config file %q", dir, realCfg)
		}
	}
	for _, name := range []string{".forkeep", ".codex", ".gemini", ".claude", ".cursor", ".ssh", ".gnupg", ".aws"} {
		trees = append(trees, filepath.Join(home, name))
	}
	for _, path := range trees {
		if path == "" {
			continue
		}
		tree, err := resolveCanonicalWithMissingTail(path)
		if err != nil {
			return err
		}
		if workspace.PathsOverlap(dir, tree) {
			return fmt.Errorf("%q overlaps protected directory %q", dir, tree)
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
	dir, err := resolveCanonicalWithMissingTail(path)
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
