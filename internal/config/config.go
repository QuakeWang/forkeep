package config

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// Config is loaded from ~/.forkeep/config.json and is read-only to agents.
type Config struct {
	MaxDepth              int          `json:"max_depth"`
	WallTimeoutSec        int          `json:"wall_timeout_sec"`
	IdleTimeoutSec        int          `json:"idle_timeout_sec"`
	DefaultWaitBudgetSec  int          `json:"default_wait_budget_sec"`
	DaemonIdleShutdownSec int          `json:"daemon_idle_shutdown_sec"`
	WorktreeTTLHours      int          `json:"worktree_ttl_hours"`
	ModelCacheTTLSec      int          `json:"model_cache_ttl_sec"`
	AllowFullAccess       bool         `json:"allow_full_access"`
	WritableDirs          []string     `json:"writable_dirs,omitempty"`
	Agents                AgentsConfig `json:"agents,omitempty"`
}

type AgentsConfig struct {
	Codex  AgentConfig `json:"codex"`
	Agy    AgentConfig `json:"agy"`
	Claude AgentConfig `json:"claude"`
	Cursor AgentConfig `json:"cursor"`
}

type AgentConfig struct {
	Binary     string `json:"binary,omitempty"`
	DisableMCP *bool  `json:"disable_mcp,omitempty"`
}

func (c Config) CodexDisableMCP() bool {
	v := c.Agents.Codex.DisableMCP
	return v == nil || *v
}

type Paths struct {
	DataDir       string
	ConfigPath    string
	DBPath        string
	SocketPath    string
	LockPath      string
	RunLockPath   string
	DaemonLog     string
	DispatchesDir string
	WorktreesDir  string
}

func DefaultConfig() Config {
	return Config{
		MaxDepth:              2,
		WallTimeoutSec:        2400,
		IdleTimeoutSec:        300,
		DefaultWaitBudgetSec:  180,
		DaemonIdleShutdownSec: 1800,
		WorktreeTTLHours:      24,
		ModelCacheTTLSec:      3600,
		AllowFullAccess:       false,
	}
}

func ResolvePaths() (Paths, error) {
	dataDir := strings.TrimSpace(os.Getenv("FORKEEP_HOME"))
	if dataDir == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return Paths{}, err
		}
		dataDir = filepath.Join(home, ".forkeep")
	}
	abs, err := filepath.Abs(dataDir)
	if err != nil {
		return Paths{}, err
	}
	sockPath := strings.TrimSpace(os.Getenv("FORKEEP_SOCK"))
	if sockPath == "" {
		sockPath = filepath.Join(abs, "forkeep.sock")
		// Guard Darwin's 104-byte sockaddr_un.sun_path limit when FORKEEP_HOME is deeply nested.
		if len(sockPath) >= 100 {
			sum := sha256.Sum256([]byte(abs))
			sockPath = filepath.Join(os.TempDir(), "forkeep-"+hex.EncodeToString(sum[:])[:10]+".sock")
		}
	}
	return Paths{
		DataDir:       abs,
		ConfigPath:    filepath.Join(abs, "config.json"),
		DBPath:        filepath.Join(abs, "state.db"),
		SocketPath:    sockPath,
		LockPath:      filepath.Join(abs, "daemon.lock"),
		RunLockPath:   filepath.Join(abs, "daemon.run.lock"),
		DaemonLog:     filepath.Join(abs, "daemon.log"),
		DispatchesDir: filepath.Join(abs, "dispatches"),
		WorktreesDir:  filepath.Join(abs, "worktrees"),
	}, nil
}

func EnsureDirs(p Paths) error {
	for _, dir := range []string{p.DataDir, p.DispatchesDir, p.WorktreesDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return err
		}
	}
	return nil
}

func ValidateIdleTimeoutSec(sec int) error {
	const maxSec = math.MaxInt64 / int64(time.Second)
	if sec != 0 && (sec < 10 || int64(sec) > maxSec) {
		return fmt.Errorf("idle_timeout_sec must be 0 (disabled) or between 10 and %d seconds", maxSec)
	}
	return nil
}

func ValidateWorktreeTTLHours(hours int) error {
	const maxHours = 3650 * 24
	if hours < 1 || hours > maxHours {
		return fmt.Errorf("must be between 1 and %d hours", maxHours)
	}
	return nil
}

func Load(p Paths) (Config, error) {
	cfg := DefaultConfig()
	raw, err := os.ReadFile(p.ConfigPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return cfg, nil
		}
		return cfg, err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return cfg, err
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return cfg, errors.New("unexpected trailing data after config")
	}
	// Decoding null into an int silently preserves the default TTL.
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return cfg, err
	}
	for key, value := range fields {
		if strings.EqualFold(key, "worktree_ttl_hours") && string(value) == "null" {
			return cfg, errors.New("worktree_ttl_hours cannot be null")
		}
	}
	for _, entry := range []struct {
		id    string
		agent *AgentConfig
	}{
		{"codex", &cfg.Agents.Codex},
		{"agy", &cfg.Agents.Agy},
		{"claude", &cfg.Agents.Claude},
		{"cursor", &cfg.Agents.Cursor},
	} {
		a := entry.agent
		if entry.id != "codex" && a.DisableMCP != nil && *a.DisableMCP {
			return cfg, fmt.Errorf("agents.%s.disable_mcp is not supported yet", entry.id)
		}
		binary, err := normalizePath(a.Binary, true)
		if err != nil {
			return cfg, fmt.Errorf("agents.%s.binary: %w", entry.id, err)
		}
		a.Binary = binary
	}
	var dirs []string
	for i, rawDir := range cfg.WritableDirs {
		dir, err := ValidateWritableDir(rawDir, p)
		if err != nil {
			return cfg, fmt.Errorf("writable_dirs[%d]: %w", i, err)
		}
		if !slices.Contains(dirs, dir) {
			dirs = append(dirs, dir)
		}
	}
	cfg.WritableDirs = dirs
	if cfg.MaxDepth < 1 {
		cfg.MaxDepth = 2
	}
	if cfg.WallTimeoutSec < 10 {
		cfg.WallTimeoutSec = 2400
	}
	if err := ValidateIdleTimeoutSec(cfg.IdleTimeoutSec); err != nil {
		return cfg, err
	}
	if cfg.DefaultWaitBudgetSec < 5 {
		cfg.DefaultWaitBudgetSec = 180
	}
	if err := ValidateWorktreeTTLHours(cfg.WorktreeTTLHours); err != nil {
		return cfg, fmt.Errorf("worktree_ttl_hours: %w", err)
	}
	if cfg.ModelCacheTTLSec < 1 {
		cfg.ModelCacheTTLSec = 3600
	}
	return cfg, nil
}

func normalizePath(raw string, allowCommand bool) (string, error) {
	if strings.ContainsFunc(raw, func(r rune) bool { return r <= 0x1f || r == 0x7f }) {
		return "", errors.New("control characters are not allowed")
	}
	path := strings.TrimSpace(raw)
	home, homeErr := os.UserHomeDir()
	if strings.HasPrefix(path, "~") {
		if !strings.HasPrefix(path, "~/") {
			return "", errors.New("only ~/ is supported for home directory expansion")
		}
		if homeErr != nil {
			return "", homeErr
		}
		path = home + "/" + path[2:]
	}
	if allowCommand && !strings.ContainsRune(path, filepath.Separator) {
		if path == "." || path == ".." {
			return "", fmt.Errorf("expected a binary name, got %q", path)
		}
		return path, nil
	}
	if !filepath.IsAbs(path) {
		return "", fmt.Errorf("expected an absolute path or ~/ path, got %q", path)
	}
	if !allowCommand {
		// Resolve symlinks before processing ".." in writable directories.
		return path, nil
	}
	cleaned := filepath.Clean(path)
	if strings.HasSuffix(path, string(filepath.Separator)) || cleaned == string(filepath.Separator) ||
		(home != "" && cleaned == filepath.Clean(home)) {
		return "", fmt.Errorf("expected a binary path, got directory %q", path)
	}
	return cleaned, nil
}
