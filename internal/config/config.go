package config

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
)

// Config is loaded from ~/.forkeep/config.json and is read-only to agents.
type Config struct {
	MaxDepth              int  `json:"max_depth"`
	WallTimeoutSec        int  `json:"wall_timeout_sec"`
	IdleTimeoutSec        int  `json:"idle_timeout_sec"`
	DefaultWaitBudgetSec  int  `json:"default_wait_budget_sec"`
	DaemonIdleShutdownSec int  `json:"daemon_idle_shutdown_sec"`
	WorktreeTTLHours      int  `json:"worktree_ttl_hours"`
	ModelCacheTTLSec      int  `json:"model_cache_ttl_sec"`
	AllowFullAccess       bool `json:"allow_full_access"`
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

func Load(p Paths) (Config, error) {
	cfg := DefaultConfig()
	raw, err := os.ReadFile(p.ConfigPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return cfg, nil
		}
		return cfg, err
	}
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return cfg, err
	}
	if cfg.MaxDepth < 1 {
		cfg.MaxDepth = 2
	}
	if cfg.WallTimeoutSec < 10 {
		cfg.WallTimeoutSec = 2400
	}
	if cfg.IdleTimeoutSec < 10 {
		cfg.IdleTimeoutSec = 300
	}
	if cfg.DefaultWaitBudgetSec < 5 {
		cfg.DefaultWaitBudgetSec = 180
	}
	if cfg.ModelCacheTTLSec < 1 {
		cfg.ModelCacheTTLSec = 3600
	}
	return cfg, nil
}
