package config

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
)

func requireNoError(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func configFixture(t *testing.T) (string, Paths) {
	t.Helper()
	home, err := filepath.EvalSymlinks(t.TempDir())
	requireNoError(t, err)
	t.Setenv("HOME", home)
	t.Setenv("CODEX_HOME", filepath.Join(home, "custom", "codex"))
	t.Setenv("FORKEEP_HOME", t.TempDir())
	p, err := ResolvePaths()
	requireNoError(t, err)
	return home, p
}

func loadJSON(t *testing.T, p Paths, raw string) (Config, error) {
	t.Helper()
	requireNoError(t, os.WriteFile(p.ConfigPath, []byte(raw), 0o600))
	return Load(p)
}

func TestNumericConfig(t *testing.T) {
	_, p := configFixture(t)
	if cfg, err := loadJSON(t, p, `{}`); err != nil || !reflect.DeepEqual(cfg, DefaultConfig()) {
		t.Fatalf("omitted fields: %+v, %v", cfg, err)
	}
	if cfg, err := loadJSON(t, p, `{"daemon_idle_shutdown_sec":0}`); err != nil || cfg.DaemonIdleShutdownSec != 0 {
		t.Fatalf("disabled daemon shutdown: %+v, %v", cfg, err)
	}
	if _, err := loadJSON(t, p, `{"MAX_DEPTH":null}`); err == nil || err.Error() != "max_depth cannot be null" {
		t.Errorf("MAX_DEPTH: expected null validation error, got %v", err)
	}
	for field, invalid := range map[string][]int64{
		"max_depth":                {0, 11},
		"wall_timeout_sec":         {5, maxSec + 1},
		"default_wait_budget_sec":  {4, 3601},
		"daemon_idle_shutdown_sec": {-1, 9, maxSec + 1},
		"model_cache_ttl_sec":      {0, maxSec + 1},
	} {
		raw := fmt.Sprintf(`{%q: null}`, field)
		if _, err := loadJSON(t, p, raw); err == nil || err.Error() != field+" cannot be null" {
			t.Errorf("%s: expected null validation error, got %v", raw, err)
		}
		for _, n := range invalid {
			raw := fmt.Sprintf(`{%q:%d}`, field, n)
			if _, err := loadJSON(t, p, raw); err == nil || !strings.Contains(err.Error(), field+" must be") {
				t.Errorf("%s: expected field validation error, got %v", raw, err)
			}
		}
	}
}

func TestIdleTimeoutConfig(t *testing.T) {
	_, p := configFixture(t)
	if cfg, err := Load(p); err != nil || cfg.IdleTimeoutSec != 300 {
		t.Fatalf("default idle timeout = %d, %v", cfg.IdleTimeoutSec, err)
	}
	for _, raw := range []string{`{"idle_timeout_sec": null}`, `{"IDLE_TIMEOUT_SEC": null}`} {
		if _, err := loadJSON(t, p, raw); err == nil || err.Error() != "idle_timeout_sec cannot be null" {
			t.Errorf("%s: expected null idle timeout error, got %v", raw, err)
		}
	}
	for raw, want := range map[string]int{`{}`: 300, `{"idle_timeout_sec":0}`: 0, `{"idle_timeout_sec":10}`: 10} {
		if cfg, err := loadJSON(t, p, raw); err != nil || cfg.IdleTimeoutSec != want {
			t.Errorf("%s: idle timeout = %d, %v, want %d", raw, cfg.IdleTimeoutSec, err, want)
		}
	}
	for _, sec := range []int64{-1, 1, 9, 9223372037} {
		if _, err := loadJSON(t, p, fmt.Sprintf(`{"idle_timeout_sec":%d}`, sec)); err == nil {
			t.Errorf("accepted idle timeout %d", sec)
		}
	}
}

func TestWorktreeTTLConfig(t *testing.T) {
	_, p := configFixture(t)
	for _, raw := range []string{`{"worktree_ttl_hours": null}`, `{"WORKTREE_TTL_HOURS": null}`} {
		if _, err := loadJSON(t, p, raw); err == nil || err.Error() != "worktree_ttl_hours cannot be null" {
			t.Errorf("%s: expected null TTL error, got %v", raw, err)
		}
	}
	for _, hours := range []int{1, 87600} {
		cfg, err := loadJSON(t, p, fmt.Sprintf(`{"worktree_ttl_hours":%d}`, hours))
		if err != nil || cfg.WorktreeTTLHours != hours {
			t.Errorf("TTL %d: got %d, %v", hours, cfg.WorktreeTTLHours, err)
		}
	}
	for _, hours := range []int{-1, 0, 87601, 3000000} {
		if _, err := loadJSON(t, p, fmt.Sprintf(`{"worktree_ttl_hours":%d}`, hours)); err == nil {
			t.Errorf("accepted TTL %d", hours)
		}
	}
}

func TestLoadConfig(t *testing.T) {
	home, p := configFixture(t)
	if cfg, err := Load(p); err != nil || !reflect.DeepEqual(cfg, DefaultConfig()) || !cfg.CodexDisableMCP() {
		t.Fatalf("missing config: %+v, %v", cfg, err)
	}
	for raw, want := range map[string]bool{`{}`: true, `{"disable_mcp":true}`: true, `{"disable_mcp":false}`: false} {
		cfg, err := loadJSON(t, p, fmt.Sprintf(`{"agents":{"codex":%s}}`, raw))
		if err != nil || cfg.CodexDisableMCP() != want {
			t.Errorf("codex %s: disable_mcp=%t, %v", raw, cfg.CodexDisableMCP(), err)
		}
	}
	cfg, err := loadJSON(t, p, `{"agents":{"codex":{"binary":" ~/bin/../my tool's codex "},
		"agy":{"binary":" agy-local "},"claude":{"binary":"/missing/./claude"},"cursor":{"disable_mcp":false}}}`)
	if err != nil || !cfg.CodexDisableMCP() || cfg.Agents.Codex.Binary != filepath.Join(home, "my tool's codex") ||
		cfg.Agents.Agy.Binary != "agy-local" || cfg.Agents.Claude.Binary != "/missing/claude" {
		t.Fatalf("binary overrides: %+v, %v", cfg.Agents, err)
	}
	for _, binary := range []string{".", "..", "/", "/.", "/a/..", "~/", "~/.", "~/bin/..", home, "/usr/bin/"} {
		if _, err := loadJSON(t, p, fmt.Sprintf(`{"agents":{"codex":{"binary":%q}}}`, binary)); err == nil {
			t.Errorf("accepted directory as binary: %q", binary)
		}
	}
	for _, raw := range []string{
		`{"writable_dir":[]}`, `{"agents":{"codex":{"disable_mcps":true}}}`,
		`{"agents":{"codex":{"disable_mcp":"false"}}}`, `{} garbage`,
		`{"agents":{"agy":{"binary":"./agy"}}}`, `{"agents":{"claude":{"binary":"~user/cli"}}}`,
		`{"agents":{"cursor":{"binary":"bad\u0000name"}}}`, `{"agents":{"agy":{"disable_mcp":true}}}`,
	} {
		if _, err := loadJSON(t, p, raw); err == nil {
			t.Errorf("accepted %s", raw)
		}
	}
}

func TestWritableDirsPolicy(t *testing.T) {
	home, p := configFixture(t)
	requireNoError(t, os.Symlink(p.DataDir, filepath.Join(home, "link")))
	cfg, err := loadJSON(t, p, `{"writable_dirs":[" ~/.gradle ","~/.m2/repository","~/.gradle/.", "~/.ssh-backup"]}`)
	want := []string{home + "/.gradle", home + "/.m2/repository", home + "/.ssh-backup"}
	if err != nil || !slices.Equal(cfg.WritableDirs, want) {
		t.Fatalf("writable_dirs = %q, %v", cfg.WritableDirs, err)
	}
	for _, dir := range []string{"", "~", "~user/cache", "./cache", "~/bad\x7f", "/", home, filepath.Dir(home),
		p.DataDir, "~/link/missing/sub", "~/.forkeep", "~/.forkeep/state", os.Getenv("CODEX_HOME"), "~/custom",
		"~/.codex", "~/.gemini", "~/.claude", "~/.cursor", "~/.ssh", "~/.gnupg", "~/.aws/credentials"} {
		if _, err := ValidateWritableDir(dir, p); err == nil {
			t.Errorf("accepted %q", dir)
		}
	}
	for _, target := range []string{"dotfiles/forkeep.json", "forkeep.json"} {
		home, p := configFixture(t)
		file := filepath.Join(home, target)
		requireNoError(t, os.MkdirAll(filepath.Dir(file), 0o700))
		requireNoError(t, os.Symlink(file, p.ConfigPath))
		if _, err := loadJSON(t, p, `{"writable_dirs":["~/Library/Caches/build"]}`); err != nil {
			t.Fatalf("unrelated cache rejected for %s: %v", target, err)
		}
		if _, err := ValidateWritableDir(filepath.Dir(file), p); err == nil {
			t.Errorf("accepted directory containing %s", target)
		}
	}
}

func TestWritableDirsProtectCustomProviderState(t *testing.T) {
	home, p := configFixture(t)
	for _, key := range []string{"CODEX_SQLITE_HOME", "CLAUDE_CONFIG_DIR", "CURSOR_CONFIG_DIR"} {
		state := filepath.Join(home, key, "state")
		t.Setenv(key, state)
		for _, dir := range []string{filepath.Dir(state), state, filepath.Join(state, "cache")} {
			if _, err := loadJSON(t, p, fmt.Sprintf(`{"writable_dirs":[%q]}`, dir)); err == nil {
				t.Errorf("accepted %q overlapping %s", dir, key)
			}
		}
	}
}

func TestWritableDirsProtectLinkChains(t *testing.T) {
	for _, target := range []string{"cache/config-link", "cache/dir-link/forkeep.json"} {
		home, p := configFixture(t)
		requireNoError(t, os.Mkdir(home+"/cache", 0o700))
		requireNoError(t, os.Mkdir(home+"/dotfiles", 0o700))
		requireNoError(t, os.Symlink("../dotfiles/forkeep.json", home+"/cache/config-link"))
		requireNoError(t, os.Symlink("../dotfiles", home+"/cache/dir-link"))
		requireNoError(t, os.Symlink(filepath.Join(home, target), p.ConfigPath))
		_, err := loadJSON(t, p, `{"writable_dirs":["~/Library/Caches/build"]}`)
		requireNoError(t, err)
		for _, dir := range []string{"~/cache", "~/dotfiles"} {
			if _, err := ValidateWritableDir(dir, p); err == nil {
				t.Errorf("accepted %s for config via %s", dir, target)
			}
		}
	}
}

func TestWritableDirsDanglingLinksAndLoops(t *testing.T) {
	home, p := configFixture(t)
	vol := home + "/missing/vol"
	requireNoError(t, os.Symlink(vol+"/.ssh", home+"/.ssh"))
	requireNoError(t, os.Symlink(vol+"/cache", home+"/missing-cache"))
	requireNoError(t, os.Symlink(".ssh/missing", home+"/evil"))
	requireNoError(t, os.Symlink("loop-b", home+"/loop-a"))
	requireNoError(t, os.Symlink("loop-a", home+"/loop-b"))
	requireNoError(t, os.Mkdir(home+"/loop-links", 0o700))
	requireNoError(t, os.Symlink("../.gnupg", home+"/loop-links/gnupg"))
	requireNoError(t, os.Symlink("loop-links/gnupg", home+"/.gnupg"))
	requireNoError(t, os.WriteFile(home+"/file", nil, 0o600))
	requireNoError(t, os.MkdirAll(home+"/caches/gradle", 0o700))
	requireNoError(t, os.MkdirAll(home+"/nested/dir", 0o700))
	requireNoError(t, os.Symlink("nested/dir", home+"/dir-link"))
	_, err := loadJSON(t, p, `{"writable_dirs":["~/caches/gradle"]}`)
	requireNoError(t, err)
	for _, dir := range []string{"~/.ssh", "~/.ssh/sub", vol + "/.ssh", "~/evil", "~/loop-a", "~/loop-links",
		"~/.gnupg", "~/file/sub", "~/missing/../caches/gradle", "~/file/../caches/gradle"} {
		if _, err := ValidateWritableDir(dir, p); err == nil {
			t.Errorf("accepted %s", dir)
		}
	}
	if got, err := ValidateWritableDir("~/dir-link/../sibling", p); err != nil || got != home+"/nested/sibling" {
		t.Errorf("symlink before '..': got %q, %v", got, err)
	}
	cache, err := ValidateWritableDir("~/missing-cache", p)
	if err != nil || cache != vol+"/cache" {
		t.Fatalf("dangling cache: %q, %v", cache, err)
	}
	if status, note := InspectWritableDir(home+"/missing-cache", p); status != "missing" {
		t.Errorf("dangling cache: %s %s", status, note)
	}
	if dirs, err := FilterRuntimeWritableDirs([]string{home + "/missing-cache", cache}, p); err != nil || len(dirs) != 0 {
		t.Errorf("missing cache: %q, %v", dirs, err)
	}
}

func TestRuntimeWritableDirs(t *testing.T) {
	home, p := configFixture(t)
	cache, alias, missing := home+"/cache", home+"/alias", home+"/missing"
	requireNoError(t, os.Mkdir(cache, 0o700))
	requireNoError(t, os.Symlink(cache, alias))
	got, err := FilterRuntimeWritableDirs([]string{missing, alias, cache}, p)
	if err != nil || !slices.Equal(got, []string{cache}) {
		t.Fatalf("filtered = %q, %v", got, err)
	}
	requireNoError(t, os.Rename(cache, cache+"-old"))
	requireNoError(t, os.Symlink(p.DataDir, cache))
	requireNoError(t, os.WriteFile(home+"/file", nil, 0o600))
	requireNoError(t, os.Mkdir(home+"/build", 0o700))
	build, err := ValidateWritableDir("~/build", p)
	requireNoError(t, err)
	requireNoError(t, os.Rename(build, home+"/bad\npath"))
	requireNoError(t, os.Symlink(home+"/bad\npath", build))
	if _, err := ValidateWritableDir("~/build", p); err == nil {
		t.Error("accepted newline in symlink target")
	}
	for dir, want := range map[string]string{cache + "-old": "ok", missing: "missing", cache: "invalid", home + "/file": "invalid", build: "invalid"} {
		if status, note := InspectWritableDir(dir, p); status != want || (want == "invalid" && note == "") {
			t.Errorf("%s: %s %q, want %s", dir, status, note, want)
		}
		if want == "invalid" {
			if got, err := FilterRuntimeWritableDirs([]string{cache + "-old", dir}, p); err == nil || got != nil {
				t.Errorf("filter %s: got %q, %v", dir, got, err)
			}
		}
	}
}
