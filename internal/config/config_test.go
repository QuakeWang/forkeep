package config

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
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
	for dir, want := range map[string]string{cache + "-old": "ok", missing: "missing", cache: "invalid", home + "/file": "invalid"} {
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
