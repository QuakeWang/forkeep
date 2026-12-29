package catalog

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/QuakeWang/forkeep/internal/config"
	"github.com/QuakeWang/forkeep/internal/driver"
	"github.com/QuakeWang/forkeep/internal/protocol"
)

type stubDriver struct {
	id     string
	models []protocol.ModelInfo
	err    error
}

func (s stubDriver) ID() string         { return s.id }
func (s stubDriver) BinaryName() string { return s.id }
func (s stubDriver) ProbeHealth(context.Context) protocol.HealthReport {
	return protocol.HealthReport{AgentID: s.id, Installed: true}
}
func (s stubDriver) ListModels(context.Context) ([]protocol.ModelInfo, error) { return s.models, s.err }
func (s stubDriver) BuildCommand(driver.LaunchSpec) (driver.CommandSpec, error) {
	return driver.CommandSpec{Binary: s.id}, nil
}
func (s stubDriver) ParseLine([]byte) []protocol.NormalizedEvent { return nil }
func (s stubDriver) ResumeHint(string, string) string            { return "" }

func TestResolveServiceTier(t *testing.T) {
	for raw, want := range map[string]string{
		"": "", "default": "default", "FAST": "fast", " PrIoRiTy ": "priority", "flex": "flex", " UltraFAST ": "UltraFast",
	} {
		if got, err := ResolveServiceTier(" Codex ", raw, []string{"UltraFast"}); err != nil || got != want {
			t.Errorf("tier %q: got %q, %v, want %q", raw, got, err, want)
		}
	}
	for _, tc := range []struct{ agent, tier, code string }{
		{"codex", "two words", "invalid_service_tier"},
		{"codex", "a\x00b", "invalid_service_tier"},
		{"claude", "fast", "unsupported_service_tier"},
		{"agy", "default", "unsupported_service_tier"},
		{"cursor", "ultrafast", "unsupported_service_tier"},
	} {
		_, err := ResolveServiceTier(tc.agent, tc.tier, []string{tc.tier})
		var body *protocol.ErrorBody
		if !errors.As(err, &body) || body.Code != tc.code {
			t.Errorf("%s tier %q: got %v, want %s", tc.agent, tc.tier, err, tc.code)
		}
	}
	_, err := ResolveServiceTier("codex", "unknown", nil)
	var body *protocol.ErrorBody
	if !errors.As(err, &body) || body.Code != "invalid_service_tier" || !strings.Contains(strings.Join(body.NextSteps, " "), "--model") {
		t.Errorf("expected invalid_service_tier with --model hint, got %+v", body)
	}
}

func TestModelAndEffortResolution(t *testing.T) {
	codex := stubDriver{
		id: "codex",
		models: []protocol.ModelInfo{
			{AgentID: "codex", ID: "test-model-alpha", DisplayName: "Test-Model-Alpha", SupportedEfforts: []string{"low", "medium", "high", "xhigh", "max", "ultra"}, SupportedServiceTiers: []string{"UltraFast"}},
			{AgentID: "codex", ID: "test-model-beta", DisplayName: "Test-Model-Beta", SupportedEfforts: []string{"low", "medium", "high"}},
		},
	}
	agy := stubDriver{
		id: "agy",
		models: []protocol.ModelInfo{
			{AgentID: "agy", ID: "test-composite-high", DisplayName: "Test Composite (High)", SupportedEfforts: []string{"high"}},
			{AgentID: "agy", ID: "test-composite-low", DisplayName: "Test Composite (Low)", SupportedEfforts: []string{"low"}},
		},
	}

	res := NewResolver(driver.NewRegistry(codex, agy), config.DefaultConfig())
	ctx := context.Background()

	// Human natural language "Test Model Alpha High" -> test-model-alpha + high
	got, err := res.Resolve(ctx, "codex", "Test Model Alpha High", "", false)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.ModelID != "test-model-alpha" || got.Effort != "high" {
		t.Fatalf("got %+v, want test-model-alpha/high", got)
	}
	if !slices.Equal(got.SupportedServiceTiers, []string{"UltraFast"}) {
		t.Fatalf("resolved model lost service tiers: %+v", got)
	}

	// Agy composite display name "Test Composite High" -> test-composite-high
	gotAgy, err := res.Resolve(ctx, "agy", "Test Composite High", "", false)
	if err != nil {
		t.Fatalf("unexpected agy error: %v", err)
	}
	if gotAgy.ModelID != "test-composite-high" || gotAgy.Effort != "high" {
		t.Fatalf("got %+v, want test-composite-high/high", gotAgy)
	}

	for q, want := range map[string]string{"Test Model Alpha extra high": "xhigh", "Alpha (High)": "high"} {
		got, err := res.Resolve(ctx, "codex", q, "", false)
		if err != nil || got.ModelID != "test-model-alpha" || got.Effort != want {
			t.Fatalf("resolve %q: %+v err=%v", q, got, err)
		}
	}

	// Unsupported effort returns structured error
	_, err = res.Resolve(ctx, "codex", "test-model-beta", "ultra", false)
	var eb *protocol.ErrorBody
	if !errors.As(err, &eb) || eb.Code != "invalid_effort" || eb.Data["supported_efforts"] == nil {
		t.Fatalf("expected invalid_effort, got %v", err)
	}

	// Unknown model never guesses silently
	_, err = res.Resolve(ctx, "codex", "nonexistent-model-9000", "", false)
	if !errors.As(err, &eb) || eb.Code != "model_not_found" {
		t.Fatalf("expected model_not_found, got %v", err)
	}
	_, err = res.Resolve(ctx, "codex", "Test Model", "", false)
	if !errors.As(err, &eb) || eb.Code != "model_ambiguous" || len(eb.Data["candidates"].([]protocol.ModelInfo)) != 2 {
		t.Fatalf("expected ambiguous candidates, got %v", err)
	}
}

func TestModelEffortSuffixes(t *testing.T) {
	astra := protocol.ModelInfo{ID: "gpt-6.3-astra", SupportedEfforts: []string{"high", "xhigh", "persistent", "adaptive"}}
	maxModel := protocol.ModelInfo{ID: "gpt-5.1-codex-max", SupportedEfforts: []string{"low", "high", "xhigh"}}
	models := []protocol.ModelInfo{astra, maxModel, {ID: "gpt-5.1-codex", SupportedEfforts: []string{"high"}}, {ID: "gpt-6.3-astra-extra-high"}}
	for _, tc := range []struct{ query, effort, model, want string }{
		{"GPT-6.3 Astra persistent", "", astra.ID, "persistent"},
		{"GPT-6.3 Astra (PERSISTENT)", "persistent", astra.ID, "persistent"},
		{"Astra Adaptive", "", astra.ID, "adaptive"},
		{"Astra High", "", astra.ID, "high"},
		{"gpt-6.3-astra High", "", astra.ID, "high"},
		{"Codex Max", "extra high", maxModel.ID, "xhigh"},
		{"Codex Max extra high", "", maxModel.ID, "xhigh"},
		{"Codex Max extra high xhigh", "extra-high", maxModel.ID, "xhigh"},
		{"Codex Max High", "", maxModel.ID, "high"},
		{"GPT-5.1 Codex Max High", "high", maxModel.ID, "high"},
	} {
		got, err := ResolveModels(models, "codex", tc.query, tc.effort)
		if err != nil || got.ModelID != tc.model || got.Effort != tc.want {
			t.Errorf("%q effort=%q: got %+v, %v", tc.query, tc.effort, got, err)
		}
	}
	for _, tc := range []struct {
		query, effort, code string
		model               protocol.ModelInfo
		conflicts           []string
	}{
		{"Codex High", "", "model_ambiguous", protocol.ModelInfo{}, nil},
		{"gpt-5.1-codex-max max", "", "invalid_effort", protocol.ModelInfo{}, nil},
		{"gpt-5.1-codex persistent", "", "invalid_effort", protocol.ModelInfo{}, nil},
		{"GPT-6.3 Astra High persistent", "", "effort_conflict", astra, []string{"high", "persistent"}},
		{"GPT-6.3 Astra High", "persistent", "effort_conflict", astra, []string{"high", "persistent"}},
		{"GPT-6.3 Astra Low high", "adaptive", "effort_conflict", astra, []string{"low", "high", "adaptive"}},
		{"Codex Max extra high Persistent", "extra-high", "effort_conflict", maxModel, []string{"xhigh", "persistent"}},
		{"Codex Max High", "xhigh", "effort_conflict", maxModel, []string{"high", "xhigh"}},
		{"GPT-5.1 Codex Max High persistent", "", "effort_conflict", maxModel, []string{"high", "persistent"}},
	} {
		_, err := ResolveModels(models, "codex", tc.query, tc.effort)
		var body *protocol.ErrorBody
		if !errors.As(err, &body) || body.Code != tc.code || body.Message == "" || len(body.NextSteps) == 0 {
			t.Errorf("%q effort=%q: want %s, got %v", tc.query, tc.effort, tc.code, err)
		} else if tc.conflicts != nil && (body.Data["agent"] != "codex" || body.Data["query"] != tc.query || body.Data["model"] != tc.model.ID ||
			!slices.Equal(body.Data["conflicting_efforts"].([]string), tc.conflicts) ||
			!slices.Equal(body.Data["supported_efforts"].([]string), tc.model.SupportedEfforts)) {
			t.Errorf("%q effort=%q: unexpected conflict data: %+v", tc.query, tc.effort, body.Data)
		}
	}
	if base, _ := splitTrailingEfforts("high persistent", models, "codex"); base != "high" {
		t.Error("stripped the entire query")
	}
	if got, err := ResolveModels(nil, "claude", "Custom persistent", ""); err != nil || got.ModelID != "Custom persistent" || got.Effort != "" {
		t.Errorf("effort leaked across catalogs: %+v, %v", got, err)
	}
}

func TestCatalogCacheFallback(t *testing.T) {
	ctx := context.Background()
	d := &stubDriver{id: "codex", models: []protocol.ModelInfo{{ID: "cached"}}}
	r := NewResolver(driver.NewRegistry(d), config.DefaultConfig())
	_, _, _ = r.ListModels(ctx, d.id, false)
	d.models, d.err = nil, errors.New("offline")
	for _, refresh := range []bool{false, true} {
		models, warnings, err := r.ListModels(ctx, d.id, refresh)
		if err != nil || len(models) != 1 || models[0].ID != "cached" || (len(warnings) > 0) != refresh {
			t.Fatalf("refresh=%v: models=%v warnings=%v err=%v", refresh, models, warnings, err)
		}
	}

	// Partial pagination timeout on refresh must preserve the previously cached full catalog.
	state := filepath.Join(t.TempDir(), "hang-page2")
	bin := filepath.Join(t.TempDir(), "fake-codex")
	script := "#!/bin/sh\n" +
		`read -r init; echo '{"id":1,"result":{}}'` + "\n" +
		`read -r ready; read -r list` + "\n" +
		`echo '{"id":2,"result":{"data":[{"id":"first"}],"nextCursor":"p2"}}'` + "\n" +
		`read -r next` + "\n" +
		`if [ -f "` + state + `" ]; then sleep 10 & wait; fi` + "\n" +
		`echo '{"id":3,"result":{"data":[{"id":"later"}]}}'` + "\n"
	if err := os.WriteFile(bin, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	res := NewResolver(driver.NewRegistry(driver.CodexDriver{Binary: bin}), config.DefaultConfig())
	if models, warnings, err := res.ListModels(ctx, "codex", false); err != nil || len(warnings) != 0 || len(models) != 2 {
		t.Fatalf("initial paginated fetch: models=%+v warnings=%v err=%v", models, warnings, err)
	}
	if err := os.WriteFile(state, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	tctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	models, warnings, err := res.ListModels(tctx, "codex", true)
	if err != nil || len(models) != 2 || len(warnings) == 0 {
		t.Fatalf("refresh page2 timeout: models=%+v warnings=%v err=%v", models, warnings, err)
	}
	if got, err := res.Resolve(ctx, "codex", "later", "", false); err != nil || got.ModelID != "later" {
		t.Fatalf("cached second-page model lost after partial timeout: %+v, %v", got, err)
	}
}

func TestCursorModelResolution(t *testing.T) {
	models := []protocol.ModelInfo{
		{AgentID: "cursor", ID: "auto", DisplayName: "Auto"},
		{AgentID: "cursor", ID: "claude-opus-5-6-medium", DisplayName: "Claude Opus 5.6 Medium", SupportedEfforts: []string{"medium"}},
		{AgentID: "cursor", ID: "claude-opus-5-6-high", DisplayName: "Claude Opus 5.6 High", SupportedEfforts: []string{"high"}},
		{AgentID: "cursor", ID: "claude-opus-5-5-high-fast", DisplayName: "Claude Opus 5.5 1M High Fast", SupportedEfforts: []string{"high"}},
		{AgentID: "cursor", ID: "gpt-5.3-codex", DisplayName: "Codex 5.3"},
		{AgentID: "cursor", ID: "gpt-5.3-codex-high", DisplayName: "Codex 5.3 High", SupportedEfforts: []string{"high"}},
		{AgentID: "cursor", ID: "gpt-5.3-codex-xhigh", DisplayName: "Codex 5.3 Extra High", SupportedEfforts: []string{"xhigh"}},
		{AgentID: "cursor", ID: "gpt-5.3-codex-fast", DisplayName: "Codex 5.3 Fast"},
		{AgentID: "cursor", ID: "gpt-5.3-codex-high-fast", DisplayName: "Codex 5.3 High Fast", SupportedEfforts: []string{"high"}},
	}
	const parameterized = "claude-opus-4-8[context=1m,effort=high]"
	for _, tc := range []struct{ query, effort, id, resolvedEffort string }{
		{"claude-opus-5-6-medium", "", "claude-opus-5-6-medium", "medium"},
		{"claude-opus-5-6-high", "high", "claude-opus-5-6-high", "high"},
		{"CLAUDE-OPUS-5-6-HIGH", "", "claude-opus-5-6-high", "high"},
		{"Claude Opus 5.6", "high", "claude-opus-5-6-high", "high"},
		{"Opus 5.6", "medium", "claude-opus-5-6-medium", "medium"},
		{"Claude Opus 5.5 Fast", "high", "claude-opus-5-5-high-fast", "high"},
		{"Codex 5.3", "high", "gpt-5.3-codex-high", "high"},
		{"Codex 5.3", "extra high", "gpt-5.3-codex-xhigh", "xhigh"},
		{"Codex 5.3 Fast", "high", "gpt-5.3-codex-high-fast", "high"},
		{parameterized, "", parameterized, "high"},
		{parameterized, "high", parameterized, "high"},
		{"claude-opus-4-8[context=1m]", "", "claude-opus-4-8[context=1m]", ""},
		{"claude-opus-4-8[context=1m]", "low", "claude-opus-4-8[context=1m,effort=low]", "low"},
		{"claude-opus-4-8[context=1m]", "extra high", "claude-opus-4-8[context=1m,effort=xhigh]", "xhigh"},
	} {
		for _, agent := range []string{"cursor", "Cursor"} {
			got, err := ResolveModels(models, agent, tc.query, tc.effort)
			if err != nil || got.AgentID != "cursor" || got.ModelID != tc.id || got.Effort != tc.resolvedEffort {
				t.Errorf("agent=%q %q effort %q: %+v, %v", agent, tc.query, tc.effort, got, err)
			}
		}
	}
	for _, tc := range []struct{ query, effort, code string }{
		{"claude-opuz-5-6-high", "", "model_not_found"},
		{"Claude Opus 5.5", "medium", "invalid_effort"},
		{"claude-opus-5-5-medium", "", "model_not_found"},
		{"claude-opus-5-5-high", "", "model_not_found"},
		{"claude-opus-5-5-high", "high", "model_not_found"},
		{"CLAUDE-OPUS-5-5-HIGH", "", "model_not_found"},
		{"Opus 6.5", "medium", "model_not_found"},
		{parameterized, "low", "invalid_effort"},
		{"claude-opus-4-8[effort=high,context=1m]", "low", "invalid_effort"},
		{"claude-opus-4-8[effort=low,effort=high]", "low", "invalid_effort"},
		{"claude-opus-4-8[context=1m]", "unknown", "invalid_effort"},
		{"claude-opus-4-8[context=1m]", "persistent", "invalid_effort"},
		{"auto", "low", "invalid_effort"},
		{"unknown[typo]", "", "model_not_found"},
		{"unknown[effort=]", "", "model_not_found"},
		{"claude-opus-5-6-medium", "high", "invalid_effort"},
		{"Claude Opus 5.6", "ultra", "invalid_effort"},
		{"claude-opus-5-5-high-fast", "low", "invalid_effort"},
		{"Claude Opus 5.6", "", "model_ambiguous"},
	} {
		for _, agent := range []string{"cursor", "Cursor"} {
			_, err := ResolveModels(models, agent, tc.query, tc.effort)
			var body *protocol.ErrorBody
			if !errors.As(err, &body) || body.Code != tc.code {
				t.Errorf("agent=%q %q effort %q: want %s, got %v", agent, tc.query, tc.effort, tc.code, err)
			}
		}
	}

	// Missing explicit effort-qualified Cursor IDs must return model_not_found
	// instead of silently substituting xhigh ("Extra High") or -fast variants.
	for _, omitted := range [][]string{
		{"gpt-5.3-codex-high", "gpt-5.3-codex-high-fast"},
		{"gpt-5.3-codex-high"},
	} {
		filtered := slices.DeleteFunc(slices.Clone(models), func(m protocol.ModelInfo) bool {
			return slices.Contains(omitted, m.ID)
		})
		for _, eff := range []string{"", "high"} {
			_, err := ResolveModels(filtered, "cursor", "gpt-5.3-codex-high", eff)
			var body *protocol.ErrorBody
			if !errors.As(err, &body) || body.Code != "model_not_found" {
				t.Errorf("omitted=%v effort=%q: want model_not_found, got %v", omitted, eff, err)
			}
		}
		for _, tc := range []struct{ effort, code string }{{"", "invalid_effort"}, {"xhigh", "effort_conflict"}} {
			got, err := ResolveModels(filtered, "cursor", "Codex 5.3 High", tc.effort)
			var body *protocol.ErrorBody
			if !errors.As(err, &body) || body.Code != tc.code {
				t.Errorf("omitted=%v effort=%q: want %s, got %+v, %v", omitted, tc.effort, tc.code, got, err)
			}
		}
	}
	if got, err := ResolveModels(nil, "cursor", "unlisted-medium", ""); err != nil || got.ModelID != "unlisted-medium" {
		t.Errorf("cursor without discovery: %+v, %v", got, err)
	}
	if got, err := ResolveModels([]protocol.ModelInfo{{ID: "opus"}}, "claude", "claude-opus-4-5", ""); err != nil || got.ModelID != "claude-opus-4-5" {
		t.Errorf("claude passthrough: %+v, %v", got, err)
	}
}

func TestCursorEffortWithoutDiscovery(t *testing.T) {
	res := NewResolver(driver.NewRegistry(stubDriver{id: "cursor"}), config.DefaultConfig())
	for _, agent := range []string{"cursor", "Cursor"} {
		for _, model := range []string{"", "unlisted", "unlisted-high"} {
			_, err := res.Resolve(context.Background(), agent, model, "low", false)
			var body *protocol.ErrorBody
			if !errors.As(err, &body) || body.Code != "invalid_effort" {
				t.Errorf("agent=%q %q effort low: want invalid_effort, got %v", agent, model, err)
			}
		}
		got, err := res.Resolve(context.Background(), agent, "unlisted-high-fast", "high", false)
		if err != nil || got.AgentID != "cursor" || got.ModelID != "unlisted-high-fast" || got.Effort != "high" {
			t.Errorf("agent=%q cursor without discovery: %+v, %v", agent, got, err)
		}
	}
}

func TestIncompleteProbePreservesCacheAndReturnsCatalogUnavailable(t *testing.T) {
	ctx := context.Background()

	// 1. Repeated cursor / truncated pagination on refresh must NOT overwrite previously cached complete catalog.
	modeFile := filepath.Join(t.TempDir(), "mode")
	bin := filepath.Join(t.TempDir(), "fake-codex")
	script := "#!/bin/sh\n" +
		`mode=$(cat "` + modeFile + `" 2>/dev/null || echo ok)` + "\n" +
		`read -r init; echo '{"id":1,"result":{}}'` + "\n" +
		`read -r ready; read -r req1` + "\n" +
		`case "$mode" in` + "\n" +
		`  ok)` + "\n" +
		`    echo '{"id":2,"result":{"data":[{"id":"good-a"}],"nextCursor":"p2"}}'` + "\n" +
		`    read -r req2` + "\n" +
		`    echo '{"id":3,"result":{"data":[{"id":"good-b"}]}}'` + "\n" +
		`    ;;` + "\n" +
		`  repeat)` + "\n" +
		`    echo '{"id":2,"result":{"data":[{"id":"partial-only"}],"nextCursor":"loop"}}'` + "\n" +
		`    read -r req2` + "\n" +
		`    echo '{"id":3,"result":{"data":[{"id":"partial-2"}],"nextCursor":"loop"}}'` + "\n" +
		`    ;;` + "\n" +
		`  scanerr)` + "\n" +
		`    echo '{"id":2,"result":{"data":[{"id":"partial-only"}],"nextCursor":"p2"}}'` + "\n" +
		`    read -r req2` + "\n" +
		`    head -c 4500000 /dev/zero | tr '\0' 'x'; echo` + "\n" +
		`    ;;` + "\n" +
		`esac` + "\n"
	if err := os.WriteFile(bin, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	res := NewResolver(driver.NewRegistry(driver.CodexDriver{Binary: bin}), config.DefaultConfig())
	models, warnings, err := res.ListModels(ctx, "codex", false)
	if err != nil || len(warnings) != 0 || len(models) != 2 {
		t.Fatalf("initial complete probe: models=%+v warnings=%v err=%v", models, warnings, err)
	}

	for _, badMode := range []string{"repeat", "scanerr"} {
		if err := os.WriteFile(modeFile, []byte(badMode), 0o600); err != nil {
			t.Fatal(err)
		}
		got, warns, lerr := res.ListModels(ctx, "codex", true)
		if lerr != nil || len(got) != 2 || len(warns) == 0 {
			t.Fatalf("mode=%s: expected cached complete catalog with warning, got models=%+v warnings=%v err=%v", badMode, got, warns, lerr)
		}
		if resolved, rerr := res.Resolve(ctx, "codex", "good-b", "", false); rerr != nil || resolved.ModelID != "good-b" {
			t.Fatalf("mode=%s: cached catalog was poisoned: %+v err=%v", badMode, resolved, rerr)
		}
		// Unknown model against a cached complete catalog still returns model_not_found.
		_, rerr := res.Resolve(ctx, "codex", "does-not-exist", "", false)
		var eb *protocol.ErrorBody
		if !errors.As(rerr, &eb) || eb.Code != "model_not_found" {
			t.Fatalf("mode=%s: expected model_not_found against healthy cache, got %v", badMode, rerr)
		}
	}

	// 2. Fresh resolver with no cache returns model_catalog_unavailable (not model_not_found) on failed/truncated probe.
	for _, badMode := range []string{"repeat", "scanerr"} {
		if err := os.WriteFile(modeFile, []byte(badMode), 0o600); err != nil {
			t.Fatal(err)
		}
		cold := NewResolver(driver.NewRegistry(driver.CodexDriver{Binary: bin}), config.DefaultConfig())
		_, rerr := cold.Resolve(ctx, "codex", "good-a", "", false)
		var eb *protocol.ErrorBody
		if !errors.As(rerr, &eb) || eb.Code != "model_catalog_unavailable" {
			t.Fatalf("cold mode=%s: expected model_catalog_unavailable, got %v", badMode, rerr)
		}
	}

	// 3. Empty-result driver (without error) must also not overwrite a good cache and must yield model_catalog_unavailable when cold.
	emptyDrv := &stubDriver{id: "agy", models: []protocol.ModelInfo{{AgentID: "agy", ID: "agy-1"}}}
	agyRes := NewResolver(driver.NewRegistry(emptyDrv), config.DefaultConfig())
	if _, _, err := agyRes.ListModels(ctx, "agy", false); err != nil {
		t.Fatal(err)
	}
	emptyDrv.models = nil
	if got, warns, err := agyRes.ListModels(ctx, "agy", true); err != nil || len(got) != 1 || got[0].ID != "agy-1" || len(warns) == 0 {
		t.Fatalf("expected empty refresh to preserve agy cache: models=%+v warnings=%v err=%v", got, warns, err)
	}
	coldAgy := NewResolver(driver.NewRegistry(&stubDriver{id: "agy"}), config.DefaultConfig())
	_, rerr := coldAgy.Resolve(ctx, "agy", "agy-1", "", false)
	var eb *protocol.ErrorBody
	if !errors.As(rerr, &eb) || eb.Code != "model_catalog_unavailable" {
		t.Fatalf("cold empty agy: expected model_catalog_unavailable, got %v", rerr)
	}
}
