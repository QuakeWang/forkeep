package catalog

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/QuakeWang/forkeep/internal/config"
	"github.com/QuakeWang/forkeep/internal/driver"
	"github.com/QuakeWang/forkeep/internal/protocol"
)

type stubDriver struct {
	id     string
	models []protocol.ModelInfo
	err    error
}

func (s stubDriver) ID() string                      { return s.id }
func (s stubDriver) BinaryName() string              { return s.id }
func (stubDriver) Capabilities() driver.Capabilities { return driver.Capabilities{} }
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
		if got, err := ResolveServiceTier(" Codex ", true, raw, []string{"UltraFast"}); err != nil || got != want {
			t.Errorf("tier %q: got %q, %v, want %q", raw, got, err, want)
		}
	}
	for _, tc := range []struct {
		agent        string
		supportsTier bool
		tier, code   string
	}{
		{"codex", true, "two words", "invalid_service_tier"},
		{"codex", true, "a\x00b", "invalid_service_tier"},
		{"claude", false, "fast", "unsupported_service_tier"},
		{"agy", false, "default", "unsupported_service_tier"},
		{"cursor", false, "ultrafast", "unsupported_service_tier"},
	} {
		_, err := ResolveServiceTier(tc.agent, tc.supportsTier, tc.tier, []string{tc.tier})
		var body *protocol.ErrorBody
		if !errors.As(err, &body) || body.Code != tc.code {
			t.Errorf("%s tier %q: got %v, want %s", tc.agent, tc.tier, err, tc.code)
		}
	}
	_, err := ResolveServiceTier("codex", true, "unknown", nil)
	var body *protocol.ErrorBody
	if !errors.As(err, &body) || body.Code != "invalid_service_tier" || !strings.Contains(strings.Join(body.NextSteps, " "), "--model") {
		t.Errorf("expected invalid_service_tier with --model hint, got %+v", body)
	}
	if err := ValidateFollowupServiceTier("codex", true, "  "); err != nil {
		t.Errorf("empty followup tier: %v", err)
	}
	for _, tc := range []struct {
		agent        string
		supportsTier bool
		tier, code   string
		wantRetry    bool
	}{
		{"codex", true, "fast", "unsupported_service_tier", true},
		{"claude", false, "two words", "invalid_service_tier", false},
		{"claude", false, "fast", "unsupported_service_tier", false},
	} {
		err := ValidateFollowupServiceTier(tc.agent, tc.supportsTier, tc.tier)
		var eb *protocol.ErrorBody
		if !errors.As(err, &eb) || eb.Code != tc.code || strings.Contains(strings.Join(eb.NextSteps, "\n"), "forkeep retry") != tc.wantRetry {
			t.Errorf("followup %s/%t %q: got %+v, want %s (retry=%t)", tc.agent, tc.supportsTier, tc.tier, err, tc.code, tc.wantRetry)
		}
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

	for _, tc := range []struct {
		agent, query, model, effort string
		tiers                       []string
	}{
		{"codex", "Test Model Alpha High", "test-model-alpha", "high", []string{"UltraFast"}},
		{"codex", "Test Model Alpha extra high", "test-model-alpha", "xhigh", []string{"UltraFast"}},
		{"codex", "Alpha (High)", "test-model-alpha", "high", []string{"UltraFast"}},
		{"agy", "Test Composite High", "test-composite-high", "high", nil},
	} {
		got, err := res.Resolve(ctx, tc.agent, tc.query, "", false)
		if err != nil || got.ModelID != tc.model || got.Effort != tc.effort || !slices.Equal(got.SupportedServiceTiers, tc.tiers) {
			t.Fatalf("%s %q: got %+v err=%v", tc.agent, tc.query, got, err)
		}
	}

	for _, tc := range []struct {
		query, effort, code string
	}{
		{"test-model-beta", "ultra", "invalid_effort"},
		{"nonexistent-model-9000", "", "model_not_found"},
		{"Test Model", "", "model_ambiguous"},
	} {
		_, err := res.Resolve(ctx, "codex", tc.query, tc.effort, false)
		var eb *protocol.ErrorBody
		if !errors.As(err, &eb) || eb.Code != tc.code {
			t.Fatalf("%q/%q: expected %s, got %v", tc.query, tc.effort, tc.code, err)
		}
		if tc.code == "invalid_effort" && eb.Data["supported_efforts"] == nil {
			t.Fatalf("missing supported_efforts: %+v", eb)
		}
		if tc.code == "model_ambiguous" && len(eb.Data["candidates"].([]protocol.ModelInfo)) != 2 {
			t.Fatalf("expected 2 candidates: %+v", eb)
		}
	}
}

func TestModelVersionAndTokenMatching(t *testing.T) {
	gemini := protocol.ModelInfo{ID: "gemini-2.5-pro-03-25"}
	datedNamed := protocol.ModelInfo{ID: "gpt-5.4-20260301", DisplayName: "GPT-5.4", SupportedEfforts: []string{"low", "high"}}
	for _, tc := range []struct {
		agent, query, wantID, wantEffort string
		models                           []protocol.ModelInfo
	}{
		{"codex", "GPT 5.4 High", datedNamed.ID, "high", []protocol.ModelInfo{datedNamed}},
		{"codex", "gpt-5.4", "gpt-5.4-20260301", "", []protocol.ModelInfo{{ID: "gpt-5.4-20260301", DisplayName: "gpt-5.4-20260301"}}},
		{"codex", "gpt-5.4", "gpt-5.4-2026-03-01", "", []protocol.ModelInfo{{ID: "gpt-5.4-2026-03-01", DisplayName: "gpt-5.4-2026-03-01"}}},
		{"agy", "2.5 pro 03 25", gemini.ID, "", []protocol.ModelInfo{gemini}},
	} {
		got, err := ResolveModels(tc.models, tc.agent, tc.query, "")
		if err != nil || got.ModelID != tc.wantID || got.Effort != tc.wantEffort {
			t.Errorf("%s %q: got %+v, %v", tc.agent, tc.query, got, err)
		}
	}

	mini := protocol.ModelInfo{ID: "gpt-5.4-mini", DisplayName: "gpt-5.4-mini"}
	for _, tc := range []struct {
		agent, query, wantCode string
		models                 []protocol.ModelInfo
	}{
		{"codex", "gpt-5.4", "model_ambiguous", []protocol.ModelInfo{{ID: "gpt-5.4-20260301", DisplayName: "gpt-5.4-20260301"}, mini}},
		{"codex", "gpt-5.4", "model_ambiguous", []protocol.ModelInfo{{ID: "gpt-5.4-2026-03-01", DisplayName: "gpt-5.4-2026-03-01"}, mini}},
		{"codex", "gpt-5.5", "model_not_found", []protocol.ModelInfo{{ID: "gpt-5.6", DisplayName: "GPT-5.6"}}},
		{"codex", "gpt-5", "model_not_found", []protocol.ModelInfo{{ID: "gpt-5.3-codex"}}},
		{"agy", "gemini-4.4-pro", "model_not_found", []protocol.ModelInfo{{ID: "gemini-4.5-pro"}}},
		{"agy", "gemini-2.5-pro-03-03", "model_not_found", []protocol.ModelInfo{gemini}},
		{"agy", "gemini-2.5-pro-25-03", "model_not_found", []protocol.ModelInfo{gemini}},
		{"agy", "gemini-03-25-pro-2.5", "model_not_found", []protocol.ModelInfo{gemini}},
		{"agy", "gemini-pro-pro", "model_not_found", []protocol.ModelInfo{gemini}},
		{"codex", "GPT 5.5", "model_not_found", []protocol.ModelInfo{{ID: "gpt-5.6-codex-high", DisplayName: "Codex 5.5 High"}}},
	} {
		got, err := ResolveModels(tc.models, tc.agent, tc.query, "")
		var body *protocol.ErrorBody
		if !errors.As(err, &body) || body.Code != tc.wantCode {
			t.Errorf("%s %q: want %s, got %+v, %v", tc.agent, tc.query, tc.wantCode, got, err)
		}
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
		{"GPT-6.3 Astra Low high", "adaptive", "effort_conflict", astra, []string{"low", "high", "adaptive"}},
		{"Codex Max extra high Persistent", "extra-high", "effort_conflict", maxModel, []string{"xhigh", "persistent"}},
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
	if base, _ := splitTrailingEfforts("high persistent", models); base != "high" {
		t.Error("stripped the entire query")
	}
	if got, err := ResolveModels(nil, "claude", "Custom persistent", ""); err != nil || got.ModelID != "Custom persistent" || got.Effort != "" {
		t.Errorf("effort leaked across catalogs: %+v, %v", got, err)
	}
}

func TestCatalogCacheAndUnavailable(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"refresh_error", errors.New("offline")},
		{"refresh_empty", nil},
	} {
		// Failed or empty refresh preserves the previously cached catalog and emits a warning.
		d := &stubDriver{id: "codex", models: []protocol.ModelInfo{{AgentID: "codex", ID: "good-a"}, {AgentID: "codex", ID: "good-b"}}}
		r := NewResolver(driver.NewRegistry(d), config.DefaultConfig())
		if models, warns, err := r.ListModels(ctx, d.id, false); err != nil || len(warns) != 0 || len(models) != 2 {
			t.Fatalf("%s initial: models=%+v warns=%v err=%v", tc.name, models, warns, err)
		}
		d.models, d.err = nil, tc.err
		for _, refresh := range []bool{false, true} {
			models, warns, err := r.ListModels(ctx, d.id, refresh)
			if err != nil || len(models) != 2 || (len(warns) > 0) != refresh {
				t.Fatalf("%s refresh=%v: models=%v warns=%v err=%v", tc.name, refresh, models, warns, err)
			}
		}
		if got, err := r.Resolve(ctx, d.id, "good-b", "", false); err != nil || got.ModelID != "good-b" {
			t.Fatalf("%s cached model lost: %+v err=%v", tc.name, got, err)
		}
		var eb *protocol.ErrorBody
		if _, err := r.Resolve(ctx, d.id, "missing", "", false); !errors.As(err, &eb) || eb.Code != "model_not_found" {
			t.Fatalf("%s unknown against cache: got %v", tc.name, err)
		}

		// Cold resolver with no cache returns model_catalog_unavailable.
		cold := NewResolver(driver.NewRegistry(&stubDriver{id: "codex", err: tc.err}), config.DefaultConfig())
		if _, err := cold.Resolve(ctx, "codex", "good-a", "", false); !errors.As(err, &eb) || eb.Code != "model_catalog_unavailable" {
			t.Fatalf("%s cold: want model_catalog_unavailable, got %v", tc.name, err)
		}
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
	for _, tc := range []struct{ agent, query, effort, id, resolvedEffort string }{
		{"cursor", "claude-opus-5-6-medium", "", "claude-opus-5-6-medium", "medium"},
		{"Cursor", "CLAUDE-OPUS-5-6-HIGH", "high", "claude-opus-5-6-high", "high"},
		{"cursor", "Claude Opus 5.6", "high", "claude-opus-5-6-high", "high"},
		{"cursor", "Opus 5.6", "medium", "claude-opus-5-6-medium", "medium"},
		{"cursor", "Claude Opus 5.5 Fast", "high", "claude-opus-5-5-high-fast", "high"},
		{"cursor", "Codex 5.3", "high", "gpt-5.3-codex-high", "high"},
		{"cursor", "Codex 5.3", "extra high", "gpt-5.3-codex-xhigh", "xhigh"},
		{"cursor", "Codex 5.3 Fast", "high", "gpt-5.3-codex-high-fast", "high"},
		{"cursor", parameterized, "", parameterized, "high"},
		{"cursor", parameterized, "high", parameterized, "high"},
		{"cursor", "claude-opus-4-8[context=1m]", "", "claude-opus-4-8[context=1m]", ""},
		{"Cursor", "claude-opus-4-8[context=1m]", "low", "claude-opus-4-8[context=1m,effort=low]", "low"},
		{"cursor", "claude-opus-4-8[context=1m]", "extra high", "claude-opus-4-8[context=1m,effort=xhigh]", "xhigh"},
	} {
		got, err := ResolveModels(models, tc.agent, tc.query, tc.effort)
		if err != nil || got.AgentID != "cursor" || got.ModelID != tc.id || got.Effort != tc.resolvedEffort {
			t.Errorf("%q %q effort %q: %+v, %v", tc.agent, tc.query, tc.effort, got, err)
		}
	}
	for _, tc := range []struct{ query, effort, code string }{
		{"claude-opuz-5-6-high", "", "model_not_found"},
		{"Claude Opus 5.5", "medium", "invalid_effort"},
		{"claude-opus-5-5-high", "", "model_not_found"},
		{"Opus 6.5", "medium", "model_not_found"},
		{parameterized, "low", "invalid_effort"},
		{"claude-opus-4-8[effort=low,effort=high]", "low", "invalid_effort"},
		{"claude-opus-4-8[context=1m]", "unknown", "invalid_effort"},
		{"auto", "low", "invalid_effort"},
		{"unknown[typo]", "", "model_not_found"},
		{"claude-opus-5-6-medium", "high", "invalid_effort"},
		{"Claude Opus 5.6", "ultra", "invalid_effort"},
		{"claude-opus-5-5-high-fast", "low", "invalid_effort"},
		{"Claude Opus 5.6", "", "model_ambiguous"},
	} {
		_, err := ResolveModels(models, "cursor", tc.query, tc.effort)
		var body *protocol.ErrorBody
		if !errors.As(err, &body) || body.Code != tc.code {
			t.Errorf("%q effort %q: want %s, got %v", tc.query, tc.effort, tc.code, err)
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

	// Without discovery: explicit effort must match ID suffix; claude passes through.
	res := NewResolver(driver.NewRegistry(stubDriver{id: "cursor"}), config.DefaultConfig())
	for _, model := range []string{"", "unlisted", "unlisted-high"} {
		var body *protocol.ErrorBody
		if _, err := res.Resolve(context.Background(), "Cursor", model, "low", false); !errors.As(err, &body) || body.Code != "invalid_effort" {
			t.Errorf("without discovery %q effort low: want invalid_effort, got %v", model, err)
		}
	}
	if got, err := res.Resolve(context.Background(), "Cursor", "unlisted-high-fast", "high", false); err != nil || got.AgentID != "cursor" || got.ModelID != "unlisted-high-fast" || got.Effort != "high" {
		t.Errorf("cursor without discovery: %+v, %v", got, err)
	}
	if got, err := ResolveModels([]protocol.ModelInfo{{ID: "opus"}}, "claude", "claude-opus-4-5", ""); err != nil || got.ModelID != "claude-opus-4-5" {
		t.Errorf("claude passthrough: %+v, %v", got, err)
	}
}
