package catalog

import (
	"context"
	"errors"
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

func TestModelAndEffortResolution(t *testing.T) {
	codex := stubDriver{
		id: "codex",
		models: []protocol.ModelInfo{
			{AgentID: "codex", ID: "test-model-alpha", DisplayName: "Test-Model-Alpha", SupportedEfforts: []string{"low", "medium", "high", "xhigh", "max", "ultra"}},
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
}
