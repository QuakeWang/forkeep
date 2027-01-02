package catalog

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/QuakeWang/forkeep/internal/config"
	"github.com/QuakeWang/forkeep/internal/driver"
	"github.com/QuakeWang/forkeep/internal/protocol"
)

var knownEfforts = map[string]string{
	"minimal":    "minimal",
	"low":        "low",
	"medium":     "medium",
	"med":        "medium",
	"high":       "high",
	"xhigh":      "xhigh",
	"extrahigh":  "xhigh",
	"extra-high": "xhigh",
	"extra high": "xhigh",
	"max":        "max",
	"ultra":      "ultra",
}

type cachedCatalog struct {
	models    []protocol.ModelInfo
	fetchedAt time.Time
}

type Resolver struct {
	registry *driver.Registry
	ttl      time.Duration
	mu       sync.Mutex
	cache    map[string]cachedCatalog
}

func NewResolver(reg *driver.Registry, cfg config.Config) *Resolver {
	return &Resolver{registry: reg, ttl: time.Duration(cfg.ModelCacheTTLSec) * time.Second, cache: make(map[string]cachedCatalog)}
}

func (r *Resolver) ListModels(ctx context.Context, agentID string, refresh bool) ([]protocol.ModelInfo, []string, error) {
	var drivers []driver.Driver
	if agentID != "" {
		d, ok := r.registry.Get(agentID)
		if !ok {
			return nil, nil, &protocol.ErrorBody{
				Code:      "unknown_agent",
				Message:   fmt.Sprintf("Unknown agent %q.", agentID),
				NextSteps: []string{"Use one of: " + strings.Join(r.registry.IDs(), ", ")},
			}
		}
		drivers = []driver.Driver{d}
	} else {
		drivers = r.registry.All()
	}

	var all []protocol.ModelInfo
	var warnings []string
	for _, d := range drivers {
		r.mu.Lock()
		cached := r.cache[d.ID()]
		r.mu.Unlock()
		if !refresh && len(cached.models) > 0 && time.Since(cached.fetchedAt) < r.ttl {
			all = append(all, cached.models...)
			continue
		}
		models, err := d.ListModels(ctx)
		if err == nil && len(models) == 0 {
			err = errors.New("returned no models")
		}
		if err != nil {
			if len(cached.models) > 0 {
				all = append(all, cached.models...)
				warnings = append(warnings, fmt.Sprintf("%s live model refresh failed (%v); using cached catalog", d.ID(), err))
			} else {
				warnings = append(warnings, fmt.Sprintf("%s model discovery unavailable: %v", d.ID(), err))
			}
			continue
		}
		r.mu.Lock()
		r.cache[d.ID()] = cachedCatalog{models: models, fetchedAt: time.Now()}
		r.mu.Unlock()
		all = append(all, models...)
	}
	return all, warnings, nil
}

func ResolveDiscovered(models []protocol.ModelInfo, warnings []string, agentID, rawModel, rawEffort string) (protocol.ResolvedModelInfo, error) {
	agentID = normalizeAgentID(agentID)
	if len(models) == 0 && len(warnings) > 0 && agentID != "claude" && agentID != "cursor" {
		detail := strings.Join(warnings, "; ")
		return protocol.ResolvedModelInfo{}, &protocol.ErrorBody{
			Code:    "model_catalog_unavailable",
			Message: fmt.Sprintf("Model catalog for %s is unavailable (%s); cannot validate model %q.", agentID, detail, rawModel),
			Data: map[string]any{
				"agent":    agentID,
				"query":    rawModel,
				"warnings": warnings,
			},
			NextSteps: []string{
				fmt.Sprintf("Run `forkeep models --agent %s --refresh --json` or `forkeep doctor --json` to diagnose model discovery.", agentID),
				"Omit --model to use the provider default once the agent CLI is healthy.",
			},
		}
	}
	return ResolveModels(models, agentID, rawModel, rawEffort)
}

func (r *Resolver) Resolve(ctx context.Context, agentID, rawModel, rawEffort string, refresh bool) (protocol.ResolvedModelInfo, error) {
	agentID = normalizeAgentID(agentID)
	if strings.TrimSpace(rawModel) == "" {
		return validateEffort(agentID, protocol.ModelInfo{}, normalizeEffort(rawEffort))
	}
	models, warnings, err := r.ListModels(ctx, agentID, refresh)
	if err != nil {
		return protocol.ResolvedModelInfo{}, err
	}
	return ResolveDiscovered(models, warnings, agentID, rawModel, rawEffort)
}

// Cursor advertises composite model IDs, but accepts explicit overrides on unlisted base IDs.
var cursorParameterizedID = regexp.MustCompile(`^[\w.-]+\[[\w-]+=[\w.-]+(,[\w-]+=[\w.-]+)*\]$`)

func isCursorEffortID(query string) bool {
	return query != "" && strings.IndexFunc(query, unicode.IsSpace) < 0 && len(driver.CursorModelEfforts(query)) > 0
}

func ResolveModels(models []protocol.ModelInfo, agentID, rawModel, rawEffort string) (protocol.ResolvedModelInfo, error) {
	agentID = normalizeAgentID(agentID)
	query := strings.TrimSpace(rawModel)
	effort := normalizeEffort(rawEffort)
	if agentID == "cursor" && cursorParameterizedID.MatchString(query) {
		return resolveCursorParameters(query, effort)
	}
	if agentID == "cursor" && len(models) > 0 && isCursorEffortID(query) {
		for _, m := range models {
			if strings.EqualFold(m.ID, query) {
				return validateEffort(agentID, m, effort)
			}
		}
		return resolutionError(scoreCandidates(models, query, effort), agentID, rawModel, effort, false)
	}
	if agentID == "cursor" && effort != "" {
		if variant, ok := cursorVariant(models, query, effort); ok {
			return validateEffort(agentID, variant, effort)
		}
	}
	if m, ok := exactMatch(models, query); ok {
		return validateEffort(agentID, m, effort)
	}

	baseQuery, queryEfforts := splitTrailingEfforts(query, models)
	var distinct []string
	for _, level := range append(queryEfforts, effort) {
		if level != "" && !slices.Contains(distinct, level) {
			distinct = append(distinct, level)
		}
	}
	if len(distinct) > 1 {
		return protocol.ResolvedModelInfo{}, effortConflict(models, agentID, rawModel, baseQuery, distinct)
	}
	if len(distinct) == 1 {
		effort = distinct[0]
	}
	if effort != "" {
		if m, ok := exactMatch(models, baseQuery+" "+effort); ok {
			return validateEffort(agentID, m, effort)
		}
	}
	if m, ok := exactMatch(models, baseQuery); ok {
		return validateEffort(agentID, m, effort)
	}
	scored := scoreCandidates(models, baseQuery, effort)
	if m, ok := uniqueMatch(scored); ok {
		return validateEffort(agentID, m, effort)
	}

	// Claude lists aliases only. Cursor can validate ordinary IDs when discovery succeeds.
	if agentID == "claude" || (agentID == "cursor" && len(models) == 0) {
		m := protocol.ModelInfo{ID: baseQuery, DisplayName: baseQuery}
		if agentID == "cursor" {
			m.SupportedEfforts = driver.CursorModelEfforts(baseQuery)
		}
		return validateEffort(agentID, m, effort)
	}

	return resolutionError(scored, agentID, rawModel, effort, true)
}

func effortConflict(models []protocol.ModelInfo, agentID, rawModel, baseQuery string, efforts []string) *protocol.ErrorBody {
	data := map[string]any{"agent": agentID, "query": rawModel, "conflicting_efforts": efforts}
	m, ok := exactMatch(models, baseQuery)
	if !ok {
		m, ok = uniqueMatch(scoreCandidates(models, baseQuery, ""))
	}
	if ok {
		data["model"] = m.ID
		data["supported_efforts"] = m.SupportedEfforts
	}
	return &protocol.ErrorBody{
		Code:    "effort_conflict",
		Message: fmt.Sprintf("Conflicting efforts for %s model %q: %s.", agentID, rawModel, strings.Join(efforts, ", ")),
		Data:    data,
		NextSteps: []string{
			"Use an exact --model ID and specify a single supported --effort value.",
			fmt.Sprintf("Run `forkeep models --agent %s --json` to inspect supported efforts.", agentID),
		},
	}
}

func resolutionError(scored []scoredModel, agentID, rawModel, effort string, allowAmbiguous bool) (protocol.ResolvedModelInfo, error) {
	code := "model_not_found"
	msg := fmt.Sprintf("No %s model matched %q.", agentID, rawModel)
	if allowAmbiguous && len(scored) > 1 && scored[1].score >= 100 {
		code = "model_ambiguous"
		msg = fmt.Sprintf("Model query %q matched multiple %s models.", rawModel, agentID)
	}
	candidates := make([]protocol.ModelInfo, 0, 5)
	for _, candidate := range scored[:min(len(scored), 5)] {
		candidates = append(candidates, candidate.model)
	}
	hint := "--model <id>"
	if effort != "" {
		hint += " --effort " + effort
	}
	return protocol.ResolvedModelInfo{}, &protocol.ErrorBody{
		Code:    code,
		Message: msg,
		Data: map[string]any{
			"agent":      agentID,
			"query":      rawModel,
			"candidates": candidates,
		},
		NextSteps: []string{
			"Pick an exact model id from candidates and re-run with " + hint + ".",
			fmt.Sprintf("Or run `forkeep models --agent %s --refresh --json` to inspect all live models.", agentID),
		},
	}
}

func normalizeAgentID(raw string) string {
	return strings.ToLower(strings.TrimSpace(raw))
}

// ResolveServiceTier preserves explicit tier IDs, including "default". An empty tier leaves the choice to the provider.
func ResolveServiceTier(agentID string, supportsTier bool, rawTier string, supportedTiers []string) (string, error) {
	trimmed := strings.TrimSpace(rawTier)
	if trimmed == "" {
		return "", nil
	}
	if strings.ContainsFunc(trimmed, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) {
		return "", &protocol.ErrorBody{
			Code:      "invalid_service_tier",
			Message:   "Service tier cannot contain whitespace or control characters.",
			NextSteps: []string{"Pass a single tier ID or omit --service-tier."},
		}
	}
	agentID = normalizeAgentID(agentID)
	if !supportsTier {
		return "", &protocol.ErrorBody{
			Code:      "unsupported_service_tier",
			Message:   fmt.Sprintf("Agent %q does not support --service-tier.", agentID),
			NextSteps: []string{"Omit --service-tier or use an agent that supports service tiers."},
		}
	}
	builtins := []string{"default", "fast", "priority", "flex"}
	if tier := strings.ToLower(trimmed); slices.Contains(builtins, tier) {
		return tier, nil
	}
	idx := slices.IndexFunc(supportedTiers, func(id string) bool { return strings.EqualFold(strings.TrimSpace(id), trimmed) })
	if idx >= 0 {
		return strings.TrimSpace(supportedTiers[idx]), nil
	}
	steps := []string{
		"Choose a built-in tier (" + strings.Join(builtins, ", ") + ") or omit --service-tier.",
		fmt.Sprintf("Run `forkeep models --agent %s --refresh --json` to check for additional tiers supported by your model.", agentID),
	}
	if len(supportedTiers) == 0 {
		steps = append(steps, "For model-specific tiers, pass --model with a model that advertises the tier.")
	}
	return "", &protocol.ErrorBody{
		Code:      "invalid_service_tier",
		Message:   fmt.Sprintf("Unknown %s service tier %q.", agentID, rawTier),
		NextSteps: steps,
	}
}

// ValidateFollowupServiceTier rejects any --service-tier on a resumed session while preserving syntax and agent-support errors.
func ValidateFollowupServiceTier(agentID string, supportsTier bool, rawTier string) error {
	trimmed := strings.TrimSpace(rawTier)
	if trimmed == "" {
		return nil
	}
	if !supportsTier {
		_, err := ResolveServiceTier(agentID, false, trimmed, nil)
		return err
	}
	return &protocol.ErrorBody{
		Code:      "unsupported_service_tier",
		Message:   "Cannot set --service-tier when resuming an existing session.",
		NextSteps: []string{"Omit --service-tier to resume, or start a fresh session with `forkeep retry` or a new task."},
	}
}

// Cursor receives effort through --model, so the ID and the reported effort must agree.
func resolveCursorParameters(query, effort string) (protocol.ResolvedModelInfo, error) {
	id := strings.TrimSuffix(query, "]")
	_, params, _ := strings.Cut(id, "[")
	var embedded string
	for _, param := range strings.Split(params, ",") {
		key, value, _ := strings.Cut(param, "=")
		if !strings.EqualFold(key, "effort") {
			continue
		}
		if embedded != "" {
			return protocol.ResolvedModelInfo{}, &protocol.ErrorBody{
				Code:    "invalid_effort",
				Message: "Specify effort only once in the Cursor model ID.",
			}
		}
		embedded = normalizeEffort(value)
	}
	if embedded != "" {
		return validateEffort("cursor", protocol.ModelInfo{
			ID: query, DisplayName: query, SupportedEfforts: []string{embedded},
		}, effort)
	}
	if effort != "" {
		if _, ok := knownEfforts[effort]; !ok && effort != "none" {
			return protocol.ResolvedModelInfo{}, &protocol.ErrorBody{
				Code:    "invalid_effort",
				Message: fmt.Sprintf("Unknown Cursor effort %q.", effort),
			}
		}
		query = id + ",effort=" + effort + "]"
	}
	return protocol.ResolvedModelInfo{AgentID: "cursor", ModelID: query, DisplayName: query, Effort: effort}, nil
}

// Cursor may list both a base model and effort-specific IDs. Prefer the requested
// variant and report the available efforts if the family has no such variant.
func cursorVariant(models []protocol.ModelInfo, query, effort string) (protocol.ModelInfo, bool) {
	base := normalizeTokens(query)
	prefix, fast := strings.CutSuffix(base, " fast")
	var supported []string
	for _, m := range models {
		if len(m.SupportedEfforts) != 1 {
			continue
		}
		level := m.SupportedEfforts[0]
		variant := prefix + " " + level
		if fast {
			variant += " fast"
		}
		label := strings.ReplaceAll(normalizeTokens(m.DisplayName), "extra high", "xhigh")
		if normalizeTokens(m.ID) != variant && label != variant && label != base {
			continue
		}
		if level == effort {
			return m, true
		}
		supported = append(supported, level)
	}
	return protocol.ModelInfo{ID: query, SupportedEfforts: supported}, len(supported) > 0
}

func validateEffort(agentID string, m protocol.ModelInfo, effort string) (protocol.ResolvedModelInfo, error) {
	if agentID == "cursor" && effort != "" && len(m.SupportedEfforts) == 0 {
		return protocol.ResolvedModelInfo{}, &protocol.ErrorBody{
			Code:    "invalid_effort",
			Message: fmt.Sprintf("Cursor requires a model ID that specifies effort %q.", effort),
		}
	}
	if effort == "" && len(m.SupportedEfforts) == 1 {
		effort = m.SupportedEfforts[0]
	}
	if effort != "" && len(m.SupportedEfforts) > 0 {
		idx := slices.IndexFunc(m.SupportedEfforts, func(e string) bool { return strings.EqualFold(e, effort) })
		if idx < 0 {
			return protocol.ResolvedModelInfo{}, &protocol.ErrorBody{
				Code:    "invalid_effort",
				Message: fmt.Sprintf("Model %q (%s) does not support effort %q.", m.ID, agentID, effort),
				Data: map[string]any{
					"agent":             agentID,
					"model":             m.ID,
					"supported_efforts": m.SupportedEfforts,
				},
				NextSteps: []string{
					fmt.Sprintf("Re-run with --model %s and --effort set to one of: %s.", m.ID, strings.Join(m.SupportedEfforts, ", ")),
				},
			}
		}
		effort = m.SupportedEfforts[idx]
	}
	return protocol.ResolvedModelInfo{
		AgentID:               agentID,
		ModelID:               m.ID,
		DisplayName:           m.DisplayName,
		Effort:                effort,
		SupportedServiceTiers: m.SupportedServiceTiers,
	}, nil
}

func exactMatch(models []protocol.ModelInfo, q string) (protocol.ModelInfo, bool) {
	normQ := normalizeTokens(q)
	if normQ == "" {
		return protocol.ModelInfo{}, false
	}
	for _, m := range models {
		if strings.EqualFold(m.ID, q) || normalizeTokens(m.ID) == normQ || normalizeTokens(m.DisplayName) == normQ {
			return m, true
		}
	}
	return protocol.ModelInfo{}, false
}

type scoredModel struct {
	model protocol.ModelInfo
	score int
}

func uniqueMatch(scored []scoredModel) (protocol.ModelInfo, bool) {
	if len(scored) > 0 && scored[0].score >= 100 && (len(scored) == 1 || scored[0].score > scored[1].score) {
		return scored[0].model, true
	}
	return protocol.ModelInfo{}, false
}

func scoreCandidates(models []protocol.ModelInfo, baseQuery, effort string) []scoredModel {
	qTokens := strings.Fields(normalizeTokens(baseQuery))
	if len(qTokens) == 0 {
		return nil
	}
	qRuns := numericRuns(qTokens)
	var out []scoredModel
	for _, m := range models {
		score := max(scoreModelName(qTokens, qRuns, m.ID), scoreModelName(qTokens, qRuns, m.DisplayName))
		if score == 100 && effort != "" {
			id := strings.ReplaceAll(strings.ToLower(m.ID), "extra-high", "xhigh")
			if strings.HasSuffix(id, "-"+effort) {
				score += 20
			} else if slices.Contains(m.SupportedEfforts, effort) {
				score += 10
			}
		}
		out = append(out, scoredModel{model: m, score: score})
	}
	sort.SliceStable(out, func(i, j int) bool {
		return out[i].score > out[j].score
	})
	return out
}

func numericRuns(tokens []string) [][]string {
	var runs [][]string
	start := 0
	for i, token := range tokens {
		if strings.Trim(token, "0123456789") == "" {
			continue
		}
		if start < i {
			runs = append(runs, tokens[start:i])
		}
		start = i + 1
	}
	if start < len(tokens) {
		runs = append(runs, tokens[start:])
	}
	return runs
}

func scoreModelName(qTokens []string, qRuns [][]string, name string) int {
	tokens := strings.Fields(normalizeTokens(name))
	runs := numericRuns(tokens)
	limit := 100
	for _, qr := range qRuns {
		i := slices.IndexFunc(runs, func(nr []string) bool {
			// Allow a snapshot date after the version, but not another minor component.
			return slices.Equal(qr, nr) ||
				(len(nr) > len(qr) && len(nr[len(qr)]) >= 4 && slices.Equal(qr, nr[:len(qr)]))
		})
		if i < 0 {
			limit = 99 // Keep near misses as suggestions only.
			break
		}
		runs = runs[i+1:]
	}
	return min(limit, consumeMatchingTokens(qTokens, tokens)*100/len(qTokens))
}

func consumeMatchingTokens(query, tokens []string) int {
	matched := 0
	for _, token := range query {
		if i := slices.Index(tokens, token); i >= 0 {
			tokens[i] = ""
			matched++
		}
	}
	return matched
}

func matchesIntrinsicModelName(models []protocol.ModelInfo, candidate, trailingToken string) bool {
	if _, ok := exactMatch(models, candidate); ok {
		return true
	}
	m, ok := uniqueMatch(scoreCandidates(models, candidate, ""))
	suffix := strings.Fields(normalizeTokens(trailingToken))
	if !ok || len(m.SupportedEfforts) == 1 || len(suffix) == 0 {
		return false
	}
	query := strings.Fields(normalizeTokens(candidate))
	// A suffix like "Max" must belong to the same name as every other query token.
	for _, name := range []string{m.ID, m.DisplayName} {
		tokens := strings.Fields(strings.ReplaceAll(normalizeTokens(name), "extra high", "xhigh"))
		if len(tokens) < len(suffix) || !slices.Equal(tokens[len(tokens)-len(suffix):], suffix) {
			continue
		}
		if consumeMatchingTokens(query, tokens) == len(query) {
			return true
		}
	}
	return false
}

func splitTrailingEfforts(query string, models []protocol.ModelInfo) (string, []string) {
	fields := strings.Fields(query)
	if len(fields) < 2 {
		return query, nil
	}
	levels := maps.Clone(knownEfforts)
	for _, m := range models {
		for _, level := range m.SupportedEfforts {
			levels[strings.ToLower(level)] = normalizeEffort(level)
		}
	}
	var efforts []string
	for len(fields) > 1 {
		i := len(fields) - 1
		last := strings.ToLower(strings.Trim(fields[i], "()[]"))
		if i > 1 && strings.EqualFold(strings.Trim(fields[i-1]+" "+fields[i], "()[]"), "extra high") {
			last = "extra high"
			i--
		}
		level, ok := levels[last]
		if !ok || matchesIntrinsicModelName(models, query, last) {
			break
		}
		efforts = append(efforts, level)
		fields = fields[:i]
		query = strings.Join(fields, " ")
	}
	slices.Reverse(efforts)
	return query, efforts
}

func normalizeEffort(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	if eff, ok := knownEfforts[s]; ok {
		return eff
	}
	return s
}

func normalizeTokens(s string) string {
	var b strings.Builder
	lastSpace := true
	for _, r := range strings.ToLower(s) {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			b.WriteRune(r)
			lastSpace = false
		} else if !lastSpace {
			b.WriteByte(' ')
			lastSpace = true
		}
	}
	return strings.TrimSpace(b.String())
}
