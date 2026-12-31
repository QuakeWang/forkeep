package driver

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"regexp"
	"strings"
	"time"

	"github.com/QuakeWang/forkeep/internal/protocol"
)

type CursorDriver struct {
	Binary string
}

func (CursorDriver) ID() string           { return "cursor" }
func (d CursorDriver) BinaryName() string { return cmp.Or(d.Binary, "agent") }
func (CursorDriver) Capabilities() Capabilities {
	return Capabilities{WritableDirs: true}
}

func (d CursorDriver) ProbeHealth(ctx context.Context) protocol.HealthReport {
	return probeBinaryVersion(ctx, d.ID(), d.BinaryName())
}

func (d CursorDriver) ResumeHint(sessionID, workDir string) string {
	return formatResumeHint(workDir, d.BinaryName(), "--resume", sessionID)
}

func (d CursorDriver) BuildCommand(spec LaunchSpec) (CommandSpec, error) {
	if spec.ServiceTier != "" {
		return CommandSpec{}, fmt.Errorf("%s does not support --service-tier", d.ID())
	}
	args := []string{"-p", "--output-format", "stream-json"}
	if spec.WorkDir != "" {
		args = append(args, "--workspace", spec.WorkDir)
	}
	if spec.ResumeSessionID != "" {
		args = append(args, "--resume", spec.ResumeSessionID)
	}
	if spec.Model != "" {
		args = append(args, "--model", spec.Model)
	}
	switch spec.Sandbox {
	case protocol.SandboxReadonly:
		args = append(args, "--mode", "plan", "--trust")
	case protocol.SandboxWorkspaceWrite:
		args = append(args, "--trust", "--force", "--sandbox", "enabled")
		for _, dir := range spec.WritableDirs {
			args = append(args, "--add-dir", dir)
		}
	case protocol.SandboxFullAccess:
		args = append(args, "--trust", "--force", "--sandbox", "disabled")
	default:
		return CommandSpec{}, fmt.Errorf("unsupported sandbox policy %q", spec.Sandbox)
	}
	return CommandSpec{Binary: d.BinaryName(), Args: args, Stdin: spec.Prompt}, nil
}

func (CursorDriver) ParseLine(line []byte) []protocol.NormalizedEvent {
	var raw struct {
		Type      string
		Subtype   string
		SessionID string                     `json:"session_id"`
		CallID    string                     `json:"call_id"`
		Name      string                     `json:"name"`
		ToolCall  map[string]json.RawMessage `json:"tool_call"`
		IsError   bool                       `json:"is_error"`
		Result    string
		Error     json.RawMessage
		Message   string
		Usage     *struct {
			InputTokens     int64
			OutputTokens    int64
			CacheReadTokens int64
		}
	}
	if err := json.Unmarshal(line, &raw); err != nil {
		return nil
	}
	var events []protocol.NormalizedEvent
	if raw.SessionID != "" && (raw.Type == "system" || raw.Type == "result") {
		events = append(events, protocol.NormalizedEvent{
			Kind:              protocol.EventSessionBound,
			ProviderSessionID: raw.SessionID,
		})
	}
	switch raw.Type {
	case "tool_call":
		callID := strings.TrimSpace(raw.CallID)
		name := cursorToolCallName(raw.Name, raw.ToolCall)
		switch strings.ToLower(strings.TrimSpace(raw.Subtype)) {
		case "":
			if name != "" {
				events = append(events, protocol.NormalizedEvent{
					Kind:         protocol.EventToolCall,
					ToolID:       callID,
					MessageScope: protocol.MessageScopeRoot,
					Text:         name,
				})
			}
		case "started":
			if name != "" || callID != "" {
				events = append(events, protocol.NormalizedEvent{
					Kind:         protocol.EventToolCall,
					ToolID:       callID,
					ToolPhase:    protocol.ToolPhaseStarted,
					MessageScope: protocol.MessageScopeRoot,
					Text:         name,
				})
			}
		case "completed", "error", "failed", "cancelled", "canceled":
			if callID != "" {
				events = append(events, protocol.NormalizedEvent{
					Kind:         protocol.EventToolCall,
					ToolID:       callID,
					ToolPhase:    protocol.ToolPhaseCompleted,
					MessageScope: protocol.MessageScopeRoot,
				})
			}
		}
	case "result", "error":
		var ev protocol.NormalizedEvent
		if raw.Usage != nil {
			ev.Usage = &protocol.TokenUsage{
				InputTokens:       raw.Usage.InputTokens,
				OutputTokens:      raw.Usage.OutputTokens,
				CachedInputTokens: raw.Usage.CacheReadTokens,
			}
		}
		switch {
		case raw.Type == "error" || raw.IsError || raw.Subtype == "error":
			ev.Kind = protocol.EventError
			var detail string
			if len(raw.Error) > 0 && json.Unmarshal(raw.Error, &detail) != nil {
				var nested struct{ Message string }
				_ = json.Unmarshal(raw.Error, &nested)
				detail = nested.Message
			}
			ev.Text = cmp.Or(strings.TrimSpace(raw.Result), strings.TrimSpace(detail), raw.Message, string(line))
		case strings.TrimSpace(raw.Result) != "":
			ev.Kind = protocol.EventMessage
			ev.MessagePhase = protocol.MessagePhaseFinalAnswer
			ev.MessageScope = protocol.MessageScopeRoot
			ev.Text = raw.Result
			ev.TurnCompleted = true
		default:
			ev.Kind = protocol.EventTurnCompleted
			ev.MessageScope = protocol.MessageScopeRoot
			ev.TurnCompleted = true
		}
		events = append(events, ev)
	}
	return events
}

func cursorToolCallName(rawName string, toolCall map[string]json.RawMessage) string {
	bestKey := ""
	bestRank := 4
	for key, val := range toolCall {
		k := strings.TrimSpace(key)
		if k == "" {
			continue
		}
		// Prefer protobuf *ToolCall oneof variants over sibling metadata fields
		// such as "hookAdditionalContexts": [].
		rank := 3
		trimmedVal := bytes.TrimSpace(val)
		switch {
		case strings.HasSuffix(strings.ToLower(k), "toolcall"):
			rank = 1
		case len(trimmedVal) > 0 && trimmedVal[0] == '{':
			rank = 2
		}
		if rank < bestRank || (rank == bestRank && (bestKey == "" || k < bestKey)) {
			bestRank = rank
			bestKey = k
		}
	}
	return cmp.Or(bestKey, strings.TrimSpace(rawName))
}

var cursorANSI = regexp.MustCompile(`\x1b\[[0-?]*[ -/]*[@-~]`)
var cursorEffort = regexp.MustCompile(`(?i)-(extra-high|none|minimal|low|medium|high|xhigh|max|ultra)(?:-(?:fast|thinking))*$`)

// CursorModelEfforts also works for explicit model IDs when discovery is unavailable.
func CursorModelEfforts(id string) []string {
	if match := cursorEffort.FindStringSubmatch(id); match != nil {
		effort := strings.ToLower(match[1])
		if effort == "extra-high" {
			effort = "xhigh"
		}
		return []string{effort}
	}
	return nil
}

func (d CursorDriver) ListModels(ctx context.Context) ([]protocol.ModelInfo, error) {
	path, err := exec.LookPath(d.BinaryName())
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	cmd := probeCommand(ctx, path, "models")
	var out bytes.Buffer
	cmd.Stdout = &out
	if err := runProbeCommand(cmd); err != nil {
		return nil, err
	}

	var models []protocol.ModelInfo
	seen := make(map[string]bool)
	sc := bufio.NewScanner(&out)
	for sc.Scan() {
		line := strings.TrimSpace(cursorANSI.ReplaceAllString(sc.Text(), ""))
		if strings.HasPrefix(line, "Tip:") || strings.HasPrefix(line, "Loading...") || strings.HasPrefix(line, "Available models") {
			continue
		}
		id, label, ok := strings.Cut(line, " - ")
		id, label = strings.TrimSpace(id), strings.TrimSpace(label)
		if !ok || id == "" || strings.ContainsAny(id, " \t") || label == "" || seen[id] {
			continue
		}
		seen[id] = true
		models = append(models, protocol.ModelInfo{
			AgentID:          d.ID(),
			ID:               id,
			DisplayName:      strings.TrimSpace(strings.ReplaceAll(label, "(default)", "")),
			IsDefault:        strings.Contains(label, "(default)"),
			SupportedEfforts: CursorModelEfforts(id),
		})
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	if len(models) == 0 {
		return nil, fmt.Errorf("%s models returned no models", d.BinaryName())
	}
	return models, nil
}
