package driver

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"strings"
	"time"

	"github.com/QuakeWang/forkeep/internal/protocol"
)

type AgyDriver struct {
	Binary string
}

const agyDisableAutoUpdateEnv = "AGY_CLI_DISABLE_AUTO_UPDATE=true"

func (AgyDriver) ID() string                 { return "agy" }
func (d AgyDriver) BinaryName() string       { return cmp.Or(d.Binary, d.ID()) }
func (AgyDriver) SupportsWritableDirs() bool { return true }

func (d AgyDriver) ProbeHealth(ctx context.Context) protocol.HealthReport {
	return probeBinaryVersion(ctx, d.ID(), d.BinaryName(), agyDisableAutoUpdateEnv)
}

func (d AgyDriver) ResumeHint(sessionID, workDir string) string {
	return formatResumeHint(workDir, d.BinaryName(), "-r", sessionID)
}

const (
	agyReadonlySettings       = `{"toolPermission":"request-review","permissions":{"allow":["read_file(*)"],"deny":["write_file(*)"]}}`
	agyWorkspaceWriteSettings = `{"toolPermission":"proceed-in-sandbox"}`
)

func (d AgyDriver) BuildCommand(spec LaunchSpec) (CommandSpec, error) {
	if spec.ServiceTier != "" {
		return CommandSpec{}, fmt.Errorf("%s does not support --service-tier", d.ID())
	}
	args := []string{"--print=", "--input-format=stream-json", "--output-format=stream-json"}
	if spec.ResumeSessionID != "" {
		args = append(args, "-r", spec.ResumeSessionID)
	}
	if spec.Model != "" {
		args = append(args, "--model", spec.Model)
	}
	if spec.Effort != "" && !modelIDCarriesEffort(spec.Model, spec.Effort) {
		args = append(args, "--effort", spec.Effort)
	}
	switch spec.Sandbox {
	case protocol.SandboxReadonly:
		args = append(args, "--mode", "plan", "--sandbox", "--settings", agyReadonlySettings)
	case protocol.SandboxWorkspaceWrite:
		args = append(args, "--mode", "accept-edits", "--sandbox", "--settings", agyWorkspaceWriteSettings)
		for _, dir := range spec.WritableDirs {
			args = append(args, "--add-dir", dir)
		}
	case protocol.SandboxFullAccess:
		args = append(args, "--dangerously-skip-permissions")
	default:
		return CommandSpec{}, fmt.Errorf("unsupported sandbox policy %q", spec.Sandbox)
	}
	var stdin strings.Builder
	enc := json.NewEncoder(&stdin)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(map[string]any{
		"event": "user",
		"message": map[string]any{
			"role":    "user",
			"content": []map[string]string{{"type": "text", "text": spec.Prompt}},
		},
	}); err != nil {
		return CommandSpec{}, err
	}
	return CommandSpec{Binary: d.BinaryName(), Args: args, Stdin: stdin.String(), Env: []string{agyDisableAutoUpdateEnv}}, nil
}

func (AgyDriver) ParseLine(line []byte) []protocol.NormalizedEvent {
	var raw map[string]any
	if err := json.Unmarshal(line, &raw); err != nil {
		return nil
	}
	now := time.Now().Unix()
	evName, _ := raw["event"].(string)
	switch evName {
	case "init":
		if cid, _ := raw["conversation_id"].(string); cid != "" {
			return []protocol.NormalizedEvent{{
				Timestamp:         now,
				Kind:              protocol.EventSessionBound,
				ProviderSessionID: cid,
				Raw:               append([]byte(nil), line...),
			}}
		}
	case "step_update":
		su, _ := raw["step_update"].(map[string]any)
		if su == nil {
			return nil
		}
		var events []protocol.NormalizedEvent
		if cid, _ := su["conversation_id"].(string); cid != "" {
			// Emit session binding idempotently if init was missed.
			if idx, ok := su["step_index"].(float64); ok && idx == 0 {
				events = append(events, protocol.NormalizedEvent{
					Timestamp:         now,
					Kind:              protocol.EventSessionBound,
					ProviderSessionID: cid,
				})
			}
		}
		stepType, _ := su["step_type"].(string)
		state, _ := su["state"].(string)
		name, _ := su["tool_name"].(string)
		switch stepType {
		case "", "user_input", "agent_response", "system_message":
			return events
		case "tool":
			ev := protocol.NormalizedEvent{Timestamp: now, Kind: protocol.EventToolCall}
			if idx, ok := su["step_index"].(float64); ok && idx >= 0 && float64(int64(idx)) == idx {
				ev.ToolID = fmt.Sprintf("step:%d", int64(idx))
			}
			switch strings.ToUpper(state) {
			case "ACTIVE":
				ev.ToolPhase = protocol.ToolPhaseStarted
				ev.Text = cmp.Or(name, "tool")
			case "DONE", "ERROR", "FAILED", "CANCELLED", "CANCELED", "SKIPPED":
				if ev.ToolID == "" {
					return events
				}
				ev.ToolPhase = protocol.ToolPhaseCompleted
			default:
				return events
			}
			events = append(events, ev)
		default:
			if state == "ACTIVE" {
				events = append(events, protocol.NormalizedEvent{
					Timestamp: now, Kind: protocol.EventToolCall, Text: cmp.Or(name, stepType),
				})
			}
		}
		return events
	case "result":
		res, _ := raw["result"].(map[string]any)
		if res == nil {
			return nil
		}
		var events []protocol.NormalizedEvent
		if cid, _ := res["conversation_id"].(string); cid != "" {
			events = append(events, protocol.NormalizedEvent{
				Timestamp:         now,
				Kind:              protocol.EventSessionBound,
				ProviderSessionID: cid,
			})
		}
		// Only the cumulative result counts. Step usage would be added again by the supervisor.
		if u := parseAgyUsage(res["usage"]); u != nil {
			events = append(events, protocol.NormalizedEvent{Timestamp: now, Kind: protocol.EventUsage, Usage: u})
		}
		status, _ := res["status"].(string)
		respText, _ := res["response"].(string)
		if status != "SUCCESS" {
			msg, fallback, terminal := agyResultError(res, status)
			events = append(events, protocol.NormalizedEvent{
				Timestamp:     now,
				Kind:          protocol.EventError,
				Text:          msg,
				ErrorFallback: fallback,
				TerminalError: terminal,
				Raw:           append([]byte(nil), line...),
			})
		} else if strings.TrimSpace(respText) != "" {
			events = append(events, protocol.NormalizedEvent{
				Timestamp:     now,
				Kind:          protocol.EventMessage,
				MessagePhase:  protocol.MessagePhaseFinalAnswer,
				MessageScope:  protocol.MessageScopeRoot,
				Text:          respText,
				TurnCompleted: true,
				Raw:           append([]byte(nil), line...),
			})
		} else if deniedErr := formatAgyDeniedActionsError(res["denied_actions"]); deniedErr != "" {
			events = append(events, protocol.NormalizedEvent{
				Timestamp:     now,
				Kind:          protocol.EventError,
				Text:          deniedErr,
				TerminalError: true,
				Raw:           append([]byte(nil), line...),
			})
		} else {
			events = append(events, protocol.NormalizedEvent{
				Timestamp:     now,
				Kind:          protocol.EventTurnCompleted,
				MessageScope:  protocol.MessageScopeRoot,
				TurnCompleted: true,
			})
		}
		return events
	case "error":
		msg := extractAgyErrorText(raw["error"])
		if msg == "" {
			msg = extractAgyErrorText(raw["message"])
		}
		fallback := msg == ""
		if fallback {
			msg = string(line)
		}
		return []protocol.NormalizedEvent{{
			Timestamp:     now,
			Kind:          protocol.EventError,
			Text:          msg,
			ErrorFallback: fallback,
			Raw:           append([]byte(nil), line...),
		}}
	}
	return nil
}

func (d AgyDriver) ListModels(ctx context.Context) ([]protocol.ModelInfo, error) {
	path, err := exec.LookPath(d.BinaryName())
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	cmd := probeCommand(ctx, path, "models")
	cmd.Env = append(cmd.Environ(), agyDisableAutoUpdateEnv)
	var out bytes.Buffer
	cmd.Stdout = &out
	if err := runProbeCommand(cmd); err != nil {
		return nil, err
	}
	var models []protocol.ModelInfo
	sc := bufio.NewScanner(&out)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(strings.ToLower(line), "fetching ") {
			continue
		}
		parts := strings.SplitN(line, "\t", 2)
		if len(parts) < 2 {
			continue
		}
		id := strings.TrimSpace(parts[0])
		label := strings.TrimSpace(parts[1])
		if id == "" {
			continue
		}
		models = append(models, protocol.ModelInfo{
			AgentID:          d.ID(),
			ID:               id,
			DisplayName:      label,
			SupportedEfforts: inferAgyEfforts(id),
		})
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("read %s models output: %w", d.BinaryName(), err)
	}
	if len(models) == 0 {
		return nil, fmt.Errorf("%s models returned no models", d.BinaryName())
	}
	return models, nil
}

func parseAgyUsage(v any) *protocol.TokenUsage {
	m, _ := v.(map[string]any)
	tokens := func(key string) int64 {
		f, _ := m[key].(float64)
		return max(0, int64(f))
	}
	cached := tokens("cache_read_tokens")
	u := &protocol.TokenUsage{
		InputTokens:       tokens("input_tokens") + cached,
		CachedInputTokens: cached,
		OutputTokens:      tokens("output_tokens"),
	}
	if u.InputTokens == 0 && u.CachedInputTokens == 0 && u.OutputTokens == 0 {
		return nil
	}
	return u
}

func extractAgyErrorText(root any) string {
	const maxDepth, maxVisits = 16, 64
	type node struct {
		value any
		depth int
	}
	stack := []node{{root, 0}}
	visits := 0
	for len(stack) > 0 {
		n := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		switch v := n.value.(type) {
		case string:
			if msg := strings.TrimSpace(v); msg != "" {
				return msg
			}
		case map[string]any:
			if n.depth >= maxDepth || visits >= maxVisits {
				continue
			}
			visits++
			// Push in reverse order so message takes priority over error and detail.
			for _, key := range []string{"detail", "error", "message"} {
				if child, ok := v[key]; ok {
					stack = append(stack, node{child, n.depth + 1})
				}
			}
		}
	}
	return ""
}

func agyResultError(res map[string]any, status string) (msg string, fallback, terminal bool) {
	deniedMsg := formatAgyDeniedActionsError(res["denied_actions"])
	for _, key := range []string{"error", "message"} {
		if msg := extractAgyErrorText(res[key]); msg != "" {
			if deniedMsg != "" && !strings.HasPrefix(msg, protocol.AgyPermissionDeniedPrefix) {
				msg = deniedMsg + ": " + msg
			}
			return msg, false, deniedMsg != ""
		}
	}
	if deniedMsg != "" {
		return deniedMsg, false, true
	}
	if msg := extractAgyErrorText(res["response"]); msg != "" {
		return msg, true, false
	}
	if status = strings.TrimSpace(status); status != "" {
		return fmt.Sprintf("agy reported status %s", status), true, false
	}
	return "agy reported an error", true, false
}

func formatAgyDeniedActionsError(v any) string {
	items, _ := v.([]any)
	if len(items) == 0 {
		return ""
	}
	seen := make(map[string]struct{}, len(items))
	labels := make([]string, 0, len(items))
	for _, item := range items {
		var label string
		switch m := item.(type) {
		case map[string]any:
			action, _ := m["action"].(string)
			display, _ := m["display_name"].(string)
			action = strings.TrimSpace(action)
			display = strings.TrimSpace(display)
			switch {
			case action != "" && display != "" && !strings.EqualFold(action, display):
				label = fmt.Sprintf("%s (%s)", action, display)
			case action != "":
				label = action
			case display != "":
				label = display
			}
		case string:
			label = strings.TrimSpace(m)
		}
		if label == "" {
			continue
		}
		if _, dup := seen[label]; dup {
			continue
		}
		seen[label] = struct{}{}
		labels = append(labels, label)
	}
	if len(labels) == 0 {
		return protocol.AgyPermissionDeniedPrefix + " (unknown action)"
	}
	return protocol.AgyPermissionDeniedPrefix + ": " + strings.Join(labels, ", ")
}

func modelIDCarriesEffort(modelID, effort string) bool {
	m := strings.ToLower(modelID)
	e := strings.ToLower(effort)
	return e != "" && strings.HasSuffix(m, "-"+e)
}

func inferAgyEfforts(modelID string) []string {
	m := strings.ToLower(modelID)
	for _, lvl := range []string{"xhigh", "high", "medium", "low", "max"} {
		if strings.HasSuffix(m, "-"+lvl) {
			return []string{lvl}
		}
	}
	return []string{"low", "medium", "high", "xhigh", "max"}
}
