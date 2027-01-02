package driver

import (
	"bufio"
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

func (AgyDriver) ID() string           { return "agy" }
func (d AgyDriver) BinaryName() string { return cmp.Or(d.Binary, d.ID()) }
func (AgyDriver) Capabilities() Capabilities {
	return Capabilities{
		WritableDirs:          true,
		CumulativeUsage:       true,
		StructuredFileChanges: true,
	}
}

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
	evName, _ := raw["event"].(string)
	switch evName {
	case "init":
		if cid, _ := raw["conversation_id"].(string); cid != "" {
			return []protocol.NormalizedEvent{{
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
					Kind:              protocol.EventSessionBound,
					ProviderSessionID: cid,
				})
			}
		}
		stepType, _ := su["step_type"].(string)
		state, _ := su["state"].(string)
		name, _ := su["tool_name"].(string)
		name = strings.TrimSpace(name)
		toolInfo, _ := su["tool_info"].(map[string]any)
		if name == "" && toolInfo != nil {
			if rawName, _ := toolInfo["name"].(string); strings.TrimSpace(rawName) != "" {
				name = strings.TrimSpace(rawName)
			}
		}
		switch stepType {
		case "", "user_input", "agent_response", "system_message":
			return events
		case "tool", "subagent":
			ev := protocol.NormalizedEvent{
				Kind:         protocol.EventToolCall,
				MessageScope: protocol.MessageScopeRoot,
			}
			if idx, ok := su["step_index"].(float64); ok && idx >= 0 && float64(int64(idx)) == idx {
				ev.ToolID = fmt.Sprintf("step:%d", int64(idx))
			}
			upperState := strings.ToUpper(state)
			switch upperState {
			case "ACTIVE":
				ev.ToolPhase = protocol.ToolPhaseStarted
				ev.Text = cmp.Or(name, stepType)
			case "DONE", "ERROR", "FAILED", "CANCELLED", "CANCELED", "SKIPPED":
				if stepType == "tool" && isAgyFileChangeTool(name) {
					path := extractAgyToolPath(toolInfo)
					switch {
					case upperState == "DONE" && path != "":
						ev.EditedPaths = []string{path}
					case upperState != "DONE" && path != "":
						ev.FailedEditedPaths = []string{path}
					default:
						ev.FileChangeFailed = true
					}
				}
				if ev.ToolID == "" && len(ev.EditedPaths) == 0 && len(ev.FailedEditedPaths) == 0 && !ev.FileChangeFailed {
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
					Kind: protocol.EventToolCall, Text: cmp.Or(name, stepType),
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
				Kind:              protocol.EventSessionBound,
				ProviderSessionID: cid,
			})
		}
		// Only the cumulative result counts; step updates carry per-step usage.
		if u := parseAgyUsage(res["usage"]); u != nil {
			events = append(events, protocol.NormalizedEvent{Kind: protocol.EventUsage, Usage: u})
		}
		status, _ := res["status"].(string)
		respText, _ := res["response"].(string)
		if status != "SUCCESS" {
			msg, fallback, terminal := agyResultError(res, status)
			events = append(events, protocol.NormalizedEvent{
				Kind:          protocol.EventError,
				Text:          msg,
				ErrorFallback: fallback,
				TerminalError: terminal,
			})
		} else if strings.TrimSpace(respText) != "" {
			events = append(events, protocol.NormalizedEvent{
				Kind:          protocol.EventMessage,
				MessagePhase:  protocol.MessagePhaseFinalAnswer,
				MessageScope:  protocol.MessageScopeRoot,
				Text:          respText,
				TurnCompleted: true,
			})
		} else if deniedErr := formatAgyDeniedActionsError(res["denied_actions"]); deniedErr != "" {
			events = append(events, protocol.NormalizedEvent{
				Kind:          protocol.EventError,
				Text:          deniedErr,
				TerminalError: true,
			})
		} else {
			events = append(events, protocol.NormalizedEvent{
				Kind:          protocol.EventTurnCompleted,
				MessageScope:  protocol.MessageScopeRoot,
				TurnCompleted: true,
			})
		}
		return events
	case "error":
		msg := cmp.Or(extractAgyErrorText(raw["error"]), extractAgyErrorText(raw["message"]))
		fallback := msg == ""
		if fallback {
			msg = string(line)
		}
		return []protocol.NormalizedEvent{{
			Kind:          protocol.EventError,
			Text:          msg,
			ErrorFallback: fallback,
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
	out, err := runBoundedProbeStdout(ctx, cmd, maxModelListProbeBytes)
	if err != nil {
		return nil, err
	}
	var models []protocol.ModelInfo
	sc := bufio.NewScanner(strings.NewReader(out))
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

// parseAgyUsage normalizes agy usage fields. In agy stream-json output,
// cache_read_tokens is reported separately from input_tokens, whereas
// output_tokens already includes thinking_tokens.
func parseAgyUsage(v any) *protocol.TokenUsage {
	m, _ := v.(map[string]any)
	tokens := func(key string) int64 {
		f, _ := m[key].(float64)
		return max(0, int64(f))
	}
	cached := tokens("cache_read_tokens")
	u := &protocol.TokenUsage{
		InputTokens:           tokens("input_tokens") + cached,
		CachedInputTokens:     cached,
		OutputTokens:          tokens("output_tokens"),
		ReasoningOutputTokens: tokens("thinking_tokens"),
	}
	if u.InputTokens == 0 && u.CachedInputTokens == 0 && u.OutputTokens == 0 {
		return nil
	}
	return u
}

func isAgyFileChangeTool(name string) bool {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "edit_file", "write_file", "write_to_file", "replace_file_content",
		"multi_replace_file_content", "sed_file", "notebook_edit":
		return true
	default:
		return false
	}
}

func extractAgyToolPath(toolInfo map[string]any) string {
	if toolInfo == nil {
		return ""
	}
	params, _ := toolInfo["parameters"].(map[string]any)
	if params == nil {
		return ""
	}
	for _, key := range []string{"Path", "path", "TargetFile", "target_file", "FilePath", "filePath", "file_path", "NotebookPath", "notebook_path"} {
		if p, _ := params[key].(string); strings.TrimSpace(p) != "" {
			return strings.TrimSpace(p)
		}
	}
	return ""
}

func extractAgyErrorText(root any) string {
	visits := 0
	return walkAgyErrorText(root, 0, &visits)
}

func walkAgyErrorText(v any, depth int, visits *int) string {
	switch x := v.(type) {
	case string:
		return strings.TrimSpace(x)
	case map[string]any:
		if depth >= 16 || *visits >= 64 {
			return ""
		}
		*visits++
		for _, key := range []string{"message", "error", "detail"} {
			if child, ok := x[key]; ok {
				if msg := walkAgyErrorText(child, depth+1, visits); msg != "" {
					return msg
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
	labels := make([]string, 0, len(items))
	seen := make(map[string]struct{}, len(items))
	for _, item := range items {
		var label string
		switch m := item.(type) {
		case map[string]any:
			action, _ := m["action"].(string)
			display, _ := m["display_name"].(string)
			action, display = strings.TrimSpace(action), strings.TrimSpace(display)
			if action != "" && display != "" && !strings.EqualFold(action, display) {
				label = fmt.Sprintf("%s (%s)", action, display)
			} else {
				label = cmp.Or(action, display)
			}
		case string:
			label = strings.TrimSpace(m)
		}
		if label != "" {
			if _, ok := seen[label]; !ok {
				seen[label] = struct{}{}
				labels = append(labels, label)
			}
		}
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
