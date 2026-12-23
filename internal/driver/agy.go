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

func (AgyDriver) ID() string                 { return "agy" }
func (d AgyDriver) BinaryName() string       { return cmp.Or(d.Binary, d.ID()) }
func (AgyDriver) SupportsWritableDirs() bool { return true }

func (d AgyDriver) ProbeHealth(ctx context.Context) protocol.HealthReport {
	return probeBinaryVersion(ctx, d.ID(), d.BinaryName())
}

func (d AgyDriver) ResumeHint(sessionID, workDir string) string {
	return formatResumeHint(workDir, d.BinaryName(), "-r", sessionID)
}

const (
	agyReadonlySettings       = `{"toolPermission":"request-review","permissions":{"allow":["read_file(*)"],"deny":["write_file(*)"]}}`
	agyWorkspaceWriteSettings = `{"toolPermission":"proceed-in-sandbox"}`
)

func (d AgyDriver) BuildCommand(spec LaunchSpec) (CommandSpec, error) {
	// agy -p takes the prompt directly via argv (no shell interpolation via os/exec).
	args := []string{"-p", spec.Prompt, "--output-format", "stream-json"}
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
	return CommandSpec{Binary: d.BinaryName(), Args: args}, nil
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
		if stepType != "" && stepType != "user_input" && stepType != "agent_response" {
			state, _ := su["state"].(string)
			if state == "ACTIVE" {
				label := stepType
				if tn, _ := su["tool_name"].(string); tn != "" {
					label = tn
				}
				events = append(events, protocol.NormalizedEvent{
					Timestamp: now,
					Kind:      protocol.EventToolCall,
					Text:      label,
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
		status, _ := res["status"].(string)
		respText, _ := res["response"].(string)
		if strings.EqualFold(status, "ERROR") || strings.EqualFold(status, "FAILED") {
			errText := respText
			if strings.TrimSpace(errText) == "" {
				errText, _ = res["error"].(string)
			}
			if strings.TrimSpace(errText) == "" {
				errText = formatAgyDeniedActionsError(res["denied_actions"])
			}
			events = append(events, protocol.NormalizedEvent{
				Timestamp: now,
				Kind:      protocol.EventError,
				Text:      errText,
				Raw:       append([]byte(nil), line...),
			})
		} else if strings.TrimSpace(respText) != "" {
			events = append(events, protocol.NormalizedEvent{
				Timestamp:     now,
				Kind:          protocol.EventMessage,
				Text:          respText,
				TurnCompleted: true,
				Raw:           append([]byte(nil), line...),
			})
		} else if deniedErr := formatAgyDeniedActionsError(res["denied_actions"]); deniedErr != "" {
			events = append(events, protocol.NormalizedEvent{
				Timestamp: now,
				Kind:      protocol.EventError,
				Text:      deniedErr,
				Raw:       append([]byte(nil), line...),
			})
		} else {
			events = append(events, protocol.NormalizedEvent{
				Timestamp:     now,
				Kind:          protocol.EventTurnCompleted,
				TurnCompleted: true,
			})
		}
		return events
	case "error":
		msg, _ := raw["message"].(string)
		if msg == "" {
			msg = string(line)
		}
		return []protocol.NormalizedEvent{{
			Timestamp: now,
			Kind:      protocol.EventError,
			Text:      msg,
			Raw:       append([]byte(nil), line...),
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
	return models, nil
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
		return "agy headless permission denied (unknown action)"
	}
	return fmt.Sprintf("agy headless permission denied: %s", strings.Join(labels, ", "))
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
