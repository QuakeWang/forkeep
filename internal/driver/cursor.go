package driver

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/QuakeWang/forkeep/internal/protocol"
)

type CursorDriver struct {
	Binary string
}

func (CursorDriver) ID() string           { return "cursor" }
func (d CursorDriver) BinaryName() string { return cmp.Or(d.Binary, "agent") }

func (d CursorDriver) ProbeHealth(ctx context.Context) protocol.HealthReport {
	return probeBinaryVersion(ctx, d.ID(), d.BinaryName())
}

func (d CursorDriver) ResumeHint(sessionID, workDir string) string {
	return formatResumeHint(workDir, d.BinaryName(), "-r", sessionID)
}

func (d CursorDriver) BuildCommand(spec LaunchSpec) (CommandSpec, error) {
	args := []string{"-p", "--output-format", "streaming-json"}
	if spec.WorkDir != "" {
		args = append(args, "--cwd", spec.WorkDir)
	}
	if spec.ResumeSessionID != "" {
		args = append(args, "-r", spec.ResumeSessionID)
	}
	if spec.Model != "" {
		args = append(args, "-m", spec.Model)
	}
	switch spec.Sandbox {
	case protocol.SandboxWorkspaceWrite, protocol.SandboxFullAccess:
		args = append(args, "--trust", "--force")
	case protocol.SandboxReadonly:
		args = append(args, "--trust")
	default:
		return CommandSpec{}, fmt.Errorf("unsupported sandbox policy %q", spec.Sandbox)
	}
	return CommandSpec{Binary: d.BinaryName(), Args: args, Stdin: spec.Prompt}, nil
}

func (CursorDriver) ParseLine(line []byte) []protocol.NormalizedEvent {
	var raw map[string]any
	if err := json.Unmarshal(line, &raw); err != nil {
		return nil
	}
	now := time.Now().Unix()
	var events []protocol.NormalizedEvent
	if sid, _ := raw["session_id"].(string); sid != "" {
		events = append(events, protocol.NormalizedEvent{
			Timestamp:         now,
			Kind:              protocol.EventSessionBound,
			ProviderSessionID: sid,
		})
	}
	evType, _ := raw["type"].(string)
	switch evType {
	case "tool_call":
		if name, _ := raw["name"].(string); name != "" {
			events = append(events, protocol.NormalizedEvent{
				Timestamp: now,
				Kind:      protocol.EventToolCall,
				Text:      name,
			})
		}
	case "result":
		if txt, _ := raw["result"].(string); strings.TrimSpace(txt) != "" {
			events = append(events, protocol.NormalizedEvent{
				Timestamp:     now,
				Kind:          protocol.EventMessage,
				Text:          txt,
				TurnCompleted: true,
				Raw:           append([]byte(nil), line...),
			})
		} else {
			events = append(events, protocol.NormalizedEvent{
				Timestamp:     now,
				Kind:          protocol.EventTurnCompleted,
				TurnCompleted: true,
			})
		}
	case "error":
		if msg, _ := raw["message"].(string); msg != "" {
			events = append(events, protocol.NormalizedEvent{
				Timestamp: now,
				Kind:      protocol.EventError,
				Text:      msg,
			})
		}
	}
	return events
}

func (d CursorDriver) ListModels(_ context.Context) ([]protocol.ModelInfo, error) {
	return []protocol.ModelInfo{
		{AgentID: d.ID(), ID: "auto", DisplayName: "Cursor Auto", IsDefault: true},
	}, nil
}
