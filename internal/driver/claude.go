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

type ClaudeDriver struct {
	Binary string
}

func (ClaudeDriver) ID() string           { return "claude" }
func (d ClaudeDriver) BinaryName() string { return cmp.Or(d.Binary, d.ID()) }

func (d ClaudeDriver) ProbeHealth(ctx context.Context) protocol.HealthReport {
	return probeBinaryVersion(ctx, d.ID(), d.BinaryName())
}

func (d ClaudeDriver) ResumeHint(sessionID, workDir string) string {
	return formatResumeHint(workDir, d.BinaryName(), "-r", sessionID)
}

func (d ClaudeDriver) BuildCommand(spec LaunchSpec) (CommandSpec, error) {
	if spec.ServiceTier != "" {
		return CommandSpec{}, fmt.Errorf("%s does not support --service-tier", d.ID())
	}
	args := []string{"-p", "--output-format", "stream-json", "--verbose"}
	if spec.ResumeSessionID != "" {
		args = append(args, "-r", spec.ResumeSessionID)
	}
	if spec.Model != "" {
		args = append(args, "--model", spec.Model)
	}
	if spec.Effort != "" {
		args = append(args, "--effort", spec.Effort)
	}
	switch spec.Sandbox {
	case protocol.SandboxReadonly:
		args = append(args, "--permission-mode", "plan")
	case protocol.SandboxWorkspaceWrite:
		args = append(args, "--permission-mode", "acceptEdits")
	case protocol.SandboxFullAccess:
		args = append(args, "--dangerously-skip-permissions")
	default:
		return CommandSpec{}, fmt.Errorf("unsupported sandbox policy %q", spec.Sandbox)
	}
	return CommandSpec{Binary: d.BinaryName(), Args: args, Stdin: spec.Prompt}, nil
}

func (ClaudeDriver) ParseLine(line []byte) []protocol.NormalizedEvent {
	var raw map[string]any
	if err := json.Unmarshal(line, &raw); err != nil {
		return nil
	}
	now := time.Now().Unix()
	parentToolUseID, _ := raw["parent_tool_use_id"].(string)
	isChild := strings.TrimSpace(parentToolUseID) != ""
	scope := protocol.MessageScopeRoot
	if isChild {
		scope = protocol.MessageScopeChild
	}

	var events []protocol.NormalizedEvent
	evType, _ := raw["type"].(string)
	if !isChild {
		if sid, _ := raw["session_id"].(string); sid != "" && (evType == "system" || evType == "result") {
			events = append(events, protocol.NormalizedEvent{
				Timestamp:         now,
				Kind:              protocol.EventSessionBound,
				MessageScope:      protocol.MessageScopeRoot,
				ProviderSessionID: sid,
			})
		}
	}
	switch evType {
	case "assistant":
		msg, _ := raw["message"].(map[string]any)
		content, _ := msg["content"].([]any)
		hasToolUse := false
		for _, item := range content {
			if blk, _ := item.(map[string]any); blk != nil && blk["type"] == "tool_use" {
				hasToolUse = true
				break
			}
		}
		for _, item := range content {
			blk, _ := item.(map[string]any)
			if blk == nil {
				continue
			}
			switch blk["type"] {
			case "tool_use":
				if name, _ := blk["name"].(string); name != "" {
					events = append(events, protocol.NormalizedEvent{
						Timestamp:    now,
						Kind:         protocol.EventToolCall,
						MessageScope: scope,
						Text:         name,
					})
				}
			case "text":
				if txt, _ := blk["text"].(string); strings.TrimSpace(txt) != "" {
					phase := protocol.MessagePhaseUnknown
					if isChild || hasToolUse {
						phase = protocol.MessagePhaseCommentary
					}
					events = append(events, protocol.NormalizedEvent{
						Timestamp:    now,
						Kind:         protocol.EventMessage,
						MessagePhase: phase,
						MessageScope: scope,
						Text:         txt,
					})
				}
			}
		}
	case "result":
		isErr, _ := raw["is_error"].(bool)
		resText, _ := raw["result"].(string)
		if isChild {
			if isErr {
				events = append(events, protocol.NormalizedEvent{
					Timestamp:    now,
					Kind:         protocol.EventError,
					MessageScope: protocol.MessageScopeChild,
					Text:         resText,
					Raw:          append([]byte(nil), line...),
				})
			} else if strings.TrimSpace(resText) != "" {
				events = append(events, protocol.NormalizedEvent{
					Timestamp:    now,
					Kind:         protocol.EventMessage,
					MessagePhase: protocol.MessagePhaseCommentary,
					MessageScope: protocol.MessageScopeChild,
					Text:         resText,
				})
			}
			return events
		}
		if isErr {
			events = append(events, protocol.NormalizedEvent{
				Timestamp:    now,
				Kind:         protocol.EventError,
				MessageScope: protocol.MessageScopeRoot,
				Text:         resText,
				Raw:          append([]byte(nil), line...),
			})
		} else if strings.TrimSpace(resText) != "" {
			events = append(events, protocol.NormalizedEvent{
				Timestamp:     now,
				Kind:          protocol.EventMessage,
				MessagePhase:  protocol.MessagePhaseFinalAnswer,
				MessageScope:  protocol.MessageScopeRoot,
				Text:          resText,
				TurnCompleted: true,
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
	}
	return events
}

func (d ClaudeDriver) ListModels(_ context.Context) ([]protocol.ModelInfo, error) {
	efforts := []string{"low", "medium", "high", "max"}
	return []protocol.ModelInfo{
		{AgentID: d.ID(), ID: "opus", DisplayName: "Claude Opus (alias)", SupportedEfforts: efforts},
		{AgentID: d.ID(), ID: "sonnet", DisplayName: "Claude Sonnet (alias)", SupportedEfforts: efforts, IsDefault: true},
		{AgentID: d.ID(), ID: "haiku", DisplayName: "Claude Haiku (alias)", SupportedEfforts: efforts},
	}, nil
}
