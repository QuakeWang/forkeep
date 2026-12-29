package driver

import (
	"bufio"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/QuakeWang/forkeep/internal/protocol"
	"github.com/QuakeWang/forkeep/internal/version"
)

type CodexDriver struct {
	Binary     string
	DisableMCP bool
}

func (CodexDriver) ID() string                   { return "codex" }
func (d CodexDriver) BinaryName() string         { return cmp.Or(d.Binary, d.ID()) }
func (CodexDriver) SupportsWritableDirs() bool   { return true }
func (CodexDriver) ReportsCumulativeUsage() bool { return true }
func (CodexDriver) ReportsFileChanges() bool     { return true }

func (d CodexDriver) ProbeHealth(ctx context.Context) protocol.HealthReport {
	return probeBinaryVersion(ctx, d.ID(), d.BinaryName())
}

func (d CodexDriver) ResumeHint(sessionID, workDir string) string {
	return formatResumeHint(workDir, d.BinaryName(), "resume", sessionID)
}

type codexEffortKey struct {
	path    string
	target  string
	size    int64
	modTime int64
	resume  bool
}

var (
	codexEffortProbeTimeout = 3 * time.Second
	codexEffortMu           sync.Mutex
	codexEffortProbes       = make(map[codexEffortKey]func() bool)
)

func (d CodexDriver) supportsEffort(resume bool) bool {
	path, err := exec.LookPath(d.BinaryName())
	if err != nil {
		return false
	}
	path, err = filepath.Abs(path)
	if err != nil {
		return false
	}
	target := path
	if resolved, rerr := filepath.EvalSymlinks(path); rerr == nil {
		target = resolved
	}
	info, err := os.Stat(target)
	if err != nil {
		return false
	}
	key := codexEffortKey{path, target, info.Size(), info.ModTime().UnixNano(), resume}
	// Share in-flight probes without blocking unrelated binaries or subcommands.
	codexEffortMu.Lock()
	probe := codexEffortProbes[key]
	if probe == nil {
		probe = sync.OnceValue(key.probe)
		codexEffortProbes[key] = probe
	}
	codexEffortMu.Unlock()
	return probe()
}

func (key codexEffortKey) probe() bool {
	ctx, cancel := context.WithTimeout(context.Background(), codexEffortProbeTimeout)
	defer cancel()
	args := []string{"exec", "--help"}
	if key.resume {
		args = []string{"exec", "resume", "--help"}
	}
	cmd := probeCommand(ctx, key.path, args...)
	var stdout, stderr probeOutput
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := runProbeCommand(cmd); err != nil || ctx.Err() != nil {
		codexEffortMu.Lock()
		delete(codexEffortProbes, key)
		codexEffortMu.Unlock()
		return false
	}
	return stdout.hasFlag("--effort") || stderr.hasFlag("--effort")
}

func (d CodexDriver) BuildCommand(spec LaunchSpec) (CommandSpec, error) {
	resume := spec.ResumeSessionID != ""
	if resume && spec.ServiceTier != "" {
		return CommandSpec{}, errors.New("codex exec resume does not support --service-tier")
	}
	if d.DisableMCP && spec.MCPPolicy == nil {
		return CommandSpec{}, errors.New("codex MCP pruning enabled without prepared MCP policy")
	}

	args := []string{"exec"}
	if resume {
		args = append(args, "resume")
	}
	args = append(args, "--json", "--skip-git-repo-check")
	if !resume && spec.WorkDir != "" {
		args = append(args, "-C", spec.WorkDir)
	}
	if spec.Model != "" {
		args = append(args, "-m", spec.Model)
	}
	if spec.Effort != "" {
		if d.supportsEffort(resume) {
			args = append(args, "--effort", spec.Effort)
		} else {
			args = append(args, "-c", fmt.Sprintf(`model_reasoning_effort="%s"`, spec.Effort))
		}
	}
	if spec.ServiceTier != "" {
		if strings.ContainsFunc(spec.ServiceTier, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) {
			return CommandSpec{}, errors.New("invalid --service-tier: whitespace and control characters are not allowed")
		}
		args = append(args, "--service-tier", spec.ServiceTier)
	}
	switch spec.Sandbox {
	case protocol.SandboxReadonly:
		if resume {
			args = append(args, "-c", `sandbox_mode="read-only"`, "-c", `approval_policy="never"`)
		} else {
			args = append(args, "-s", "read-only", "-c", `approval_policy="never"`)
		}
	case protocol.SandboxWorkspaceWrite:
		if resume {
			args = append(args, "-c", `sandbox_mode="workspace-write"`, "-c", `approval_policy="never"`)
		} else {
			// --approve-for-me already selects workspace-write sandbox and conflicts with -s.
			args = append(args, "--approve-for-me")
		}
		// Replace persisted roots even when empty. --add-dir only appends on resume.
		roots, err := formatCodexWritableRootsOverride(spec.WritableDirs)
		if err != nil {
			return CommandSpec{}, err
		}
		args = append(args, "-c", roots)
	case protocol.SandboxFullAccess:
		args = append(args, "--dangerously-bypass-approvals-and-sandbox")
	default:
		return CommandSpec{}, fmt.Errorf("unsupported sandbox policy %q", spec.Sandbox)
	}
	if spec.MCPPolicy != nil {
		args = append(args, "-c", "features.plugins=false", "-c", "features.apps=false")
		override, err := formatCodexMCPOverride(spec.MCPPolicy.DisabledServers)
		if err != nil {
			return CommandSpec{}, err
		}
		if override != "" {
			args = append(args, "-c", override)
		}
	}
	if resume {
		args = append(args, spec.ResumeSessionID)
	}
	args = append(args, "-")
	return CommandSpec{Binary: d.BinaryName(), Args: args, Stdin: spec.Prompt}, nil
}

func formatCodexWritableRootsOverride(dirs []string) (string, error) {
	quoted := make([]string, len(dirs))
	for i, dir := range dirs {
		path, err := tomlBasicString(dir)
		if err != nil {
			return "", fmt.Errorf("invalid writable directory: %w", err)
		}
		quoted[i] = path
	}
	return "sandbox_workspace_write.writable_roots=[" + strings.Join(quoted, ",") + "]", nil
}

func (CodexDriver) ParseLine(line []byte) []protocol.NormalizedEvent {
	var raw map[string]any
	if err := json.Unmarshal(line, &raw); err != nil {
		return nil
	}
	now := time.Now().Unix()
	evType, _ := raw["type"].(string)
	switch evType {
	case "thread.started":
		if tid, _ := raw["thread_id"].(string); tid != "" {
			return []protocol.NormalizedEvent{{
				Timestamp:         now,
				Kind:              protocol.EventSessionBound,
				ProviderSessionID: tid,
				Raw:               append([]byte(nil), line...),
			}}
		}
	case "item.completed", "item.started":
		item, _ := raw["item"].(map[string]any)
		if item == nil {
			return nil
		}
		itemType, _ := item["type"].(string)
		switch itemType {
		case "agent_message":
			if evType == "item.completed" {
				if text, _ := item["text"].(string); strings.TrimSpace(text) != "" {
					return []protocol.NormalizedEvent{{
						Timestamp:    now,
						Kind:         protocol.EventMessage,
						MessagePhase: parseCodexMessagePhase(item["phase"]),
						MessageScope: protocol.MessageScopeRoot,
						Text:         text,
						Raw:          append([]byte(nil), line...),
					}}
				}
			}
		case "reasoning":
			if text, _ := item["text"].(string); strings.TrimSpace(text) != "" {
				return []protocol.NormalizedEvent{{
					Timestamp: now,
					Kind:      protocol.EventThought,
					Text:      text,
				}}
			}
		case "command_execution":
			itemID, _ := item["id"].(string)
			ev := protocol.NormalizedEvent{Timestamp: now, Kind: protocol.EventToolCall, ToolID: itemID}
			if evType == "item.completed" {
				if itemID == "" {
					return nil
				}
				ev.ToolPhase = protocol.ToolPhaseCompleted
				if f, ok := item["exit_code"].(float64); ok && math.Trunc(f) == f && f >= math.MinInt32 && f <= math.MaxInt32 {
					code := int(f)
					ev.ExitCode = &code
				}
			} else {
				cmdStr, _ := item["command"].(string)
				if cmdStr == "" && itemID == "" {
					return nil
				}
				ev.ToolPhase = protocol.ToolPhaseStarted
				if cmdStr != "" {
					ev.Text = "bash: " + cmdStr
				}
			}
			return []protocol.NormalizedEvent{ev}
		case "file_change":
			paths := extractCodexFileChangePaths(item)
			if evType == "item.started" {
				return []protocol.NormalizedEvent{{
					Timestamp:    now,
					Kind:         protocol.EventToolCall,
					MessageScope: protocol.MessageScopeRoot,
					ToolPhase:    protocol.ToolPhaseStarted,
					Text:         formatCodexFileChanges(paths, ""),
				}}
			}
			rawStatus, _ := item["status"].(string)
			status := strings.ToLower(strings.TrimSpace(rawStatus))
			ev := protocol.NormalizedEvent{
				Timestamp:    now,
				Kind:         protocol.EventToolCall,
				MessageScope: protocol.MessageScopeRoot,
				ToolPhase:    protocol.ToolPhaseCompleted,
				Text:         formatCodexFileChanges(paths, status),
			}
			if status == "" || status == "completed" {
				ev.EditedPaths = paths
			} else if len(paths) > 0 {
				ev.FailedEditedPaths = paths
			} else {
				ev.FileChangeFailed = true
			}
			return []protocol.NormalizedEvent{ev}
		case "tool_call", "mcp_tool_call", "collab_tool_call", "web_search":
			phase := protocol.ToolPhaseStarted
			if evType == "item.completed" {
				phase = protocol.ToolPhaseCompleted
			}
			return []protocol.NormalizedEvent{{
				Timestamp:    now,
				Kind:         protocol.EventToolCall,
				MessageScope: protocol.MessageScopeRoot,
				ToolPhase:    phase,
				Text:         formatCodexToolItem(itemType, item),
			}}
		}
	case "turn.completed":
		u := parseCodexUsage(raw["usage"])
		kind := protocol.EventTurnCompleted
		if u != nil {
			kind = protocol.EventUsage
		}
		return []protocol.NormalizedEvent{{
			Timestamp:     now,
			Kind:          kind,
			MessageScope:  protocol.MessageScopeRoot,
			Usage:         u,
			TurnCompleted: true,
		}}
	case "turn.failed", "error":
		msg, _ := raw["message"].(string)
		if msg == "" {
			if errObj, _ := raw["error"].(map[string]any); errObj != nil {
				msg, _ = errObj["message"].(string)
			}
		}
		fallback := msg == ""
		if fallback {
			msg = string(line)
		}
		return []protocol.NormalizedEvent{{
			Timestamp:     now,
			Kind:          protocol.EventError,
			ErrorFallback: fallback,
			TerminalError: evType == "turn.failed",
			Text:          msg,
			Raw:           append([]byte(nil), line...),
		}}
	}
	return nil
}

func parseCodexMessagePhase(v any) protocol.MessagePhase {
	s, _ := v.(string)
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "commentary":
		return protocol.MessagePhaseCommentary
	case "final_answer":
		return protocol.MessagePhaseFinalAnswer
	default:
		return protocol.MessagePhaseUnknown
	}
}

func formatCodexToolItem(itemType string, item map[string]any) string {
	switch itemType {
	case "web_search":
		if q, _ := item["query"].(string); strings.TrimSpace(q) != "" {
			return "web_search: " + strings.TrimSpace(q)
		}
		if action, _ := item["action"].(map[string]any); action != nil {
			if q, _ := action["query"].(string); strings.TrimSpace(q) != "" {
				return "web_search: " + strings.TrimSpace(q)
			}
		}
	case "mcp_tool_call":
		server, _ := item["server"].(string)
		tool, _ := item["tool"].(string)
		server, tool = strings.TrimSpace(server), strings.TrimSpace(tool)
		if server != "" && tool != "" {
			return "mcp: " + server + "/" + tool
		}
		if tool != "" {
			return "mcp: " + tool
		}
	default:
		name, _ := item["tool"].(string)
		if strings.TrimSpace(name) == "" {
			name, _ = item["name"].(string)
		}
		if strings.TrimSpace(name) != "" {
			return itemType + ": " + strings.TrimSpace(name)
		}
	}
	return itemType
}

func extractCodexFileChangePaths(item map[string]any) []string {
	changes, _ := item["changes"].([]any)
	paths := make([]string, 0, len(changes))
	for _, entry := range changes {
		m, _ := entry.(map[string]any)
		p, _ := m["path"].(string)
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		paths = append(paths, p)
	}
	return paths
}

func formatCodexFileChanges(paths []string, status string) string {
	prefix := "file_change"
	if status != "" && status != "completed" {
		prefix = fmt.Sprintf("file_change (%s)", status)
	}
	if len(paths) == 0 {
		return prefix
	}
	names := make([]string, 0, len(paths))
	for _, p := range paths {
		names = append(names, filepath.Base(p))
	}
	const maxShown = 3
	if len(names) > maxShown {
		return fmt.Sprintf("%s: %s (+%d more)", prefix, strings.Join(names[:maxShown], ", "), len(names)-maxShown)
	}
	return prefix + ": " + strings.Join(names, ", ")
}

func parseCodexUsage(v any) *protocol.TokenUsage {
	m, _ := v.(map[string]any)
	if m == nil {
		return nil
	}
	toInt64 := func(key string) int64 {
		f, _ := m[key].(float64)
		if f <= 0 {
			return 0
		}
		return int64(f)
	}
	u := &protocol.TokenUsage{
		InputTokens:           toInt64("input_tokens"),
		CachedInputTokens:     toInt64("cached_input_tokens"),
		OutputTokens:          toInt64("output_tokens"),
		ReasoningOutputTokens: toInt64("reasoning_output_tokens"),
	}
	if u.InputTokens == 0 && u.CachedInputTokens == 0 && u.OutputTokens == 0 {
		return nil
	}
	return u
}

// ListModels queries live models, reasoning efforts and service tiers via `codex app-server` JSON-RPC.
func (d CodexDriver) ListModels(ctx context.Context) ([]protocol.ModelInfo, error) {
	path, err := exec.LookPath(d.BinaryName())
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	args := []string{"-c", `approval_policy="never"`}
	if d.DisableMCP {
		args = append(args, "-c", "features.plugins=false", "-c", "features.apps=false")
	}
	args = append(args, "app-server")
	cmd := probeCommand(ctx, path, args...)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	stopClose := context.AfterFunc(ctx, func() { _ = stdout.Close() })
	defer stopClose()
	defer func() {
		_ = stdin.Close()
		_ = cmd.Cancel()
		_ = cmd.Wait()
		killProbeGroup(cmd)
	}()

	writeMsg := func(v any) error {
		b, err := json.Marshal(v)
		if err != nil {
			return err
		}
		_, err = stdin.Write(append(b, '\n'))
		return err
	}

	if err := writeMsg(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "initialize",
		"params": map[string]any{
			"clientInfo": map[string]any{"name": "forkeep", "version": version.Current()},
		},
	}); err != nil {
		return nil, err
	}

	sc := bufio.NewScanner(stdout)
	sc.Buffer(make([]byte, 64*1024), 4*1024*1024)

	const maxModelListPages = 10
	var models []protocol.ModelInfo
	nextReqID := 2
	pages := 0
	seenCursors := map[string]struct{}{"": {}}

	sendModelList := func(cursor string) error {
		params := map[string]any{"limit": 100, "includeHidden": false}
		if cursor != "" {
			params["cursor"] = cursor
		}
		return writeMsg(map[string]any{
			"jsonrpc": "2.0",
			"id":      nextReqID,
			"method":  "model/list",
			"params":  params,
		})
	}

	for sc.Scan() {
		var msg struct {
			ID     int             `json:"id"`
			Result json.RawMessage `json:"result"`
			Error  *struct {
				Message string `json:"message"`
			} `json:"error"`
		}
		if err := json.Unmarshal(sc.Bytes(), &msg); err != nil || msg.ID == 0 {
			continue
		}
		if msg.Error != nil {
			return nil, errors.New(msg.Error.Message)
		}
		if msg.ID == 1 {
			if err := writeMsg(map[string]any{"jsonrpc": "2.0", "method": "initialized", "params": map[string]any{}}); err != nil {
				return nil, err
			}
			if err := sendModelList(""); err != nil {
				return nil, err
			}
			continue
		}
		if msg.ID == nextReqID {
			var page struct {
				Data []struct {
					ID                        string `json:"id"`
					Model                     string `json:"model"`
					DisplayName               string `json:"displayName"`
					Hidden                    bool   `json:"hidden"`
					IsDefault                 bool   `json:"isDefault"`
					DefaultReasoningEffort    string `json:"defaultReasoningEffort"`
					SupportedReasoningEfforts []struct {
						ReasoningEffort string `json:"reasoningEffort"`
					} `json:"supportedReasoningEfforts"`
					ServiceTiers []struct {
						ID string `json:"id"`
					} `json:"serviceTiers"`
					AdditionalSpeedTiers []string `json:"additionalSpeedTiers"`
				} `json:"data"`
				NextCursor string `json:"nextCursor"`
			}
			if err := json.Unmarshal(msg.Result, &page); err != nil {
				return nil, err
			}
			for _, row := range page.Data {
				if row.Hidden {
					continue
				}
				id := row.Model
				if id == "" {
					id = row.ID
				}
				if id == "" {
					continue
				}
				label := row.DisplayName
				if label == "" {
					label = id
				}
				efforts := make([]string, 0, len(row.SupportedReasoningEfforts))
				for _, e := range row.SupportedReasoningEfforts {
					if e.ReasoningEffort != "" {
						efforts = append(efforts, strings.ToLower(e.ReasoningEffort))
					}
				}
				var tiers []string
				addTier := func(id string) {
					tier := strings.TrimSpace(id)
					if tier != "" && !slices.ContainsFunc(tiers, func(existing string) bool { return strings.EqualFold(existing, tier) }) {
						tiers = append(tiers, tier)
					}
				}
				for _, tier := range row.ServiceTiers {
					addTier(tier.ID)
				}
				if len(tiers) == 0 {
					for _, tier := range row.AdditionalSpeedTiers {
						addTier(tier)
					}
				}
				models = append(models, protocol.ModelInfo{
					AgentID:               d.ID(),
					ID:                    id,
					DisplayName:           label,
					SupportedEfforts:      efforts,
					SupportedServiceTiers: tiers,
					DefaultEffort:         strings.ToLower(row.DefaultReasoningEffort),
					IsDefault:             row.IsDefault,
				})
			}
			pages++
			if page.NextCursor == "" {
				if len(models) == 0 {
					return nil, errors.New("codex model/list returned no models")
				}
				return models, nil
			}
			if _, dup := seenCursors[page.NextCursor]; dup {
				return nil, fmt.Errorf("codex model/list repeated pagination cursor %q", page.NextCursor)
			}
			if pages >= maxModelListPages {
				return nil, fmt.Errorf("codex model/list exceeded %d-page limit with remaining cursor", maxModelListPages)
			}
			seenCursors[page.NextCursor] = struct{}{}
			nextReqID++
			if err := sendModelList(page.NextCursor); err != nil {
				return nil, err
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("read codex model/list stream: %w", err)
	}
	if pages > 0 {
		return nil, errors.New("codex app-server exited before completing model/list pagination")
	}
	return nil, errors.New("codex app-server exited before returning model/list")
}
