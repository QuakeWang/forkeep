package driver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/QuakeWang/forkeep/internal/protocol"
	"github.com/QuakeWang/forkeep/internal/workspace"
)

const maxMCPProbeBytes = 1 << 20

func mcpProbeError(reason string) *protocol.ErrorBody {
	return &protocol.ErrorBody{
		Code:      "mcp_probe_failed",
		Message:   fmt.Sprintf("Codex MCP probe failed: %.256s", reason),
		NextSteps: []string{"Verify your codex CLI supports `codex mcp list --json`, or set `agents.codex.disable_mcp` to `false` in ~/.forkeep/config.json if you intentionally want MCP enabled or use an older Codex CLI."},
	}
}

func (d CodexDriver) PrepareLaunch(ctx context.Context, spec LaunchSpec) (LaunchSpec, error) {
	if spec.ServiceTier != "" {
		if spec.ResumeSessionID != "" {
			return LaunchSpec{}, &protocol.ErrorBody{
				Code:      "unsupported_service_tier",
				Message:   "codex exec resume does not support --service-tier.",
				NextSteps: []string{"Omit --service-tier or start a fresh session with `forkeep retry`."},
			}
		}
		if err := d.probeServiceTier(ctx, spec.WorkDir); err != nil {
			return LaunchSpec{}, err
		}
	}
	if !d.DisableMCP {
		return spec, nil
	}
	path, err := exec.LookPath(d.BinaryName())
	if err != nil {
		return LaunchSpec{}, mcpProbeError(err.Error())
	}
	probeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	cmd := probeCommand(probeCtx, path, "-c", "features.plugins=false", "-c", "features.apps=false", "mcp", "list", "--json")
	cmd.Dir = spec.WorkDir
	cmd.Env = workspace.SanitizeGitEnv(cmd.Env)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return LaunchSpec{}, mcpProbeError(err.Error())
	}
	if err := cmd.Start(); err != nil {
		return LaunchSpec{}, mcpProbeError(err.Error())
	}
	defer killProbeGroup(cmd)

	// The JSON may contain credentials. Never echo it or a decoder error to the caller.
	// Bound the read even if a descendant outside the process group holds stdout open.
	stopClose := context.AfterFunc(probeCtx, func() { _ = stdout.Close() })
	raw, readErr := io.ReadAll(io.LimitReader(stdout, maxMCPProbeBytes+1))
	stopClose()
	if readErr != nil || len(raw) > maxMCPProbeBytes {
		// A writer blocked on the full pipe cannot exit on its own.
		_ = cmd.Cancel()
	}
	waitErr := cmd.Wait()
	if err := probeCtx.Err(); err != nil {
		return LaunchSpec{}, mcpProbeError(err.Error())
	}
	if readErr != nil {
		return LaunchSpec{}, mcpProbeError("could not read probe output")
	}
	if len(raw) > maxMCPProbeBytes {
		return LaunchSpec{}, mcpProbeError("output exceeds 1 MiB")
	}
	if waitErr != nil {
		fmt.Fprintf(os.Stderr, "%s [driver] codex mcp probe failed: %v\n", time.Now().UTC().Format(time.RFC3339), waitErr)
		return LaunchSpec{}, mcpProbeError(fmt.Sprintf("command exited with error (%v)", waitErr))
	}

	var servers []struct {
		Name *string `json:"name"`
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	if !utf8.Valid(raw) || dec.Decode(&servers) != nil || servers == nil {
		return LaunchSpec{}, mcpProbeError("expected a JSON array of MCP servers")
	}
	var extra json.RawMessage
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return LaunchSpec{}, mcpProbeError("unexpected data after MCP server list")
	}
	names := make([]string, 0, len(servers))
	for _, server := range servers {
		if server.Name == nil {
			return LaunchSpec{}, mcpProbeError("missing MCP server name")
		}
		if _, err := tomlBasicString(*server.Name); err != nil {
			return LaunchSpec{}, mcpProbeError("invalid MCP server name")
		}
		names = append(names, *server.Name)
	}
	slices.Sort(names)
	spec.MCPPolicy = &MCPPolicy{DisabledServers: slices.Compact(names)}
	return spec, nil
}

func (d CodexDriver) probeServiceTier(ctx context.Context, workDir string) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	cmd := probeCommand(ctx, d.BinaryName(), "exec", "--help")
	cmd.Dir = workDir
	cmd.Env = workspace.SanitizeGitEnv(cmd.Env)
	var stdout, stderr probeOutput
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	message := "`codex exec --help` does not list --service-tier."
	if err := runProbeCommand(cmd); err != nil {
		message = fmt.Sprintf("Could not check --service-tier support with `codex exec --help`: %v.", err)
	} else if stdout.hasFlag("--service-tier") || stderr.hasFlag("--service-tier") {
		return nil
	}
	return &protocol.ErrorBody{
		Code:      "unsupported_service_tier",
		Message:   message,
		NextSteps: []string{"Upgrade to Codex CLI 0.180.0+ or omit --service-tier."},
	}
}

func tomlBasicString(s string) (string, error) {
	if strings.TrimSpace(s) == "" || !utf8.ValidString(s) || strings.ContainsFunc(s, func(r rune) bool {
		return r <= 0x1f || r == 0x7f
	}) {
		return "", errors.New("invalid TOML basic string")
	}
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `"`, `\"`)
	return `"` + s + `"`, nil
}

func formatCodexMCPOverride(names []string) (string, error) {
	if len(names) == 0 {
		return "", nil
	}
	entries := make([]string, 0, len(names))
	for _, name := range names {
		key, err := tomlBasicString(name)
		if err != nil {
			return "", errors.New("invalid MCP server name")
		}
		entries = append(entries, key+"={enabled=false}")
	}
	return "mcp_servers={" + strings.Join(entries, ",") + "}", nil
}
