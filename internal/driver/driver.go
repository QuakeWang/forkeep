package driver

import (
	"context"
	"fmt"
	"os/exec"
	"strings"

	"github.com/QuakeWang/forkeep/internal/protocol"
)

type LaunchSpec struct {
	WorkDir         string
	Prompt          string
	Model           string
	Effort          string
	Sandbox         protocol.SandboxPolicy
	ResumeSessionID string
}

type CommandSpec struct {
	Binary string
	Args   []string
	Stdin  string // Non-empty when prompt is piped over stdin instead of argv.
}

type Driver interface {
	ID() string
	BinaryName() string
	ProbeHealth(ctx context.Context) protocol.HealthReport
	ListModels(ctx context.Context) ([]protocol.ModelInfo, error)
	BuildCommand(spec LaunchSpec) (CommandSpec, error)
	ParseLine(line []byte) []protocol.NormalizedEvent
	ResumeHint(sessionID, workDir string) string
}

type Registry struct {
	drivers map[string]Driver
	order   []string
}

func NewRegistry(ds ...Driver) *Registry {
	r := &Registry{drivers: make(map[string]Driver, len(ds))}
	for _, d := range ds {
		r.drivers[d.ID()] = d
		r.order = append(r.order, d.ID())
	}
	return r
}

func (r *Registry) Get(id string) (Driver, bool) {
	d, ok := r.drivers[strings.ToLower(strings.TrimSpace(id))]
	return d, ok
}

func (r *Registry) All() []Driver {
	out := make([]Driver, 0, len(r.order))
	for _, id := range r.order {
		out = append(out, r.drivers[id])
	}
	return out
}

func (r *Registry) IDs() []string {
	out := make([]string, len(r.order))
	copy(out, r.order)
	return out
}

func probeBinaryVersion(ctx context.Context, agentID, binary string) protocol.HealthReport {
	path, err := exec.LookPath(binary)
	if err != nil {
		return protocol.HealthReport{
			AgentID:   agentID,
			Installed: false,
			Note:      fmt.Sprintf("%s not found in PATH", binary),
		}
	}
	cmd := exec.CommandContext(ctx, path, "--version")
	out, err := cmd.CombinedOutput()
	ver := strings.TrimSpace(strings.Split(string(out), "\n")[0])
	rep := protocol.HealthReport{
		AgentID:   agentID,
		Installed: true,
		Binary:    path,
		Version:   ver,
	}
	if err != nil && ver == "" {
		rep.Note = err.Error()
	}
	return rep
}

func formatResumeHint(workDir, resumeCmd string) string {
	if resumeCmd == "" {
		return ""
	}
	if workDir == "" {
		return resumeCmd
	}
	return fmt.Sprintf("cd %s && %s", shellQuote(workDir), resumeCmd)
}

func shellQuote(s string) string {
	if s == "" {
		return "''"
	}
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') ||
			r == '/' || r == '.' || r == '_' || r == '-' || r == '+' || r == ':' {
			continue
		}
		return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
	}
	return s
}
