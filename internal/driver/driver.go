package driver

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"syscall"
	"time"

	"github.com/QuakeWang/forkeep/internal/protocol"
)

type MCPPolicy struct {
	DisabledServers []string
}

type LaunchPreparer interface {
	PrepareLaunch(ctx context.Context, spec LaunchSpec) (LaunchSpec, error)
}

// Capabilities declares optional runtime features supported by a Driver.
type Capabilities struct {
	WritableDirs          bool
	CumulativeUsage       bool
	StructuredFileChanges bool
	ServiceTier           bool
}

type LaunchSpec struct {
	WorkDir         string
	Prompt          string
	Model           string
	Effort          string
	UseEffortFlag   bool // Set by PrepareLaunch when the CLI supports `--effort` directly.
	ServiceTier     string
	Sandbox         protocol.SandboxPolicy
	ResumeSessionID string
	WritableDirs    []string
	MCPPolicy       *MCPPolicy
}

type CommandSpec struct {
	Binary string
	Args   []string
	Stdin  string   // Non-empty when prompt is piped over stdin instead of argv.
	Env    []string // Optional KEY=VALUE overrides appended to the inherited environment.
}

type Driver interface {
	ID() string
	BinaryName() string
	Capabilities() Capabilities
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

type probeOutput struct {
	buf      strings.Builder
	limit    int
	cancel   func() error
	exceeded bool
}

func (out *probeOutput) Write(p []byte) (int, error) {
	limit := cmp.Or(out.limit, 64<<10)
	rem := limit - out.buf.Len()
	if len(p) <= rem {
		return out.buf.Write(p)
	}
	if !out.exceeded {
		out.buf.Write(p[:rem])
		out.exceeded = true
		if out.cancel != nil {
			_ = out.cancel()
		}
	}
	// Keep draining the pipe after the cap so the child cannot deadlock on a full pipe.
	return len(p), nil
}

func (out *probeOutput) firstLine() string {
	line, _, _ := strings.Cut(strings.TrimSpace(out.buf.String()), "\n")
	return strings.TrimSpace(line)
}

func (out *probeOutput) hasFlag(name string) bool {
	for _, line := range strings.Split(out.buf.String(), "\n") {
		if !strings.HasPrefix(strings.TrimSpace(line), "-") {
			continue
		}
		for _, field := range strings.Fields(line) {
			flag, _, _ := strings.Cut(field, "=")
			if strings.TrimSuffix(flag, ",") == name {
				return true
			}
		}
	}
	return false
}

// SanitizeParentEnv keeps independent workers from inheriting an agent session.
func SanitizeParentEnv(env []string) []string {
	out := make([]string, 0, len(env))
	for _, kv := range env {
		key, _, _ := strings.Cut(kv, "=")
		switch key {
		case "CLAUDECODE", "CLAUDE_CODE_SESSION_ID", "CLAUDE_CODE_ENTRYPOINT",
			"CODEX_THREAD_ID", "CODEX_SESSION_ID", "CODEX_TOOL_CALL_ID", "CODEX_CI":
			continue
		}
		if !strings.HasPrefix(key, "ORCA_") {
			out = append(out, kv)
		}
	}
	return out
}

func probeCommand(ctx context.Context, path string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, path, args...)
	cmd.Env = SanitizeParentEnv(cmd.Environ())
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}
	cmd.WaitDelay = time.Second
	return cmd
}

func killProbeGroup(cmd *exec.Cmd) {
	if cmd.Process != nil && cmd.Process.Pid > 0 {
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}
}

func runProbeCommand(cmd *exec.Cmd) error {
	err := cmd.Run()
	killProbeGroup(cmd)
	return err
}

const maxModelListProbeBytes = 1 << 20

var errProbeOutputTooLarge = errors.New("probe output too large")

type probeWaitError struct{ error }

func (e *probeWaitError) Unwrap() error { return e.error }

func runBoundedProbeStdout(ctx context.Context, cmd *exec.Cmd, limit int) (string, error) {
	// Let os/exec enforce WaitDelay when a descendant keeps stdout open.
	out := &probeOutput{limit: limit, cancel: cmd.Cancel}
	cmd.Stdout = out
	err := runProbeCommand(cmd)
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	if out.exceeded {
		return "", fmt.Errorf("%w: limit is %d bytes", errProbeOutputTooLarge, limit)
	}
	if err != nil {
		if cmd.Process == nil {
			return "", err
		}
		return "", &probeWaitError{err}
	}
	return out.buf.String(), nil
}

func probeBinaryVersion(ctx context.Context, agentID, binary string, env ...string) protocol.HealthReport {
	path, err := exec.LookPath(binary)
	if err != nil {
		return protocol.HealthReport{AgentID: agentID, Note: err.Error()}
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	cmd := probeCommand(ctx, path, "--version")
	if len(env) != 0 {
		cmd.Env = append(cmd.Environ(), env...)
	}
	var stdout, stderr probeOutput
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	rep := protocol.HealthReport{AgentID: agentID, Binary: path}
	if err := runProbeCommand(cmd); err != nil {
		rep.Note = fmt.Sprintf("%.256s", cmp.Or(stderr.firstLine(), stdout.firstLine(), err.Error()))
		return rep
	}
	rep.Installed = true
	rep.Version = stdout.firstLine()
	return rep
}

func formatResumeHint(workDir, binary, flag, sessionID string) string {
	if sessionID == "" {
		return ""
	}
	resumeCmd := ShellQuote(binary) + " " + flag + " " + ShellQuote(sessionID)
	if workDir == "" {
		return resumeCmd
	}
	return fmt.Sprintf("cd %s && %s", ShellQuote(workDir), resumeCmd)
}

// ShellQuote quotes a single argument for a POSIX shell.
func ShellQuote(s string) string {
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
