package protocol

import (
	"encoding/json"
	"strings"
)

type SandboxPolicy string

const (
	SandboxReadonly       SandboxPolicy = "readonly"
	SandboxWorkspaceWrite SandboxPolicy = "workspace_write"
	SandboxFullAccess     SandboxPolicy = "full_access"
)

type TaskMode string

const (
	ModeReadonly TaskMode = "readonly"
	ModeEdit     TaskMode = "edit"
)

type Placement string

const (
	PlacementCurrent     Placement = "current"
	PlacementNewWorktree Placement = "new_worktree"
)

type TaskStatus string

const (
	TaskRunning TaskStatus = "running"
	TaskDormant TaskStatus = "dormant"
	TaskClosed  TaskStatus = "closed"
)

type DispatchKind string

const (
	DispatchInitial  DispatchKind = "initial"
	DispatchFollowup DispatchKind = "followup"
	DispatchRetry    DispatchKind = "retry"
)

type ExecStatus string

const (
	ExecRunning     ExecStatus = "running"
	ExecCompleted   ExecStatus = "completed"
	ExecStartFailed ExecStatus = "start_failed"
	ExecTimedOut    ExecStatus = "timed_out"
	ExecStopped     ExecStatus = "stopped"
	ExecCrashed     ExecStatus = "crashed"
)

func (s ExecStatus) IsTerminal() bool {
	return s != ExecRunning && s != ""
}

func (s ExecStatus) IsInfraFailure() bool {
	return s == ExecStartFailed || s == ExecTimedOut || s == ExecCrashed
}

type FailureKind string

const (
	FailureSafetyPolicy     FailureKind = "safety_policy"
	FailurePermissionDenied FailureKind = "permission_denied"
	FailureStartFailed      FailureKind = "start_failed"
	FailureTimedOut         FailureKind = "timed_out"
	FailureProcessCrashed   FailureKind = "process_crashed"
)

func (k FailureKind) CountsTowardCircuitBreaker() bool {
	return k != "" && k != FailureSafetyPolicy && k != FailurePermissionDenied
}

// These prefixes preserve provider failure kinds in the stored error message.
const (
	SafetyPolicyRejectedPrefix = "safety policy rejected:"
	AgyPermissionDeniedPrefix  = "agy headless permission denied"
)

func IsSafetyPolicyRejection(msg string) bool {
	msg = strings.ToLower(msg)
	return hasProviderErrorPrefix(msg, SafetyPolicyRejectedPrefix) ||
		strings.Contains(msg, "flagged for possible cybersecurity risk") ||
		strings.Contains(msg, "violates our usage policy")
}

func hasProviderErrorPrefix(msg, prefix string) bool {
	_, after, ok := strings.Cut(msg, " after provider error: ")
	return strings.HasPrefix(msg, prefix) || (ok && strings.HasPrefix(after, prefix))
}

// ClassifyFailure uses only persisted fields so historical dispatches need no report.
func ClassifyFailure(execStatus ExecStatus, agentID, errMsg string) (FailureKind, *bool) {
	if !execStatus.IsInfraFailure() {
		return "", nil
	}
	var kind FailureKind
	retryable := true
	switch {
	case execStatus == ExecStartFailed:
		kind = FailureStartFailed
	case agentID == "agy" && hasProviderErrorPrefix(errMsg, AgyPermissionDeniedPrefix):
		kind, retryable = FailurePermissionDenied, false
	case IsSafetyPolicyRejection(errMsg):
		kind, retryable = FailureSafetyPolicy, false
	case execStatus == ExecTimedOut:
		kind = FailureTimedOut
	default:
		kind = FailureProcessCrashed
	}
	return kind, &retryable
}

type WorkOutcome string

const (
	OutcomeDone               WorkOutcome = "done"
	OutcomeFindingsReported   WorkOutcome = "findings_reported"
	OutcomeNeedsClarification WorkOutcome = "needs_clarification"
	OutcomeBlocked            WorkOutcome = "blocked"
	OutcomeUnreported         WorkOutcome = "unreported"
)

type OutcomeSource string

const (
	OutcomeSourceExplicit OutcomeSource = "explicit"
	OutcomeSourceInferred OutcomeSource = "inferred"
)

type MessagePhase string

const (
	MessagePhaseCommentary  MessagePhase = "commentary"
	MessagePhaseFinalAnswer MessagePhase = "final_answer"
	MessagePhaseUnknown     MessagePhase = "unknown"
)

type MessageScope string

const (
	MessageScopeRoot  MessageScope = "root"
	MessageScopeChild MessageScope = "child"
)

const (
	DiffScopeWorkspaceSinceTaskBase = "workspace_since_task_base"
)

const (
	DiffStateOK          = "ok"
	DiffStatePartial     = "partial"
	DiffStateUnavailable = "unavailable"
	DiffStateSkipped     = "skipped"
)

const (
	EditEvidenceProviderEvents = "provider_events"
	EditEvidencePartial        = "partial"
	EditEvidenceUnavailable    = "unavailable"
)

type EventKind string

const (
	EventSessionBound  EventKind = "session_bound"
	EventThought       EventKind = "thought"
	EventToolCall      EventKind = "tool_call"
	EventMessage       EventKind = "message"
	EventError         EventKind = "error"
	EventUsage         EventKind = "usage"
	EventTurnCompleted EventKind = "turn_completed"
)

const (
	ToolPhaseStarted   = "started"
	ToolPhaseCompleted = "completed"
)

type ErrorBody struct {
	Code      string         `json:"code"`
	Message   string         `json:"message"`
	Data      map[string]any `json:"data,omitempty"`
	NextSteps []string       `json:"next_steps,omitempty"`
}

func (e *ErrorBody) Error() string {
	return e.Code + ": " + e.Message
}

type Envelope struct {
	OK     bool            `json:"ok"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  *ErrorBody      `json:"error,omitempty"`
}

type Task struct {
	ID                string     `json:"id"`
	Name              string     `json:"name,omitempty"`
	RepoRoot          string     `json:"repo_root"`
	Title             string     `json:"title"`
	Mode              TaskMode   `json:"mode"`
	Placement         Placement  `json:"placement"`
	WorktreePath      string     `json:"worktree_path"`
	BranchName        string     `json:"branch_name,omitempty"`
	BaseCommit        string     `json:"base_commit,omitempty"`
	Status            TaskStatus `json:"status"`
	ActiveDispatchID  string     `json:"active_dispatch_id,omitempty"`
	SessionAgentID    string     `json:"session_agent_id,omitempty"`
	ProviderSessionID string     `json:"provider_session_id,omitempty"`
	LastHeadSHA       string     `json:"last_head_sha,omitempty"`
	LastDirtyHash     string     `json:"last_dirty_hash,omitempty"`
	CreatedAt         int64      `json:"created_at"`
	UpdatedAt         int64      `json:"updated_at"`
}

type TokenUsage struct {
	InputTokens           int64 `json:"input_tokens,omitempty"`
	CachedInputTokens     int64 `json:"cached_input_tokens,omitempty"`
	OutputTokens          int64 `json:"output_tokens,omitempty"`
	ReasoningOutputTokens int64 `json:"reasoning_output_tokens,omitempty"`
}

type WorkerReport struct {
	Outcome              WorkOutcome   `json:"outcome"`
	OutcomeSource        OutcomeSource `json:"outcome_source,omitempty"`
	Summary              string        `json:"summary"`
	FinalMessagePath     string        `json:"final_message_path,omitempty"`
	Question             string        `json:"question,omitempty"`
	ChangedFiles         []string      `json:"changed_files,omitempty"`
	ChangedFilesTotal    int           `json:"changed_files_total,omitempty"`
	DiffStat             string        `json:"diff_stat,omitempty"`
	DiffScope            string        `json:"diff_scope,omitempty"`
	DiffState            string        `json:"diff_state,omitempty"`
	ToolEditedFiles      []string      `json:"tool_edited_files,omitempty"`
	ToolEditedFilesTotal int           `json:"tool_edited_files_total,omitempty"`
	EditEvidence         string        `json:"edit_evidence,omitempty"`
	// Usage is the token increment since the previous usage snapshot in the same
	// session (which may include uncounted work from an interrupted or crashed turn);
	// nil when a cumulative provider's delta cannot be confirmed.
	Usage *TokenUsage `json:"usage,omitempty"`
	// UsageTotal is the raw cumulative session snapshot for cumulative-reporting providers.
	UsageTotal        *TokenUsage `json:"usage_total,omitempty"`
	AwakeDurationSec  *int64      `json:"awake_duration_sec,omitempty"`
	StderrLines       int         `json:"stderr_lines,omitempty"`
	StallWarningCount int         `json:"stall_warning_count,omitempty"`
	ExitSignal        string      `json:"exit_signal,omitempty"`
	OutputIncomplete  bool        `json:"output_incomplete,omitempty"`
}

type Dispatch struct {
	ID                  string        `json:"id"`
	TaskID              string        `json:"task_id"`
	SeqNo               int           `json:"seq_no"`
	Kind                DispatchKind  `json:"kind"`
	Depth               int           `json:"depth"`
	AgentID             string        `json:"agent_id"`
	ResolvedModel       string        `json:"resolved_model,omitempty"`
	ResolvedEffort      string        `json:"resolved_effort,omitempty"`
	ResolvedServiceTier string        `json:"resolved_service_tier,omitempty"`
	SandboxPolicy       SandboxPolicy `json:"sandbox_policy"`
	ProviderSessionID   string        `json:"provider_session_id,omitempty"`
	PID                 int           `json:"pid,omitempty"`
	PGID                int           `json:"pgid,omitempty"`
	ExecStatus          ExecStatus    `json:"exec_status"`
	WorkOutcome         WorkOutcome   `json:"work_outcome"`
	DeltaInjected       bool          `json:"delta_injected"`
	ArtifactDir         string        `json:"artifact_dir"`
	Report              *WorkerReport `json:"report,omitempty"`
	ExitCode            *int          `json:"exit_code,omitempty"`
	ErrorMessage        string        `json:"error_message,omitempty"`
	FailureKind         FailureKind   `json:"failure_kind,omitempty"`
	Retryable           *bool         `json:"retryable,omitempty"`
	LastActivityAt      int64         `json:"last_activity_at"`
	StartedAt           int64         `json:"started_at"`
	EndedAt             int64         `json:"ended_at,omitempty"`

	// Older dispatches have unknown timeouts. An explicit idle timeout of zero disables it.
	EffectiveWallTimeoutSec *int `json:"effective_wall_timeout_sec,omitempty"`
	EffectiveIdleTimeoutSec *int `json:"effective_idle_timeout_sec,omitempty"`
}

type NormalizedEvent struct {
	Seq               int64           `json:"seq"`
	Timestamp         int64           `json:"ts"`
	Kind              EventKind       `json:"kind"`
	ToolID            string          `json:"tool_id,omitempty"`
	ToolPhase         string          `json:"tool_phase,omitempty"`
	ExitCode          *int            `json:"exit_code,omitempty"` // Command exit code from a tool completion, distinct from Dispatch.ExitCode.
	MessagePhase      MessagePhase    `json:"message_phase,omitempty"`
	MessageScope      MessageScope    `json:"message_scope,omitempty"`
	ProviderSessionID string          `json:"provider_session_id,omitempty"`
	Text              string          `json:"text,omitempty"`
	EditedPaths       []string        `json:"-"` // Raw paths from succeeded provider file_change events; normalized in supervisor.
	FailedEditedPaths []string        `json:"-"` // Raw paths from failed/declined provider file_change events; tracked for partial evidence.
	FileChangeFailed  bool            `json:"-"` // True for failed/declined provider file_change events that report no paths.
	ErrorFallback     bool            `json:"-"` // Use only if no earlier error supplied a message.
	TerminalError     bool            `json:"-"`
	Usage             *TokenUsage     `json:"usage,omitempty"`
	TurnCompleted     bool            `json:"turn_completed,omitempty"`
	Truncated         bool            `json:"truncated,omitempty"`
	Raw               json.RawMessage `json:"raw,omitempty"`
}

type ModelInfo struct {
	AgentID               string   `json:"agent_id"`
	ID                    string   `json:"id"`
	DisplayName           string   `json:"display_name"`
	SupportedEfforts      []string `json:"supported_efforts,omitempty"`
	SupportedServiceTiers []string `json:"supported_service_tiers,omitempty"`
	DefaultEffort         string   `json:"default_effort,omitempty"`
	IsDefault             bool     `json:"is_default,omitempty"`
}

type HealthReport struct {
	AgentID    string `json:"agent_id"`
	Installed  bool   `json:"installed"`
	Binary     string `json:"binary,omitempty"`
	Version    string `json:"version,omitempty"`
	Note       string `json:"note,omitempty"`
	DisableMCP *bool  `json:"disable_mcp,omitempty"`
}

// RPC Requests and Responses

type SpawnRequest struct {
	Agent             string        `json:"agent"`
	Model             string        `json:"model,omitempty"`
	Effort            string        `json:"effort,omitempty"`
	ServiceTier       string        `json:"service_tier,omitempty"`
	Mode              TaskMode      `json:"mode"`
	Worktree          Placement     `json:"worktree"`
	Name              string        `json:"name,omitempty"`
	Reuse             bool          `json:"reuse,omitempty"`
	SetupCmd          string        `json:"setup_cmd,omitempty"`
	Title             string        `json:"title,omitempty"`
	SpecFile          string        `json:"spec_file"`
	Cwd               string        `json:"cwd"`
	BaseRef           string        `json:"base_ref,omitempty"`
	CallerDepth       *int          `json:"caller_depth,omitempty"`
	Sandbox           SandboxPolicy `json:"sandbox,omitempty"`
	WallTimeoutSec    int           `json:"wall_timeout_sec,omitempty"`
	IdleTimeoutSec    *int          `json:"idle_timeout_sec,omitempty"`
	AllowInPlaceNoGit bool          `json:"allow_in_place_no_git,omitempty"`
	AllowSharedEdit   bool          `json:"allow_shared_edit,omitempty"`
}

type SpawnResponse struct {
	TaskID                string        `json:"task_id"`
	TaskName              string        `json:"task_name,omitempty"`
	Reused                bool          `json:"reused,omitempty"`
	DispatchID            string        `json:"dispatch_id"`
	InterruptedDispatchID string        `json:"interrupted_dispatch_id,omitempty"`
	AgentID               string        `json:"agent_id"`
	ResolvedModel         string        `json:"resolved_model,omitempty"`
	ResolvedEffort        string        `json:"resolved_effort,omitempty"`
	ResolvedServiceTier   string        `json:"resolved_service_tier,omitempty"`
	SandboxPolicy         SandboxPolicy `json:"sandbox_policy"`
	WorktreePath          string        `json:"worktree_path"`
	BranchName            string        `json:"branch_name,omitempty"`
	ExecStatus            ExecStatus    `json:"exec_status"`
	Warnings              []string      `json:"warnings,omitempty"`
	NextSteps             []string      `json:"next_steps,omitempty"`
}

type SendResponse = SpawnResponse

type SendRequest struct {
	TaskID          string `json:"task_id"`
	BodyFile        string `json:"body_file"`
	Cwd             string `json:"cwd,omitempty"`
	Interrupt       bool   `json:"interrupt,omitempty"`
	IfDispatchID    string `json:"if_dispatch_id,omitempty"`
	PromoteEdit     bool   `json:"promote_edit,omitempty"`
	AllowSharedEdit bool   `json:"allow_shared_edit,omitempty"`
	Model           string `json:"model,omitempty"`
	Effort          string `json:"effort,omitempty"`
	WallTimeoutSec  int    `json:"wall_timeout_sec,omitempty"`
	IdleTimeoutSec  *int   `json:"idle_timeout_sec,omitempty"`
}

type RetryRequest struct {
	TaskID         string `json:"task_id"`
	SpecFile       string `json:"spec_file,omitempty"`
	Cwd            string `json:"cwd,omitempty"`
	Force          bool   `json:"force,omitempty"`
	Agent          string `json:"agent,omitempty"`
	Model          string `json:"model,omitempty"`
	Effort         string `json:"effort,omitempty"`
	ServiceTier    string `json:"service_tier,omitempty"`
	WallTimeoutSec int    `json:"wall_timeout_sec,omitempty"`
	IdleTimeoutSec *int   `json:"idle_timeout_sec,omitempty"`
}

type WaitRequest struct {
	DispatchIDs []string `json:"dispatch_ids"`
	Cwd         string   `json:"cwd,omitempty"`
	BudgetSec   int      `json:"budget_sec,omitempty"`
	Any         bool     `json:"any,omitempty"`
}

type WaitDispatchItem struct {
	CleanupPending      bool          `json:"cleanup_pending,omitempty"`
	DispatchID          string        `json:"dispatch_id"`
	TaskID              string        `json:"task_id"`
	TaskName            string        `json:"task_name,omitempty"`
	AgentID             string        `json:"agent_id"`
	ResolvedModel       string        `json:"resolved_model,omitempty"`
	ResolvedEffort      string        `json:"resolved_effort,omitempty"`
	ResolvedServiceTier string        `json:"resolved_service_tier,omitempty"`
	ExecStatus          ExecStatus    `json:"exec_status"`
	WorkOutcome         WorkOutcome   `json:"work_outcome"`
	ElapsedSec          int64         `json:"elapsed_sec"`
	LastActivityAgeSec  int64         `json:"last_activity_age_sec"`
	TurnCount           int           `json:"turn_count"`
	WorktreePath        string        `json:"worktree_path"`
	BranchName          string        `json:"branch_name,omitempty"`
	ArtifactDir         string        `json:"artifact_dir"`
	ResumeCommand       string        `json:"resume_command,omitempty"`
	ExitCode            *int          `json:"exit_code,omitempty"`
	ErrorMessage        string        `json:"error_message,omitempty"`
	FailureKind         FailureKind   `json:"failure_kind,omitempty"`
	Retryable           *bool         `json:"retryable,omitempty"`
	RecentActions       []string      `json:"recent_actions,omitempty"`
	AwakeDurationSec    *int64        `json:"awake_duration_sec,omitempty"`
	StderrLines         int           `json:"stderr_lines,omitempty"`
	StallWarningCount   int           `json:"stall_warning_count,omitempty"`
	Report              *WorkerReport `json:"report,omitempty"`

	EffectiveWallTimeoutSec *int `json:"effective_wall_timeout_sec,omitempty"`
	EffectiveIdleTimeoutSec *int `json:"effective_idle_timeout_sec,omitempty"`
}

const (
	WaitReasonAllSettled      = "all_settled"
	WaitReasonAnySettled      = "any_settled"
	WaitReasonBudgetExhausted = "budget_exhausted"
)

type WaitResponse struct {
	AllSettled bool               `json:"all_settled"`
	WaitReason string             `json:"wait_reason,omitempty"`
	Dispatches []WaitDispatchItem `json:"dispatches"`
	NextSteps  []string           `json:"next_steps,omitempty"`
}

type LogsRequest struct {
	DispatchID string `json:"dispatch_id"`
	Cursor     int64  `json:"cursor"`
	Limit      int    `json:"limit"`
	Raw        bool   `json:"raw"`
	Stderr     bool   `json:"stderr,omitempty"`
}

type LogsResponse struct {
	DispatchID       string            `json:"dispatch_id"`
	ExecStatus       ExecStatus        `json:"exec_status"`
	Events           []NormalizedEvent `json:"events,omitempty"`
	RawLines         []string          `json:"raw_lines,omitempty"`
	NextCursor       int64             `json:"next_cursor"`
	HasMore          bool              `json:"has_more"`
	Note             string            `json:"note,omitempty"`
	IncompleteTail   bool              `json:"incomplete_tail,omitempty"`
	MalformedLines   int               `json:"malformed_lines,omitempty"`
	PreviewTruncated bool              `json:"preview_truncated,omitempty"`
}

type DiffRequest struct {
	TaskID   string `json:"task_id"`
	Cwd      string `json:"cwd,omitempty"`
	StatOnly bool   `json:"stat_only"`
}

type DiffResponse struct {
	TaskID       string   `json:"task_id"`
	WorktreePath string   `json:"worktree_path"`
	BranchName   string   `json:"branch_name,omitempty"`
	BaseCommit   string   `json:"base_commit,omitempty"`
	ChangedFiles []string `json:"changed_files"`
	DiffStat     string   `json:"diff_stat"`
	Patch        string   `json:"patch,omitempty"`
	Truncated    bool     `json:"truncated,omitempty"`
}

type StopRequest struct {
	DispatchID string `json:"dispatch_id"`
	Reason     string `json:"reason,omitempty"`
}

type StopResponse struct {
	DispatchID string     `json:"dispatch_id"`
	TaskID     string     `json:"task_id"`
	ExecStatus ExecStatus `json:"exec_status"`
	Confirmed  bool       `json:"confirmed"`
	NextSteps  []string   `json:"next_steps,omitempty"`
}

type CloseRequest struct {
	TaskID          string `json:"task_id"`
	Cwd             string `json:"cwd,omitempty"`
	CleanupWorktree bool   `json:"cleanup_worktree"`
	DiscardChanges  bool   `json:"discard_changes"`
}

type CloseResponse struct {
	TaskID          string     `json:"task_id"`
	Status          TaskStatus `json:"status"`
	WorktreeRemoved bool       `json:"worktree_removed"`
	Note            string     `json:"note,omitempty"`
}

type CloseBulkRequest struct {
	MissingWorkspace bool    `json:"missing_workspace,omitempty"`
	OlderThanSec     *int64  `json:"older_than_sec,omitempty"`
	Cwd              *string `json:"cwd,omitempty"`
	ReadonlyOnly     bool    `json:"readonly_only,omitempty"`
	DryRun           bool    `json:"dry_run,omitempty"`
}

type CloseBulkItem struct {
	TaskID       string   `json:"task_id"`
	TaskName     string   `json:"task_name,omitempty"`
	RepoRoot     string   `json:"repo_root"`
	WorktreePath string   `json:"worktree_path"`
	Mode         TaskMode `json:"mode"`
	Action       string   `json:"action"` // "closed" | "would_close" | "retained_active" | "skipped_unreadable"
	Reason       string   `json:"reason,omitempty"`
}

type CloseBulkResponse struct {
	Items []CloseBulkItem `json:"items"`
}

const DefaultPSLimit = 50

type PSResponse struct {
	DaemonPID     int             `json:"daemon_pid"`
	DaemonUptimeS int64           `json:"daemon_uptime_sec"`
	Tasks         []PSTaskSummary `json:"tasks"`
	TotalTasks    int             `json:"total_tasks"`
	Truncated     bool            `json:"truncated"`
}

type PSTaskSummary struct {
	CleanupPending bool      `json:"cleanup_pending,omitempty"`
	Task           Task      `json:"task"`
	LatestDispatch *Dispatch `json:"latest_dispatch,omitempty"`
	RecentActions  []string  `json:"recent_actions,omitempty"`
	ResumeCommand  string    `json:"resume_command,omitempty"`
}

type ModelsRequest struct {
	Agent   string `json:"agent,omitempty"`
	Query   string `json:"query,omitempty"`
	Effort  string `json:"effort,omitempty"`
	Refresh bool   `json:"refresh"`
}

type ResolvedModelInfo struct {
	AgentID               string   `json:"agent_id"`
	ModelID               string   `json:"model_id"`
	DisplayName           string   `json:"display_name"`
	Effort                string   `json:"effort,omitempty"`
	SupportedServiceTiers []string `json:"supported_service_tiers,omitempty"`
}

type ModelsResponse struct {
	Models   []ModelInfo        `json:"models"`
	Resolved *ResolvedModelInfo `json:"resolved,omitempty"`
	Warnings []string           `json:"warnings,omitempty"`
}

type WritableDirReport struct {
	Path   string `json:"path"`
	Status string `json:"status"` // "ok" | "missing" | "invalid"
	Note   string `json:"note,omitempty"`
}

type DoctorStorageSummary struct {
	DormantTasks                  int   `json:"dormant_tasks"`
	ReclaimableArtifactDispatches int   `json:"reclaimable_artifact_dispatches"`
	ReclaimableArtifactBytes      int64 `json:"reclaimable_artifact_bytes"`
}

type DoctorResponse struct {
	DaemonRunning   bool                  `json:"daemon_running"`
	DaemonPID       int                   `json:"daemon_pid,omitempty"`
	DaemonVersion   string                `json:"daemon_version,omitempty"`
	CLIVersion      string                `json:"cli_version,omitempty"`
	VersionMismatch bool                  `json:"version_mismatch"`
	DataDir         string                `json:"data_dir"`
	DBPath          string                `json:"db_path"`
	SocketPath      string                `json:"socket_path"`
	Storage         *DoctorStorageSummary `json:"storage,omitempty"`
	Agents          []HealthReport        `json:"agents"`
	WritableDirs    []WritableDirReport   `json:"writable_dirs,omitempty"`
	NextSteps       []string              `json:"next_steps,omitempty"`
}

type GCRequest struct {
	DryRun   bool `json:"dry_run"`
	MaxAgeHr int  `json:"max_age_hours,omitempty"`
}

type GCItem struct {
	TaskID       string `json:"task_id"`
	WorktreePath string `json:"worktree_path"`
	Action       string `json:"action"` // "removed" | "would_remove" | "partial_cleanup" | "retained_dirty" | "retained_active"
	Reason       string `json:"reason,omitempty"`
}

type GCResponse struct {
	Items []GCItem `json:"items"`
}

type GCArtifactsRequest struct {
	DryRun       bool   `json:"dry_run,omitempty"`
	OlderThanSec *int64 `json:"older_than_sec,omitempty"`
}

type GCArtifactItem struct {
	DispatchID     string   `json:"dispatch_id"`
	TaskID         string   `json:"task_id"`
	Action         string   `json:"action"` // "removed" | "would_remove" | "retained_active" | "retained_unsafe" | "remove_failed"
	Files          []string `json:"files,omitempty"`
	ReclaimedBytes int64    `json:"reclaimed_bytes,omitempty"`
	Reason         string   `json:"reason,omitempty"`
}

type GCArtifactsResponse struct {
	DryRun         bool             `json:"dry_run,omitempty"`
	Items          []GCArtifactItem `json:"items"`
	ReclaimedBytes int64            `json:"reclaimed_bytes"`
}

type HealthCheckResponse struct {
	Status       string   `json:"status"`
	PID          int      `json:"pid"`
	Version      string   `json:"version"`
	UptimeSec    int64    `json:"uptime_sec"`
	Active       int      `json:"active_dispatches"`
	Capabilities []string `json:"capabilities,omitempty"`
}
