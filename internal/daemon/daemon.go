package daemon

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/QuakeWang/forkeep/internal/config"
	"github.com/QuakeWang/forkeep/internal/driver"
	"github.com/QuakeWang/forkeep/internal/engine"
	"github.com/QuakeWang/forkeep/internal/protocol"
	"github.com/QuakeWang/forkeep/internal/store"
	"github.com/QuakeWang/forkeep/internal/version"
	"github.com/QuakeWang/forkeep/internal/workspace"
)

// Serve runs the local single-writer Unix socket daemon until signaled or idle timeout elapses.
func Serve(ctx context.Context, paths config.Paths) error {
	if err := config.EnsureDirs(paths); err != nil {
		return err
	}
	// Hold a non-blocking exclusive lifetime lock so two daemons can never run concurrently or reconcile a live DB.
	runLockFile, err := os.OpenFile(paths.RunLockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("open daemon run lock: %w", err)
	}
	if err := syscall.Flock(int(runLockFile.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = runLockFile.Close()
		return fmt.Errorf("another forkeep daemon already holds %s: %w", paths.RunLockPath, err)
	}
	defer func() {
		_ = syscall.Flock(int(runLockFile.Fd()), syscall.LOCK_UN)
		_ = runLockFile.Close()
	}()

	cfg, err := config.Load(paths)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	st, err := store.Open(paths.DBPath)
	if err != nil {
		return fmt.Errorf("open store: %w", err)
	}
	defer st.Close()

	reg := driver.NewRegistry(
		driver.CodexDriver{Binary: cfg.Agents.Codex.Binary, DisableMCP: cfg.CodexDisableMCP()},
		driver.AgyDriver{Binary: cfg.Agents.Agy.Binary},
		driver.ClaudeDriver{Binary: cfg.Agents.Claude.Binary},
		driver.CursorDriver{Binary: cfg.Agents.Cursor.Binary},
	)
	serveCtx, cancelServe := context.WithCancel(ctx)
	defer cancelServe()

	eng := engine.New(st, reg, cfg, paths)
	if err := eng.ReconcileOnStartup(serveCtx); err != nil {
		return fmt.Errorf("reconcile startup: %w", err)
	}

	// Remove stale socket only if no live daemon is listening.
	if err := removeStaleSocket(paths.SocketPath); err != nil {
		return err
	}
	ln, err := net.Listen("unix", paths.SocketPath)
	if err != nil {
		return fmt.Errorf("listen %s: %w", paths.SocketPath, err)
	}
	if ul, ok := ln.(*net.UnixListener); ok {
		ul.SetUnlinkOnClose(false)
	}
	_ = os.Chmod(paths.SocketPath, 0o600)
	sockInfo, _ := os.Lstat(paths.SocketPath)
	defer func() {
		_ = ln.Close()
		if sockInfo != nil {
			if curInfo, err := os.Lstat(paths.SocketPath); err == nil && os.SameFile(sockInfo, curInfo) {
				_ = os.Remove(paths.SocketPath)
			}
		}
	}()

	var (
		lastReqUnix    atomic.Int64
		inFlight       atomic.Int64
		admitMu        sync.Mutex
		admitInFlight  atomic.Int64
		shuttingDown   atomic.Bool
		forceShutdown  atomic.Bool
		shutdownReason atomic.Value
	)
	lastReqUnix.Store(time.Now().Unix())
	shutdownCh := make(chan struct{})
	var shutdownOnce atomic.Bool
	triggerShutdown := func(reason string) {
		if shutdownOnce.CompareAndSwap(false, true) {
			if reason != "" {
				shutdownReason.Store(reason)
			}
			close(shutdownCh)
		}
	}

	mux := http.NewServeMux()
	touch := func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			inFlight.Add(1)
			lastReqUnix.Store(time.Now().Unix())
			defer func() {
				lastReqUnix.Store(time.Now().Unix())
				inFlight.Add(-1)
			}()
			next(w, r)
		}
	}
	admit := func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			admitMu.Lock()
			if shuttingDown.Load() {
				admitMu.Unlock()
				writeErr(w, &protocol.ErrorBody{
					Code:    "daemon_shutting_down",
					Message: "Daemon is shutting down; retry once the daemon has stopped or restarted.",
				})
				return
			}
			admitInFlight.Add(1)
			admitMu.Unlock()
			defer admitInFlight.Add(-1)
			next(w, r)
		}
	}

	mux.HandleFunc("/v1/health", touch(func(w http.ResponseWriter, r *http.Request) {
		writeOK(w, protocol.HealthCheckResponse{
			Status:       "ok",
			PID:          os.Getpid(),
			Version:      version.Current(),
			UptimeSec:    eng.UptimeSec(),
			Active:       eng.ActiveCount(),
			Capabilities: []string{"service_tier", "effective_timeouts", "if_dispatch", "logs_stderr"},
		})
	}))
	mux.HandleFunc("/v1/shutdown", touch(func(w http.ResponseWriter, r *http.Request) {
		force := r.URL.Query().Get("force") == "1"
		admitMu.Lock()
		// Check admitInFlight before ActiveCount: admitted handlers register in Engine before decrementing admitInFlight.
		busy := int(admitInFlight.Load())
		if busy == 0 {
			busy = eng.ActiveCount()
		}
		if busy > 0 && !force {
			admitMu.Unlock()
			writeErr(w, &protocol.ErrorBody{
				Code:    "daemon_busy",
				Message: fmt.Sprintf("Refusing to stop daemon with %d active or initializing dispatch(es).", busy),
				NextSteps: []string{
					"Wait for running tasks (`forkeep ps --json`), stop them, or pass `--force` to stop active dispatches before shutdown.",
				},
			})
			return
		}
		reason := "rpc"
		if force {
			forceShutdown.Store(true)
			reason = "rpc_force"
		}
		shuttingDown.Store(true)
		admitMu.Unlock()
		w.Header().Set("Connection", "close")
		writeOK(w, map[string]any{"shutting_down": true, "pid": os.Getpid()})
		go func() {
			time.Sleep(30 * time.Millisecond)
			triggerShutdown(reason)
		}()
	}))
	mux.HandleFunc("/v1/spawn", touch(admit(handleJSON(eng.Spawn))))
	mux.HandleFunc("/v1/send", touch(admit(handleJSON(eng.Send))))
	mux.HandleFunc("/v1/retry", touch(admit(handleJSON(eng.Retry))))
	mux.HandleFunc("/v1/wait", touch(handleJSON(eng.Wait)))
	mux.HandleFunc("/v1/diff", touch(handleJSON(eng.Diff)))
	mux.HandleFunc("/v1/stop", touch(handleJSON(eng.Stop)))
	mux.HandleFunc("/v1/close", touch(handleJSON(eng.CloseTask)))
	mux.HandleFunc("POST /v1/close/bulk", touch(handleStrictJSON(eng.CloseBulk)))
	mux.HandleFunc("/v1/ps", touch(handlePS(eng)))
	mux.HandleFunc("/v1/models", touch(handleJSON(eng.Models)))
	mux.HandleFunc("/v1/doctor", touch(func(w http.ResponseWriter, r *http.Request) {
		writeOK(w, eng.Doctor(r.Context()))
	}))
	mux.HandleFunc("POST /v1/gc", touch(handleStrictJSON(eng.GC)))
	mux.HandleFunc("POST /v1/gc/artifacts", touch(handleStrictJSON(eng.GCArtifacts)))
	mux.HandleFunc("POST /v1/logs", touch(handleJSON(eng.Logs)))
	mux.HandleFunc("GET /v1/logs", touch(func(w http.ResponseWriter, r *http.Request) {
		id := strings.TrimSpace(r.URL.Query().Get("dispatch"))
		if id == "" {
			writeErr(w, &protocol.ErrorBody{Code: "invalid_argument", Message: "missing dispatch query param"})
			return
		}
		sub, unsub := eng.SubscribeLogs(id)
		defer unsub()
		streamLogs(w, r, id, sub, eng.ReplayLogs)
	}))

	srv := &http.Server{
		Handler:           mux,
		BaseContext:       func(net.Listener) context.Context { return serveCtx },
		ReadHeaderTimeout: 5 * time.Second,
	}

	// Idle auto-shutdown watcher.
	if cfg.DaemonIdleShutdownSec > 0 {
		go func() {
			t := time.NewTicker(15 * time.Second)
			defer t.Stop()
			for {
				select {
				case <-shutdownCh:
					return
				case <-t.C:
					admitMu.Lock()
					idleReady := !shuttingDown.Load() && inFlight.Load() == 0 && admitInFlight.Load() == 0 && eng.ActiveCount() == 0 &&
						time.Now().Unix()-lastReqUnix.Load() >= int64(cfg.DaemonIdleShutdownSec)
					if idleReady {
						shuttingDown.Store(true)
					}
					admitMu.Unlock()
					if idleReady {
						triggerShutdown("idle")
						return
					}
				}
			}
		}()
	}

	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)
	shutdownDone := make(chan struct{})
	go func() {
		defer close(shutdownDone)
		var reason string
		select {
		case <-ctx.Done():
			reason = "context"
		case sig := <-sigCh:
			reason = "signal:" + sig.String()
		case <-shutdownCh:
			if r, ok := shutdownReason.Load().(string); ok && r != "" {
				reason = r
			} else {
				reason = "shutdown"
			}
		}
		fmt.Fprintf(os.Stderr, "%s [daemon] stopping pid=%d reason=%s uptime=%ds active=%d\n",
			time.Now().UTC().Format(time.RFC3339), os.Getpid(), reason, eng.UptimeSec(), eng.ActiveCount())
		admitMu.Lock()
		shuttingDown.Store(true)
		admitMu.Unlock()
		cancelServe()
		shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
		if forceShutdown.Load() {
			stopCtx, stopCancel := context.WithTimeout(context.Background(), 15*time.Second)
			if err := eng.StopAllActive(stopCtx, "daemon_shutdown"); err != nil {
				fmt.Fprintf(os.Stderr, "%s [daemon] stop_all_active_failed error=%q\n", time.Now().UTC().Format(time.RFC3339), err)
			}
			stopCancel()
		}
	}()

	fmt.Fprintf(os.Stderr, "%s [daemon] started pid=%d version=%s socket=%s wall_timeout=%ds idle_timeout=%ds daemon_idle=%ds\n",
		time.Now().UTC().Format(time.RFC3339), os.Getpid(), version.Current(), paths.SocketPath, cfg.WallTimeoutSec, cfg.IdleTimeoutSec, cfg.DaemonIdleShutdownSec)
	err = srv.Serve(ln)
	triggerShutdown("serve_exit")
	<-shutdownDone
	fmt.Fprintf(os.Stderr, "%s [daemon] stopped pid=%d uptime=%ds\n",
		time.Now().UTC().Format(time.RFC3339), os.Getpid(), eng.UptimeSec())
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

type ProbeErrorKind string

const (
	ProbeNotRunning   ProbeErrorKind = "not_running"
	ProbeAccessDenied ProbeErrorKind = "access_denied"
	ProbeTimeout      ProbeErrorKind = "timeout"
	ProbeUnhealthy    ProbeErrorKind = "unhealthy"
)

func ClassifyProbeError(err error) ProbeErrorKind {
	if err == nil {
		return ""
	}
	if errors.Is(err, syscall.EPERM) || errors.Is(err, syscall.EACCES) || errors.Is(err, os.ErrPermission) {
		return ProbeAccessDenied
	}
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ENOENT) || errors.Is(err, syscall.ECONNREFUSED) {
		return ProbeNotRunning
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return ProbeTimeout
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return ProbeTimeout
	}
	return ProbeUnhealthy
}

var (
	socketProbeTimeout = 300 * time.Millisecond
	dialUnixSocket     = func(path string, timeout time.Duration) (net.Conn, error) {
		return net.DialTimeout("unix", path, timeout)
	}
	daemonStartTimeout = 5 * time.Second
	healthProbeTimeout = 1500 * time.Millisecond
	flockRetryInterval = 25 * time.Millisecond
)

func removeStaleSocket(sockPath string) error {
	fi1, err := os.Lstat(sockPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if fi1.Mode()&os.ModeSocket == 0 {
		return fmt.Errorf("refusing to overwrite non-socket path %s (mode %s)", sockPath, fi1.Mode())
	}
	verifySame := func() (bool, error) {
		fi, err := os.Lstat(sockPath)
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if fi.Mode()&os.ModeSocket == 0 || !os.SameFile(fi1, fi) {
			return false, fmt.Errorf("socket path %s changed concurrently during stale-socket check; refusing to remove", sockPath)
		}
		return true, nil
	}
	for range 2 {
		if err := probeStaleSocketRefused(sockPath); err != nil {
			return err
		}
		exists, err := verifySame()
		if err != nil || !exists {
			return err
		}
	}
	if err := os.Remove(sockPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func probeStaleSocketRefused(sockPath string) error {
	conn, err := dialUnixSocket(sockPath, socketProbeTimeout)
	if err == nil {
		_ = conn.Close()
		return fmt.Errorf("daemon already listening on %s", sockPath)
	}
	if errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ENOENT) {
		return nil
	}
	return fmt.Errorf("refusing to remove socket %s (%s): %w", sockPath, ClassifyProbeError(err), err)
}

func streamLogs(w http.ResponseWriter, r *http.Request, id string, sub <-chan protocol.NormalizedEvent,
	replay func(context.Context, protocol.LogsRequest) (protocol.LogsResponse, <-chan struct{}, error)) {
	follow := r.URL.Query().Get("follow") == "1"
	// Subscribe before replay. Resume from disk on gaps or a full subscriber buffer.
	req := protocol.LogsRequest{DispatchID: id, Limit: 200}
	var lastSeq int64
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	flusher := http.NewResponseController(w)
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for first := true; ; first = false {
		page, writerDone, err := replay(r.Context(), req)
		if err != nil {
			if first {
				writeErr(w, err)
			}
			return
		}
		if first {
			w.Header().Set("Content-Type", "application/x-ndjson")
		}
		for _, ev := range page.Events {
			if ev.Seq <= lastSeq {
				continue
			}
			if enc.Encode(ev) != nil {
				return
			}
			lastSeq = ev.Seq
		}
		if flusher.Flush() != nil {
			return
		}
		// Only replay can advance the physical cursor. A live event may have failed to persist.
		req.Cursor = page.NextCursor
		if page.HasMore {
			continue
		}
		if !follow || (page.ExecStatus.IsTerminal() && writerDone == nil && !page.IncompleteTail) {
			return
		}
	live:
		for {
			select {
			case <-r.Context().Done():
				return
			case <-writerDone:
				break live
			case <-tick.C:
				break live
			case ev := <-sub:
				if ev.Seq <= lastSeq {
					continue
				}
				if ev.Seq != lastSeq+1 {
					break live
				}
				if enc.Encode(ev) != nil || flusher.Flush() != nil {
					return
				}
				lastSeq = ev.Seq
			}
		}
	}
}

func handlePS(eng *engine.Engine) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		limit := protocol.DefaultPSLimit
		if vals, ok := q["limit"]; ok {
			if len(vals) != 1 {
				writeErr(w, &protocol.ErrorBody{Code: "invalid_argument", Message: "limit must be specified at most once"})
				return
			}
			n, err := strconv.Atoi(vals[0])
			if err != nil || n < 0 {
				writeErr(w, &protocol.ErrorBody{Code: "invalid_argument", Message: "limit must be a non-negative integer"})
				return
			}
			limit = n
		}
		res, err := eng.PS(r.Context(), q.Get("cwd"), q.Get("open") == "1", q.Get("verbose") == "1", limit)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeOK(w, res)
	}
}

func handleJSON[Req, Resp any](fn func(context.Context, Req) (Resp, error)) http.HandlerFunc {
	return decodeJSONHandler(fn, false)
}

func handleStrictJSON[Req, Resp any](fn func(context.Context, Req) (Resp, error)) http.HandlerFunc {
	return decodeJSONHandler(fn, true)
}

func decodeJSONHandler[Req, Resp any](fn func(context.Context, Req) (Resp, error), strict bool) http.HandlerFunc {
	var allowed map[string]struct{}
	if strict {
		allowed = strictJSONFields(reflect.TypeOf((*Req)(nil)).Elem())
	}
	return func(w http.ResponseWriter, r *http.Request) {
		var req Req
		if strict {
			const maxBody = 1 << 20
			body := r.Body
			if body == nil {
				body = http.NoBody
			}
			raw, err := io.ReadAll(io.LimitReader(body, maxBody+1))
			if err != nil {
				writeErr(w, &protocol.ErrorBody{Code: "invalid_json", Message: err.Error()})
				return
			}
			if len(raw) > maxBody {
				writeErr(w, &protocol.ErrorBody{Code: "invalid_json", Message: "Request body too large."})
				return
			}
			if len(bytes.TrimSpace(raw)) == 0 {
				writeErr(w, &protocol.ErrorBody{Code: "invalid_json", Message: "expected a JSON object"})
				return
			}
			if err := validateStrictJSONObject(raw, allowed); err != nil {
				writeErr(w, &protocol.ErrorBody{Code: "invalid_json", Message: err.Error()})
				return
			}
			dec := json.NewDecoder(bytes.NewReader(raw))
			dec.DisallowUnknownFields()
			if err := dec.Decode(&req); err != nil {
				writeErr(w, &protocol.ErrorBody{Code: "invalid_json", Message: err.Error()})
				return
			}
		} else if r.Body != nil {
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil && !errors.Is(err, io.EOF) {
				writeErr(w, &protocol.ErrorBody{Code: "invalid_json", Message: err.Error()})
				return
			}
		}
		res, err := fn(r.Context(), req)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeOK(w, res)
	}
}

func strictJSONFields(t reflect.Type) map[string]struct{} {
	fields := make(map[string]struct{}, t.NumField())
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if !f.IsExported() {
			continue
		}
		name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		if name == "-" {
			continue
		}
		if name == "" {
			name = f.Name
		}
		fields[name] = struct{}{}
	}
	return fields
}

func validateStrictJSONObject(raw []byte, allowed map[string]struct{}) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	if tok != json.Delim('{') {
		return errors.New("expected a JSON object")
	}
	seen := make(map[string]struct{}, len(allowed))
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return err
		}
		key, ok := keyTok.(string)
		if !ok {
			return errors.New("expected string JSON key")
		}
		if _, known := allowed[key]; !known {
			return fmt.Errorf("unknown JSON field %q", key)
		}
		if _, dup := seen[key]; dup {
			return fmt.Errorf("duplicate JSON field %q", key)
		}
		seen[key] = struct{}{}
		var val json.RawMessage
		if err := dec.Decode(&val); err != nil {
			return err
		}
		if bytes.Equal(bytes.TrimSpace(val), []byte("null")) {
			return fmt.Errorf("field %q cannot be null", key)
		}
	}
	if _, err := dec.Token(); err != nil {
		return err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return errors.New("expected a single JSON value")
	}
	return nil
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK) // Structured protocol envelope carries ok=true/false cleanly.
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
}

func writeOK(w http.ResponseWriter, res any) {
	writeJSON(w, struct {
		OK     bool `json:"ok"`
		Result any  `json:"result"`
	}{OK: true, Result: res})
}

func writeErr(w http.ResponseWriter, err error) {
	var body *protocol.ErrorBody
	if !errors.As(err, &body) {
		body = &protocol.ErrorBody{Code: "internal_error", Message: err.Error()}
	}
	writeJSON(w, protocol.Envelope{OK: false, Error: body})
}

// Client talks to forkeepd over Unix socket with automatic flock-protected lazy start.
type Client struct {
	paths config.Paths
	http  *http.Client
}

func NewClient(paths config.Paths) *Client {
	tr := &http.Transport{
		DisableKeepAlives: true,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "unix", paths.SocketPath)
		},
	}
	return &Client{
		paths: paths,
		http:  &http.Client{Transport: tr},
	}
}

func (c *Client) Health(ctx context.Context) (protocol.HealthCheckResponse, error) {
	var out protocol.HealthCheckResponse
	err := c.do(ctx, http.MethodGet, "/v1/health", nil, &out, false)
	if err == nil && out.Status != "ok" {
		return out, fmt.Errorf("unexpected daemon health status %q", out.Status)
	}
	return out, err
}

func (c *Client) EnsureStarted(ctx context.Context) error {
	_, err := c.ensureStartedHealth(ctx)
	return err
}

func withBoundedDeadline(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	if d <= 0 {
		return context.WithCancel(ctx)
	}
	if dl, ok := ctx.Deadline(); ok && time.Until(dl) <= d {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, d)
}

func (c *Client) healthProbe(ctx context.Context, maxDuration time.Duration) (protocol.HealthCheckResponse, error) {
	pctx, cancel := withBoundedDeadline(ctx, maxDuration)
	defer cancel()
	return c.Health(pctx)
}

func acquireFlock(ctx context.Context, f *os.File) error {
	for {
		err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return nil
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EAGAIN) {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		timer := time.NewTimer(flockRetryInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (c *Client) probeErrorToBody(err error) *protocol.ErrorBody {
	switch ClassifyProbeError(err) {
	case ProbeNotRunning:
		return nil
	case ProbeAccessDenied:
		return &protocol.ErrorBody{
			Code:    "sandbox_access_denied",
			Message: fmt.Sprintf("Permission denied dialing %s (sandbox blocked Unix socket access).", c.paths.SocketPath),
			NextSteps: []string{
				"Do not spawn another daemon; re-run with host socket access or return results directly in your final message.",
			},
		}
	case ProbeTimeout:
		return &protocol.ErrorBody{
			Code:      "daemon_unavailable",
			Message:   fmt.Sprintf("Daemon health probe timed out on %s: %v", c.paths.SocketPath, err),
			NextSteps: []string{"Inspect " + c.paths.DaemonLog + " or run `forkeep daemon status`."},
		}
	default:
		return &protocol.ErrorBody{
			Code:      "daemon_unavailable",
			Message:   fmt.Sprintf("Daemon on %s is unhealthy: %v", c.paths.SocketPath, err),
			NextSteps: []string{"Inspect " + c.paths.DaemonLog + " or run `forkeep daemon status`."},
		}
	}
}

func (c *Client) ensureStartedHealth(ctx context.Context) (protocol.HealthCheckResponse, error) {
	startCtx, cancel := withBoundedDeadline(ctx, daemonStartTimeout)
	defer cancel()

	h, err := c.healthProbe(startCtx, healthProbeTimeout)
	if err == nil {
		return h, nil
	}
	if errors.Is(ctx.Err(), context.Canceled) {
		return h, ctx.Err()
	}
	if body := c.probeErrorToBody(err); body != nil {
		return h, body
	}
	h, err = c.startDaemon(startCtx)
	if err == nil {
		return h, nil
	}
	if errors.Is(ctx.Err(), context.Canceled) {
		return h, ctx.Err()
	}
	var body *protocol.ErrorBody
	if errors.As(err, &body) {
		return h, err
	}
	return h, &protocol.ErrorBody{
		Code:      "daemon_unavailable",
		Message:   err.Error(),
		NextSteps: []string{"Inspect " + c.paths.DaemonLog + " or run `forkeep daemon status`."},
	}
}

func (c *Client) startDaemon(ctx context.Context) (protocol.HealthCheckResponse, error) {
	if errors.Is(ctx.Err(), context.Canceled) {
		return protocol.HealthCheckResponse{}, ctx.Err()
	}
	if err := config.EnsureDirs(c.paths); err != nil {
		return protocol.HealthCheckResponse{}, err
	}
	lockFile, err := os.OpenFile(c.paths.LockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return protocol.HealthCheckResponse{}, fmt.Errorf("open daemon lock: %w", err)
	}
	defer lockFile.Close()
	if err := acquireFlock(ctx, lockFile); err != nil {
		if errors.Is(ctx.Err(), context.Canceled) {
			return protocol.HealthCheckResponse{}, ctx.Err()
		}
		return protocol.HealthCheckResponse{}, fmt.Errorf("flock daemon lock: %w", err)
	}
	defer func() { _ = syscall.Flock(int(lockFile.Fd()), syscall.LOCK_UN) }()

	// Double-check after acquiring lock in case another CLI started it concurrently.
	h, err := c.healthProbe(ctx, healthProbeTimeout)
	if err == nil {
		return h, nil
	}
	if errors.Is(ctx.Err(), context.Canceled) {
		return protocol.HealthCheckResponse{}, ctx.Err()
	}
	if body := c.probeErrorToBody(err); body != nil {
		return protocol.HealthCheckResponse{}, body
	}
	if err := ctx.Err(); err != nil {
		return protocol.HealthCheckResponse{}, err
	}
	if _, err := config.Load(c.paths); err != nil {
		return protocol.HealthCheckResponse{}, &protocol.ErrorBody{
			Code:      "invalid_config",
			Message:   fmt.Sprintf("Invalid config %s: %v", c.paths.ConfigPath, err),
			NextSteps: []string{"Fix " + c.paths.ConfigPath + " and retry."},
		}
	}

	exe, err := os.Executable()
	if err != nil {
		return protocol.HealthCheckResponse{}, err
	}
	if resolved, err := filepath.EvalSymlinks(exe); err == nil {
		exe = resolved
	}
	logFile, err := os.OpenFile(c.paths.DaemonLog, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return protocol.HealthCheckResponse{}, err
	}
	defer logFile.Close()
	cmd := exec.Command(exe, "daemon", "serve")
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	cmd.Env = append(workspace.SanitizeGitEnv(driver.SanitizeParentEnv(os.Environ())),
		"FORKEEP_HOME="+c.paths.DataDir,
		"FORKEEP_SOCK="+c.paths.SocketPath,
	)
	if err := ctx.Err(); err != nil {
		return protocol.HealthCheckResponse{}, err
	}
	if err := cmd.Start(); err != nil {
		return protocol.HealthCheckResponse{}, fmt.Errorf("start daemon: %w", err)
	}
	_ = cmd.Process.Release()
	return c.waitForHealth(ctx)
}

func (c *Client) waitForHealth(ctx context.Context) (protocol.HealthCheckResponse, error) {
	var lastErr error
	probeCap := min(healthProbeTimeout, 500*time.Millisecond)
	for ctx.Err() == nil {
		h, err := c.healthProbe(ctx, probeCap)
		if err == nil {
			return h, nil
		}
		if errors.Is(ctx.Err(), context.Canceled) {
			return protocol.HealthCheckResponse{}, ctx.Err()
		}
		if ClassifyProbeError(err) == ProbeAccessDenied {
			return protocol.HealthCheckResponse{}, c.probeErrorToBody(err)
		}
		lastErr = err
		timer := time.NewTimer(flockRetryInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
	}
	if errors.Is(ctx.Err(), context.Canceled) {
		return protocol.HealthCheckResponse{}, ctx.Err()
	}
	if lastErr != nil {
		return protocol.HealthCheckResponse{}, fmt.Errorf("daemon failed to become healthy within deadline (%v; see %s)", lastErr, c.paths.DaemonLog)
	}
	return protocol.HealthCheckResponse{}, fmt.Errorf("daemon failed to become healthy within deadline (see %s)", c.paths.DaemonLog)
}

func (c *Client) Call(ctx context.Context, path string, req any, out any) error {
	return c.do(ctx, http.MethodPost, path, req, out, true)
}

func (c *Client) CallWithCapability(ctx context.Context, capability, path string, req any, out any) error {
	h, err := c.ensureStartedHealth(ctx)
	if err != nil {
		return err
	}
	if !slices.Contains(h.Capabilities, capability) {
		flagName := strings.ReplaceAll(capability, "_", "-")
		if capability == "logs_stderr" {
			flagName = "stderr"
		}
		return &protocol.ErrorBody{
			Code:      "daemon_outdated",
			Message:   fmt.Sprintf("Running forkeepd does not support --%s.", flagName),
			NextSteps: []string{"Wait for active dispatches to finish, then run `forkeep daemon restart` and retry."},
		}
	}
	return c.do(ctx, http.MethodPost, path, req, out, false)
}

func (c *Client) Get(ctx context.Context, path string, out any) error {
	return c.do(ctx, http.MethodGet, path, nil, out, true)
}

func (c *Client) Shutdown(ctx context.Context, force bool) error {
	var out map[string]any
	path := "/v1/shutdown"
	if force {
		path += "?force=1"
	}
	return c.do(ctx, http.MethodPost, path, nil, &out, false)
}

func (c *Client) StreamLogs(ctx context.Context, dispatchID string, onEvent func(protocol.NormalizedEvent)) error {
	if err := c.EnsureStarted(ctx); err != nil {
		return err
	}
	u := "http://unix/v1/logs?dispatch=" + url.QueryEscape(dispatchID) + "&follow=1"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()

	if resp.Header.Get("Content-Type") == "application/json" {
		var env protocol.Envelope
		if err := json.NewDecoder(resp.Body).Decode(&env); err != nil {
			return err
		}
		if env.Error != nil {
			return env.Error
		}
		return errors.New("expected log stream")
	}
	r := bufio.NewReaderSize(resp.Body, 64*1024)
	for {
		line, err := r.ReadBytes('\n')
		if len(line) > 0 {
			trimmed := bytes.TrimSpace(line)
			if len(trimmed) > 0 {
				var ev protocol.NormalizedEvent
				if uerr := json.Unmarshal(trimmed, &ev); uerr != nil {
					return uerr
				}
				onEvent(ev)
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

func (c *Client) do(ctx context.Context, method, path string, reqBody any, out any, autoStart bool) error {
	if autoStart {
		if err := c.EnsureStarted(ctx); err != nil {
			return err
		}
	}
	var bodyReader io.Reader
	if reqBody != nil {
		b, err := json.Marshal(reqBody)
		if err != nil {
			return err
		}
		bodyReader = bytes.NewReader(b)
	}
	httpReq, err := http.NewRequestWithContext(ctx, method, "http://unix"+path, bodyReader)
	if err != nil {
		return err
	}
	if reqBody != nil {
		httpReq.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(httpReq)
	if err != nil {
		return err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()

	if (resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusMethodNotAllowed) &&
		!strings.HasPrefix(resp.Header.Get("Content-Type"), "application/json") {
		return &protocol.ErrorBody{
			Code:    "daemon_outdated",
			Message: fmt.Sprintf("Running forkeepd does not support %s %s.", method, path),
			NextSteps: []string{
				"Wait for active dispatches to finish, then run `forkeep daemon restart` and retry.",
			},
		}
	}
	var env protocol.Envelope
	if err := json.NewDecoder(resp.Body).Decode(&env); err != nil {
		return fmt.Errorf("decode daemon response: %w", err)
	}
	if !env.OK {
		if env.Error != nil {
			return env.Error
		}
		return errors.New("daemon returned error")
	}
	if out != nil && len(env.Result) > 0 {
		if err := json.Unmarshal(env.Result, out); err != nil {
			return fmt.Errorf("decode result: %w", err)
		}
	}
	return nil
}
