package engine

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/QuakeWang/forkeep/internal/protocol"
	"github.com/QuakeWang/forkeep/internal/store"
)

const (
	defaultArtifactOlderThanSec int64 = 24 * 3600
	maxArtifactOlderThanSec     int64 = 3650 * 86400
)

var gcArtifactLogFiles = []string{"raw.stdout.log", "raw.stderr.log", "events.ndjson"}

func resolveDispatchesRoot(path string) (string, os.FileInfo, error) {
	dir := filepath.Clean(path)
	if !filepath.IsAbs(dir) {
		return "", nil, &protocol.ErrorBody{Code: "unsafe_dispatches_dir", Message: "Dispatches directory must be absolute."}
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return "", nil, err
	}
	if !info.IsDir() {
		return "", nil, &protocol.ErrorBody{Code: "unsafe_dispatches_dir", Message: "Dispatches directory is not a real directory."}
	}
	return dir, info, nil
}

func (e *Engine) GCArtifacts(ctx context.Context, req protocol.GCArtifactsRequest) (protocol.GCArtifactsResponse, error) {
	resp := protocol.GCArtifactsResponse{DryRun: req.DryRun, Items: make([]protocol.GCArtifactItem, 0)}
	sec := defaultArtifactOlderThanSec
	if req.OlderThanSec != nil {
		sec = *req.OlderThanSec
		if sec < 0 || sec > maxArtifactOlderThanSec {
			return resp, &protocol.ErrorBody{Code: "invalid_argument", Message: "older_than_sec must be between 0 and 315360000."}
		}
	}

	e.artifactGCMu.Lock()
	defer e.artifactGCMu.Unlock()
	var err error
	resp.ReclaimedBytes, err = e.visitGCArtifacts(ctx, sec, req.DryRun, func(item protocol.GCArtifactItem) {
		resp.Items = append(resp.Items, item)
	})
	return resp, err
}

// Doctor uses the same dry-run checks without retaining per-dispatch results.
func (e *Engine) visitGCArtifacts(ctx context.Context, sec int64, dryRun bool, visit func(protocol.GCArtifactItem)) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	rootDir, rootInfo, err := resolveDispatchesRoot(e.paths.DispatchesDir)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}

	var cutoff *int64
	if sec > 0 {
		ts := time.Now().Unix() - sec
		cutoff = &ts
	}
	candidates, err := e.store.ListGCArtifactCandidates(ctx, cutoff)
	if err != nil {
		return 0, err
	}
	var total int64
	for _, c := range candidates {
		item, include, reclaimed, err := e.gcArtifactCandidate(ctx, rootDir, rootInfo, c, dryRun)
		if err != nil {
			return total, err
		}
		if include {
			visit(item)
			total += reclaimed
		}
	}
	return total, nil
}

func (e *Engine) isDispatchLiveLocked(dispatchID string) bool {
	_, active := e.active[dispatchID]
	_, orphan := e.orphans[dispatchID]
	return active || orphan || len(e.logSubs[dispatchID]) > 0
}

func (e *Engine) isDispatchLive(dispatchID string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.isDispatchLiveLocked(dispatchID)
}

func (e *Engine) beginArtifactDelete(dispatchID string) (func(), bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.isDispatchLiveLocked(dispatchID) {
		return nil, false
	}
	done := make(chan struct{})
	e.gcDispatchID = dispatchID
	e.gcDone = done
	return func() {
		e.mu.Lock()
		e.gcDispatchID = ""
		e.gcDone = nil
		close(done)
		e.mu.Unlock()
	}, true
}

func (e *Engine) gcArtifactCandidate(ctx context.Context, rootDir string, rootInfo os.FileInfo, c store.GCArtifactCandidate, dryRun bool) (item protocol.GCArtifactItem, include bool, reclaimed int64, err error) {
	if err := ctx.Err(); err != nil {
		return item, false, 0, err
	}
	id := c.DispatchID
	item = protocol.GCArtifactItem{DispatchID: id, TaskID: c.TaskID}
	const liveReason = "dispatch is active, tracked as orphan, or streaming logs"
	if e.isDispatchLive(id) {
		item.Action, item.Reason = "retained_active", liveReason
		return item, true, 0, nil
	}
	item.Action = "retained_unsafe"
	if id == "" || id == "." || id == ".." || strings.ContainsAny(id, "/\\") || filepath.Base(id) != id {
		item.Reason = "invalid dispatch ID"
		return item, true, 0, nil
	}

	dispDir := filepath.Join(rootDir, id)
	info, err := os.Lstat(dispDir)
	if errors.Is(err, os.ErrNotExist) {
		return item, false, 0, nil
	}
	if err != nil {
		item.Reason = err.Error()
		return item, true, 0, nil
	}
	if !info.IsDir() {
		item.Reason = "dispatch directory is not a real directory"
		return item, true, 0, nil
	}

	dir := c.ArtifactDir
	if !filepath.IsAbs(dir) || dir != filepath.Clean(dir) || filepath.Base(dir) != id {
		item.Reason = "invalid artifact_dir"
		return item, true, 0, nil
	}
	parentInfo, err := os.Stat(filepath.Dir(dir))
	if err != nil || !os.SameFile(parentInfo, rootInfo) {
		item.Reason = "artifact_dir outside managed dispatches root"
		return item, true, 0, nil
	}

	type target struct {
		name string
		size int64
	}
	var targets []target
	for _, name := range gcArtifactLogFiles {
		fi, err := os.Lstat(filepath.Join(dispDir, name))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			item.Reason = err.Error()
			return item, true, 0, nil
		}
		if !fi.Mode().IsRegular() {
			item.Reason = fmt.Sprintf("%s is not a regular file", name)
			return item, true, 0, nil
		}
		targets = append(targets, target{name, fi.Size()})
	}
	if len(targets) == 0 {
		return item, false, 0, nil
	}
	if err := ctx.Err(); err != nil {
		return item, false, 0, err
	}
	if dryRun {
		if e.isDispatchLive(id) {
			item.Action, item.Reason = "retained_active", liveReason
			return item, true, 0, nil
		}
		item.Action = "would_remove"
		for _, f := range targets {
			item.Files = append(item.Files, f.name)
			item.ReclaimedBytes += f.size
		}
		return item, true, item.ReclaimedBytes, nil
	}

	finishDelete, ok := e.beginArtifactDelete(id)
	if !ok {
		item.Action, item.Reason = "retained_active", liveReason
		return item, true, 0, nil
	}
	defer finishDelete()

	item.Action = "removed"
	for _, f := range targets {
		if err := ctx.Err(); err != nil {
			return item, false, 0, err
		}
		err := os.Remove(filepath.Join(dispDir, f.name))
		switch {
		case err == nil:
			item.Files = append(item.Files, f.name)
			item.ReclaimedBytes += f.size
		case errors.Is(err, os.ErrNotExist):
			continue
		case item.Reason == "":
			item.Action, item.Reason = "remove_failed", err.Error()
		}
	}
	return item, len(item.Files) > 0 || item.Action == "remove_failed", item.ReclaimedBytes, nil
}
