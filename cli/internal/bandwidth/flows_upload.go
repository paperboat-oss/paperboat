package bandwidth

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/paperboat-oss/paperboat/cli/internal/atomicfile"
	"github.com/paperboat-oss/paperboat/cli/internal/filelock"
	"github.com/paperboat-oss/paperboat/shared/nativeflow"
)

// The flow log has its own small state file and its own POST: a flow bug can neither refuse the usage state nor
// hold back a billing report.
const maxFlowStateBytes = 2 << 20

// maxFlowBatches bounds one upload: the caps hold at most 2048 + 512 pending flows, ten batches of MaxFlows.
const maxFlowBatches = 16

// claimFlows makes one flow file this recorder's for as long as it lives: its rows are open streams too, which no other
// process may end or send. That is the usual file, or, while the worker before an update still holds it, one of its own.
// What ended workers left is taken over.
func (r *Recorder) claimFlows() {
	release, err := filelock.Try(r.flowsPath + ".lock")
	if errors.Is(err, filelock.ErrHeld) {
		r.flowsPath = strings.TrimSuffix(r.flowsPath, ".json") + "-" + newFlowID() + ".json"
		release, err = filelock.Try(r.flowsPath + ".lock")
	}
	if err != nil { // no file lock here: the recorder works as the only one
		release = func() error { return nil }
	}
	r.flowsRelease = release
	if state, found := r.readFlows(r.flowsPath); found {
		r.flowsImport(state)
	}
	r.takeLeftFlows()
}

// takeLeftFlows moves the rows of the flow files whose recorder ended into this one's. Each file stays, locked, until the
// rows are saved here (dropTakenFlows), so that a crash before loses none and nobody takes them a second time.
func (r *Recorder) takeLeftFlows() {
	usual := flowStatePath(r.path)
	entries, err := os.ReadDir(filepath.Dir(usual))
	if err != nil {
		return
	}
	own := strings.TrimSuffix(filepath.Base(usual), ".json") + "-"
	for _, entry := range entries {
		path := filepath.Join(filepath.Dir(usual), entry.Name())
		if path == r.flowsPath || path != usual && !(strings.HasPrefix(entry.Name(), own) && strings.HasSuffix(entry.Name(), ".json")) {
			continue
		}
		release, err := filelock.Try(path + ".lock")
		if err != nil {
			continue // its recorder lives, or this one has taken its rows
		}
		if state, found := r.readFlows(path); found {
			r.flowsImport(state)
			if r.flowsTaken == nil {
				r.flowsTaken = map[string]func() error{}
			}
			r.flowsTaken[path] = release
			if err := r.persistFlows(); err != nil {
				r.flowsReport.Fail(context.Background(), "diagnostic_storage", err)
			}
			r.dropTakenFlows()
			continue
		}
		filelock.Remove(path+".lock", release)
	}
}

// dropTakenFlows removes the files whose rows are saved in this recorder's own.
func (r *Recorder) dropTakenFlows() {
	for path, release := range r.flowsTaken {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			continue // kept locked until the next save
		}
		filelock.Remove(path+".lock", release)
		delete(r.flowsTaken, path)
	}
}

// readFlows reads a persisted flow log, whose open flows end host_restarted. A missing file is an empty log;
// an unreadable, oversized or corrupt one starts empty and is counted as dropped, never a reason to refuse to open.
func (r *Recorder) readFlows(path string) (state flowState, found bool) {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return state, false
	}
	if err == nil && !info.Mode().IsRegular() {
		err = errors.New("flow state is not a regular file")
	}
	var body []byte
	var file *os.File
	if err == nil {
		file, err = os.Open(path)
	}
	if err == nil {
		body, err = io.ReadAll(io.LimitReader(file, maxFlowStateBytes+1))
		err = errors.Join(err, file.Close())
	}
	if err == nil && len(body) > maxFlowStateBytes {
		err = errors.New("flow state exceeds storage limit")
	}
	if err == nil {
		err = json.Unmarshal(body, &state)
	}
	if err != nil {
		// Starts empty: the flows it held are lost (counted as dropped).
		r.flowsReport.Fail(context.Background(), "diagnostic_storage", err)
		state = flowState{Dropped: 1}
	}
	return state, true
}

// persistFlows writes the flow log to its own file (0600, atomic) when it changed since the last write: a failing
// upload retries every tick and must not rewrite an unchanged file each time. An over-cap log is not written: the
// last file stays and the in-memory log keeps uploading.
func (r *Recorder) persistFlows() error {
	value, err := json.Marshal(r.flowsExport())
	if err != nil {
		return err
	}
	if bytes.Equal(value, r.flowsSaved) {
		r.dropTakenFlows()
		return nil
	}
	if len(value) > maxFlowStateBytes {
		return errors.New("flow state exceeds storage limit")
	}
	if err := atomicfile.Write(r.flowsPath, value, atomicfile.CurrentOwnerOptions(0o600)); err != nil {
		return err
	}
	r.flowsSaved = value
	r.dropTakenFlows()
	return nil
}

// finishFlows saves the flow log at shutdown, with every row final that took further connections in: none comes any more. A
// failure is logged, never returned: the usage state decides shutdown.
func (r *Recorder) finishFlows() {
	if r.flowsRelease == nil {
		return
	}
	r.mu.Lock()
	for e := range r.flows.entries {
		e.span = 0
	}
	clear(r.flows.buckets)
	r.mu.Unlock()
	if err := r.persistFlows(); err != nil {
		r.flowsReport.Fail(context.Background(), "diagnostic_storage", err)
	}
}

// closeFlows sends the flow log once when the server answers and leaves the rest in the file for the next worker.
func (r *Recorder) closeFlows(ctx context.Context, answers bool) {
	if r.flowsRelease == nil {
		return
	}
	if answers && r.flowsDirty() {
		if err := r.sendFlows(ctx); err != nil {
			r.flowsReport.Fail(ctx, stageOf(err), err)
		}
	}
	err := r.persistFlows()
	if err != nil {
		r.flowsReport.Fail(context.Background(), "diagnostic_storage", err)
	}
	if left := r.flowsExport(); err == nil && len(left.Flows) == 0 && left.Dropped == 0 && r.flowsPath != flowStatePath(r.path) {
		_ = os.Remove(r.flowsPath)
	}
	for _, release := range r.flowsTaken { // not saved here: the next worker takes them
		_ = release()
	}
	r.flowsTaken = nil
	filelock.Remove(r.flowsPath+".lock", r.flowsRelease)
	r.flowsRelease = nil
}

// flowsDue reports whether the flush loop sends the flow log now: the back-off after a failed upload (retryWait) has
// passed, something changed, and this is the first send or batchInterval has passed since the last one that got through.
func (r *Recorder) flowsDue(now time.Time) bool {
	return !now.Before(r.flowsRetryAt) && r.flowsDirty() && (r.flowsSent.IsZero() || now.Sub(r.flowsSent) >= batchInterval)
}

// flushFlows uploads pending flows and saves what is left. The upload counts as sent only when the save also worked,
// so a failed save is tried again on the next tick. Only the flush loop calls it.
func (r *Recorder) flushFlows(ctx context.Context, now time.Time) error {
	err := r.sendFlows(ctx)
	if err != nil {
		r.flowsFailures++
		r.flowsRetryAt = time.Now().Add(retryWait(err, r.flowsFailures)) // from the answer, not the tick: the uploads before it took time
	} else {
		r.flowsFailures, r.flowsRetryAt = 0, time.Time{}
	}
	if saveErr := r.persistFlows(); saveErr != nil {
		return errors.Join(err, saveErr)
	}
	if err == nil {
		r.flowsSent = now
	}
	return err
}

// sendFlows uploads pending flows in batches of nativeflow.MaxFlows; each receipt drops what the server took or
// refused. A failed POST keeps everything for the next try, like the usage report.
func (r *Recorder) sendFlows(ctx context.Context) error {
	for range maxFlowBatches {
		flows, dropped, token := r.flowsPending(nativeflow.MaxFlows)
		if len(flows) == 0 && dropped == 0 {
			break
		}
		receipt, err := r.sink.ReportNativeFlows(ctx, nativeflow.Batch{Flows: flows, Dropped: dropped})
		if err != nil {
			return recorderFailure{"control_request", err}
		}
		rejected := make([]int, 0, len(receipt.Rejected))
		for _, i := range receipt.Rejected {
			if i >= 0 && i < len(flows) {
				rejected = append(rejected, i)
			}
		}
		if len(rejected) > 0 {
			// Refused flows are dropped: the evidence is lost, so this upload is no recovery.
			r.flowsRefused = true
			r.flowsReport.Fail(ctx, "delivery", errFlowsRefused)
		}
		r.flowsAck(token, rejected)
		if len(flows) == 0 {
			break // a dropped-only batch is sent once per upload
		}
	}
	return nil
}

// errFlowsRefused is an upload whose receipt refused some of its flows.
var errFlowsRefused = errors.New("native flows refused by the server")

// uploadFlows runs one flow upload from the flush loop; a failure is reported once until an upload gets through.
func (r *Recorder) uploadFlows(ctx context.Context, now time.Time) {
	r.flowsRefused = false
	request, stop := context.WithTimeout(ctx, 5*time.Second)
	err := r.flushFlows(request, now)
	stop()
	if ctx.Err() != nil {
		return
	}
	if err != nil {
		r.flowsReport.Fail(ctx, stageOf(err), err)
	} else if !r.flowsRefused {
		r.flowsReport.Succeed(ctx)
	}
}

func stageOf(err error) string {
	var failure recorderFailure
	if errors.As(err, &failure) {
		return failure.stage
	}
	return "diagnostic_storage"
}

// flowStatePath names the flow log after its recorder's usage file: hostd and the carrier each have their own usage
// file in one directory, and a shared flow file would let one replace the other's pending rows.
func flowStatePath(usagePath string) string {
	return strings.TrimSuffix(usagePath, ".json") + "-flows.json"
}
