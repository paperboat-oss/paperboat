// Package store persists the edge's durable state (the usage reports not yet delivered; counters start anew with each
// process, under a new epoch) in one checksummed, versioned file with owner-only permissions. Load refuses a corrupt,
// over-permissive or unsupported-version file rather than starting from a guess.
package store

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/paperboat-oss/paperboat/edge/internal/usage"
	"github.com/paperboat-oss/paperboat/shared/strictjson"
)

const (
	CurrentVersion uint32 = 1
	maxFileBytes          = 16 << 20
	maxStateBytes         = maxFileBytes - 1024
)

var (
	ErrCorrupt = errors.New("edge store is corrupt")
	ErrUnsafe  = errors.New("edge store permissions are unsafe")
	ErrVersion = errors.New("edge store version is unsupported")
)

type State struct {
	Version      uint32           `json:"version"`
	CounterEpoch string           `json:"counter_epoch"`
	PendingUsage usage.QueueState `json:"pending_usage"`
}

type envelope struct {
	Version  uint32          `json:"version"`
	Checksum string          `json:"sha256"`
	State    json.RawMessage `json:"state"`
}

func Save(path string, state State) error {
	if path == "" || state.Version != CurrentVersion || state.CounterEpoch == "" || len(state.PendingUsage.Reports) > 100000 {
		return ErrCorrupt
	}
	stateBytes, err := json.Marshal(state)
	if err != nil {
		return fmt.Errorf("encode edge store: %w", err)
	}
	if len(stateBytes) > maxStateBytes {
		return ErrCorrupt
	}
	digest := sha256.Sum256(stateBytes)
	payload, err := json.Marshal(envelope{Version: CurrentVersion, Checksum: hex.EncodeToString(digest[:]), State: stateBytes})
	if err != nil {
		return fmt.Errorf("encode edge store envelope: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return fmt.Errorf("create edge store directory: %w", err)
	}
	temporary, err := os.CreateTemp(filepath.Dir(path), ".edge-state-*")
	if err != nil {
		return fmt.Errorf("create edge store temporary file: %w", err)
	}
	temporaryName := temporary.Name()
	defer os.Remove(temporaryName)
	if err := temporary.Chmod(0600); err != nil {
		_ = temporary.Close()
		return fmt.Errorf("set edge store permissions: %w", err)
	}
	if _, err := temporary.Write(payload); err != nil {
		_ = temporary.Close()
		return fmt.Errorf("write edge store: %w", err)
	}
	if err := temporary.Sync(); err != nil {
		_ = temporary.Close()
		return fmt.Errorf("sync edge store: %w", err)
	}
	if err := temporary.Close(); err != nil {
		return fmt.Errorf("close edge store: %w", err)
	}
	if err := os.Rename(temporaryName, path); err != nil {
		return fmt.Errorf("replace edge store: %w", err)
	}
	directory, err := os.Open(filepath.Dir(path))
	if err != nil {
		return fmt.Errorf("open edge store directory: %w", err)
	}
	defer directory.Close()
	if err := directory.Sync(); err != nil {
		return fmt.Errorf("sync edge store directory: %w", err)
	}
	return nil
}

const (
	leftMark = ".left-"
	taken    = ".taken"
)

// LeftPath is where the process with that counter epoch keeps its state once a replacement writes path.
func LeftPath(path, epoch string) string { return path + leftMark + epoch }

// TakeLeft passes on what replaced processes left beside path. A file goes once take has stored its state; one that take
// refuses stays for the next call. Each is renamed first: its process may still write a newer one.
func TakeLeft(path string, take func(State) error) error {
	entries, err := os.ReadDir(filepath.Dir(path))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read edge store directory: %w", err)
	}
	var result error
	for _, entry := range entries {
		if !strings.HasPrefix(entry.Name(), filepath.Base(path)+leftMark) {
			continue
		}
		left := filepath.Join(filepath.Dir(path), entry.Name())
		claimed := strings.TrimSuffix(left, taken) + taken
		if err := os.Rename(left, claimed); err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				result = errors.Join(result, fmt.Errorf("take a replaced edge's store: %w", err))
			}
			continue
		}
		state, err := Load(claimed)
		if err == nil {
			if err = take(state); err != nil {
				result = errors.Join(result, err)
				continue
			}
		} else { // it never gets readable: said once
			result = errors.Join(result, fmt.Errorf("read a replaced edge's store: %w", err))
		}
		if err := os.Remove(claimed); err != nil && !errors.Is(err, os.ErrNotExist) {
			result = errors.Join(result, fmt.Errorf("remove a replaced edge's store: %w", err))
		}
	}
	return result
}

func Load(path string) (State, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return State{}, err
	}
	if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm()&0077 != 0 {
		return State{}, ErrUnsafe
	}
	file, err := os.Open(path)
	if err != nil {
		return State{}, err
	}
	defer file.Close()
	limited := io.LimitReader(file, maxFileBytes+1)
	payload, err := io.ReadAll(limited)
	if err != nil {
		return State{}, fmt.Errorf("read edge store: %w", err)
	}
	if len(payload) > maxFileBytes {
		return State{}, ErrCorrupt
	}
	var wrapped envelope
	if err := decodeOne(payload, &wrapped); err != nil {
		return State{}, ErrCorrupt
	}
	if wrapped.Version != CurrentVersion {
		return State{}, ErrVersion
	}
	digest := sha256.Sum256(wrapped.State)
	if wrapped.Checksum != hex.EncodeToString(digest[:]) {
		return State{}, ErrCorrupt
	}
	var state State
	if err := decodeOne(wrapped.State, &state); err != nil || state.Version != CurrentVersion || state.CounterEpoch == "" || len(state.PendingUsage.Reports) > 100000 {
		return State{}, ErrCorrupt
	}
	return state, nil
}

// decodeOne reads exactly one JSON value. Fields this build does not know are ignored, so a store written by
// another build still loads after an update or a rollback.
// Integrity is the checksum over the stored bytes, which no field change invalidates.
func decodeOne(payload []byte, target any) error {
	if strictjson.Validate(payload, 64) != nil { // duplicate keys stay refused
		return ErrCorrupt
	}
	decoder := json.NewDecoder(bytes.NewReader(payload))
	if err := decoder.Decode(target); err != nil {
		return err
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return ErrCorrupt
	}
	return nil
}
