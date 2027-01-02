//go:build darwin || linux || windows

package runtime

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/paperboat-oss/paperboat/cli/internal/api"
	"github.com/paperboat-oss/paperboat/cli/internal/atomicfile"
	"github.com/paperboat-oss/paperboat/cli/internal/filelock"
	"github.com/paperboat-oss/paperboat/cli/internal/hostruntime/envinject"
)

// maximumKeptAnswers bounds the file: one per workspace and person who starts something on this machine.
const maximumKeptAnswers = 32

func (s *layerEnvironmentService) answersFile() string {
	return filepath.Join(s.stateRoot, "environment", "last-answers.json")
}

// restoreAnswers takes over the answers of the host process before this one, so that a machine that starts again while
// Paperboat cannot be reached still delivers ENV. They hold sealed keys only; the sealed values are in the layer store.
func (s *layerEnvironmentService) restoreAnswers(ctx context.Context) {
	s.restore.Do(func() {
		keys, err := productionEnvironmentKeySourceForState(s.stateRoot, s.registration)
		if err != nil {
			return // the lookup says so
		}
		answers, err := envinject.ReadAnswers(context.WithoutCancel(ctx), s.answersFile(), keys)
		if err != nil {
			slog.Warn("the ENV answers kept from before the restart cannot be used", "error", err)
			return
		}
		s.lookupMu.Lock()
		for _, answer := range answers {
			if _, newer := s.lastLayers[answer.Context]; !newer {
				if s.lastLayers == nil {
					s.lastLayers = map[envinject.LaunchContext]layerAnswer{}
				}
				s.lastLayers[answer.Context] = layerAnswer{bundle: answer.Bundle, moves: answer.Moves, restored: true}
			}
		}
		s.lookupMu.Unlock()
		if len(answers) == 0 {
			return
		}
		// Who this machine's ENV is for, until it can register again.
		s.mu.Lock()
		if s.layerRecipient.RecipientAccount == "" {
			s.layerRecipient = answers[0].Bundle.Recipient
		}
		s.mu.Unlock()
	})
}

// keptContexts are the launch contexts whose good answer is kept, the newest first. The caller holds lookupMu.
func (s *layerEnvironmentService) keptContexts() []envinject.LaunchContext {
	contexts, moves := make([]envinject.LaunchContext, 0, len(s.lastLayers)), s.moves()
	for binding, answer := range s.lastLayers {
		if answer.err == nil && answer.current(moves) {
			contexts = append(contexts, binding)
		}
	}
	slices.SortFunc(contexts, func(a, b envinject.LaunchContext) int {
		return cmp.Or(cmp.Compare(s.lastLayers[b].order, s.lastLayers[a].order), cmp.Compare(a.WorkspaceID, b.WorkspaceID), cmp.Compare(a.ActorAccountID, b.ActorAccountID))
	})
	return contexts[:min(len(contexts), maximumKeptAnswers)]
}

// keptLayers are the kept answers, the newest first: the layer store holds their sealed values.
func (s *layerEnvironmentService) keptLayers() []api.VaultLayerContext {
	s.lookupMu.Lock()
	defer s.lookupMu.Unlock()
	var kept []api.VaultLayerContext
	for _, binding := range s.keptContexts() {
		kept = append(kept, s.lastLayers[binding].bundle)
	}
	return kept
}

// answerMark is when the newest answer for a launch context was asked for, by any worker, and whether it was a refusal.
// The order of lookups counts in one worker only.
type answerMark struct {
	Context envinject.LaunchContext `json:"context"`
	Asked   time.Time               `json:"asked"`
	Refused bool                    `json:"refused"`
}

func (s *layerEnvironmentService) marksFile() string {
	return filepath.Join(s.stateRoot, "environment", "last-answers-asked.json")
}

// answerMarks reads the marks. Without them, or after the clock was set back, a refusal counts as the newest answer.
func (s *layerEnvironmentService) answerMarks() map[envinject.LaunchContext]answerMark {
	var saved []answerMark
	if raw, err := os.ReadFile(s.marksFile()); err != nil || json.Unmarshal(raw, &saved) != nil {
		return map[envinject.LaunchContext]answerMark{}
	}
	marks, now := make(map[envinject.LaunchContext]answerMark, len(saved)), time.Now()
	for _, mark := range saved {
		if !mark.Asked.After(now) {
			marks[mark.Context] = mark
		}
	}
	return marks
}

// markAnswer records an answer unless a later one is known, and says whether it did. The caller holds saveMu and the
// file lock.
func (s *layerEnvironmentService) markAnswer(mark answerMark) bool {
	marks := s.answerMarks()
	last := marks[mark.Context]
	if last.Asked.After(mark.Asked) {
		return false
	}
	if last.Refused && !mark.Refused {
		s.savedLayers = nil // another worker may have taken the answer out
	}
	marks[mark.Context] = mark
	saved := slices.SortedFunc(maps.Values(marks), func(a, b answerMark) int { return b.Asked.Compare(a.Asked) })
	raw, err := json.Marshal(saved[:min(len(saved), 4*maximumKeptAnswers)])
	if err == nil {
		options := atomicfile.CurrentOwnerOptions(0o600)
		options.Volatile = true // it orders the answers of workers that run now
		err = atomicfile.Write(s.marksFile(), raw, options)
	}
	if err != nil {
		slog.Warn("the time of an ENV answer could not be recorded", "error", err)
	}
	return true
}

// Retire leaves the kept answers to the next worker: this one's may be older. Only a refusal it still gets, and that is
// the newest answer, takes the answer before it away (withdrawAnswer).
func (s *layerEnvironmentService) Retire() {
	if s == nil {
		return
	}
	s.saveMu.Lock()
	defer s.saveMu.Unlock()
	s.retired = false
}

// keepAnswer saves Paperboat's answer for binding, asked for at asked.
func (s *layerEnvironmentService) keepAnswer(binding envinject.LaunchContext, asked time.Time, refused bool) {
	s.saveMu.Lock()
	defer s.saveMu.Unlock()
	if s.retired && !refused {
		return
	}
	defer filelock.Briefly(s.answersFile() + ".lock")()
	if !s.markAnswer(answerMark{Context: binding, Asked: asked, Refused: refused}) && refused {
		return
	}
	if s.retired {
		s.withdrawAnswer(binding)
	} else {
		s.saveAnswersLocked()
	}
}

// withdrawAnswer takes the answer for binding out of the file and leaves the others. The caller holds saveMu and the
// file lock.
func (s *layerEnvironmentService) withdrawAnswer(binding envinject.LaunchContext) {
	if !envinject.MayHoldAnswer(s.answersFile(), binding) {
		return
	}
	keys, err := productionEnvironmentKeySourceForState(s.stateRoot, s.registration)
	var left []envinject.Answer
	if err == nil {
		left, err = envinject.ReadAnswers(context.Background(), s.answersFile(), keys)
	}
	left = slices.DeleteFunc(left, func(answer envinject.Answer) bool { return answer.Context == binding })
	if err == nil && len(left) > 0 {
		err = envinject.WriteAnswers(context.Background(), s.answersFile(), keys, left)
	}
	if err != nil || len(left) == 0 { // one that cannot be changed must not come back
		err = errors.Join(err, os.Remove(s.answersFile()))
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		slog.Warn("a refused ENV answer could not be taken out of those kept for a restart", "error", err)
	}
}

// saveAnswers writes the good answers when they changed. A refusal is left out, which takes the answer before it away.
func (s *layerEnvironmentService) saveAnswers() {
	s.saveMu.Lock()
	defer s.saveMu.Unlock()
	if s.retired {
		return
	}
	defer filelock.Briefly(s.answersFile() + ".lock")()
	s.saveAnswersLocked()
}

// saveAnswersLocked is saveAnswers for a caller that holds saveMu and the file lock.
func (s *layerEnvironmentService) saveAnswersLocked() {
	marks := s.answerMarks()
	s.lookupMu.Lock()
	// What another worker was refused since is gone here too.
	maps.DeleteFunc(s.lastLayers, func(binding envinject.LaunchContext, last layerAnswer) bool {
		return last.err == nil && marks[binding].Refused && marks[binding].Asked.After(last.asked)
	})
	contexts := s.keptContexts()
	slices.SortFunc(contexts, func(a, b envinject.LaunchContext) int { // the same answers are the same file
		return cmp.Or(cmp.Compare(a.WorkspaceID, b.WorkspaceID), cmp.Compare(a.ActorAccountID, b.ActorAccountID))
	})
	answers := make([]envinject.Answer, 0, len(contexts))
	for _, binding := range contexts {
		answers = append(answers, envinject.Answer{Context: binding, Bundle: s.lastLayers[binding].bundle, Moves: s.lastLayers[binding].moves})
	}
	s.lookupMu.Unlock()
	raw, err := json.Marshal(answers)
	if err != nil {
		return
	}
	_, statErr := os.Lstat(s.answersFile())
	if bytes.Equal(raw, s.savedLayers) && (statErr == nil || len(answers) == 0) {
		return
	}
	if len(answers) == 0 {
		if err := os.Remove(s.answersFile()); err != nil && !errors.Is(err, os.ErrNotExist) {
			slog.Warn("the ENV answers kept for a restart could not be removed", "error", err)
			return
		}
		s.savedLayers = raw
		return
	}
	keys, err := productionEnvironmentKeySourceForState(s.stateRoot, s.registration)
	if err == nil {
		err = envinject.WriteAnswers(context.Background(), s.answersFile(), keys, answers)
	}
	if err != nil {
		slog.Warn("the ENV answers could not be kept for a restart", "error", err)
		_ = os.Remove(s.answersFile()) // an older answer must not come back
		s.savedLayers = nil
		return
	}
	s.savedLayers = raw
}
