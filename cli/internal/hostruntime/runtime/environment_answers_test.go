//go:build darwin || linux

package runtime

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/paperboat-oss/paperboat/cli/internal/hostruntime/envinject"
	"github.com/paperboat-oss/paperboat/cli/internal/hostruntime/runtimeidentity"
)

// A machine that starts again while Paperboat cannot be reached still delivers the ENV it last got, from sealed files only;
// after a refusal there is nothing left to deliver.
func TestLastAnswerOutlivesARestart(t *testing.T) {
	plane := newLayerControlPlane(t)
	const values = "[VALUE=one] <nil>"
	if got := plane.launched(); got != values {
		t.Fatal(got)
	}
	first := plane.service
	offline := roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
	})
	restart := func(transport http.RoundTripper) {
		plane.service = newLayerEnvironmentService(first.stateRoot, first.base, transport, first.registration, first.credentials, first.observationCredentials)
	}
	raw, err := os.ReadFile(first.answersFile())
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, []byte("VALUE")) {
		t.Fatal("a name is on the disk in the clear")
	}
	restart(offline)
	if got := plane.launched(); got != values {
		t.Fatalf("offline after a restart: %s", got)
	}
	if _, err := plane.service.ownerLaunchContext(context.Background(), "personal", "account_1"); err != nil {
		t.Fatalf("pb env offline after a restart: %v", err)
	}
	if _, err := plane.service.ownerLaunchContext(context.Background(), "personal", "account_2"); err == nil {
		t.Fatal("another account was taken for the owner")
	}
	// A busy or broken Paperboat does not answer: the ENV stays, now and after the next restart.
	for _, status := range []int{http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable} {
		busy := roundTripFunc(func(request *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"error":{"code":"unavailable"}}`)), Request: request}, nil
		})
		restart(first.transport)
		if got := plane.launched(); got != values {
			t.Fatal(got)
		}
		plane.service.transport = busy
		if got := plane.launched(); got != values {
			t.Fatalf("%d: %s", status, got)
		}
		restart(busy)
		if got := plane.launched(); got != values {
			t.Fatalf("%d after a restart: %s", status, got)
		}
		if _, err := plane.service.ownerLaunchContext(context.Background(), "personal", "account_1"); err != nil {
			t.Fatalf("pb env, %d after a restart: %v", status, err)
		}
	}
	if kept := plane.service.keptLayers(); len(kept) != 1 || len(kept[0].Layers) != 1 {
		t.Fatalf("the layer store is told of %+v", kept)
	}
	restart(first.transport)
	plane.mu.Lock()
	plane.withdrawn = true
	plane.mu.Unlock()
	if got := plane.launched(); got == values {
		t.Fatal("a refused machine got its values")
	}
	restart(offline)
	if got := plane.launched(); got == values {
		t.Fatal("the values from before the refusal came back")
	}
	if err := os.WriteFile(first.answersFile(), bytes.Replace(raw, []byte("account_1"), []byte("account_9"), 1), 0o600); err != nil {
		t.Fatal(err)
	}
	restart(offline)
	if got := plane.launched(); got == values {
		t.Fatal("a changed file was believed")
	}
}

// After an update the old worker still looks ENV up for its open connections: that leaves the new worker's answers as they
// are, and a refusal the old one gets still takes the answer away.
func TestARetiredWorkerLeavesTheKeptAnswers(t *testing.T) {
	plane := newLayerControlPlane(t)
	const values = "[VALUE=one] <nil>"
	if got := plane.launched(); got != values {
		t.Fatal(got)
	}
	old := plane.service
	next := newLayerEnvironmentService(old.stateRoot, old.base, old.transport, old.registration, old.credentials, old.observationCredentials)
	old.Retire()
	plane.set("two")
	plane.service = next
	if got := plane.launched(); got != "[VALUE=two] <nil>" {
		t.Fatal(got)
	}
	saved, err := os.ReadFile(old.answersFile())
	if err != nil {
		t.Fatal(err)
	}
	old.saveAnswers()
	old.savedLayers = nil
	old.saveAnswers()
	if after, err := os.ReadFile(old.answersFile()); err != nil || !bytes.Equal(after, saved) {
		t.Fatalf("the retired worker wrote the file: %v", err)
	}
	plane.mu.Lock()
	plane.withdrawn = true
	plane.mu.Unlock()
	plane.service = old
	if got := plane.launched(); got == values {
		t.Fatal("a refused machine got its values")
	}
	if _, err := os.Stat(old.answersFile()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the refused answer is still kept: %v", err)
	}
}

// The refusal of a retired worker's slow lookup leaves the answer the next worker asked for later; its refusal that is the
// newest answer takes the ENV away, and the next worker does not bring it back.
func TestARetiredWorkersLateRefusalLeavesTheNewerAnswer(t *testing.T) {
	plane := newLayerControlPlane(t)
	const values = "[VALUE=one] <nil>"
	old := plane.service
	worker := func(transport http.RoundTripper) *layerEnvironmentService {
		return newLayerEnvironmentService(old.stateRoot, old.base, transport, old.registration, old.credentials, old.observationCredentials)
	}
	offline := roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
	})
	next := worker(old.transport)
	launch := func(service *layerEnvironmentService) string {
		plane.service = service
		return plane.launched()
	}
	answerWith := func(withdrawn bool, hold func()) {
		plane.mu.Lock()
		defer plane.mu.Unlock()
		plane.withdrawn, plane.hold = withdrawn, hold
	}
	for _, service := range []*layerEnvironmentService{old, next} {
		if got := launch(service); got != values {
			t.Fatal(got)
		}
	}
	old.Retire()
	binding, _ := envinject.LaunchContextFrom(plane.launch)
	lookUp := func() *layerLookup {
		lookup := newLayerLookup()
		old.lookupMu.Lock()
		defer old.lookupMu.Unlock()
		old.sendLayerLookup(context.WithoutCancel(plane.launch), binding, lookup)
		return lookup
	}

	reached, release := make(chan struct{}), make(chan struct{})
	answerWith(true, func() { close(reached); <-release })
	slow := lookUp()
	<-reached
	answerWith(false, nil)
	got := launch(next) // the same answer as before, asked for later
	close(release)
	<-slow.done
	if got != values {
		t.Fatal(got)
	}
	if slow.err == nil {
		t.Fatal("the slow lookup was not refused")
	}
	if got := launch(worker(offline)); got != values {
		t.Fatalf("offline after a late refusal: %s", got)
	}

	answerWith(true, nil)
	<-lookUp().done
	if got := launch(worker(offline)); got == values {
		t.Fatal("the values from before the newest refusal came back")
	}
	next.saveAnswers()
	if got := launch(worker(offline)); got == values {
		t.Fatal("the next worker brought the refused values back")
	}
	answerWith(false, nil)
	if got := launch(next); got != values {
		t.Fatal(got)
	}
	if got := launch(worker(offline)); got != values {
		t.Fatalf("offline after the access came back: %s", got)
	}
}

// Without the key a refusal leaves a file that has no answer for it, and removes one that has.
func TestARefusalWithoutTheKeyLeavesTheOthersAnswers(t *testing.T) {
	plane := newLayerControlPlane(t)
	if got := plane.launched(); got != "[VALUE=one] <nil>" {
		t.Fatal(got)
	}
	service := plane.service
	binding, _ := envinject.LaunchContextFrom(plane.launch)
	service.Retire()
	service.registration = runtimeidentity.Registration{}
	other := envinject.LaunchContext{WorkspaceID: "personal", ActorAccountID: "account_2"}
	service.keepAnswer(other, time.Now(), true)
	if _, err := os.Stat(service.answersFile()); err != nil {
		t.Fatalf("the answers of others are gone: %v", err)
	}
	service.keepAnswer(binding, time.Now(), true)
	if _, err := os.Stat(service.answersFile()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the refused answer is still kept: %v", err)
	}
}
