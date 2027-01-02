package edgehttp

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"time"

	"github.com/paperboat-oss/paperboat/edge/internal/datacarrier"
	"github.com/paperboat-oss/paperboat/shared/safego"
)

// A route has the carrier that serves it and the standbys it replaced, after a worker handover or a redial. Requests go to
// a live carrier whose host is not draining first, and to a standby only once its machine has answered: one that is gone
// without a word looks alive for a while. An idempotent request that fails on one before any response is retried once on
// another, as net/http replays a GET on a broken reused connection.

// runtimeCandidate is one carrier of a route with the channel closed when it is withdrawn.
type runtimeCandidate struct {
	route   RuntimeRoute
	revoked <-chan struct{}
}

// retireLocked ends the entry next replaces. A route the same machine's newer
// carrier took over becomes the standby, so its open streams (a held browser terminal, pb update)
// finish instead of being cut; anything else is withdrawn at once.
func (r *RuntimeRouteRegistry) retireLocked(old *runtimeRouteEntry, next RuntimeRoute) {
	live := old.route.Server != nil
	if live {
		select {
		case <-old.route.Server.Done():
			live = false
		default:
		}
	}
	if !live || old.route.Kind != next.Kind || old.route.Identity.HostID != next.Identity.HostID || old.route.Server == next.Server {
		old.close()
		return
	}
	entries := append(r.standby[old.route.RouteID], old)
	if len(entries) > maxStandbys {
		oldest := 0
		for i, entry := range entries {
			if entries[oldest].route.Server.NewerThan(entry.route.Server) {
				oldest = i
			}
		}
		entries[oldest].close()
		entries = slices.Delete(entries, oldest, oldest+1)
	}
	r.standby[old.route.RouteID] = entries
}

// maxStandbys bounds the connections a runtime route or a tunnel's session keeps besides the one that serves (each is one a
// redial or pb update replaced that still serves streams); the oldest closes first.
const maxStandbys = 8

// newestStandby is the index of the standby that connected last, of the live ones usable accepts; -1 when there is none.
func newestStandby(standbys []*runtimeRouteEntry, usable func(*datacarrier.Server) bool) int {
	newest := -1
	for i, standby := range standbys {
		server := standby.route.Server
		if server == nil || serverDone(server) || !usable(server) {
			continue
		}
		if newest < 0 || !standbys[newest].route.Server.NewerThan(server) {
			newest = i
		}
	}
	return newest
}

// promoteStandbyLocked makes the newest live standby of the route its serving carrier, so the loss of the serving
// connection does not leave the route unserved until the next pull attaches it again.
func (r *RuntimeRouteRegistry) promoteStandbyLocked(routeID string) {
	standbys := r.standby[routeID]
	// One whose host sent a goaway is left out: the next pull attaches a carrier that is staying.
	i := newestStandby(standbys, func(server *datacarrier.Server) bool { return !server.DrainingNow() })
	if i < 0 {
		return
	}
	next := standbys[i]
	r.standby[routeID] = append(standbys[:i:i], standbys[i+1:]...)
	if len(r.standby[routeID]) == 0 {
		delete(r.standby, routeID)
	}
	r.byRoute[routeID] = next
	r.byHost[next.host] = next
	next.promoted = true
	// The route stays attached here without a break, but requests wait for an answer: each of these may be dead.
	r.askAllLocked(next)
}

// askAllLocked asks the machine on every connection of serving's route that could take over.
func (r *RuntimeRouteRegistry) askAllLocked(serving *runtimeRouteEntry) {
	r.askLocked(serving)
	for _, standby := range r.standby[serving.route.RouteID] {
		if !standby.route.Server.DrainingNow() {
			r.askLocked(standby)
		}
	}
}

// answersLocked reports whether the serving connection may take a request now; r.mu is held, for reading at least. While it is
// silent the route's other connections are asked too.
func (r *RuntimeRouteRegistry) answersLocked(serving *runtimeRouteEntry) bool {
	if serving.route.Server.Answers() {
		return true
	}
	r.askAllLocked(serving)
	return false
}

// answers reports whether host's serving connection may take a request now.
func (r *RuntimeRouteRegistry) answers(host string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	serving := r.byHost[normalizeRuntimeHost(host)]
	return serving != nil && r.answersLocked(serving)
}

// askLocked lets entry take requests once its machine has answered.
func (r *RuntimeRouteRegistry) askLocked(entry *runtimeRouteEntry) {
	if !entry.asked.CompareAndSwap(false, true) {
		return
	}
	answer := entry.route.Server.Ask()
	go func() {
		defer safego.Report()
		select {
		case <-answer:
			r.mu.RLock()
			serving := r.byRoute[entry.route.RouteID]
			wait := serving != nil && serving != entry && !serving.promoted
			r.mu.RUnlock()
			if wait {
				serving.route.Server.Unresponsive(context.Background()) // it was asked at the same time, and may only be a moment slower
			}
			r.takeOver(entry)
		case <-entry.done:
		}
	}()
}

// takeOver makes a standby that answered the serving connection when the serving one does not answer, was only promoted and
// has not answered yet, or is an older connection of the same registration that answered sooner.
func (r *RuntimeRouteRegistry) takeOver(entry *runtimeRouteEntry) {
	r.mu.Lock()
	defer r.mu.Unlock()
	entry.asked.Store(false)
	entry.promoted = false
	routeID := entry.route.RouteID
	serving, i := r.byRoute[routeID], slices.Index(r.standby[routeID], entry)
	if serving == nil || i < 0 || entry.route.Server.DrainingNow() {
		return
	}
	if !serving.promoted && !serving.route.Server.Overdue() && (!entry.route.Server.NewerThan(serving.route.Server) || newerRuntimeRoute(entry.route, serving.route)) {
		return
	}
	r.standby[routeID][i] = serving
	r.byRoute[routeID] = entry
	r.byHost[entry.host] = entry
}

// dropStandbyLocked closes every standby of the route.
func (r *RuntimeRouteRegistry) dropStandbyLocked(routeID string) {
	for _, standby := range r.standby[routeID] {
		standby.close()
	}
	delete(r.standby, routeID)
}

// removeStandbyLocked closes and removes the route's standbys that match, and reports whether any did.
func (r *RuntimeRouteRegistry) removeStandbyLocked(routeID string, match func(*runtimeRouteEntry) bool) bool {
	kept, removed := r.standby[routeID][:0:0], false
	for _, standby := range r.standby[routeID] {
		if match(standby) {
			standby.close()
			removed = true
		} else {
			kept = append(kept, standby)
		}
	}
	if len(kept) == 0 {
		delete(r.standby, routeID)
	} else {
		r.standby[routeID] = kept
	}
	return removed
}

func (e *runtimeRouteEntry) candidate() runtimeCandidate {
	route := e.route
	route.Hostname = e.host
	return runtimeCandidate{route: route, revoked: e.done}
}

// candidates returns the connections of host's route a request may go to, one whose host is not draining first. It is empty
// while the serving one is silent: whichever answers first serves.
func (r *RuntimeRouteRegistry) candidates(host string) []runtimeCandidate {
	r.mu.RLock()
	defer r.mu.RUnlock()
	serving := r.byHost[normalizeRuntimeHost(host)]
	if serving == nil || !r.answersLocked(serving) {
		return nil
	}
	out := []runtimeCandidate{serving.candidate()}
	standbys := r.standby[serving.route.RouteID]
	i := newestStandby(standbys, func(server *datacarrier.Server) bool { return !server.Silent() })
	if i < 0 {
		return out
	}
	standby := standbys[i]
	if !serving.route.Server.DrainingNow() || standby.route.Server.DrainingNow() {
		return append(out, standby.candidate())
	}
	if !standby.route.Server.AnsweredWithin(standbyAnswerAge) {
		standby.route.Server.Ask() // the draining host serves until it has answered
		return out
	}
	return []runtimeCandidate{standby.candidate(), out[0]}
}

// standbyAnswerAge is how long the answer of a standby counts while the serving host drains.
const standbyAnswerAge = 5 * time.Second

// others returns the serving connection of failed's route and its newest live standby, each nil when there is none besides failed.
func (r *RuntimeRouteRegistry) others(failed RuntimeRoute) (serving, standby *runtimeCandidate) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if entry := r.byRoute[failed.RouteID]; entry != nil && entry.route.Server != failed.Server {
		candidate := entry.candidate()
		serving = &candidate
	}
	standbys := r.standby[failed.RouteID]
	if i := newestStandby(standbys, func(server *datacarrier.Server) bool { return server != failed.Server }); i >= 0 {
		candidate := standbys[i].candidate()
		standby = &candidate
	}
	return serving, standby
}

// roundTripCandidates sends request on the first candidate and retries once on another connection when
// the first failed before the request was sent, or, for a replayable request, before any
// response arrived. A slow origin (response header timeout) is not retried.
func (t *RuntimeRouteTransport) roundTripCandidates(request *http.Request, host string, candidates []runtimeCandidate) (*http.Response, error) {
	failed := candidates[0].route
	response, sent, err := t.roundTripRoute(request, host, failed, candidates[0].revoked, len(candidates) == 1)
	if err == nil || request.Context().Err() != nil {
		return response, err
	}
	serving, standby := t.registry.others(failed)
	retry := (serving != nil || standby != nil) && (!sent || replayableRequest(request)) && !errors.Is(err, ErrRuntimeRouteResponseHeaderTimeout)
	logCarrierRequestFailure(request, failed.RouteID, failed.Server, sent, retry, err)
	if !retry {
		return nil, err
	}
	next := t.nextCandidate(request.Context(), failed, standby)
	if next == nil {
		return nil, err
	}
	response, sent, err = t.roundTripRoute(request, host, next.route, next.revoked, true)
	if err != nil && request.Context().Err() == nil {
		logCarrierRequestFailure(request, next.route.RouteID, next.route.Server, sent, false, err)
	}
	return response, err
}

// nextCandidate waits for a connection besides failed that answers: the serving one, which may be a redial, else standby,
// which may be one that only finishes what it has. It is nil when none does in time.
func (t *RuntimeRouteTransport) nextCandidate(ctx context.Context, failed RuntimeRoute, standby *runtimeCandidate) (next *runtimeCandidate) {
	var answer <-chan struct{}
	if standby != nil {
		answer = standby.route.Server.Ask()
	}
	ready := func() bool {
		if serving, _ := t.registry.others(failed); serving != nil && !serving.route.Server.Silent() {
			next = serving
			return true
		}
		select {
		case <-answer:
			next = standby
			return true
		default:
			return false
		}
	}
	if !ready() {
		awaitCarrier(ctx, carrierReattachWait, ready)
	}
	return next
}
