package edgehttp

import (
	"errors"
	"net/http"
	"slices"

	"github.com/paperboat-oss/paperboat/edge/internal/datacarrier"
)

// A route has at most two carriers here: the current one and, for a moment after a worker handover, the
// standby it replaced. Requests go to a live carrier whose host is not draining first; an idempotent
// request that fails on one before any response is retried once on the other, as net/http replays a GET
// on a broken reused connection.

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

// candidates returns the live carriers of host's route, one whose host is not draining first.
func (r *RuntimeRouteRegistry) candidates(host string) []runtimeCandidate {
	current, revoked, ok := r.acquire(host)
	if !ok || current.Server == nil {
		return nil
	}
	out := []runtimeCandidate{{route: current, revoked: revoked}}
	r.mu.RLock()
	standbys := r.standby[current.RouteID]
	i := newestStandby(standbys, func(*datacarrier.Server) bool { return true })
	if i < 0 {
		r.mu.RUnlock()
		return out
	}
	standby, route := standbys[i], standbys[i].route
	r.mu.RUnlock()
	route.Hostname = current.Hostname
	out = append(out, runtimeCandidate{route: route, revoked: standby.done})
	if current.Server.DrainingNow() && !route.Server.DrainingNow() {
		out[0], out[1] = out[1], out[0]
	}
	return out
}

// roundTripCandidates sends request on the first candidate and retries once on the second when
// the first failed before the request was sent, or, for a replayable request, before any
// response arrived. A slow origin (response header timeout) is not retried.
func (t *RuntimeRouteTransport) roundTripCandidates(request *http.Request, host string, candidates []runtimeCandidate) (*http.Response, error) {
	for index, candidate := range candidates {
		last := index == len(candidates)-1
		response, sent, err := t.roundTripRoute(request, host, candidate.route, candidate.revoked, last)
		if err == nil || request.Context().Err() != nil {
			return response, err
		}
		retry := !last && (!sent || replayableRequest(request)) && !errors.Is(err, ErrRuntimeRouteResponseHeaderTimeout)
		logCarrierRequestFailure(request, candidate.route.RouteID, candidate.route.Server, sent, retry, err)
		if !retry {
			return response, err
		}
	}
	return nil, ErrRuntimeRouteTransport
}
