//go:build linux || darwin || windows

package machineguard

// Revision orders machine guards across development builds, whose versions do not order: the guard is one per machine
// and shared by every OS user's install, so an install replaces it only with a higher revision. Bump it with any change
// to this package's code; TestGuardRevisionMatchesItsSource fails until you do.
const Revision = 97

// RevisionSourceSHA256 is the hash of this package's and privatedomain's code (non-test .go files except this one) that
// Revision describes. Update it together with Revision.
const RevisionSourceSHA256 = "5508f9923af5900e5c1a1ab2986c14c5e7eeb68497391e7b95c644044015a08f"
