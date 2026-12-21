package torrent

import (
	"sync"
	"sync/atomic"
)

// Explicit IP ban set, keyed by IP string.
// Unlike badPeerIPs (netip.Addr), string keys avoid IPv4/IPv6 normalization mismatches.
// Populated either immediately (certain attribution: sole dirtier of a piece) or once a peer
// accumulates >= badPeerThreshold corrupt pieces (uncertain attribution: multi-dirtier) -
// badPeerThreshold is defined at its call site in torrent.go, not here.
var bannedIPs sync.Map

// onBan, when set, is invoked once per newly banned IP (used by the TorrentDB layer to
// persist bans). Set at startup before the client connects; called from a goroutine.
var onBan atomic.Pointer[func(string)]

// SetOnBan registers the new-ban callback. Call before the client starts.
func SetOnBan(f func(ip string)) {
	if f == nil {
		onBan.Store(nil)
	} else {
		onBan.Store(&f)
	}
}

func notifyBan(ip string) {
	if fp := onBan.Load(); fp != nil && *fp != nil {
		go (*fp)(ip)
	}
}

// LoadBans seeds the ban set from persisted state without firing the callback.
func LoadBans(ips []string) {
	for _, ip := range ips {
		bannedIPs.Store(ip, struct{}{})
	}
}

// BannedCount returns the number of banned IPs (persisted + current session).
func BannedCount() int {
	n := 0
	bannedIPs.Range(func(_, _ any) bool {
		n++
		return true
	})
	return n
}

// ResetBans clears all banned IPs.
// Used by E2E test harnesses to guarantee isolation between subtests.
func ResetBans() {
	bannedIPs.Range(func(k, _ any) bool {
		bannedIPs.Delete(k)
		return true
	})
}
