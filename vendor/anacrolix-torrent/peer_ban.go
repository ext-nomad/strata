package torrent

import (
	"sync"
	"sync/atomic"

	"github.com/anacrolix/log"
)

// clientPeerBans holds per-client explicit IP ban state.
// Unlike badPeerIPs (netip.Addr), string keys avoid IPv4/IPv6 normalization mismatches.
// Populated either immediately (certain attribution: sole dirtier of a piece) or once a peer
// accumulates >= badPeerThreshold corrupt pieces (uncertain attribution: multi-dirtier) -
// badPeerThreshold is defined at its call site in torrent.go, not here.
type clientPeerBans struct {
	bannedIPs sync.Map
	// onBan, when set, is invoked once per newly banned IP (used by Strata to
	// persist bans). Set at startup before the client connects; called from a goroutine.
	onBan atomic.Pointer[func(string)]
}

// clientBlocklistStats holds per-client IP blocklist rejection statistics.
type clientBlocklistStats struct {
	ipBlocklistRejections atomic.Uint64
	ipBlocklistIPs        sync.Map
	ipBlocklistDistinct   atomic.Uint64
	ipBlocklistByRange    sync.Map
}

// SetOnBan registers the new-ban callback for this client. Call before the client connects.
func (cl *Client) SetOnBan(f func(ip string)) {
	if cl == nil {
		return
	}
	if f == nil {
		cl.onBan.Store(nil)
	} else {
		cl.onBan.Store(&f)
	}
}

func (cl *Client) notifyBan(ip string) {
	if cl == nil {
		return
	}
	if fp := cl.onBan.Load(); fp != nil && *fp != nil {
		go (*fp)(ip)
	}
}

func (cl *Client) isExplicitlyBanned(ip string) bool {
	if cl == nil {
		return false
	}
	_, ok := cl.bannedIPs.Load(ip)
	return ok
}

// LoadBans seeds the client's ban set from persisted state without firing the callback.
func (cl *Client) LoadBans(ips []string) {
	if cl == nil {
		return
	}
	for _, ip := range ips {
		cl.bannedIPs.Store(ip, struct{}{})
	}
}

// BannedCount returns the number of banned IPs on this client (persisted + current session).
func (cl *Client) BannedCount() int {
	if cl == nil {
		return 0
	}
	n := 0
	cl.bannedIPs.Range(func(_, _ any) bool {
		n++
		return true
	})
	return n
}

// ResetBans clears all banned IPs on this client.
func (cl *Client) ResetBans() {
	if cl == nil {
		return
	}
	cl.bannedIPs.Range(func(k, _ any) bool {
		cl.bannedIPs.Delete(k)
		return true
	})
}

func (t *Torrent) recordSoleDirtierBan(pc *PeerConn, piece pieceIndex) {
	ip := pc.remoteIp()
	if ip == nil {
		return
	}
	ipStr := ip.String()
	if _, alreadyBanned := t.cl.bannedIPs.LoadOrStore(ipStr, struct{}{}); !alreadyBanned {
		t.logger.Levelf(log.Warning,
			"[PeerBan] evicting peer %v: sole dirtier of piece %v — ban applied",
			ipStr, piece)
		t.cl.notifyBan(ipStr)
	}
}

func (t *Torrent) recordSmartBan(peer bannableAddr, index pieceIndex) {
	ipStr := peer.Unmap().String()
	if _, alreadyBanned := t.cl.bannedIPs.LoadOrStore(ipStr, struct{}{}); !alreadyBanned {
		t.logger.Levelf(log.Warning,
			"[PeerBan] smart banned peer %v for piece %v — ban applied",
			ipStr, index)
		t.cl.notifyBan(ipStr)
	}
}
