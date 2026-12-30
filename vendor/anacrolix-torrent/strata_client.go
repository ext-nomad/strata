package torrent

import (
	"context"
	"net"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anacrolix/torrent/iplist"
)

type clientStrataState struct {
	dhtIPBlocklist *swappableIPBlocklist

	announceCooldownMu sync.Mutex
	announceFails      map[string]int
	announceCooldown   map[string]time.Time

	clientPeerBans
	clientBlocklistStats

	mappedUDPPort atomic.Int32
}

// SetMappedUDPPort sets the STUN-discovered external UDP port advertised to trackers and peers.
// A value of 0 falls back to the local listen port.
func (cl *Client) SetMappedUDPPort(port int) {
	if cl == nil {
		return
	}
	if port < 0 || port > 65535 {
		port = 0
	}
	cl.mappedUDPPort.Store(int32(port))
}

// MappedUDPPort returns the currently advertised external UDP port, or 0 if unset.
func (cl *Client) MappedUDPPort() int {
	if cl == nil {
		return 0
	}
	return int(cl.mappedUDPPort.Load())
}

// HolepunchConnectedCount returns the deduplicated number of peers connected via ut_holepunch.
func (cl *Client) HolepunchConnectedCount() int {
	if cl == nil {
		return 0
	}
	cl.rLock()
	defer cl.rUnlock()
	if len(cl.dialableOnlyAfterHolepunch) == 0 && len(cl.probablyOnlyConnectedDueToHolepunch) == 0 {
		return 0
	}
	count := len(cl.dialableOnlyAfterHolepunch)
	for addr := range cl.probablyOnlyConnectedDueToHolepunch {
		if _, dup := cl.dialableOnlyAfterHolepunch[addr]; !dup {
			count++
		}
	}
	return count
}

// SetIPBlocklist replaces the IP filter at runtime.
func (cl *Client) SetIPBlocklist(list iplist.Ranger) {
	cl.lock()
	defer cl.unlock()
	cl.ipBlockList = list
	if cl.dhtIPBlocklist != nil {
		cl.dhtIPBlocklist.set(list)
	}
}

type swappableIPBlocklist struct {
	mu    sync.RWMutex
	inner iplist.Ranger
}

func newSwappableIPBlocklist(initial iplist.Ranger) *swappableIPBlocklist {
	return &swappableIPBlocklist{inner: initial}
}

func (w *swappableIPBlocklist) set(list iplist.Ranger) {
	w.mu.Lock()
	w.inner = list
	w.mu.Unlock()
}

func (w *swappableIPBlocklist) Lookup(ip net.IP) (r iplist.Range, ok bool) {
	w.mu.RLock()
	inner := w.inner
	w.mu.RUnlock()
	if inner == nil {
		return
	}
	return inner.Lookup(ip)
}

func (w *swappableIPBlocklist) NumRanges() int {
	w.mu.RLock()
	inner := w.inner
	w.mu.RUnlock()
	if inner == nil {
		return 0
	}
	return inner.NumRanges()
}

const maxTrackedBlockedIPs = 65536

type BlockedRange struct {
	Description string `json:"description"`
	IPs         uint64 `json:"ips"`
}

func (cl *Client) IPBlocklistTopRanges(n int) []BlockedRange {
	if cl == nil {
		return nil
	}
	var out []BlockedRange
	cl.ipBlocklistByRange.Range(func(k, v any) bool {
		out = append(out, BlockedRange{k.(string), v.(*atomic.Uint64).Load()})
		return true
	})
	sort.Slice(out, func(i, j int) bool { return out[i].IPs > out[j].IPs })
	if n > 0 && len(out) > n {
		out = out[:n]
	}
	return out
}

func (cl *Client) IPBlocklistRejections() uint64 {
	if cl == nil {
		return 0
	}
	return cl.ipBlocklistRejections.Load()
}

func (cl *Client) IPBlocklistDistinctIPs() uint64 {
	if cl == nil {
		return 0
	}
	return cl.ipBlocklistDistinct.Load()
}

func (cl *Client) recordBlockedIP(ip net.IP, r iplist.Range) {
	cl.ipBlocklistRejections.Add(1)
	ipKey := ip.String()
	if _, seen := cl.ipBlocklistIPs.Load(ipKey); !seen && cl.ipBlocklistDistinct.Load() < maxTrackedBlockedIPs {
		if _, loaded := cl.ipBlocklistIPs.LoadOrStore(ipKey, struct{}{}); !loaded {
			cl.ipBlocklistDistinct.Add(1)
			c, _ := cl.ipBlocklistByRange.LoadOrStore(r.Description, new(atomic.Uint64))
			c.(*atomic.Uint64).Add(1)
		}
	}
}

func (cl *Client) dialOutgoing(ctx context.Context, opts outgoingConnOpts, dialPool *dialPool) {
	dialedAny := false
	for _, d := range cl.dialers {
		if opts.receivedHolepunchConnect && !parseNetworkString(d.DialerNetwork()).Udp {
			continue
		}
		dialPool.add(ctx, d)
		dialedAny = true
	}
	if !dialedAny {
		for _, d := range cl.dialers {
			dialPool.add(ctx, d)
		}
	}
}
