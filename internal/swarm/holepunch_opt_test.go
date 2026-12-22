package swarm

import (
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/anacrolix/dht/v2/krpc"
	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	pp "github.com/anacrolix/torrent/peer_protocol"
	utHolepunch "github.com/anacrolix/torrent/peer_protocol/ut-holepunch"
)

type mockRelayPeer struct {
	t           *testing.T
	ln          net.Listener
	addr        string
	ready       chan struct{}
	hpRecv      chan utHolepunch.Msg
	mu          sync.Mutex
	conn        net.Conn
	clientHPID  byte
	clientPEXID byte
	closed      chan struct{}
	closeOnce   sync.Once
	wg          sync.WaitGroup
}

func startMockRelayPeer(t *testing.T, ih metainfo.Hash, peerID string, advertisePEX bool) *mockRelayPeer {
	t.Helper()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	rp := &mockRelayPeer{
		t:      t,
		ln:     ln,
		addr:   ln.Addr().String(),
		ready:  make(chan struct{}),
		hpRecv: make(chan utHolepunch.Msg, 16),
		closed: make(chan struct{}),
	}

	rp.wg.Add(1)
	go func() {
		defer rp.wg.Done()
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		rp.mu.Lock()
		rp.conn = conn
		rp.mu.Unlock()
		defer conn.Close()

		// Read BitTorrent handshake (68 bytes).
		var inHS [68]byte
		if _, err := io.ReadFull(conn, inHS[:]); err != nil {
			return
		}
		// Reply BitTorrent handshake with BEP 10 extended bit set.
		var outHS [68]byte
		outHS[0] = 19
		copy(outHS[1:20], "BitTorrent protocol")
		outHS[25] = 0x10 // BEP 10
		copy(outHS[28:48], ih[:])
		copy(outHS[48:68], peerID)
		if _, err := conn.Write(outHS[:]); err != nil {
			return
		}

		// Send BEP 10 extended handshake.
		m := map[string]int{
			string(utHolepunch.ExtensionName): 1,
		}
		if advertisePEX {
			m[string(pp.ExtensionNamePex)] = 2
		}
		extPayload := bencode.MustMarshal(struct {
			M map[string]int `bencode:"m"`
		}{M: m})
		if err := rp.writeExtended(0, extPayload); err != nil {
			return
		}

		var readyOnce sync.Once
		for {
			var lenBuf [4]byte
			if _, err := io.ReadFull(conn, lenBuf[:]); err != nil {
				return
			}
			msgLen := binary.BigEndian.Uint32(lenBuf[:])
			if msgLen == 0 {
				continue
			}
			if msgLen > 1<<20 {
				return
			}
			body := make([]byte, msgLen)
			if _, err := io.ReadFull(conn, body); err != nil {
				return
			}
			if body[0] != byte(pp.Extended) || len(body) < 2 {
				continue
			}
			extID := body[1]
			payload := body[2:]
			switch extID {
			case 0:
				var hs pp.ExtendedHandshakeMessage
				if err := bencode.Unmarshal(payload, &hs); err == nil {
					rp.mu.Lock()
					rp.clientHPID = byte(hs.M[utHolepunch.ExtensionName])
					rp.clientPEXID = byte(hs.M[pp.ExtensionNamePex])
					rp.mu.Unlock()
					readyOnce.Do(func() { close(rp.ready) })
				}
			case 1:
				var msg utHolepunch.Msg
				if err := msg.UnmarshalBinary(payload); err == nil {
					select {
					case rp.hpRecv <- msg:
					default:
					}
				}
			}
		}
	}()

	return rp
}

func (rp *mockRelayPeer) writeExtended(extID byte, payload []byte) error {
	rp.mu.Lock()
	conn := rp.conn
	rp.mu.Unlock()
	if conn == nil {
		return net.ErrClosed
	}
	var buf bytes.Buffer
	_ = binary.Write(&buf, binary.BigEndian, uint32(2+len(payload)))
	buf.WriteByte(byte(pp.Extended))
	buf.WriteByte(extID)
	buf.Write(payload)
	_, err := conn.Write(buf.Bytes())
	return err
}

func (rp *mockRelayPeer) sendPexAdded(t *testing.T, ap netip.AddrPort) {
	t.Helper()
	rp.mu.Lock()
	pexID := rp.clientPEXID
	rp.mu.Unlock()
	if pexID == 0 {
		t.Fatal("client did not advertise ut_pex")
	}
	msg := pp.PexMsg{
		Added:      krpc.CompactIPv4NodeAddrs{{IP: ap.Addr().AsSlice(), Port: int(ap.Port())}},
		AddedFlags: []pp.PexPeerFlags{pp.PexSupportsUtp | pp.PexHolepunchSupport},
	}
	payload := bencode.MustMarshal(&msg)
	if err := rp.writeExtended(pexID, payload); err != nil {
		t.Fatalf("sendPexAdded: %v", err)
	}
}

func (rp *mockRelayPeer) sendHolepunchErrorRaw(t *testing.T, ap netip.AddrPort, rawErrCode uint32) {
	t.Helper()
	rp.mu.Lock()
	hpID := rp.clientHPID
	rp.mu.Unlock()
	if hpID == 0 {
		t.Fatal("client did not advertise ut_holepunch")
	}
	var payload [12]byte
	payload[0] = byte(utHolepunch.Error)
	payload[1] = byte(utHolepunch.Ipv4)
	copy(payload[2:6], ap.Addr().AsSlice())
	binary.BigEndian.PutUint16(payload[6:8], ap.Port())
	binary.BigEndian.PutUint32(payload[8:12], rawErrCode)
	if err := rp.writeExtended(hpID, payload[:]); err != nil {
		t.Fatalf("sendHolepunchErrorRaw: %v", err)
	}
}

func (rp *mockRelayPeer) close() {
	rp.closeOnce.Do(func() {
		close(rp.closed)
		_ = rp.ln.Close()
		rp.mu.Lock()
		if rp.conn != nil {
			_ = rp.conn.Close()
		}
		rp.mu.Unlock()
	})
	rp.wg.Wait()
}

func newHolepunchTestClient(t *testing.T) *torrent.Client {
	t.Helper()
	cfg := torrent.NewDefaultClientConfig()
	cfg.NoDHT = true
	cfg.DisableIPv6 = true
	cfg.DisableUTP = true
	cfg.DisableTrackers = true
	cfg.DisableWebseeds = true
	cfg.DisableWebtorrent = true
	cfg.ListenPort = 0
	cfg.ListenHost = func(string) string { return "127.0.0.1" }
	cfg.NominalDialTimeout = 120 * time.Millisecond
	cfg.MinDialTimeout = 80 * time.Millisecond
	cfg.HeaderObfuscationPolicy = torrent.HeaderObfuscationPolicy{
		Preferred:        false,
		RequirePreferred: false,
	}
	cfg.DataDir = t.TempDir()
	cl, err := torrent.NewClient(cfg)
	if err != nil {
		t.Fatalf("torrent.NewClient: %v", err)
	}
	return cl
}

func parsePeerInfo(addrStr string) torrent.PeerInfo {
	ap := netip.MustParseAddrPort(addrStr)
	return torrent.PeerInfo{
		Addr:    net.TCPAddrFromAddrPort(ap),
		Trusted: true,
		Source:  torrent.PeerSourceDirect,
	}
}

func TestHolepunch_SkipsNonPEXRelay(t *testing.T) {
	ih := metainfo.Hash{41, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19}
	relay := startMockRelayPeer(t, ih, "-RP0001-000000000001", false)
	defer relay.close()

	cl := newHolepunchTestClient(t)
	defer cl.Close()

	tor, _ := cl.AddTorrentInfoHash(ih)
	defer tor.Drop()
	tor.AddPeers([]torrent.PeerInfo{parsePeerInfo(relay.addr)})

	select {
	case <-relay.ready:
	case <-time.After(3 * time.Second):
		t.Fatal("relay did not complete extended handshake")
	}

	target := netip.MustParseAddrPort("198.51.100.10:6881")
	tor.AddPeers([]torrent.PeerInfo{{
		Addr:   target,
		Source: torrent.PeerSourceTracker,
	}})

	select {
	case msg := <-relay.hpRecv:
		t.Fatalf("non-PEX relay unexpectedly received ut_holepunch msg: %+v", msg)
	case <-time.After(500 * time.Millisecond):
	}
}

func TestHolepunch_SuppressesRetriesAndNormalizesNoSupport(t *testing.T) {
	ih := metainfo.Hash{42, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19}
	relay1 := startMockRelayPeer(t, ih, "-RP0001-000000000011", true)
	defer relay1.close()
	relay2 := startMockRelayPeer(t, ih, "-RP0001-000000000022", true)
	defer relay2.close()

	cl := newHolepunchTestClient(t)
	defer cl.Close()

	tor, _ := cl.AddTorrentInfoHash(ih)
	defer tor.Drop()
	tor.AddPeers([]torrent.PeerInfo{parsePeerInfo(relay1.addr), parsePeerInfo(relay2.addr)})

	for i, r := range []*mockRelayPeer{relay1, relay2} {
		select {
		case <-r.ready:
		case <-time.After(3 * time.Second):
			t.Fatalf("relay %d did not complete extended handshake", i+1)
		}
	}

	t1 := netip.MustParseAddrPort("198.51.100.20:6881")
	t2 := netip.MustParseAddrPort("198.51.100.21:6881")

	waitRendezvous := func(r *mockRelayPeer, want netip.AddrPort, label string) {
		t.Helper()
		deadline := time.After(3 * time.Second)
		for {
			select {
			case msg := <-r.hpRecv:
				if msg.MsgType == utHolepunch.Rendezvous && msg.AddrPort == want {
					return
				}
			case <-deadline:
				t.Fatalf("timed out waiting for %s rendezvous to %v", label, want)
			}
		}
	}

	// 1. Relay 1 advertises T1 via PEX -> client sends Rendezvous(T1).
	// Reply with NotConnected (2); re-adding T1 must NOT trigger another Rendezvous on Relay 1.
	relay1.sendPexAdded(t, t1)
	waitRendezvous(relay1, t1, "relay1 T1")
	relay1.sendHolepunchErrorRaw(t, t1, uint32(utHolepunch.NotConnected))
	time.Sleep(50 * time.Millisecond)

	tor.AddPeers([]torrent.PeerInfo{{
		Addr:   t1,
		Source: torrent.PeerSourceTracker,
	}})
	select {
	case msg := <-relay1.hpRecv:
		if msg.AddrPort == t1 {
			t.Fatalf("relay1 unexpectedly retried rendezvous for T1 after NotConnected: %+v", msg)
		}
	case <-time.After(450 * time.Millisecond):
	}

	// 2. Relay 2 advertises T2 via PEX -> client sends Rendezvous(T2) to Relay 2.
	// Reply with little-endian NoSupport (0x03000000) to verify byte-swap normalization.
	relay2.sendPexAdded(t, t2)
	waitRendezvous(relay2, t2, "relay2 T2")
	relay2.sendHolepunchErrorRaw(t, t2, 0x03000000)
	time.Sleep(50 * time.Millisecond)

	// 3. Connect a fresh Relay 3 (new per-peer PEX window) advertising T2.
	// Torrent-wide NoSupport cache must suppress Rendezvous(T2) even on Relay 3.
	relay3 := startMockRelayPeer(t, ih, "-RP0001-000000000033", true)
	defer relay3.close()
	tor.AddPeers([]torrent.PeerInfo{parsePeerInfo(relay3.addr)})
	select {
	case <-relay3.ready:
	case <-time.After(3 * time.Second):
		t.Fatal("relay 3 did not complete extended handshake")
	}

	relay3.sendPexAdded(t, t2)
	select {
	case msg := <-relay3.hpRecv:
		if msg.AddrPort == t2 {
			t.Fatalf("relay3 unexpectedly sent rendezvous for NoSupport target T2: %+v", msg)
		}
	case <-time.After(450 * time.Millisecond):
	}
}
