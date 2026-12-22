package swarm

import (
	"context"
	"encoding/binary"
	"net"
	"net/netip"
	"sync"
	"testing"
	"time"
)

func buildSTUNSuccessResp(txID [12]byte, attrType uint16, ip [4]byte, port uint16) []byte {
	var pkt [32]byte
	binary.BigEndian.PutUint16(pkt[0:2], stunBindingSuccess)
	binary.BigEndian.PutUint16(pkt[2:4], 12)
	binary.BigEndian.PutUint32(pkt[4:8], stunMagicCookie)
	copy(pkt[8:20], txID[:])

	binary.BigEndian.PutUint16(pkt[20:22], attrType)
	binary.BigEndian.PutUint16(pkt[22:24], 8)
	pkt[24] = 0x00
	pkt[25] = 0x01 // IPv4

	if attrType == stunAttrXorMappedAddress {
		binary.BigEndian.PutUint16(pkt[26:28], port^uint16(stunMagicCookie>>16))
		var cookie [4]byte
		binary.BigEndian.PutUint32(cookie[:], stunMagicCookie)
		for i := range 4 {
			pkt[28+i] = ip[i] ^ cookie[i]
		}
	} else {
		binary.BigEndian.PutUint16(pkt[26:28], port)
		copy(pkt[28:32], ip[:])
	}
	return pkt[:]
}

func TestSTUNBindingPacketRoundTrip(t *testing.T) {
	txID := [12]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}
	req := buildSTUNBindingRequest(txID)
	if binary.BigEndian.Uint16(req[0:2]) != stunBindingRequest ||
		binary.BigEndian.Uint16(req[2:4]) != 0 ||
		binary.BigEndian.Uint32(req[4:8]) != stunMagicCookie {
		t.Fatalf("unexpected STUN request header: %x", req)
	}

	want := netip.MustParseAddrPort("79.139.174.206:41560")

	xorResp := buildSTUNSuccessResp(txID, stunAttrXorMappedAddress, [4]byte{79, 139, 174, 206}, 41560)
	got, ok := parseSTUNBindingResponse(xorResp, txID)
	if !ok || got != want {
		t.Fatalf("XOR-MAPPED-ADDRESS parse = (%v, %v), want (%v, true)", got, ok, want)
	}

	mappedResp := buildSTUNSuccessResp(txID, stunAttrMappedAddress, [4]byte{79, 139, 174, 206}, 41560)
	got, ok = parseSTUNBindingResponse(mappedResp, txID)
	if !ok || got != want {
		t.Fatalf("MAPPED-ADDRESS parse = (%v, %v), want (%v, true)", got, ok, want)
	}

	badTxID := txID
	badTxID[0] ^= 0xff
	if _, ok := parseSTUNBindingResponse(xorResp, badTxID); ok {
		t.Fatal("expected mismatched txID to be rejected")
	}

	badCookie := append([]byte(nil), xorResp...)
	badCookie[4] ^= 0xff
	if _, ok := parseSTUNBindingResponse(badCookie, txID); ok {
		t.Fatal("expected bad magic cookie to be rejected")
	}

	if _, ok := parseSTUNBindingResponse(xorResp[:12], txID); ok {
		t.Fatal("expected truncated response to be rejected")
	}
}

type fakeDatagram struct {
	data []byte
	addr net.Addr
}

type mockSTUNPacketConn struct {
	localAddr *net.UDPAddr
	inCh      chan fakeDatagram
	onWrite   func(p []byte, addr *net.UDPAddr)
	closed    chan struct{}
	once      sync.Once
}

func newMockSTUNPacketConn(localPort int, onWrite func(p []byte, addr *net.UDPAddr)) *mockSTUNPacketConn {
	return &mockSTUNPacketConn{
		localAddr: &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: localPort},
		inCh:      make(chan fakeDatagram, 16),
		onWrite:   onWrite,
		closed:    make(chan struct{}),
	}
}

func (m *mockSTUNPacketConn) ReadFrom(p []byte) (int, net.Addr, error) {
	select {
	case d := <-m.inCh:
		n := copy(p, d.data)
		return n, d.addr, nil
	case <-m.closed:
		return 0, nil, net.ErrClosed
	}
}

func (m *mockSTUNPacketConn) WriteTo(p []byte, addr net.Addr) (int, error) {
	select {
	case <-m.closed:
		return 0, net.ErrClosed
	default:
	}
	if m.onWrite != nil {
		cp := append([]byte(nil), p...)
		m.onWrite(cp, addr.(*net.UDPAddr))
	}
	return len(p), nil
}

func (m *mockSTUNPacketConn) Close() error {
	m.once.Do(func() { close(m.closed) })
	return nil
}

func (m *mockSTUNPacketConn) LocalAddr() net.Addr                { return m.localAddr }
func (m *mockSTUNPacketConn) SetDeadline(time.Time) error        { return nil }
func (m *mockSTUNPacketConn) SetReadDeadline(time.Time) error    { return nil }
func (m *mockSTUNPacketConn) SetWriteDeadline(time.Time) error   { return nil }

func TestSTUNPacketConn_DemuxesSTUNAndPassesThrough(t *testing.T) {
	var sc *stunPacketConn
	var mock *mockSTUNPacketConn
	mock = newMockSTUNPacketConn(39000, func(p []byte, addr *net.UDPAddr) {
		var txID [12]byte
		copy(txID[:], p[8:20])
		// Deliver a non-STUN DHT packet and a uTP ST_SYN alongside the STUN reply.
		mock.inCh <- fakeDatagram{data: []byte("d1:ad2:id20:01234567890123456789e1:q4:pinge"), addr: addr}
		mock.inCh <- fakeDatagram{data: buildSTUNSuccessResp(txID, stunAttrXorMappedAddress, [4]byte{79, 139, 174, 206}, 41560), addr: addr}
		mock.inCh <- fakeDatagram{data: []byte{0x41, 0x00, 0x12, 0x34, 0, 0, 0, 1}, addr: addr}
	})
	sc = newSTUNPacketConn(mock)
	defer sc.Close()

	passed := make(chan []byte, 4)
	done := make(chan struct{})
	go func() {
		defer close(done)
		buf := make([]byte, 2048)
		for range 2 {
			n, _, err := sc.ReadFrom(buf)
			if err != nil {
				return
			}
			passed <- append([]byte(nil), buf[:n]...)
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	got, err := sc.Query(ctx, &net.UDPAddr{IP: net.IPv4(198, 51, 100, 10), Port: 3478})
	if err != nil {
		t.Fatalf("Query failed: %v", err)
	}
	if want := netip.MustParseAddrPort("79.139.174.206:41560"); got != want {
		t.Fatalf("Query got %v, want %v", got, want)
	}

	<-done
	if len(passed) != 2 {
		t.Fatalf("expected 2 non-STUN datagrams passed through, got %d", len(passed))
	}
	p1 := <-passed
	p2 := <-passed
	if string(p1) != "d1:ad2:id20:01234567890123456789e1:q4:pinge" {
		t.Fatalf("unexpected first passthrough datagram: %q", p1)
	}
	if p2[0] != 0x41 {
		t.Fatalf("unexpected second passthrough datagram: %x", p2)
	}
}

func TestNATMapper_ConeSymmetricAndRebind(t *testing.T) {
	var mu sync.Mutex
	portByServer := map[string]uint16{
		"198.51.100.1": 41560,
		"198.51.100.2": 41560,
	}

	var mock *mockSTUNPacketConn
	mock = newMockSTUNPacketConn(39001, func(p []byte, addr *net.UDPAddr) {
		var txID [12]byte
		copy(txID[:], p[8:20])
		mu.Lock()
		mappedPort := portByServer[addr.IP.String()]
		mu.Unlock()
		mock.inCh <- fakeDatagram{
			data: buildSTUNSuccessResp(txID, stunAttrXorMappedAddress, [4]byte{79, 139, 174, 206}, mappedPort),
			addr: addr,
		}
	})
	sc := newSTUNPacketConn(mock)
	defer sc.Close()

	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		buf := make([]byte, 2048)
		for {
			if _, _, err := sc.ReadFrom(buf); err != nil {
				return
			}
		}
	}()

	var published []int
	mapper := newNATMapper(sc, []string{"stun-a:3478", "stun-b:3478"}, nil, func(port int) {
		mu.Lock()
		published = append(published, port)
		mu.Unlock()
	})
	mapper.resolve = func(_ context.Context, hostPort string) (*net.UDPAddr, error) {
		if hostPort == "stun-a:3478" {
			return &net.UDPAddr{IP: net.IPv4(198, 51, 100, 1), Port: 3478}, nil
		}
		return &net.UDPAddr{IP: net.IPv4(198, 51, 100, 2), Port: 3478}, nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// 1. Cone NAT: both distinct servers see 41560.
	natType, mapped := mapper.probeEIM(ctx)
	if natType != "cone" || mapped.Port() != 41560 {
		t.Fatalf("cone probe = (%q, %v), want (cone, *:41560)", natType, mapped)
	}

	// 2. NAT rebind: both servers now see 42000; keepalive detects change and updates port.
	mu.Lock()
	portByServer["198.51.100.1"] = 42000
	portByServer["198.51.100.2"] = 42000
	mu.Unlock()

	mapper.keepaliveStep(ctx)
	mu.Lock()
	gotAfterRebind := published[len(published)-1]
	mu.Unlock()
	if gotAfterRebind != 42000 {
		t.Fatalf("after rebind published port = %d, want 42000", gotAfterRebind)
	}

	// 3. Symmetric NAT: servers see different external ports -> disables mapping (port 0).
	mu.Lock()
	portByServer["198.51.100.1"] = 51001
	portByServer["198.51.100.2"] = 52002
	mu.Unlock()

	natType, mapped = mapper.probeEIM(ctx)
	if natType != "symmetric" || mapped.IsValid() {
		t.Fatalf("symmetric probe = (%q, %v), want (symmetric, invalid)", natType, mapped)
	}
	mu.Lock()
	gotAfterSym := published[len(published)-1]
	mu.Unlock()
	if gotAfterSym != 0 {
		t.Fatalf("after symmetric NAT published port = %d, want 0", gotAfterSym)
	}

	_ = sc.Close()
	<-readerDone
}
