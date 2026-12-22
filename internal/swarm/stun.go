package swarm

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"net"
	"net/netip"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"strata/pkg/logging"
)

const (
	stunMagicCookie              = uint32(0x2112A442)
	stunBindingRequest           = uint16(0x0001)
	stunBindingSuccess           = uint16(0x0101)
	stunAttrMappedAddress        = uint16(0x0001)
	stunAttrXorMappedAddress     = uint16(0x0020)
	stunQueryTimeout             = 2500 * time.Millisecond
	stunInitialProbeTimeout      = 2 * time.Second
	stunKeepaliveInterval        = 25 * time.Second
	stunSymmetricRecheckInterval = 5 * time.Minute
)

var defaultSTUNServers = []string{
	"stun.cloudflare.com:3478",
	"stun.sipnet.ru:3478",
	"stun.nextcloud.com:3478",
	"stun.voip.blackberry.com:3478",
	"stun.miwifi.com:3478",
	"stun.linphone.org:3478",
}

func buildSTUNBindingRequest(txID [12]byte) [20]byte {
	var pkt [20]byte
	binary.BigEndian.PutUint16(pkt[0:2], stunBindingRequest)
	binary.BigEndian.PutUint16(pkt[2:4], 0)
	binary.BigEndian.PutUint32(pkt[4:8], stunMagicCookie)
	copy(pkt[8:20], txID[:])
	return pkt
}

func parseSTUNBindingResponse(pkt []byte, wantTxID [12]byte) (netip.AddrPort, bool) {
	if len(pkt) < 20 {
		return netip.AddrPort{}, false
	}
	if binary.BigEndian.Uint16(pkt[0:2]) != stunBindingSuccess {
		return netip.AddrPort{}, false
	}
	msgLen := int(binary.BigEndian.Uint16(pkt[2:4]))
	if msgLen < 0 || 20+msgLen > len(pkt) {
		return netip.AddrPort{}, false
	}
	if binary.BigEndian.Uint32(pkt[4:8]) != stunMagicCookie {
		return netip.AddrPort{}, false
	}
	var gotTxID [12]byte
	copy(gotTxID[:], pkt[8:20])
	if gotTxID != wantTxID {
		return netip.AddrPort{}, false
	}

	var fallback netip.AddrPort
	attrs := pkt[20 : 20+msgLen]
	for len(attrs) >= 4 {
		attrType := binary.BigEndian.Uint16(attrs[0:2])
		attrLen := int(binary.BigEndian.Uint16(attrs[2:4]))
		attrs = attrs[4:]
		if attrLen > len(attrs) {
			break
		}
		val := attrs[:attrLen]
		padded := (attrLen + 3) &^ 3
		if padded > len(attrs) {
			attrs = nil
		} else {
			attrs = attrs[padded:]
		}

		if len(val) < 8 || val[1] != 0x01 {
			// Only IPv4 (family 0x01) is used for mapped UDP port detection.
			continue
		}
		switch attrType {
		case stunAttrXorMappedAddress:
			port := binary.BigEndian.Uint16(val[2:4]) ^ uint16(stunMagicCookie>>16)
			var ip [4]byte
			var cookieBytes [4]byte
			binary.BigEndian.PutUint32(cookieBytes[:], stunMagicCookie)
			for i := range 4 {
				ip[i] = val[4+i] ^ cookieBytes[i]
			}
			return netip.AddrPortFrom(netip.AddrFrom4(ip), port), true
		case stunAttrMappedAddress:
			port := binary.BigEndian.Uint16(val[2:4])
			var ip [4]byte
			copy(ip[:], val[4:8])
			fallback = netip.AddrPortFrom(netip.AddrFrom4(ip), port)
		}
	}
	if fallback.IsValid() {
		return fallback, true
	}
	return netip.AddrPort{}, false
}

// stunPacketConn wraps a UDP PacketConn so STUN binding probes can share the exact
// socket used by uTP and DHT. When no probe is in flight, ReadFrom takes a single
// atomic load and avoids locking or allocating.
type stunPacketConn struct {
	net.PacketConn

	pending atomic.Int32
	mu      sync.Mutex
	waiters map[[12]byte]chan []byte
	closed  bool
}

func newSTUNPacketConn(pc net.PacketConn) *stunPacketConn {
	return &stunPacketConn{
		PacketConn: pc,
		waiters:    make(map[[12]byte]chan []byte),
	}
}

func (c *stunPacketConn) ReadFrom(p []byte) (int, net.Addr, error) {
	for {
		n, addr, err := c.PacketConn.ReadFrom(p)
		if err != nil || c.pending.Load() == 0 {
			return n, addr, err
		}
		if n >= 20 && p[0] == 0x01 && p[1] == 0x01 && binary.BigEndian.Uint32(p[4:8]) == stunMagicCookie {
			var txID [12]byte
			copy(txID[:], p[8:20])
			c.mu.Lock()
			ch, ok := c.waiters[txID]
			if ok {
				delete(c.waiters, txID)
				c.pending.Add(-1)
			}
			c.mu.Unlock()
			if ok {
				cp := make([]byte, n)
				copy(cp, p[:n])
				select {
				case ch <- cp:
				default:
				}
				continue
			}
		}
		return n, addr, err
	}
}

func (c *stunPacketConn) Query(ctx context.Context, addr *net.UDPAddr) (netip.AddrPort, error) {
	var txID [12]byte
	if _, err := rand.Read(txID[:]); err != nil {
		return netip.AddrPort{}, err
	}
	ch := make(chan []byte, 1)

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return netip.AddrPort{}, net.ErrClosed
	}
	c.waiters[txID] = ch
	c.pending.Add(1)
	c.mu.Unlock()

	defer func() {
		c.mu.Lock()
		if _, ok := c.waiters[txID]; ok {
			delete(c.waiters, txID)
			c.pending.Add(-1)
		}
		c.mu.Unlock()
	}()

	req := buildSTUNBindingRequest(txID)
	if _, err := c.PacketConn.WriteTo(req[:], addr); err != nil {
		return netip.AddrPort{}, err
	}

	select {
	case resp := <-ch:
		ap, ok := parseSTUNBindingResponse(resp, txID)
		if !ok {
			return netip.AddrPort{}, errors.New("invalid STUN binding response")
		}
		return ap, nil
	case <-ctx.Done():
		return netip.AddrPort{}, ctx.Err()
	}
}

func (c *stunPacketConn) Close() error {
	c.mu.Lock()
	c.closed = true
	clear(c.waiters)
	c.pending.Store(0)
	c.mu.Unlock()
	return c.PacketConn.Close()
}

func resolveSTUNUDP4(ctx context.Context, hostPort string) (*net.UDPAddr, error) {
	host, portStr, err := net.SplitHostPort(hostPort)
	if err != nil {
		return nil, err
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 1 || port > 65535 {
		return nil, errors.New("invalid STUN port")
	}
	ips, err := net.DefaultResolver.LookupIP(ctx, "ip4", host)
	if err != nil || len(ips) == 0 {
		if err == nil {
			err = errors.New("no IPv4 address for STUN server")
		}
		return nil, err
	}
	return &net.UDPAddr{IP: ips[0].To4(), Port: port}, nil
}

func localUDPPort(addr net.Addr) int {
	if ua, ok := addr.(*net.UDPAddr); ok && ua != nil {
		return ua.Port
	}
	return 0
}

type stunProbeResult struct {
	idx    int
	server *net.UDPAddr
	mapped netip.AddrPort
	err    error
}

type natMapper struct {
	conn         *stunPacketConn
	servers      []string
	logger       *logging.Logger
	onMappedPort func(port int)
	resolve      func(ctx context.Context, hostPort string) (*net.UDPAddr, error)

	mu               sync.Mutex
	natType          string
	mappedIP         netip.Addr
	mappedPort       int
	workingServerIdx int
	symmetricLogged  bool
}

func newNATMapper(conn *stunPacketConn, servers []string, lg *logging.Logger, onMappedPort func(port int)) *natMapper {
	return &natMapper{
		conn:         conn,
		servers:      append([]string(nil), servers...),
		logger:       lg,
		onMappedPort: onMappedPort,
		resolve:      resolveSTUNUDP4,
	}
}

func (m *natMapper) queryServer(ctx context.Context, idx int) stunProbeResult {
	qCtx, cancel := context.WithTimeout(ctx, stunQueryTimeout)
	defer cancel()

	addr, err := m.resolve(qCtx, m.servers[idx])
	if err != nil {
		return stunProbeResult{idx: idx, err: err}
	}
	mapped, err := m.conn.Query(qCtx, addr)
	return stunProbeResult{idx: idx, server: addr, mapped: mapped, err: err}
}

// probeEIM queries pairs of STUN servers until two distinct server IPs answer.
// Matching external IP:port indicates Endpoint-Independent Mapping (Cone NAT or direct).
func (m *natMapper) probeEIM(ctx context.Context) (string, netip.AddrPort) {
	seenServerIPs := make(map[string]struct{})
	var results []stunProbeResult

	for i := 0; i < len(m.servers) && len(results) < 2; i += 2 {
		if ctx.Err() != nil {
			break
		}
		batch := 1
		if i+1 < len(m.servers) {
			batch = 2
		}
		resCh := make(chan stunProbeResult, batch)
		for j := range batch {
			idx := i + j
			go func() {
				resCh <- m.queryServer(ctx, idx)
			}()
		}
		for range batch {
			res := <-resCh
			if res.err != nil || res.server == nil || !res.mapped.IsValid() || res.mapped.Port() == 0 {
				continue
			}
			ipKey := res.server.IP.String()
			if _, dup := seenServerIPs[ipKey]; dup {
				continue
			}
			seenServerIPs[ipKey] = struct{}{}
			results = append(results, res)
		}
	}

	if len(results) < 2 {
		return "unknown", netip.AddrPort{}
	}

	r1, r2 := results[0], results[1]
	if r1.mapped.Addr() == r2.mapped.Addr() && r1.mapped.Port() == r2.mapped.Port() {
		localPort := localUDPPort(m.conn.LocalAddr())
		natType := "cone"
		if localPort > 0 && int(r1.mapped.Port()) == localPort {
			natType = "direct"
		}

		m.mu.Lock()
		changed := m.mappedPort != int(r1.mapped.Port()) || m.mappedIP != r1.mapped.Addr() || m.natType != natType
		m.natType = natType
		m.mappedIP = r1.mapped.Addr()
		m.mappedPort = int(r1.mapped.Port())
		m.workingServerIdx = r1.idx
		m.symmetricLogged = false
		m.mu.Unlock()

		if m.onMappedPort != nil {
			m.onMappedPort(int(r1.mapped.Port()))
		}
		if changed && m.logger != nil {
			m.logger.Printf("[NAT] STUN mapped UDP port: %s:%d (local %d, mode=%s)",
				r1.mapped.Addr(), r1.mapped.Port(), localPort, natType)
		}
		return natType, r1.mapped
	}

	m.mu.Lock()
	shouldLog := !m.symmetricLogged || m.natType != "symmetric"
	m.natType = "symmetric"
	m.mappedIP = netip.Addr{}
	m.mappedPort = 0
	m.symmetricLogged = true
	m.mu.Unlock()

	if m.onMappedPort != nil {
		m.onMappedPort(0)
	}
	if shouldLog && m.logger != nil {
		m.logger.Printf("[NAT] symmetric NAT detected (%d != %d); external UDP port mapping disabled",
			r1.mapped.Port(), r2.mapped.Port())
	}
	return "symmetric", netip.AddrPort{}
}

func (m *natMapper) keepaliveStep(ctx context.Context) {
	if len(m.servers) == 0 {
		return
	}
	m.mu.Lock()
	activePort := m.mappedPort
	activeIP := m.mappedIP
	startIdx := m.workingServerIdx
	natType := m.natType
	m.mu.Unlock()

	if activePort == 0 || natType == "" || natType == "symmetric" || natType == "unknown" {
		m.probeEIM(ctx)
		return
	}

	for offset := range len(m.servers) {
		if ctx.Err() != nil {
			return
		}
		idx := (startIdx + offset) % len(m.servers)
		res := m.queryServer(ctx, idx)
		if res.err != nil || !res.mapped.IsValid() || res.mapped.Port() == 0 {
			continue
		}
		if res.mapped.Addr() == activeIP && int(res.mapped.Port()) == activePort {
			m.mu.Lock()
			m.workingServerIdx = idx
			m.mu.Unlock()
			return
		}
		// NAT rebind detected: re-verify Endpoint-Independent Mapping with two servers.
		m.probeEIM(ctx)
		return
	}
}

func (m *natMapper) nextInterval() time.Duration {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.natType == "symmetric" {
		return stunSymmetricRecheckInterval
	}
	return stunKeepaliveInterval
}

func (m *natMapper) run(ctx context.Context) {
	for {
		timer := time.NewTimer(m.nextInterval())
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
			m.keepaliveStep(ctx)
		}
	}
}
