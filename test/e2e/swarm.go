package e2e

import (
	"context"
	"crypto/rand"
	"fmt"
	"log/slog"
	"math/big"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/storage"
	"golang.org/x/time/rate"
)

// PeerOptions specifies options when spawning a peer in Swarm.
type PeerOptions struct {
	IP                    string
	Port                  int
	Media                 []*Media
	PieceFilter           func(int) bool
	UploadRateBytesPerSec float64
	Trusted               bool
	Untrusted             bool // If true, explicitly marks peer as Untrusted (default is trusted = true)
}

// Peer represents an isolated in-process BitTorrent seeder peer running on MemNetwork.
type Peer struct {
	ip        string
	port      int
	addrStr   string
	trusted   bool
	client    *torrent.Client
	listener  *faultyListener
	cfg       *FaultConfig
	storage   storage.ClientImpl
	torrents  map[string]*torrent.Torrent
	mu        sync.Mutex
	closeOnce sync.Once
	closed    atomic.Bool
	swarm     *Swarm
}

type peerDialer struct {
	base torrent.Dialer
	cfg  *FaultConfig
}

func (d *peerDialer) DialerNetwork() string {
	return d.base.DialerNetwork()
}

func (d *peerDialer) Dial(ctx context.Context, addr string) (net.Conn, error) {
	conn, err := d.base.Dial(ctx, addr)
	if err != nil {
		return nil, err
	}
	return newFaultyConn(conn, d.cfg), nil
}

// Addr returns "<ip>:<port>" for this peer.
func (p *Peer) Addr() string {
	return p.addrStr
}

// IP returns the peer's IP address string.
func (p *Peer) IP() string {
	return p.ip
}

// PeerInfo returns a torrent.PeerInfo for this peer.
func (p *Peer) PeerInfo() torrent.PeerInfo {
	tcpAddr, _ := net.ResolveTCPAddr("tcp", p.addrStr)
	return torrent.PeerInfo{
		Addr:    tcpAddr,
		Source:  torrent.PeerSourceDirect,
		Trusted: p.trusted,
	}
}

// Dial initiates a connection from this peer to addr (e.g. Strata client listener).
func (p *Peer) Dial(addr string) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	tcpAddr, err := net.ResolveTCPAddr("tcp", addr)
	if err != nil {
		return fmt.Errorf("resolve %s: %w", addr, err)
	}

	for _, t := range p.torrents {
		t.AddPeers([]torrent.PeerInfo{{
			Addr:    tcpAddr,
			Source:  torrent.PeerSourceDirect,
			Trusted: p.trusted,
		}})
	}
	return nil
}

// SetPieceLatency configures a pause before sending blocks of pieceIdx.
func (p *Peer) SetPieceLatency(pieceIdx int, d time.Duration) {
	p.cfg.SetPieceLatency(pieceIdx, d)
}

// ClearPieceLatency removes artificial latency for pieceIdx.
func (p *Peer) ClearPieceLatency(pieceIdx int) {
	p.cfg.ClearPieceLatency(pieceIdx)
}

// SetPieceStall configures the peer to hang indefinitely when pieceIdx is requested.
func (p *Peer) SetPieceStall(pieceIdx int, stall bool) {
	p.cfg.SetPieceStall(pieceIdx, stall)
}

// SetPieceDrop configures the peer to drop connection when pieceIdx is requested.
func (p *Peer) SetPieceDrop(pieceIdx int) {
	p.cfg.SetPieceDrop(pieceIdx)
}

// SetPieceCorrupted configures bit corruption on the payload of pieceIdx.
func (p *Peer) SetPieceCorrupted(pieceIdx int, failCount int) {
	p.cfg.SetPieceCorrupted(pieceIdx, failCount)
}

// SetPiecePrematureEOF configures premature connection abort on pieceIdx.
func (p *Peer) SetPiecePrematureEOF(pieceIdx int, failCount int, cutoffBytes int64) {
	p.cfg.SetPiecePrematureEOF(pieceIdx, failCount, cutoffBytes)
}

// SetRegistrationDelay configures metadata or handshake delay on this peer.
func (p *Peer) SetRegistrationDelay(d time.Duration) {
	p.cfg.SetRegistrationDelay(d)
}

// ClearAllFaults removes all injected fault rules on this peer.
func (p *Peer) ClearAllFaults() {
	p.cfg.ClearRules()
}

// PieceRequestCount returns the total number of REQUEST messages received for pieceIdx.
func (p *Peer) PieceRequestCount(pieceIdx int) int64 {
	return p.cfg.PieceRequestCount(pieceIdx)
}

// AddMedia adds a Media torrent to this peer.
func (p *Peer) AddMedia(m *Media) (*torrent.Torrent, error) {
	if m == nil {
		return nil, fmt.Errorf("media cannot be nil")
	}
	m.ensureInit()

	p.mu.Lock()
	defer p.mu.Unlock()
	if tr, ok := p.torrents[m.Hash]; ok {
		return tr, nil
	}

	if adder, ok := p.storage.(interface{ AddMedia(*Media) }); ok {
		adder.AddMedia(m)
	} else if unwrapper, ok := p.storage.(interface{ Unwrap() storage.ClientImpl }); ok {
		if baseAdder, ok := unwrapper.Unwrap().(interface{ AddMedia(*Media) }); ok {
			baseAdder.AddMedia(m)
		}
	}

	spec := m.TorrentSpec()
	tr, _, err := p.client.AddTorrentSpec(spec)
	if err != nil {
		return nil, fmt.Errorf("peer %s: failed to add torrent: %w", p.addrStr, err)
	}
	p.torrents[m.Hash] = tr
	return tr, nil
}

// Close gracefully terminates this peer and its client.
func (p *Peer) Close() {
	p.closeOnce.Do(func() {
		p.closed.Store(true)
		p.cfg.ClearRules()
		if p.listener != nil {
			_ = p.listener.Close()
		}
		if p.client != nil {
			p.client.Close()
		}
		if p.swarm != nil {
			p.swarm.removePeer(p)
		}
	})
}

// Swarm coordinates an in-process BitTorrent swarm of seeders over MemNetwork.
type Swarm struct {
	net              *MemNetwork
	mu               sync.Mutex
	peers            []*Peer
	nextIPIdx        int
	defaultUntrusted bool
}

// NewSwarm initializes a Swarm backed by the given MemNetwork.
func NewSwarm(net *MemNetwork) *Swarm {
	return &Swarm{
		net:       net,
		nextIPIdx: 2,
	}
}

// SetDefaultUntrusted makes SpawnPeer mark peers as Untrusted by default unless opts.Trusted is explicitly set.
func (s *Swarm) SetDefaultUntrusted(v bool) {
	s.mu.Lock()
	s.defaultUntrusted = v
	s.mu.Unlock()
}

// SpawnPeer creates and starts a new independent seeder Peer.
func (s *Swarm) SpawnPeer(opts PeerOptions) *Peer {
	s.mu.Lock()
	defaultUntrusted := s.defaultUntrusted
	if opts.IP == "" {
		opts.IP = fmt.Sprintf("10.10.0.%d", s.nextIPIdx)
		s.nextIPIdx++
	}
	s.mu.Unlock()

	if opts.Port <= 0 {
		opts.Port = 6881
	}

	trusted := !defaultUntrusted
	if opts.Untrusted {
		trusted = false
	} else if opts.Trusted {
		trusted = true
	}

	memLn, err := s.net.Listen(opts.IP, opts.Port)
	if err != nil {
		panic(fmt.Sprintf("e2e: failed to listen on %s:%d: %v", opts.IP, opts.Port, err))
	}

	faultCfg := NewFaultConfig()
	fln := newFaultyListener(memLn, faultCfg)

	var stor storage.ClientImpl = NewMediaStorage(opts.Media...)
	if opts.PieceFilter != nil {
		stor = NewFilteredMediaStorage(stor, opts.PieceFilter)
	}

	randSuffix, _ := rand.Int(rand.Reader, big.NewInt(1000000000000))
	peerID := fmt.Sprintf("-ST0001-%012d", randSuffix.Int64())

	clientCfg := torrent.NewDefaultClientConfig()
	clientCfg.DisableTCP = true
	clientCfg.DisableUTP = true
	clientCfg.NoDHT = true
	clientCfg.DisableTrackers = true
	clientCfg.DisableWebtorrent = true
	clientCfg.DisableWebseeds = true
	clientCfg.DisableIPv6 = true
	clientCfg.Seed = true
	clientCfg.AcceptPeerConnections = true
	clientCfg.DropMutuallyCompletePeers = false
	clientCfg.HeaderObfuscationPolicy.Preferred = false
	clientCfg.HeaderObfuscationPolicy.RequirePreferred = false
	clientCfg.PeerID = peerID

	uploadLimit := rate.Inf
	burst := 512 * 1024
	if opts.UploadRateBytesPerSec > 0 {
		uploadLimit = rate.Limit(opts.UploadRateBytesPerSec)
		burst = 32 * 1024
	}
	clientCfg.UploadRateLimiter = rate.NewLimiter(uploadLimit, burst)
	clientCfg.DownloadRateLimiter = rate.NewLimiter(rate.Inf, 512*1024)
	clientCfg.DialRateLimiter = rate.NewLimiter(rate.Inf, 128)
	clientCfg.DefaultStorage = stor
	clientCfg.Slogger = slog.New(slog.DiscardHandler)

	client, err := torrent.NewClient(clientCfg)
	if err != nil {
		_ = fln.Close()
		panic(fmt.Sprintf("e2e: failed to create torrent.Client for %s: %v", opts.IP, err))
	}

	client.AddListener(fln)
	client.AddDialer(&peerDialer{
		base: s.net.Dialer(opts.IP),
		cfg:  faultCfg,
	})

	peer := &Peer{
		ip:       opts.IP,
		port:     opts.Port,
		addrStr:  net.JoinHostPort(opts.IP, fmt.Sprintf("%d", opts.Port)),
		trusted:  trusted,
		client:   client,
		listener: fln,
		cfg:      faultCfg,
		storage:  stor,
		torrents: make(map[string]*torrent.Torrent),
		swarm:    s,
	}

	for _, m := range opts.Media {
		if m != nil {
			m.ensureInit()
			spec := m.TorrentSpec()
			tr, _, err := client.AddTorrentSpec(spec)
			if err != nil {
				peer.Close()
				panic(fmt.Sprintf("e2e: failed to add spec to peer: %v", err))
			}
			peer.torrents[m.Hash] = tr
		}
	}

	s.mu.Lock()
	s.peers = append(s.peers, peer)
	s.mu.Unlock()

	return peer
}

func (s *Swarm) removePeer(p *Peer) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, peer := range s.peers {
		if peer == p {
			s.peers = append(s.peers[:i], s.peers[i+1:]...)
			break
		}
	}
}

// PeerAddrs returns the list of "<ip>:<port>" addresses for all active trusted peers in the swarm.
func (s *Swarm) PeerAddrs() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	addrs := make([]string, 0, len(s.peers))
	for _, p := range s.peers {
		if !p.closed.Load() && p.trusted {
			addrs = append(addrs, p.addrStr)
		}
	}
	return addrs
}

// PeerAddrsFor returns addresses of only active trusted peers that have hash in their torrents.
func (s *Swarm) PeerAddrsFor(hash string) []string {
	s.mu.Lock()
	peers := append([]*Peer(nil), s.peers...)
	s.mu.Unlock()

	var addrs []string
	for _, p := range peers {
		if p.closed.Load() || !p.trusted {
			continue
		}
		p.mu.Lock()
		_, ok := p.torrents[hash]
		p.mu.Unlock()
		if ok {
			addrs = append(addrs, p.addrStr)
		}
	}
	return addrs
}

// UntrustedPeersFor returns active peers with !p.trusted that have hash in their torrents.
func (s *Swarm) UntrustedPeersFor(hash string) []*Peer {
	s.mu.Lock()
	peers := append([]*Peer(nil), s.peers...)
	s.mu.Unlock()

	var res []*Peer
	for _, p := range peers {
		if p.closed.Load() || p.trusted {
			continue
		}
		p.mu.Lock()
		_, ok := p.torrents[hash]
		p.mu.Unlock()
		if ok {
			res = append(res, p)
		}
	}
	return res
}

// AddMedia ensures all peers in the swarm have this media loaded.
func (s *Swarm) AddMedia(m *Media) {
	if m == nil {
		return
	}
	s.mu.Lock()
	peers := append([]*Peer(nil), s.peers...)
	s.mu.Unlock()

	for _, p := range peers {
		_, _ = p.AddMedia(m)
	}
}

// Close terminates all peers in the swarm.
func (s *Swarm) Close() {
	s.mu.Lock()
	peers := append([]*Peer(nil), s.peers...)
	s.peers = nil
	s.mu.Unlock()

	for _, p := range peers {
		p.Close()
	}
}
