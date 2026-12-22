package e2e

import (
	"encoding/binary"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

type eofRule struct {
	remainingFails atomic.Int32
	cutoffBytes    int64
}

type corruptRule struct {
	remainingFails atomic.Int32
}

// FaultConfig defines fault rules injected into the peer connection.
type FaultConfig struct {
	mu                sync.RWMutex
	hasRules          atomic.Bool
	registrationDelay time.Duration
	latencyMap        map[int]time.Duration
	corruptMap        map[int]*corruptRule
	eofMap            map[int]*eofRule
	stallMap          map[int]bool
	dropMap           map[int]bool
	pauseMap          map[int]chan struct{}

	reqMu              sync.RWMutex
	pieceRequestCounts map[int]int64

	onFaultInjected func(faultType string, pieceIdx int)
	onPieceServed   func(pieceIdx int, begin uint32, length int)
}

func (c *FaultConfig) updateHasRulesLocked() {
	active := c.registrationDelay > 0 ||
		len(c.latencyMap) > 0 ||
		len(c.corruptMap) > 0 ||
		len(c.eofMap) > 0 ||
		len(c.stallMap) > 0 ||
		len(c.dropMap) > 0 ||
		len(c.pauseMap) > 0 ||
		c.onFaultInjected != nil ||
		c.onPieceServed != nil
	c.hasRules.Store(active)
}

// NewFaultConfig constructs a new, thread-safe FaultConfig.
func NewFaultConfig() *FaultConfig {
	return &FaultConfig{
		latencyMap:         make(map[int]time.Duration),
		corruptMap:         make(map[int]*corruptRule),
		eofMap:             make(map[int]*eofRule),
		stallMap:           make(map[int]bool),
		dropMap:            make(map[int]bool),
		pauseMap:           make(map[int]chan struct{}),
		pieceRequestCounts: make(map[int]int64),
	}
}

// SetRegistrationDelay configures an artificial sleep duration during initial handshake.
func (c *FaultConfig) SetRegistrationDelay(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.registrationDelay = d
	c.updateHasRulesLocked()
}

// ClearRegistrationDelay removes any artificial delay during metadata/handshake.
func (c *FaultConfig) ClearRegistrationDelay() {
	c.SetRegistrationDelay(0)
}

// GetRegistrationDelay returns the currently configured registration delay.
func (c *FaultConfig) GetRegistrationDelay() time.Duration {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.registrationDelay
}

// SetPieceLatency configures a pause before sending blocks of a piece.
func (c *FaultConfig) SetPieceLatency(pieceIdx int, d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if d <= 0 {
		delete(c.latencyMap, pieceIdx)
	} else {
		c.latencyMap[pieceIdx] = d
	}
	c.updateHasRulesLocked()
}

// ClearPieceLatency removes any artificial latency for pieceIdx.
func (c *FaultConfig) ClearPieceLatency(pieceIdx int) {
	c.SetPieceLatency(pieceIdx, 0)
}

// GetPieceLatency returns the configured latency for the piece, or 0 if none.
func (c *FaultConfig) GetPieceLatency(pieceIdx int) time.Duration {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.latencyMap[pieceIdx]
}

// SetPieceCorrupted configures bit corruption on the payload of the piece.
func (c *FaultConfig) SetPieceCorrupted(pieceIdx int, failCount int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if failCount == 0 {
		delete(c.corruptMap, pieceIdx)
		c.updateHasRulesLocked()
		return
	}
	r := &corruptRule{}
	if failCount < 0 {
		r.remainingFails.Store(1<<30 - 1)
	} else {
		r.remainingFails.Store(int32(failCount))
	}
	c.corruptMap[pieceIdx] = r
	c.updateHasRulesLocked()
}

// HasCorruptRule reports whether any corruption rule is configured.
func (c *FaultConfig) HasCorruptRule() bool {
	if c == nil {
		return false
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	for _, r := range c.corruptMap {
		if r != nil && r.remainingFails.Load() > 0 {
			return true
		}
	}
	return false
}

// ShouldCorruptPiece checks whether corruption should be applied and decrements remaining fails.
func (c *FaultConfig) ShouldCorruptPiece(pieceIdx int) bool {
	c.mu.RLock()
	rule, ok := c.corruptMap[pieceIdx]
	c.mu.RUnlock()
	if !ok || rule == nil {
		return false
	}
	for {
		rem := rule.remainingFails.Load()
		if rem <= 0 {
			return false
		}
		if rule.remainingFails.CompareAndSwap(rem, rem-1) {
			return true
		}
	}
}

// SetPiecePrematureEOF configures premature connection abort on pieceIdx.
func (c *FaultConfig) SetPiecePrematureEOF(pieceIdx int, failCount int, cutoffBytes int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if failCount == 0 {
		delete(c.eofMap, pieceIdx)
		c.updateHasRulesLocked()
		return
	}
	r := &eofRule{cutoffBytes: cutoffBytes}
	if failCount < 0 {
		r.remainingFails.Store(1<<30 - 1)
	} else {
		r.remainingFails.Store(int32(failCount))
	}
	c.eofMap[pieceIdx] = r
	c.updateHasRulesLocked()
}

// PeekPieceEOF inspects EOF rule for pieceIdx without decrementing fail count.
func (c *FaultConfig) PeekPieceEOF(pieceIdx int) (cutoffBytes int64, active bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if rule, ok := c.eofMap[pieceIdx]; ok && rule != nil && rule.remainingFails.Load() > 0 {
		return rule.cutoffBytes, true
	}
	return 0, false
}

// ConsumePieceEOF decrements remaining failure count for pieceIdx if > 0.
func (c *FaultConfig) ConsumePieceEOF(pieceIdx int) bool {
	c.mu.RLock()
	rule, ok := c.eofMap[pieceIdx]
	c.mu.RUnlock()
	if !ok || rule == nil {
		return false
	}
	for {
		rem := rule.remainingFails.Load()
		if rem <= 0 {
			return false
		}
		if rule.remainingFails.CompareAndSwap(rem, rem-1) {
			return true
		}
	}
}

// GetPieceEOF delegates to PeekPieceEOF + ConsumePieceEOF.
func (c *FaultConfig) GetPieceEOF(pieceIdx int) (cutoffBytes int64, active bool) {
	if cutoff, ok := c.PeekPieceEOF(pieceIdx); ok {
		if c.ConsumePieceEOF(pieceIdx) {
			return cutoff, true
		}
	}
	return 0, false
}

// SetPieceStall configures the connection to stall when pieceIdx is requested.
func (c *FaultConfig) SetPieceStall(pieceIdx int, stall bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !stall {
		delete(c.stallMap, pieceIdx)
	} else {
		c.stallMap[pieceIdx] = true
	}
	c.updateHasRulesLocked()
}

// IsPieceStalled reports whether requests for pieceIdx should stall.
func (c *FaultConfig) IsPieceStalled(pieceIdx int) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.stallMap[pieceIdx]
}

// SetPieceDrop configures the connection to drop immediately when pieceIdx is requested/served.
func (c *FaultConfig) SetPieceDrop(pieceIdx int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.dropMap == nil {
		c.dropMap = make(map[int]bool)
	}
	c.dropMap[pieceIdx] = true
	c.updateHasRulesLocked()
}

// IsPieceDrop reports whether pieceIdx should drop the connection.
func (c *FaultConfig) IsPieceDrop(pieceIdx int) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.dropMap == nil {
		return false
	}
	return c.dropMap[pieceIdx]
}

// ClearPieceDrop clears the drop rule for pieceIdx.
func (c *FaultConfig) ClearPieceDrop(pieceIdx int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.dropMap != nil {
		delete(c.dropMap, pieceIdx)
	}
	c.updateHasRulesLocked()
}

// ClearRules removes all injected fault rules.
func (c *FaultConfig) ClearRules() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.registrationDelay = 0
	c.latencyMap = make(map[int]time.Duration)
	c.corruptMap = make(map[int]*corruptRule)
	c.eofMap = make(map[int]*eofRule)
	c.stallMap = make(map[int]bool)
	c.dropMap = make(map[int]bool)
	for idx, ch := range c.pauseMap {
		close(ch)
		delete(c.pauseMap, idx)
	}
	c.updateHasRulesLocked()
}

// SetFaultHook registers a callback invoked when a fault is triggered.
func (c *FaultConfig) SetFaultHook(fn func(faultType string, pieceIdx int)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.onFaultInjected = fn
	c.updateHasRulesLocked()
}

func (c *FaultConfig) fireFault(faultType string, pieceIdx int) {
	c.mu.RLock()
	fn := c.onFaultInjected
	c.mu.RUnlock()
	if fn != nil {
		fn(faultType, pieceIdx)
	}
}

// SetPieceHook registers a callback invoked whenever a block is served to a peer.
func (c *FaultConfig) SetPieceHook(fn func(pieceIdx int, begin uint32, length int)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.onPieceServed = fn
	c.updateHasRulesLocked()
}

func (c *FaultConfig) firePiece(pieceIdx int, begin uint32, length int) {
	c.mu.RLock()
	fn := c.onPieceServed
	c.mu.RUnlock()
	if fn != nil {
		fn(pieceIdx, begin, length)
	}
}

func (c *FaultConfig) recordRequest(pieceIdx int) {
	c.reqMu.Lock()
	defer c.reqMu.Unlock()
	c.pieceRequestCounts[pieceIdx]++
}

// PieceRequestCount returns the total number of REQUEST messages received for pieceIdx.
func (c *FaultConfig) PieceRequestCount(pieceIdx int) int64 {
	c.reqMu.RLock()
	defer c.reqMu.RUnlock()
	return c.pieceRequestCounts[pieceIdx]
}

// faultyListener wraps a net.Listener to intercept connections and apply FaultConfig rules.
type faultyListener struct {
	net.Listener
	cfg   *FaultConfig
	mu    sync.Mutex
	conns []*faultyConn
}

func newFaultyListener(l net.Listener, cfg *FaultConfig) *faultyListener {
	if cfg == nil {
		cfg = NewFaultConfig()
	}
	return &faultyListener{
		Listener: l,
		cfg:      cfg,
	}
}

func (l *faultyListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	fc := newFaultyConn(conn, l.cfg)
	l.mu.Lock()
	l.conns = append(l.conns, fc)
	l.mu.Unlock()
	return fc, nil
}

func (l *faultyListener) Close() error {
	err := l.Listener.Close()
	l.mu.Lock()
	conns := l.conns
	l.conns = nil
	l.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
	return err
}

func (l *faultyListener) Config() *FaultConfig {
	return l.cfg
}

// faultyConn wraps net.Conn to inspect incoming requests and mutate outgoing BitTorrent protocol messages.
type faultyConn struct {
	net.Conn
	cfg             *FaultConfig
	handshakeDone   bool
	inHandshakeDone bool
	regDelayApplied bool
	latencyApplied  map[int]bool
	readMu          sync.Mutex
	writeMu         sync.Mutex
	closeCh         chan struct{}
	closeOnce       sync.Once
}

func newFaultyConn(conn net.Conn, cfg *FaultConfig) *faultyConn {
	return &faultyConn{
		Conn:           conn,
		cfg:            cfg,
		latencyApplied: make(map[int]bool),
		closeCh:        make(chan struct{}),
	}
}

// Close overrides net.Conn.Close to signal any pending wait loops and close the underlying connection.
func (c *faultyConn) Close() error {
	c.closeOnce.Do(func() {
		close(c.closeCh)
	})
	return c.Conn.Close()
}

func (c *faultyConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if n > 0 {
		c.inspectIncoming(b[:n])
	}
	return n, err
}

func (c *faultyConn) inspectIncoming(b []byte) {
	c.readMu.Lock()
	defer c.readMu.Unlock()

	offset := 0
	if !c.inHandshakeDone && len(b) >= 68 && b[0] == 19 && string(b[1:20]) == "BitTorrent protocol" {
		c.inHandshakeDone = true
		offset = 68
	}

	for offset+4 <= len(b) {
		msgLen := binary.BigEndian.Uint32(b[offset : offset+4])
		if msgLen == 0 {
			// Keep-alive
			offset += 4
			continue
		}
		totalMsgLen := int(msgLen) + 4
		if offset+totalMsgLen > len(b) {
			break
		}
		msgID := b[offset+4]
		// Message ID 6: REQUEST [len:4, id:1, index:4, begin:4, length:4]
		if msgID == 6 && totalMsgLen >= 13 {
			pieceIdx := int(binary.BigEndian.Uint32(b[offset+5 : offset+9]))
			c.cfg.recordRequest(pieceIdx)
		}
		offset += totalMsgLen
	}
}

func (c *faultyConn) Write(b []byte) (int, error) {
	if !c.cfg.hasRules.Load() {
		return c.Conn.Write(b)
	}
	c.writeMu.Lock()
	locked := true
	defer func() {
		if locked {
			c.writeMu.Unlock()
		}
	}()

	offset := 0

	// Check if this buffer begins with a standard BitTorrent handshake (68 bytes)
	if !c.handshakeDone && len(b) >= 68 && b[0] == 19 && string(b[1:20]) == "BitTorrent protocol" {
		c.handshakeDone = true
		if !c.regDelayApplied {
			if delay := c.cfg.GetRegistrationDelay(); delay > 0 {
				c.regDelayApplied = true
				c.cfg.fireFault("registration_delay", -1)
				time.Sleep(delay)
			}
		}
	}

	// Iterate through BitTorrent messages packed into this buffer
	var outBuf []byte
	for offset+4 <= len(b) {
		msgLen := binary.BigEndian.Uint32(b[offset : offset+4])
		if msgLen == 0 {
			offset += 4
			continue
		}

		totalMsgLen := int(msgLen) + 4
		if offset+totalMsgLen > len(b) {
			break
		}

		msgID := b[offset+4]

		// Message ID 20: Extended Message (BEP 10 / ut_metadata)
		if msgID == 20 && !c.regDelayApplied {
			if delay := c.cfg.GetRegistrationDelay(); delay > 0 {
				c.regDelayApplied = true
				c.cfg.fireFault("registration_delay", -1)
				time.Sleep(delay)
			}
		}

		// Message ID 7: PIECE message [len:4, id:1, index:4, begin:4, block:len-9]
		if msgID == 7 && totalMsgLen >= 13 {
			pieceIdx := int(binary.BigEndian.Uint32(b[offset+5 : offset+9]))
			begin := binary.BigEndian.Uint32(b[offset+9 : offset+13])
			blockLen := totalMsgLen - 13

			c.cfg.firePiece(pieceIdx, begin, blockLen)

			// 0. Drop check (closes connection immediately)
			if c.cfg.IsPieceDrop(pieceIdx) {
				c.cfg.fireFault("drop", pieceIdx)
				locked = false
				c.writeMu.Unlock()
				_ = c.Close()
				return 0, io.ErrClosedPipe
			}

			// 1. Stall check
			if c.cfg.IsPieceStalled(pieceIdx) {
				c.cfg.fireFault("stall", pieceIdx)
				locked = false
				c.writeMu.Unlock()
				if !c.waitWhileStalled(pieceIdx) {
					return 0, io.ErrClosedPipe
				}
				c.writeMu.Lock()
				locked = true
			}

			// 2. Premature EOF check
			if cutoff, active := c.cfg.PeekPieceEOF(pieceIdx); active {
				if (int64(begin)+int64(blockLen) >= cutoff || cutoff == 0) && c.cfg.ConsumePieceEOF(pieceIdx) {
					c.cfg.fireFault("eof", pieceIdx)
					allowed := cutoff - int64(begin)
					if allowed < 0 {
						allowed = 0
					}
					cutoffEnd := offset + 13 + int(allowed)
					if cutoffEnd > len(b) {
						cutoffEnd = len(b)
					}
					if cutoffEnd > 0 && allowed > 0 {
						_, _ = c.Conn.Write(b[:cutoffEnd])
					} else if offset > 0 {
						_, _ = c.Conn.Write(b[:offset])
					}
					_ = c.Close()
					return cutoffEnd, io.ErrUnexpectedEOF
				}
			}

			// 3. Latency check
			if lat := c.cfg.GetPieceLatency(pieceIdx); lat > 0 {
				if !c.latencyApplied[pieceIdx] {
					c.latencyApplied[pieceIdx] = true
					c.cfg.fireFault("latency", pieceIdx)
					time.Sleep(lat)
				}
			}

			// 4. Corrupted check
			if c.cfg.ShouldCorruptPiece(pieceIdx) {
				c.cfg.fireFault("corrupt", pieceIdx)
				if outBuf == nil {
					outBuf = make([]byte, len(b))
					copy(outBuf, b)
				}
				payloadIdx := offset + 13
				if payloadIdx < len(outBuf) {
					outBuf[payloadIdx] ^= 0xFF
				}
			}
		}

		offset += totalMsgLen
	}

	if outBuf != nil {
		return c.Conn.Write(outBuf)
	}
	return c.Conn.Write(b)
}

func (c *faultyConn) waitWhileStalled(pieceIdx int) bool {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		if !c.cfg.IsPieceStalled(pieceIdx) {
			return true
		}
		select {
		case <-c.closeCh:
			return false
		case <-ticker.C:
		}
	}
}
