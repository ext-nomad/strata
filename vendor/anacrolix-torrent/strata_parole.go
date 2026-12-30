package torrent

import (
	"time"

	"github.com/anacrolix/log"
)

type pieceParoleState struct {
	failedHashCount int32
	parolePeer      *PeerConn
	paroleSince     time.Time
}

const paroleStallTimeout = 8 * time.Second

func (t *Torrent) clearParoleLocked(piece pieceIndex) {
	if piece < 0 || int(piece) >= len(t.pieces) {
		return
	}
	ps := &t.pieces[piece]
	ps.parolePeer = nil
	ps.paroleSince = time.Time{}
	if t.parolePieces != nil {
		delete(t.parolePieces, piece)
		if len(t.parolePieces) == 0 {
			t.parolePieces = nil
		}
	}
}

func (t *Torrent) isParolePeerEligibleLocked(pc *PeerConn, piece pieceIndex) bool {
	if pc == nil || pc.closed.IsSet() {
		return false
	}
	if _, ok := t.conns[pc]; !ok {
		return false
	}
	if !pc.peerHasPiece(piece) {
		return false
	}
	if pc.wireState == nil || (pc.wireState.PeerChoking() && !pc.wireState.PeerAllowedFast().Contains(piece)) {
		return false
	}
	return true
}

func (t *Torrent) activeParolePeerLocked(piece pieceIndex) *PeerConn {
	if piece < 0 || int(piece) >= len(t.pieces) {
		return nil
	}
	ps := &t.pieces[piece]
	pc := ps.parolePeer
	if pc == nil {
		return nil
	}
	if !t.isParolePeerEligibleLocked(pc, piece) ||
		(!ps.paroleSince.IsZero() && time.Since(ps.paroleSince) > paroleStallTimeout) {
		t.clearParoleLocked(piece)
		if !t.disableTriggers {
			t.updatePeerRequestsForPiece(piece, "parole expired")
		}
		return nil
	}
	return pc
}

func (c *PeerConn) allowParoleChunkLocked(ppReq Request) bool {
	parole := c.t.activeParolePeerLocked(pieceIndex(ppReq.Index))
	if parole == nil {
		return true
	}
	if parole != c {
		ChunksReceived.Add("redundant", 1)
		c.modifyRelevantConnStats(add(1, func(cs *ConnStats) *Count { return &cs.ChunksReadWasted }))
		return false
	}
	c.t.pieces[ppReq.Index].paroleSince = time.Now()
	return true
}

func (t *Torrent) assignParolePeerLocked(piece pieceIndex, exclude *PeerConn) {
	if piece < 0 || int(piece) >= len(t.pieces) {
		return
	}
	pick := func(skip *PeerConn) *PeerConn {
		var best *PeerConn
		for c := range t.conns {
			if c == skip || !t.isParolePeerEligibleLocked(c, piece) {
				continue
			}
			if best == nil || c.lastUsefulChunkReceived.After(best.lastUsefulChunkReceived) {
				best = c
			}
		}
		return best
	}
	candidate := pick(exclude)
	if candidate == nil && exclude != nil {
		candidate = pick(nil)
	}
	if candidate == nil {
		return
	}
	ps := &t.pieces[piece]
	ps.parolePeer = candidate
	ps.paroleSince = time.Now()
	if t.parolePieces == nil {
		t.parolePieces = make(map[pieceIndex]struct{})
	}
	t.parolePieces[piece] = struct{}{}
	t.logger.Levelf(log.Warning,
		"[PieceParole] piece %d failed %d hashes with multiple peers — isolating retry to %v",
		piece, ps.failedHashCount, candidate.RemoteAddr)
	t.ensureHedgeWatchdog()
}

func (t *Torrent) clearParoleForPeerLocked(c *PeerConn) {
	if len(t.parolePieces) == 0 {
		return
	}
	var released []pieceIndex
	for pi := range t.parolePieces {
		if int(pi) < len(t.pieces) && t.pieces[pi].parolePeer == c {
			released = append(released, pi)
		}
	}
	for _, pi := range released {
		t.clearParoleLocked(pi)
		t.updatePeerRequestsForPiece(pi, "parole peer dropped")
	}
}

func (t *Torrent) expireStaleParolesLocked(now time.Time) {
	if len(t.parolePieces) == 0 {
		return
	}
	var expired []pieceIndex
	for pi := range t.parolePieces {
		if int(pi) >= len(t.pieces) {
			expired = append(expired, pi)
			continue
		}
		ps := &t.pieces[pi]
		pc := ps.parolePeer
		if pc == nil || !t.isParolePeerEligibleLocked(pc, pi) ||
			(!ps.paroleSince.IsZero() && now.Sub(ps.paroleSince) > paroleStallTimeout) {
			expired = append(expired, pi)
		}
	}
	for _, pi := range expired {
		t.clearParoleLocked(pi)
		t.updatePeerRequestsForPiece(pi, "parole expired")
	}
}
