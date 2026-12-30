package peerWire

import "net/netip"

// SentHedgedCancel records a Cancel sent for a hedged request whose Piece was still expected.
// It returns true if the peer expects cancel replies and the request is now tracked as cancelled.
func (s *State) SentHedgedCancel(req Request) bool {
	if !s.ExpectsCancelReplies() {
		return false
	}
	r := s.ourRequests[req]
	if r.awaiting != awaitingNothing || r.expected == 0 {
		return false
	}
	r.awaiting = awaitingCancelReply
	s.numCancelled++
	s.putOurRequest(req, r)
	return true
}

// RecvHedgedReject consumes one expected Piece slot for a Reject answering a hedged request.
func (s *State) RecvHedgedReject(req Request) bool {
	r := s.ourRequests[req]
	if r.awaiting != awaitingNothing || r.expected == 0 {
		return false
	}
	r.expected--
	s.putOurRequest(req, r)
	return true
}

// ForgetPeerPexLiveConn drops a target from the peer's reported live PEX connections.
func (s *State) ForgetPeerPexLiveConn(addrPort netip.AddrPort) {
	delete(s.pex.liveConns, addrPort)
}
