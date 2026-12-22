package swarm

import (
	"bytes"
	"context"
	"encoding/binary"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anacrolix/torrent/tracker/udp"
)

func startMockUDPTracker(t *testing.T, failAlways bool) (addr string, connects, announces *atomic.Int32, closeFn func()) {
	t.Helper()
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("ListenPacket: %v", err)
	}
	connects = &atomic.Int32{}
	announces = &atomic.Int32{}
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)

	go func() {
		defer wg.Done()
		buf := make([]byte, 2048)
		for {
			_ = pc.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
			n, from, rerr := pc.ReadFrom(buf)
			if rerr != nil {
				select {
				case <-done:
					return
				default:
					if ne, ok := rerr.(net.Error); ok && ne.Timeout() {
						continue
					}
					return
				}
			}
			if n < 16 {
				continue
			}
			var hdr udp.RequestHeader
			if err := udp.Read(bytes.NewReader(buf[:16]), &hdr); err != nil {
				continue
			}
			var resp bytes.Buffer
			switch hdr.Action {
			case udp.ActionConnect:
				cNum := connects.Add(1)
				_ = udp.Write(&resp, udp.ResponseHeader{
					Action:        udp.ActionConnect,
					TransactionId: hdr.TransactionId,
				})
				_ = udp.Write(&resp, udp.ConnectionResponse{
					ConnectionId: uint64(100 + cNum),
				})
			case udp.ActionAnnounce:
				aNum := announces.Add(1)
				if failAlways || aNum == 1 {
					_ = udp.Write(&resp, udp.ResponseHeader{
						Action:        udp.ActionError,
						TransactionId: hdr.TransactionId,
					})
					resp.WriteString(udp.ConnectionIdMissmatchNul)
				} else {
					_ = udp.Write(&resp, udp.ResponseHeader{
						Action:        udp.ActionAnnounce,
						TransactionId: hdr.TransactionId,
					})
					_ = udp.Write(&resp, udp.AnnounceResponseHeader{
						Interval: 60,
						Leechers: 1,
						Seeders:  1,
					})
					// Two compact IPv4 peers: 198.51.100.1:6881, 198.51.100.2:6882.
					var p1 [6]byte
					copy(p1[:4], []byte{198, 51, 100, 1})
					binary.BigEndian.PutUint16(p1[4:], 6881)
					var p2 [6]byte
					copy(p2[:4], []byte{198, 51, 100, 2})
					binary.BigEndian.PutUint16(p2[4:], 6882)
					resp.Write(p1[:])
					resp.Write(p2[:])
				}
			default:
				continue
			}
			_, _ = pc.WriteTo(resp.Bytes(), from)
		}
	}()

	return pc.LocalAddr().String(), connects, announces, func() {
		close(done)
		_ = pc.Close()
		wg.Wait()
	}
}

func TestUDPTrackerAnnounce_ConnectionIDMismatchRetriesOnce(t *testing.T) {
	addr, connects, announces, closeMock := startMockUDPTracker(t, false)
	defer closeMock()

	cc, err := udp.NewConnClient(udp.NewConnClientOpts{
		Network: "udp4",
		Host:    addr,
	})
	if err != nil {
		t.Fatalf("NewConnClient: %v", err)
	}
	defer cc.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	_, nas, err := cc.Announce(ctx, udp.AnnounceRequest{NumWant: 10, Port: 51413}, udp.Options{})
	if err != nil {
		t.Fatalf("Announce failed: %v", err)
	}
	if got := len(nas.NodeAddrs()); got != 2 {
		t.Fatalf("got %d peers, want 2", got)
	}
	if got := connects.Load(); got != 2 {
		t.Fatalf("connect count = %d, want 2", got)
	}
	if got := announces.Load(); got != 2 {
		t.Fatalf("announce count = %d, want 2", got)
	}
}

func TestUDPTrackerAnnounce_ConnectionIDMismatchStopsAfterOneRetry(t *testing.T) {
	addr, connects, announces, closeMock := startMockUDPTracker(t, true)
	defer closeMock()

	cc, err := udp.NewConnClient(udp.NewConnClientOpts{
		Network: "udp4",
		Host:    addr,
	})
	if err != nil {
		t.Fatalf("NewConnClient: %v", err)
	}
	defer cc.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	_, _, err = cc.Announce(ctx, udp.AnnounceRequest{NumWant: 10, Port: 51413}, udp.Options{})
	if err == nil {
		t.Fatal("expected error from persistently rejecting tracker, got nil")
	}
	if got := connects.Load(); got != 2 {
		t.Fatalf("connect count = %d, want 2", got)
	}
	if got := announces.Load(); got != 2 {
		t.Fatalf("announce count = %d, want 2", got)
	}
}
