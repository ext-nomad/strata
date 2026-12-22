package e2e

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anacrolix/torrent"
)

const defaultPipeBufferSize = 512 * 1024 // 512 KiB per direction (minimum 256 KiB)

// memPipe is a unidirectional, thread-safe byte ring buffer with deadline and closure support.
type memPipe struct {
	mu            sync.Mutex
	cond          *sync.Cond
	buf           []byte
	r             int
	w             int
	count         int
	readWaiters   int
	writeWaiters  int
	writeClosed   bool
	readClosed    bool
	readDeadline  time.Time
	readTimer     *time.Timer
	readExpired   bool
	writeDeadline time.Time
	writeTimer    *time.Timer
	writeExpired  bool
}

func newMemPipe(size int) *memPipe {
	p := &memPipe{
		buf: make([]byte, size),
	}
	p.cond = sync.NewCond(&p.mu)
	return p
}

func (p *memPipe) read(b []byte) (int, error) {
	if len(b) == 0 {
		return 0, nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	for {
		if p.readClosed {
			return 0, net.ErrClosed
		}
		if p.readExpired {
			return 0, os.ErrDeadlineExceeded
		}
		if p.count > 0 {
			n := min(len(b), p.count)
			first := min(n, len(p.buf)-p.r)
			copy(b[:first], p.buf[p.r:p.r+first])
			if second := n - first; second > 0 {
				copy(b[first:n], p.buf[:second])
			}
			p.r = (p.r + n) % len(p.buf)
			p.count -= n
			if p.writeWaiters > 0 {
				p.cond.Broadcast()
			}
			return n, nil
		}
		if p.writeClosed {
			return 0, io.EOF
		}
		p.readWaiters++
		p.cond.Wait()
		p.readWaiters--
	}
}

func (p *memPipe) write(b []byte) (int, error) {
	if len(b) == 0 {
		return 0, nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	total := 0
	for len(b) > 0 {
		for {
			if p.writeClosed || p.readClosed {
				return total, net.ErrClosed
			}
			if p.writeExpired {
				return total, os.ErrDeadlineExceeded
			}
			avail := len(p.buf) - p.count
			if avail > 0 {
				chunk := min(len(b), avail)
				first := min(chunk, len(p.buf)-p.w)
				copy(p.buf[p.w:p.w+first], b[:first])
				if second := chunk - first; second > 0 {
					copy(p.buf[:second], b[first:chunk])
				}
				p.w = (p.w + chunk) % len(p.buf)
				p.count += chunk
				total += chunk
				b = b[chunk:]
				if p.readWaiters > 0 {
					p.cond.Broadcast()
				}
				break
			}
			p.writeWaiters++
			p.cond.Wait()
			p.writeWaiters--
		}
	}
	return total, nil
}

func (p *memPipe) setReadDeadline(t time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.readClosed {
		return
	}

	if p.readTimer != nil {
		p.readTimer.Stop()
		p.readTimer = nil
	}
	p.readDeadline = t
	p.readExpired = false

	if !t.IsZero() {
		d := time.Until(t)
		if d <= 0 {
			p.readExpired = true
			p.cond.Broadcast()
		} else {
			p.readTimer = time.AfterFunc(d, func() {
				p.mu.Lock()
				defer p.mu.Unlock()
				if !p.readDeadline.IsZero() && !time.Now().Before(p.readDeadline) {
					p.readExpired = true
					p.cond.Broadcast()
				}
			})
		}
	}
}

func (p *memPipe) setWriteDeadline(t time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.writeClosed {
		return
	}

	if p.writeTimer != nil {
		p.writeTimer.Stop()
		p.writeTimer = nil
	}
	p.writeDeadline = t
	p.writeExpired = false

	if !t.IsZero() {
		d := time.Until(t)
		if d <= 0 {
			p.writeExpired = true
			p.cond.Broadcast()
		} else {
			p.writeTimer = time.AfterFunc(d, func() {
				p.mu.Lock()
				defer p.mu.Unlock()
				if !p.writeDeadline.IsZero() && !time.Now().Before(p.writeDeadline) {
					p.writeExpired = true
					p.cond.Broadcast()
				}
			})
		}
	}
}

func (p *memPipe) closeWrite() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.writeClosed = true
	if p.writeTimer != nil {
		p.writeTimer.Stop()
		p.writeTimer = nil
	}
	p.cond.Broadcast()
}

func (p *memPipe) closeRead() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.readClosed = true
	if p.readTimer != nil {
		p.readTimer.Stop()
		p.readTimer = nil
	}
	p.cond.Broadcast()
}

// memConn implements net.Conn over in-memory ring buffers.
type memConn struct {
	localAddr  *net.TCPAddr
	remoteAddr *net.TCPAddr
	rPipe      *memPipe
	wPipe      *memPipe
	closed     atomic.Bool
	closeOnce  sync.Once
}

var _ net.Conn = (*memConn)(nil)

func (c *memConn) Read(b []byte) (int, error) {
	if c.closed.Load() {
		return 0, net.ErrClosed
	}
	return c.rPipe.read(b)
}

func (c *memConn) Write(b []byte) (int, error) {
	if c.closed.Load() {
		return 0, net.ErrClosed
	}
	return c.wPipe.write(b)
}

func (c *memConn) Close() error {
	c.closeOnce.Do(func() {
		c.closed.Store(true)
		c.wPipe.closeWrite()
		c.rPipe.closeRead()
	})
	return nil
}

func (c *memConn) LocalAddr() net.Addr {
	return c.localAddr
}

func (c *memConn) RemoteAddr() net.Addr {
	return c.remoteAddr
}

func (c *memConn) SetDeadline(t time.Time) error {
	if c.closed.Load() {
		return net.ErrClosed
	}
	c.rPipe.setReadDeadline(t)
	c.wPipe.setWriteDeadline(t)
	return nil
}

func (c *memConn) SetReadDeadline(t time.Time) error {
	if c.closed.Load() {
		return net.ErrClosed
	}
	c.rPipe.setReadDeadline(t)
	return nil
}

func (c *memConn) SetWriteDeadline(t time.Time) error {
	if c.closed.Load() {
		return net.ErrClosed
	}
	c.wPipe.setWriteDeadline(t)
	return nil
}

// MemListener implements net.Listener and torrent.Listener in memory.
type MemListener struct {
	addr     *net.TCPAddr
	acceptCh chan net.Conn
	closeCh  chan struct{}
	closed   atomic.Bool
	onClose  func()
}

var (
	_ net.Listener     = (*MemListener)(nil)
	_ torrent.Listener = (*MemListener)(nil)
)

func (l *MemListener) Accept() (net.Conn, error) {
	select {
	case conn, ok := <-l.acceptCh:
		if !ok {
			return nil, net.ErrClosed
		}
		return conn, nil
	case <-l.closeCh:
		runtime.Gosched()
		return nil, net.ErrClosed
	}
}

func (l *MemListener) Addr() net.Addr {
	return l.addr
}

func (l *MemListener) Close() error {
	if l.closed.CompareAndSwap(false, true) {
		close(l.closeCh)
		if l.onClose != nil {
			l.onClose()
		}
		for {
			select {
			case c := <-l.acceptCh:
				_ = c.Close()
			default:
				return nil
			}
		}
	}
	return nil
}

// MemNetwork provides in-memory listening and dialing without OS sockets.
type MemNetwork struct {
	mu         sync.Mutex
	listeners  map[string]*MemListener
	nextPort   int
	clientPort atomic.Int32
}

// NewMemNetwork initializes a new in-memory network.
func NewMemNetwork() *MemNetwork {
	n := &MemNetwork{
		listeners: make(map[string]*MemListener),
		nextPort:  10001,
	}
	n.clientPort.Store(40001)
	return n
}

// Listen registers a listener at ip:port. If port == 0, allocates sequential port starting at 10001.
func (n *MemNetwork) Listen(ip string, port int) (*MemListener, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	parsedIP := net.ParseIP(ip)
	if parsedIP == nil {
		parsedIP = net.ParseIP("127.0.0.1")
		ip = "127.0.0.1"
	}

	if port == 0 {
		for {
			p := n.nextPort
			n.nextPort++
			addrKey := net.JoinHostPort(ip, strconv.Itoa(p))
			if _, exists := n.listeners[addrKey]; !exists {
				port = p
				break
			}
		}
	}

	addrKey := net.JoinHostPort(ip, strconv.Itoa(port))
	if _, exists := n.listeners[addrKey]; exists {
		return nil, fmt.Errorf("listen tcp %s: address already in use", addrKey)
	}

	tcpAddr := &net.TCPAddr{
		IP:   parsedIP,
		Port: port,
	}

	ln := &MemListener{
		addr:     tcpAddr,
		acceptCh: make(chan net.Conn, 128),
		closeCh:  make(chan struct{}),
		onClose: func() {
			n.mu.Lock()
			delete(n.listeners, addrKey)
			n.mu.Unlock()
		},
	}
	n.listeners[addrKey] = ln
	return ln, nil
}

// Dialer returns a torrent.Dialer originating from localIP.
func (n *MemNetwork) Dialer(localIP string) torrent.Dialer {
	return &memDialer{
		net:     n,
		localIP: localIP,
	}
}

type memDialer struct {
	net     *MemNetwork
	localIP string
}

func (d *memDialer) DialerNetwork() string {
	return "tcp"
}

func (d *memDialer) Dial(ctx context.Context, addr string) (net.Conn, error) {
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, fmt.Errorf("dial %s: %w", addr, err)
	}
	normAddr := net.JoinHostPort(host, portStr)

	d.net.mu.Lock()
	ln, ok := d.net.listeners[normAddr]
	d.net.mu.Unlock()

	if !ok || ln.closed.Load() {
		return nil, fmt.Errorf("dial tcp %s: connection refused", addr)
	}

	localPort := int(d.net.clientPort.Add(1))
	parsedLocalIP := net.ParseIP(d.localIP)
	if parsedLocalIP == nil {
		parsedLocalIP = net.ParseIP("127.0.0.1")
	}

	clientAddr := &net.TCPAddr{
		IP:   parsedLocalIP,
		Port: localPort,
	}
	serverAddr := ln.addr

	const bufSize = defaultPipeBufferSize
	p1 := newMemPipe(bufSize) // client writes -> server reads
	p2 := newMemPipe(bufSize) // server writes -> client reads

	clientConn := &memConn{
		localAddr:  clientAddr,
		remoteAddr: serverAddr,
		wPipe:      p1,
		rPipe:      p2,
	}

	serverConn := &memConn{
		localAddr:  serverAddr,
		remoteAddr: clientAddr,
		wPipe:      p2,
		rPipe:      p1,
	}

	select {
	case <-ctx.Done():
		_ = clientConn.Close()
		_ = serverConn.Close()
		return nil, ctx.Err()
	case <-ln.closeCh:
		_ = clientConn.Close()
		_ = serverConn.Close()
		return nil, fmt.Errorf("dial tcp %s: connection refused", addr)
	case ln.acceptCh <- serverConn:
		return clientConn, nil
	}
}
