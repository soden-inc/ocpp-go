package ws

import (
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
)

// freeTestPort returns a TCP port that was free a moment ago.
func freeTestPort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := ln.Addr().(*net.TCPAddr).Port
	require.NoError(t, ln.Close())
	return port
}

// startTestServer starts the server on a free port and waits until it accepts
// TCP connections. The returned channel is closed when Start returns.
func startTestServer(t *testing.T, s *Server) (int, <-chan struct{}) {
	t.Helper()
	port := freeTestPort(t)
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.Start(port, serverPath)
	}()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		c, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", port), 100*time.Millisecond)
		if err == nil {
			_ = c.Close()
			return port, done
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("server did not start on port %d", port)
	return 0, nil
}

func dialTestServer(t *testing.T, port int, id string) *websocket.Conn {
	t.Helper()
	d := websocket.Dialer{Subprotocols: []string{defaultSubProtocol}, HandshakeTimeout: 5 * time.Second}
	c, _, err := d.Dial(fmt.Sprintf("ws://127.0.0.1:%d/ws/%s", port, id), nil)
	require.NoError(t, err)
	return c
}

func newTestServer() *Server {
	s := NewServer()
	s.AddSupportedSubprotocol(defaultSubProtocol)
	return s
}

// stopWithin calls Stop and fails the test if it does not return in time.
func stopWithin(t *testing.T, s *Server, d time.Duration) {
	t.Helper()
	stopped := make(chan struct{})
	go func() {
		s.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(d):
		t.Fatalf("Stop did not return within %v", d)
	}
}

// An application that requested Errors() but does not read it must not stall
// the read loop of a connection whose messages produce errors.
func TestServerUnreadErrorsDoNotStallReads(t *testing.T) {
	s := newTestServer()
	handled := make(chan string, 64)
	s.SetMessageHandler(func(ws Channel, data []byte) error {
		handled <- string(data)
		if string(data) != "good" {
			return fmt.Errorf("rejected %s", data)
		}
		return nil
	})
	_ = s.Errors() // never read
	port, done := startTestServer(t, s)
	defer func() { stopWithin(t, s, 5*time.Second); <-done }()

	c := dialTestServer(t, port, "cp1")
	defer c.Close()
	for i := 0; i < 100; i++ { // more than the error channel buffers
		require.NoError(t, c.WriteMessage(websocket.TextMessage, []byte(fmt.Sprintf("bad%d", i))))
	}
	require.NoError(t, c.WriteMessage(websocket.TextMessage, []byte("good")))
	deadline := time.After(3 * time.Second)
	for {
		select {
		case m := <-handled:
			if m == "good" {
				return
			}
		case <-deadline:
			t.Fatal("read loop stalled while reporting an error; later message never handled")
		}
	}
}

// Rejected handshakes report an error from the HTTP handler. With nobody
// reading Errors(), the handlers must still finish, so that Stop returns.
func TestServerStopReturnsWithUnreadErrors(t *testing.T) {
	s := newTestServer()
	var attempts int32
	s.SetBasicAuthHandler(func(username string, password string) bool {
		atomic.AddInt32(&attempts, 1)
		return false
	})
	_ = s.Errors() // never read
	port, done := startTestServer(t, s)

	const n = 3
	for i := 0; i < n; i++ {
		go func() {
			req, _ := http.NewRequest(http.MethodGet, fmt.Sprintf("http://127.0.0.1:%d/ws/cp1", port), nil)
			req.SetBasicAuth("cp1", "wrong")
			// One connection per request: an idle spare connection of a pooling
			// transport would delay Shutdown on its own.
			c := http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
			resp, err := c.Do(req)
			if err == nil {
				_ = resp.Body.Close()
			}
		}()
	}
	require.Eventually(t, func() bool { return atomic.LoadInt32(&attempts) >= n }, 3*time.Second, 10*time.Millisecond)
	time.Sleep(100 * time.Millisecond)
	stopWithin(t, s, 5*time.Second)
	<-done
}

// Stop closes the error channel while connections keep reporting errors: no
// data race on the channel and no send on it after it was closed.
func TestServerStopWhileReportingErrors(t *testing.T) {
	s := newTestServer()
	var calls int32
	s.SetMessageHandler(func(ws Channel, data []byte) error {
		atomic.AddInt32(&calls, 1)
		return fmt.Errorf("rejected")
	})
	errC := s.Errors()
	consumed := make(chan struct{})
	go func() {
		defer close(consumed)
		for range errC {
			time.Sleep(time.Millisecond) // a consumer slower than the producers
		}
	}()
	port, done := startTestServer(t, s)

	stopFlood := make(chan struct{})
	flooding := make(chan struct{}, 8)
	for i := 0; i < 8; i++ {
		c := dialTestServer(t, port, fmt.Sprintf("cp%d", i))
		go func(c *websocket.Conn) {
			defer c.Close()
			flooding <- struct{}{}
			for {
				select {
				case <-stopFlood:
					return
				default:
				}
				if c.WriteMessage(websocket.TextMessage, []byte("x")) != nil {
					return
				}
			}
		}(c)
	}
	for i := 0; i < 8; i++ {
		<-flooding
	}
	require.Eventually(t, func() bool { return atomic.LoadInt32(&calls) > 100 }, 3*time.Second, 5*time.Millisecond)
	stopWithin(t, s, 5*time.Second)
	<-done
	close(stopFlood)
	select {
	case <-consumed:
	case <-time.After(3 * time.Second):
		t.Fatal("error channel was not closed by Stop")
	}
	// Let the pumps of the closed connections report their last errors.
	time.Sleep(200 * time.Millisecond)
}

// A message whose handler returns an error still shows that the peer is alive:
// it must extend the read deadline like any other message.
func TestServerHandlerErrorExtendsReadDeadline(t *testing.T) {
	s := newTestServer()
	s.SetTimeoutConfig(ServerTimeoutConfig{WriteWait: time.Second, PingWait: 500 * time.Millisecond})
	s.SetMessageHandler(func(ws Channel, data []byte) error { return fmt.Errorf("rejected") })
	disconnected := make(chan struct{}, 1)
	s.SetDisconnectedClientHandler(func(ws Channel) { disconnected <- struct{}{} })
	port, done := startTestServer(t, s)
	defer func() { stopWithin(t, s, 5*time.Second); <-done }()

	c := dialTestServer(t, port, "cp1")
	defer c.Close()
	// Send a frame every 100ms for three times the ping wait.
	for i := 0; i < 15; i++ {
		require.NoError(t, c.WriteMessage(websocket.TextMessage, []byte("x")))
		select {
		case <-disconnected:
			t.Fatalf("connection dropped after %d messages although the peer kept sending", i+1)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// A peer that opens a TCP connection and never completes its HTTP request must
// not hold a server goroutine and file descriptor forever.
func TestServerIncompleteHandshakeIsClosed(t *testing.T) {
	s := newTestServer()
	cfg := NewServerTimeoutConfig()
	require.Equal(t, defaultHandshakeTimeout, cfg.HandshakeTimeout)
	cfg.HandshakeTimeout = 500 * time.Millisecond
	s.SetTimeoutConfig(cfg)
	port, done := startTestServer(t, s)
	defer func() { stopWithin(t, s, 5*time.Second); <-done }()

	c, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", port))
	require.NoError(t, err)
	defer c.Close()
	_, err = c.Write([]byte("GET /ws/slow HTTP/1.1\r\nHost: x\r\n"))
	require.NoError(t, err)
	start := time.Now()
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, _ = io.ReadAll(c)
	require.Less(t, time.Since(start), 3*time.Second, "server kept an incomplete request open")
}

// The handshake timeout applies to the HTTP request only: an established
// connection that is quiet for longer stays open.
func TestServerHandshakeTimeoutDoesNotAffectConnections(t *testing.T) {
	s := newTestServer()
	cfg := NewServerTimeoutConfig()
	cfg.HandshakeTimeout = 200 * time.Millisecond
	s.SetTimeoutConfig(cfg)
	received := make(chan []byte, 1)
	s.SetMessageHandler(func(ws Channel, data []byte) error {
		received <- data
		return nil
	})
	port, done := startTestServer(t, s)
	defer func() { stopWithin(t, s, 5*time.Second); <-done }()

	c := dialTestServer(t, port, "cp1")
	defer c.Close()
	time.Sleep(time.Second)
	require.NoError(t, c.WriteMessage(websocket.TextMessage, []byte("late")))
	select {
	case data := <-received:
		require.Equal(t, "late", string(data))
	case <-time.After(2 * time.Second):
		t.Fatal("established connection did not survive the handshake timeout")
	}
}

// A handshake that is still being authorised while Stop runs must not leave a
// live, registered connection behind once Stop has returned.
func TestServerHandshakeDuringStopDoesNotSurvive(t *testing.T) {
	s := newTestServer()
	entered := make(chan struct{})
	release := make(chan struct{})
	s.SetCheckClientHandler(func(id string, r *http.Request) bool {
		close(entered)
		<-release
		return true
	})
	port, done := startTestServer(t, s)

	dialed := make(chan *websocket.Conn, 1)
	go func() {
		d := websocket.Dialer{Subprotocols: []string{defaultSubProtocol}, HandshakeTimeout: 10 * time.Second}
		c, _, err := d.Dial(fmt.Sprintf("ws://127.0.0.1:%d/ws/late", port), nil)
		if err != nil {
			c = nil
		}
		dialed <- c
	}()
	<-entered
	stopped := make(chan struct{})
	go func() {
		s.Stop()
		close(stopped)
	}()
	// Shutdown waits for the handler; let it see the stop first.
	time.Sleep(200 * time.Millisecond)
	close(release)
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("Stop did not return")
	}
	<-done
	c := <-dialed
	s.connMutex.RLock()
	_, registered := s.connections["late"]
	s.connMutex.RUnlock()
	require.False(t, registered, "connection accepted during Stop is registered after Stop returned")
	if c != nil {
		defer c.Close()
		_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, _, err := c.ReadMessage()
		var ne net.Error
		require.False(t, errors.As(err, &ne) && ne.Timeout(), "connection accepted during Stop is still open after Stop returned")
	}
}

// A stopped server can be started again and accepts connections.
func TestServerRestartAfterStop(t *testing.T) {
	s := newTestServer()
	connected := make(chan string, 2)
	s.SetNewClientHandler(func(ws Channel) { connected <- ws.ID() })
	port, done := startTestServer(t, s)
	c := dialTestServer(t, port, "cp1")
	require.Equal(t, "cp1", <-connected)
	stopWithin(t, s, 5*time.Second)
	<-done
	_ = c.Close()

	port, done = startTestServer(t, s)
	defer func() { stopWithin(t, s, 5*time.Second); <-done }()
	c = dialTestServer(t, port, "cp2")
	defer c.Close()
	select {
	case id := <-connected:
		require.Equal(t, "cp2", id)
	case <-time.After(2 * time.Second):
		t.Fatal("restarted server did not accept a connection")
	}
}

// Addr may be polled while Start runs in another goroutine.
func TestServerAddrDuringStart(t *testing.T) {
	s := newTestServer()
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.Start(0, serverPath)
	}()
	require.Eventually(t, func() bool { return s.Addr() != nil }, 5*time.Second, time.Millisecond)
	require.NotZero(t, s.Addr().Port)
	stopWithin(t, s, 5*time.Second)
	<-done
}

// A panic raised by the message handler is contained to the connection whose
// message was being handled: that connection is closed with an internal-error
// close code, the error is reported, and other connections keep being served.
func TestServerMessageHandlerPanicClosesOnlyThatConnection(t *testing.T) {
	s := newTestServer()
	s.SetMessageHandler(func(ws Channel, data []byte) error {
		if string(data) == "panic" {
			panic("handler failure")
		}
		return s.Write(ws.ID(), data)
	})
	disconnected := make(chan string, 2)
	s.SetDisconnectedClientHandler(func(ws Channel) { disconnected <- ws.ID() })
	errC := s.Errors()
	port, done := startTestServer(t, s)
	defer func() { stopWithin(t, s, 5*time.Second); <-done }()

	bad := dialTestServer(t, port, "bad")
	defer bad.Close()
	good := dialTestServer(t, port, "good")
	defer good.Close()

	require.NoError(t, bad.WriteMessage(websocket.TextMessage, []byte("panic")))
	_ = bad.SetReadDeadline(time.Now().Add(3 * time.Second))
	_, _, err := bad.ReadMessage()
	require.True(t, websocket.IsCloseError(err, websocket.CloseInternalServerErr), "unexpected close of the failing connection: %v", err)
	select {
	case id := <-disconnected:
		require.Equal(t, "bad", id)
	case <-time.After(3 * time.Second):
		t.Fatal("failing connection was not reported as disconnected")
	}
	select {
	case err := <-errC:
		require.ErrorContains(t, err, "panicked")
	case <-time.After(time.Second):
		t.Fatal("panic was not reported on the error channel")
	}

	require.NoError(t, good.WriteMessage(websocket.TextMessage, []byte("hello")))
	_ = good.SetReadDeadline(time.Now().Add(3 * time.Second))
	_, msg, err := good.ReadMessage()
	require.NoError(t, err)
	require.Equal(t, "hello", string(msg))
}

// expectClosedByServer fails the test if the server keeps c open.
func expectClosedByServer(t *testing.T, c *websocket.Conn) {
	t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, _, err := c.ReadMessage()
	var ne net.Error
	require.False(t, errors.As(err, &ne) && ne.Timeout(), "connection still open 2s after Stop")
}

// A Start that failed to listen can be retried; Stop then still closes the
// websocket connections of the retried server.
func TestServerRetryStartAfterListenFailure(t *testing.T) {
	port := freeTestPort(t)
	blocker, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
	require.NoError(t, err)
	s := newTestServer()
	s.Start(port, serverPath) // returns at once: address in use
	require.NoError(t, blocker.Close())

	done := make(chan struct{})
	go func() {
		defer close(done)
		s.Start(port, serverPath)
	}()
	require.Eventually(t, func() bool {
		c, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", port), 100*time.Millisecond)
		if err == nil {
			_ = c.Close()
		}
		return err == nil
	}, 5*time.Second, 10*time.Millisecond)
	c := dialTestServer(t, port, "cp1")
	defer c.Close()
	time.Sleep(100 * time.Millisecond)
	stopWithin(t, s, 5*time.Second)
	<-done
	expectClosedByServer(t, c)
}

// Overlapping Start calls on one server: one of them serves, the other fails
// to listen, and Stop closes the connections (run with -race).
func TestServerConcurrentStart(t *testing.T) {
	s := newTestServer()
	port := freeTestPort(t)
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.Start(port, serverPath)
		}()
	}
	require.Eventually(t, func() bool {
		c, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", port), 100*time.Millisecond)
		if err == nil {
			_ = c.Close()
		}
		return err == nil
	}, 5*time.Second, 10*time.Millisecond)
	c := dialTestServer(t, port, "cp1")
	defer c.Close()
	time.Sleep(50 * time.Millisecond)
	stopWithin(t, s, 5*time.Second)
	wg.Wait()
	expectClosedByServer(t, c)
}

// Restarting a server does not add its websocket route again.
func TestServerRestartRegistersRouteOnce(t *testing.T) {
	s := newTestServer()
	for i := 0; i < 3; i++ {
		_, done := startTestServer(t, s)
		stopWithin(t, s, 5*time.Second)
		<-done
	}
	routes := 0
	require.NoError(t, s.httpHandler.Walk(func(route *mux.Route, router *mux.Router, ancestors []*mux.Route) error {
		if tpl, err := route.GetPathTemplate(); err == nil && tpl == serverPath {
			routes++
		}
		return nil
	}))
	require.Equal(t, 1, routes)
}

// callbackRecorder records the server callbacks in the order they ran.
type callbackRecorder struct {
	mu     sync.Mutex
	events []string
	names  map[Channel]string
}

func (r *callbackRecorder) add(event string, ch Channel) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.names == nil {
		r.names = map[Channel]string{}
	}
	name, ok := r.names[ch]
	if !ok {
		name = fmt.Sprintf("%s#%d", ch.ID(), len(r.names)+1)
		r.names[ch] = name
	}
	r.events = append(r.events, event+"("+name+")")
}

func (r *callbackRecorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.events...)
}

// The new-client handler of a connection returns before any of its messages is
// handled.
func TestServerNewClientHandlerBeforeMessages(t *testing.T) {
	s := newTestServer()
	rec := &callbackRecorder{}
	s.SetNewClientHandler(func(ws Channel) {
		rec.add("connect-begin", ws)
		time.Sleep(200 * time.Millisecond)
		rec.add("connect-end", ws)
	})
	handled := make(chan struct{}, 1)
	s.SetMessageHandler(func(ws Channel, data []byte) error {
		rec.add("message", ws)
		handled <- struct{}{}
		return nil
	})
	port, done := startTestServer(t, s)
	defer func() { stopWithin(t, s, 5*time.Second); <-done }()

	c := dialTestServer(t, port, "cp1")
	defer c.Close()
	require.NoError(t, c.WriteMessage(websocket.TextMessage, []byte("first")))
	select {
	case <-handled:
	case <-time.After(3 * time.Second):
		t.Fatal("message not handled")
	}
	require.Equal(t, []string{"connect-begin(cp1#1)", "connect-end(cp1#1)", "message(cp1#1)"}, rec.snapshot())
}

// When a connection is replaced by a newer one with the same id, the
// disconnected handler of the old connection neither runs while one of its
// messages is being handled nor is followed by further messages of it, and it
// completes before the new-client handler of the new connection.
func TestServerReplacedConnectionCallbackOrder(t *testing.T) {
	s := newTestServer()
	rec := &callbackRecorder{}
	firstSeen := make(chan struct{})
	release := make(chan struct{})
	s.SetMessageHandler(func(ws Channel, data []byte) error {
		rec.add("message-begin:"+string(data), ws)
		if string(data) == "first" {
			close(firstSeen)
			<-release // busy while the peer reconnects
		}
		rec.add("message-end:"+string(data), ws)
		return nil
	})
	connected := make(chan Channel, 2)
	s.SetNewClientHandler(func(ws Channel) {
		rec.add("connect", ws)
		connected <- ws
	})
	s.SetDisconnectedClientHandler(func(ws Channel) { rec.add("disconnect", ws) })
	port, done := startTestServer(t, s)
	defer func() { stopWithin(t, s, 5*time.Second); <-done }()

	a := dialTestServer(t, port, "cp1")
	defer a.Close()
	<-connected
	require.NoError(t, a.WriteMessage(websocket.TextMessage, []byte("first")))
	require.NoError(t, a.WriteMessage(websocket.TextMessage, []byte("second")))
	<-firstSeen
	time.Sleep(50 * time.Millisecond) // "second" is buffered on the old connection

	dialed := make(chan *websocket.Conn, 1)
	go func() {
		d := websocket.Dialer{Subprotocols: []string{defaultSubProtocol}, HandshakeTimeout: 5 * time.Second}
		b, _, err := d.Dial(fmt.Sprintf("ws://127.0.0.1:%d/ws/cp1", port), nil)
		if err != nil {
			b = nil
		}
		dialed <- b
	}()
	time.Sleep(300 * time.Millisecond)
	close(release)
	select {
	case <-connected:
	case <-time.After(5 * time.Second):
		t.Fatal("new connection never announced")
	}
	if b := <-dialed; b != nil {
		defer b.Close()
	}
	time.Sleep(200 * time.Millisecond)

	events := rec.snapshot()
	index := func(e string) int {
		for i, ev := range events {
			if ev == e {
				return i
			}
		}
		return -1
	}
	disconnect := index("disconnect(cp1#1)")
	require.NotEqual(t, -1, disconnect, "old connection not reported as disconnected: %v", events)
	require.Greater(t, disconnect, index("message-end:first(cp1#1)"), "disconnect ran while a message was being handled: %v", events)
	if i := index("message-begin:second(cp1#1)"); i != -1 {
		require.Less(t, i, disconnect, "message of the old connection handled after its disconnect: %v", events)
	}
	require.Less(t, disconnect, index("connect(cp1#2)"), "connect of the new connection before disconnect of the old one: %v", events)
}

// A connection that closes on its own while a new connection with the same id
// arrives: the disconnected handler of the old connection completes before the
// new-client handler of the new one, even though the old connection was not
// replaced.
func TestServerDisconnectOfClosedConnectionBeforeConnectOfNext(t *testing.T) {
	s := newTestServer()
	rec := &callbackRecorder{}
	connected := make(chan Channel, 2)
	s.SetNewClientHandler(func(ws Channel) {
		rec.add("connect", ws)
		connected <- ws
	})
	inDisconnect := make(chan struct{}, 2)
	release := make(chan struct{})
	s.SetDisconnectedClientHandler(func(ws Channel) {
		rec.add("disconnect-begin", ws)
		inDisconnect <- struct{}{}
		<-release // slow application cleanup
		rec.add("disconnect-end", ws)
	})
	port, done := startTestServer(t, s)
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
		stopWithin(t, s, 5*time.Second)
		<-done
	}()

	a := dialTestServer(t, port, "cp1")
	<-connected
	_ = a.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""), time.Now().Add(time.Second))
	_ = a.Close()
	select {
	case <-inDisconnect:
	case <-time.After(3 * time.Second):
		t.Fatal("closed connection not reported as disconnected")
	}

	dialed := make(chan *websocket.Conn, 1)
	go func() {
		d := websocket.Dialer{Subprotocols: []string{defaultSubProtocol}, HandshakeTimeout: 5 * time.Second}
		b, _, err := d.Dial(fmt.Sprintf("ws://127.0.0.1:%d/ws/cp1", port), nil)
		if err != nil {
			b = nil
		}
		dialed <- b
	}()
	time.Sleep(300 * time.Millisecond)
	close(release)
	select {
	case <-connected:
	case <-time.After(5 * time.Second):
		t.Fatal("new connection never announced")
	}
	if b := <-dialed; b != nil {
		defer b.Close()
	}
	require.Equal(t, []string{"connect(cp1#1)", "disconnect-begin(cp1#1)", "disconnect-end(cp1#1)", "connect(cp1#2)"}, rec.snapshot())

	// The new connection is registered and usable.
	require.NoError(t, s.Write("cp1", []byte("hello")))
}

// A new connection that replaces one whose peer stopped reading is served
// promptly, not after the old connection's write timeout.
func TestServerTakeoverOfStalledConnectionIsPrompt(t *testing.T) {
	s := newTestServer()
	cfg := NewServerTimeoutConfig()
	cfg.WriteWait = 4 * time.Second
	s.SetTimeoutConfig(cfg)
	s.SetMessageHandler(func(ws Channel, data []byte) error { return s.Write(ws.ID(), data) })
	connected := make(chan Channel, 2)
	s.SetNewClientHandler(func(ws Channel) { connected <- ws })
	port, done := startTestServer(t, s)
	defer func() { stopWithin(t, s, 10*time.Second); <-done }()

	// The old peer completes the handshake and never reads.
	old := dialTestServer(t, port, "cp1")
	defer old.Close()
	<-connected
	if tc, ok := old.UnderlyingConn().(*net.TCPConn); ok {
		_ = tc.SetReadBuffer(4096)
	}
	big := make([]byte, 512*1024)
	for i := 0; i < 8; i++ {
		_ = s.Write("cp1", big) // fills the socket buffers; the write pump blocks
	}
	time.Sleep(300 * time.Millisecond)

	start := time.Now()
	nc := dialTestServer(t, port, "cp1")
	defer nc.Close()
	select {
	case <-connected:
	case <-time.After(10 * time.Second):
		t.Fatal("new connection never announced")
	}
	require.NoError(t, nc.WriteMessage(websocket.TextMessage, []byte("ping")))
	_ = nc.SetReadDeadline(time.Now().Add(10 * time.Second))
	_, msg, err := nc.ReadMessage()
	require.NoError(t, err)
	require.Equal(t, "ping", string(msg))
	require.Less(t, time.Since(start), 2*time.Second, "new connection was served only after %v", time.Since(start))
}

// A panic in the disconnected handler is contained: it is reported, and later
// connections with the same id are still served.
func TestServerDisconnectedHandlerPanicIsContained(t *testing.T) {
	s := newTestServer()
	connected := make(chan Channel, 4)
	s.SetNewClientHandler(func(ws Channel) { connected <- ws })
	var calls int32
	s.SetDisconnectedClientHandler(func(ws Channel) {
		if atomic.AddInt32(&calls, 1) == 1 {
			panic("synthetic handler failure")
		}
	})
	errC := s.Errors()
	port, done := startTestServer(t, s)
	defer func() { stopWithin(t, s, 5*time.Second); <-done }()

	for i := 1; i <= 3; i++ {
		c := dialTestServer(t, port, "cp1")
		defer c.Close()
		select {
		case <-connected:
		case <-time.After(3 * time.Second):
			t.Fatalf("connection %d with the same id never announced", i)
		}
	}
	require.Eventually(t, func() bool {
		for {
			select {
			case err := <-errC:
				if strings.Contains(err.Error(), "disconnected handler panicked") {
					return true
				}
			default:
				return false
			}
		}
	}, 3*time.Second, 20*time.Millisecond, "handler failure not reported")
}

// While a message handler of a connection does not return, further connections
// with the same id do not pile up: each one replaces the one waiting before it,
// which is closed without being announced. Once the handler returns, only the
// latest connection is announced.
func TestServerReconnectsBehindStuckHandlerDoNotPileUp(t *testing.T) {
	s := newTestServer()
	release := make(chan struct{})
	var once sync.Once
	s.SetMessageHandler(func(ws Channel, data []byte) error {
		once.Do(func() { <-release })
		return nil
	})
	rec := &callbackRecorder{}
	connected := make(chan Channel, 8)
	s.SetNewClientHandler(func(ws Channel) {
		rec.add("connect", ws)
		connected <- ws
	})
	s.SetDisconnectedClientHandler(func(ws Channel) { rec.add("disconnect", ws) })
	port, done := startTestServer(t, s)
	defer func() { stopWithin(t, s, 5*time.Second); <-done }()

	a := dialTestServer(t, port, "cp1")
	defer a.Close()
	<-connected
	require.NoError(t, a.WriteMessage(websocket.TextMessage, []byte("busy")))
	time.Sleep(100 * time.Millisecond)

	const reconnects = 5
	var conns []*websocket.Conn
	for i := 0; i < reconnects; i++ {
		c := dialTestServer(t, port, "cp1")
		defer c.Close()
		conns = append(conns, c)
		time.Sleep(50 * time.Millisecond)
	}
	// Every connection but the latest is closed by the server while the
	// handler is still stuck.
	for _, c := range conns[:reconnects-1] {
		expectClosedByServer(t, c)
	}
	require.Equal(t, []string{"connect(cp1#1)"}, rec.snapshot())

	close(release)
	select {
	case <-connected:
	case <-time.After(3 * time.Second):
		t.Fatal("latest connection never announced")
	}
	time.Sleep(200 * time.Millisecond)
	require.Equal(t, []string{"connect(cp1#1)", "disconnect(cp1#1)", "connect(cp1#2)"}, rec.snapshot())
	latest := conns[reconnects-1]
	require.NoError(t, latest.WriteMessage(websocket.TextMessage, []byte("ping")))
	_ = latest.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	_, _, err := latest.ReadMessage()
	var netErr net.Error
	require.True(t, errors.As(err, &netErr) && netErr.Timeout(), "latest connection is not open: %v", err)
}

// A connection that is still waiting for its predecessor when the server stops
// is not announced.
func TestServerConnectionWaitingAtStopIsNotAnnounced(t *testing.T) {
	s := newTestServer()
	release := make(chan struct{})
	var once sync.Once
	s.SetMessageHandler(func(ws Channel, data []byte) error {
		once.Do(func() { <-release })
		return nil
	})
	var announced int32
	connected := make(chan struct{}, 4)
	s.SetNewClientHandler(func(ws Channel) {
		atomic.AddInt32(&announced, 1)
		connected <- struct{}{}
	})
	port, done := startTestServer(t, s)

	a := dialTestServer(t, port, "cp1")
	defer a.Close()
	<-connected
	require.NoError(t, a.WriteMessage(websocket.TextMessage, []byte("busy")))
	time.Sleep(100 * time.Millisecond)
	b := dialTestServer(t, port, "cp1")
	defer b.Close()
	time.Sleep(100 * time.Millisecond)

	stopWithin(t, s, 5*time.Second)
	<-done
	close(release)
	expectClosedByServer(t, b)
	time.Sleep(200 * time.Millisecond)
	require.Equal(t, int32(1), atomic.LoadInt32(&announced), "connection announced after Stop")
}

// A connection that is closed with StopConnection while it still waits for its
// predecessor is not announced.
func TestServerConnectionStoppedWhileWaitingIsNotAnnounced(t *testing.T) {
	s := newTestServer()
	release := make(chan struct{})
	var once sync.Once
	s.SetMessageHandler(func(ws Channel, data []byte) error {
		once.Do(func() { <-release })
		return nil
	})
	rec := &callbackRecorder{}
	s.SetNewClientHandler(func(ws Channel) { rec.add("connect", ws) })
	s.SetDisconnectedClientHandler(func(ws Channel) { rec.add("disconnect", ws) })
	port, done := startTestServer(t, s)
	defer func() { stopWithin(t, s, 5*time.Second); <-done }()

	a := dialTestServer(t, port, "cp1")
	defer a.Close()
	require.NoError(t, a.WriteMessage(websocket.TextMessage, []byte("busy")))
	time.Sleep(100 * time.Millisecond)
	b := dialTestServer(t, port, "cp1")
	defer b.Close()
	time.Sleep(100 * time.Millisecond)

	require.NoError(t, s.StopConnection("cp1", websocket.CloseError{Code: websocket.CloseNormalClosure}))
	expectClosedByServer(t, b)
	close(release)
	time.Sleep(300 * time.Millisecond)
	require.Equal(t, []string{"connect(cp1#1)", "disconnect(cp1#1)"}, rec.snapshot())
}

// A server without configured subprotocols accepts any: the subprotocol it
// picked must be confirmed in the handshake response.
func TestServerWithoutSubprotocolsConfirmsClientChoice(t *testing.T) {
	s := NewServer()
	port, done := startTestServer(t, s)
	defer func() { stopWithin(t, s, 5*time.Second); <-done }()
	c := dialTestServer(t, port, "cp1")
	defer c.Close()
	require.Equal(t, defaultSubProtocol, c.Subprotocol())
}
