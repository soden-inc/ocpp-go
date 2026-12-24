package ws

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
)

// testUpgradeServer is a plain websocket endpoint whose behaviour per
// connection is given by serve, which receives the 1-based connection number.
func testUpgradeServer(t *testing.T, serve func(n int, c *websocket.Conn)) (string, func() int) {
	t.Helper()
	up := websocket.Upgrader{Subprotocols: []string{defaultSubProtocol}}
	var mu sync.Mutex
	count := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		mu.Lock()
		count++
		n := count
		mu.Unlock()
		serve(n, c)
	}))
	t.Cleanup(srv.Close)
	connections := func() int {
		mu.Lock()
		defer mu.Unlock()
		return count
	}
	return "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws/cp1", connections
}

func readUntilClosed(c *websocket.Conn) {
	for {
		if _, _, err := c.ReadMessage(); err != nil {
			return
		}
	}
}

// The read pump of a connection that was already replaced by a reconnection
// reports its read error to its own connection, not to the new one.
func TestClientStaleReadErrorDoesNotCloseNewConnection(t *testing.T) {
	u, connections := testUpgradeServer(t, func(n int, c *websocket.Conn) {
		if n == 1 {
			_ = c.WriteMessage(websocket.TextMessage, []byte("hello"))
			time.Sleep(100 * time.Millisecond)
			_ = c.Close()
			return
		}
		readUntilClosed(c)
	})
	cl := NewClient()
	cl.SetRequestedSubProtocol(defaultSubProtocol)
	cfg := NewClientTimeoutConfig()
	cfg.ReconnectBackoff = 5 * time.Millisecond
	cfg.ReconnectMaxBackoff = 5 * time.Millisecond
	cl.SetTimeoutConfig(cfg)
	var once sync.Once
	cl.SetMessageHandler(func([]byte) error {
		// A slow application callback keeps the first read pump busy until
		// the client has reconnected.
		once.Do(func() { time.Sleep(600 * time.Millisecond) })
		return nil
	})
	require.NoError(t, cl.Start(u))
	defer cl.Stop()
	deadline := time.Now().Add(1500 * time.Millisecond)
	for time.Now().Before(deadline) {
		_ = cl.Write([]byte("x")) // the write on the dead first connection triggers the reconnection
		time.Sleep(20 * time.Millisecond)
	}
	require.Equal(t, 2, connections(), "the reconnected connection was torn down")
	require.True(t, cl.IsConnected())
}

// Stop while a reconnection attempt is in its handshake: the attempt must not
// bring the client back online after Stop returned.
func TestClientStopDuringReconnectionIsFinal(t *testing.T) {
	inHandshake := make(chan struct{}, 4)
	release := make(chan struct{})
	up := websocket.Upgrader{Subprotocols: []string{defaultSubProtocol}}
	var mu sync.Mutex
	count := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		count++
		n := count
		mu.Unlock()
		if n > 1 {
			inHandshake <- struct{}{}
			<-release // the reconnection handshake is slow
		}
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		if n == 1 {
			_ = c.Close() // the first connection is dropped by the server
			return
		}
		readUntilClosed(c)
	}))
	defer srv.Close()
	defer close(release)

	cl := NewClient()
	cl.SetRequestedSubProtocol(defaultSubProtocol)
	cfg := NewClientTimeoutConfig()
	cfg.ReconnectBackoff = 10 * time.Millisecond
	cl.SetTimeoutConfig(cfg)
	reconnected := make(chan struct{}, 1)
	cl.SetReconnectedHandler(func() { reconnected <- struct{}{} })
	require.NoError(t, cl.Start("ws"+strings.TrimPrefix(srv.URL, "http")+"/ws/cp1"))
	select {
	case <-inHandshake:
	case <-time.After(3 * time.Second):
		t.Fatal("client did not try to reconnect")
	}
	cl.Stop()
	release <- struct{}{} // let the pending handshake complete
	time.Sleep(300 * time.Millisecond)
	require.False(t, cl.IsConnected(), "client is connected again after Stop returned")
	select {
	case <-reconnected:
		t.Fatal("reconnected handler called after Stop")
	default:
	}
}

// Stop may be called more than once, and before Start.
func TestClientStopTwice(t *testing.T) {
	u, _ := testUpgradeServer(t, func(n int, c *websocket.Conn) { readUntilClosed(c) })
	cl := NewClient()
	cl.SetRequestedSubProtocol(defaultSubProtocol)
	cl.Stop()
	require.NoError(t, cl.Start(u))
	cl.Stop()
	cl.Stop()
	require.False(t, cl.IsConnected())
	// The client can be started again after Stop.
	require.NoError(t, cl.Start(u))
	require.True(t, cl.IsConnected())
	cl.Stop()
}

// An application that requested Errors() but does not read it must not stall
// the client's read loop.
func TestClientUnreadErrorsDoNotStallReads(t *testing.T) {
	u, _ := testUpgradeServer(t, func(n int, c *websocket.Conn) {
		for i := 0; i < 100; i++ {
			_ = c.WriteMessage(websocket.TextMessage, []byte("bad"))
		}
		_ = c.WriteMessage(websocket.TextMessage, []byte("good"))
		readUntilClosed(c)
	})
	cl := NewClient()
	cl.SetRequestedSubProtocol(defaultSubProtocol)
	good := make(chan struct{}, 1)
	cl.SetMessageHandler(func(data []byte) error {
		if string(data) == "good" {
			good <- struct{}{}
			return nil
		}
		return errors.New("rejected")
	})
	_ = cl.Errors() // never read
	require.NoError(t, cl.Start(u))
	defer cl.Stop()
	select {
	case <-good:
	case <-time.After(3 * time.Second):
		t.Fatal("client read loop stalled while reporting an error")
	}
}

// A PingPeriod of zero disables the client's pings instead of panicking.
func TestClientZeroPingPeriodDisablesPings(t *testing.T) {
	pinged := make(chan struct{}, 1)
	u, _ := testUpgradeServer(t, func(n int, c *websocket.Conn) {
		c.SetPingHandler(func(string) error {
			select {
			case pinged <- struct{}{}:
			default:
			}
			return nil
		})
		readUntilClosed(c)
	})
	cl := NewClient()
	cl.SetRequestedSubProtocol(defaultSubProtocol)
	cfg := NewClientTimeoutConfig()
	cfg.PingPeriod = 0
	cl.SetTimeoutConfig(cfg)
	require.NoError(t, cl.Start(u))
	defer cl.Stop()
	require.NoError(t, cl.Write([]byte("hello")))
	select {
	case <-pinged:
		t.Fatal("client sent a ping although pings are disabled")
	case <-time.After(300 * time.Millisecond):
	}
	require.True(t, cl.IsConnected())
}

// A panic raised by the client's message handler closes the current
// connection with an internal-error close code and reports the error; the
// client then reconnects as after any other connection failure.
func TestClientMessageHandlerPanicClosesConnection(t *testing.T) {
	closeCodes := make(chan int, 2)
	u, connections := testUpgradeServer(t, func(n int, c *websocket.Conn) {
		if n == 1 {
			_ = c.WriteMessage(websocket.TextMessage, []byte("panic"))
			_, _, err := c.ReadMessage()
			var ce *websocket.CloseError
			if errors.As(err, &ce) {
				closeCodes <- ce.Code
			} else {
				closeCodes <- -1
			}
			_ = c.Close()
			return
		}
		readUntilClosed(c)
	})
	cl := NewClient()
	cl.SetRequestedSubProtocol(defaultSubProtocol)
	cfg := NewClientTimeoutConfig()
	cfg.ReconnectBackoff = 10 * time.Millisecond
	cl.SetTimeoutConfig(cfg)
	cl.SetMessageHandler(func(data []byte) error {
		if string(data) == "panic" {
			panic("handler failure")
		}
		return nil
	})
	errC := cl.Errors()
	disconnected := make(chan error, 2)
	cl.SetDisconnectedHandler(func(err error) { disconnected <- err })
	reconnected := make(chan struct{}, 1)
	cl.SetReconnectedHandler(func() { reconnected <- struct{}{} })
	require.NoError(t, cl.Start(u))
	defer cl.Stop()

	select {
	case code := <-closeCodes:
		require.Equal(t, websocket.CloseInternalServerErr, code)
	case <-time.After(3 * time.Second):
		t.Fatal("connection was not closed after the handler panicked")
	}
	select {
	case err := <-errC:
		require.ErrorContains(t, err, "panicked")
	case <-time.After(time.Second):
		t.Fatal("panic was not reported on the error channel")
	}
	select {
	case err := <-disconnected:
		require.ErrorContains(t, err, "panicked")
	case <-time.After(3 * time.Second):
		t.Fatal("disconnected handler not called")
	}
	select {
	case <-reconnected:
	case <-time.After(3 * time.Second):
		t.Fatal("client did not reconnect")
	}
	require.Eventually(t, func() bool { return connections() == 2 }, time.Second, 10*time.Millisecond)
}
