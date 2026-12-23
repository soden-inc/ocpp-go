package ws

import (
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
