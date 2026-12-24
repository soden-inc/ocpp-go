package ocppj_test

import (
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lorenzodonini/ocpp-go/ocpp"
	"github.com/lorenzodonini/ocpp-go/ocppj"
	"github.com/lorenzodonini/ocpp-go/ws"
)

// memWsClient is an in-memory ws.WsClient that records writes. Unlike the testify mock
// it is safe to use from many goroutines at once.
type memWsClient struct {
	ws.WsClient
	mu           sync.Mutex
	connected    bool
	writes       [][]byte
	msgHandler   func([]byte) error
	discHandler  func(error)
	reconHandler func()
}

func (c *memWsClient) Start(string) error {
	c.mu.Lock()
	c.connected = true
	c.mu.Unlock()
	return nil
}

func (c *memWsClient) Stop() {
	c.mu.Lock()
	c.connected = false
	handler := c.discHandler
	c.mu.Unlock()
	if handler != nil {
		handler(nil)
	}
}

func (c *memWsClient) SetMessageHandler(h func([]byte) error) { c.msgHandler = h }
func (c *memWsClient) SetReconnectedHandler(h func())         { c.reconHandler = h }
func (c *memWsClient) SetDisconnectedHandler(h func(error)) {
	c.mu.Lock()
	c.discHandler = h
	c.mu.Unlock()
}

func (c *memWsClient) IsConnected() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.connected
}

func (c *memWsClient) Write(data []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.writes = append(c.writes, append([]byte(nil), data...))
	return nil
}

func (c *memWsClient) writesStartingWith(prefix string) [][]byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out [][]byte
	for _, w := range c.writes {
		if strings.HasPrefix(string(w), prefix) {
			out = append(out, w)
		}
	}
	return out
}

func newLifecycleClient(timeout time.Duration) (*ocppj.Client, *ocppj.DefaultClientDispatcher, *memWsClient) {
	dispatcher := ocppj.NewDefaultClientDispatcher(ocppj.NewFIFOClientQueue(10))
	dispatcher.SetTimeout(timeout)
	wsClient := &memWsClient{}
	client := ocppj.NewClient("cp", wsClient, dispatcher, nil, ocpp.NewProfile("mock", &MockFeature{}))
	return client, dispatcher, wsClient
}

// A panic in the client's request handler must not reach the connection's read
// goroutine. The server gets an InternalError for its request.
func TestClientSurvivesPanicInRequestHandler(t *testing.T) {
	client, _, wsClient := newLifecycleClient(time.Minute)
	client.SetRequestHandler(func(ocpp.Request, string, string) { panic("handler bug") })
	require.NoError(t, client.Start("ws://localhost"))
	defer client.Stop()
	require.NotPanics(t, func() {
		_ = wsClient.msgHandler([]byte(`[2,"1234","Mock",{"mockValue":"somevalue"}]`))
	})
	require.Len(t, wsClient.writesStartingWith(`[4,"1234","InternalError"`), 1)
}

// A panic in the request-canceled handler runs on the client dispatcher's pump; the
// dispatcher must go on with the next request.
func TestClientDispatcherSurvivesPanicInCancelHandler(t *testing.T) {
	if !runInChildProcess(t) {
		return
	}
	client, dispatcher, wsClient := newLifecycleClient(50 * time.Millisecond)
	canceled := make(chan string, 4)
	first := true
	dispatcher.SetOnRequestCanceled(func(requestID string, _ ocpp.Request, _ *ocpp.Error) {
		canceled <- requestID
		if first {
			first = false
			panic("handler bug")
		}
	})
	require.NoError(t, client.Start("ws://localhost"))
	defer client.Stop()
	require.NoError(t, client.SendRequest(newMockRequest("somevalue")))
	require.NoError(t, client.SendRequest(newMockRequest("somevalue")))
	for i := 0; i < 2; i++ {
		select {
		case <-canceled:
		case <-time.After(time.Second):
			t.Fatalf("request %d did not time out: the dispatcher stopped after a panic in the cancel handler", i+1)
		}
	}
	require.Len(t, wsClient.writesStartingWith("[2,"), 2)
}
