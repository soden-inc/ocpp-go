package ocppj_test

import (
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lorenzodonini/ocpp-go/ocpp"
	"github.com/lorenzodonini/ocpp-go/ocppj"
	"github.com/lorenzodonini/ocpp-go/ws"
)

// memWsServer is an in-memory ws.WsServer for driving an ocppj.Server through
// connection events and messages. Unlike the testify mock it is safe to use from many
// goroutines at once. Writes to a client that is not connected fail, as they do on a
// real websocket server.
type memWsServer struct {
	ws.WsServer
	mu          sync.Mutex
	connected   map[string]bool
	writes      []memWrite
	failed      map[string]int
	writeHook   func(id string) // runs before every write, outside the lock
	msgHandler  func(ws.Channel, []byte) error
	newHandler  func(ws.Channel)
	discHandler func(ws.Channel)
}

type memWrite struct {
	id   string
	data []byte
}

func newMemWsServer() *memWsServer {
	return &memWsServer{connected: map[string]bool{}, failed: map[string]int{}}
}

func (s *memWsServer) Start(int, string)                                      {}
func (s *memWsServer) Stop()                                                  {}
func (s *memWsServer) SetMessageHandler(h func(ws.Channel, []byte) error)     { s.msgHandler = h }
func (s *memWsServer) SetNewClientHandler(h func(ws.Channel))                 { s.newHandler = h }
func (s *memWsServer) SetDisconnectedClientHandler(h func(ws.Channel))        { s.discHandler = h }
func (s *memWsServer) SetCheckClientHandler(func(string, *http.Request) bool) {}

func (s *memWsServer) Write(id string, data []byte) error {
	s.mu.Lock()
	hook := s.writeHook
	s.mu.Unlock()
	if hook != nil {
		hook(id)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.connected[id] {
		s.failed[id]++
		return fmt.Errorf("client %s is not connected", id)
	}
	s.writes = append(s.writes, memWrite{id: id, data: append([]byte(nil), data...)})
	return nil
}

func (s *memWsServer) failedWrites(id string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.failed[id]
}

func (s *memWsServer) setWriteHook(hook func(id string)) {
	s.mu.Lock()
	s.writeHook = hook
	s.mu.Unlock()
}

// calls returns the CALL messages written to a client, in order.
func (s *memWsServer) calls(id string) [][]byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out [][]byte
	for _, w := range s.writes {
		if w.id == id && strings.HasPrefix(string(w.data), "[2,") {
			out = append(out, w.data)
		}
	}
	return out
}

func (s *memWsServer) writesStartingWith(id string, prefix string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, w := range s.writes {
		if w.id == id && strings.HasPrefix(string(w.data), prefix) {
			n++
		}
	}
	return n
}

func (s *memWsServer) connect(id string) {
	s.mu.Lock()
	s.connected[id] = true
	s.mu.Unlock()
	s.newHandler(NewMockWebSocket(id))
}

func (s *memWsServer) disconnect(id string) {
	s.mu.Lock()
	delete(s.connected, id)
	s.mu.Unlock()
	s.discHandler(NewMockWebSocket(id))
}

func (s *memWsServer) deliver(id string, msg string) error {
	return s.msgHandler(NewMockWebSocket(id), []byte(msg))
}

// answer delivers a valid CALL_RESULT for a CALL that was written to client id.
func (s *memWsServer) answer(t *testing.T, id string, call []byte) {
	t.Helper()
	require.NoError(t, s.deliver(id, fmt.Sprintf(`[3,"%s",{"mockValue":"abcdefgh"}]`, uniqueIdOf(t, call))))
}

func uniqueIdOf(t *testing.T, call []byte) string {
	t.Helper()
	arr, err := ocppj.ParseRawJsonMessage(call)
	require.NoError(t, err)
	return arr[1].(string)
}

type lifecycleServer struct {
	*ocppj.Server
	dispatcher *ocppj.DefaultServerDispatcher
	queueMap   ocppj.ServerQueueMap
	ws         *memWsServer
}

func newLifecycleServer(timeout time.Duration, state ocppj.ServerState) *lifecycleServer {
	queueMap := ocppj.NewFIFOQueueMap(0)
	dispatcher := ocppj.NewDefaultServerDispatcher(queueMap)
	dispatcher.SetTimeout(timeout)
	wsServer := newMemWsServer()
	server := ocppj.NewServer(wsServer, dispatcher, state, ocpp.NewProfile("mock", &MockFeature{}))
	return &lifecycleServer{Server: server, dispatcher: dispatcher, queueMap: queueMap, ws: wsServer}
}

// send enqueues a request for a client and returns its message ID.
func (s *lifecycleServer) send(t *testing.T, clientID string) string {
	t.Helper()
	call, err := s.CreateCall(newMockRequest("somevalue"))
	require.NoError(t, err)
	data, err := call.MarshalJSON()
	require.NoError(t, err)
	require.NoError(t, s.dispatcher.SendRequest(clientID, ocppj.RequestBundle{Call: call, Data: data}))
	return call.UniqueId
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// pumpBlocker parks the dispatcher's pump inside a write to a dedicated client, so that
// several events can pile up for it, as they do when the pump is busy under load.
type pumpBlocker struct {
	entered chan struct{}
	release chan struct{}
}

func blockPump(t *testing.T, s *lifecycleServer) *pumpBlocker {
	t.Helper()
	const blockerID = "blocker"
	b := &pumpBlocker{entered: make(chan struct{}), release: make(chan struct{})}
	var once sync.Once
	s.ws.setWriteHook(func(id string) {
		if id == blockerID {
			once.Do(func() {
				close(b.entered)
				<-b.release
			})
		}
	})
	s.ws.connect(blockerID)
	s.send(t, blockerID)
	<-b.entered
	return b
}

// A timeout that elapses while the pump is busy is only read after the answer to the same
// request has already let the next request go out. It must not cancel that next request.
func TestServerDispatcherStaleTimeoutDoesNotCancelNextRequest(t *testing.T) {
	const (
		attempts = 12
		timeout  = 150 * time.Millisecond
	)
	for i := 0; i < attempts; i++ {
		s := newLifecycleServer(timeout, nil)
		canceled := make(chan string, 4)
		s.SetCanceledRequestHandler(func(clientID string, requestID string, _ ocpp.Request, _ *ocpp.Error) {
			if clientID == "cp" {
				canceled <- requestID
			}
		})
		s.Start(0, "/")
		s.ws.connect("cp")
		s.send(t, "cp")
		second := s.send(t, "cp")
		eventually(t, "first request written", func() bool { return len(s.ws.calls("cp")) == 1 })
		first := s.ws.calls("cp")[0]
		blocker := blockPump(t, s)
		// The first request's deadline passes while the pump is blocked, then its answer
		// arrives: the pump now holds both a timeout and a completion for it.
		time.Sleep(timeout + 50*time.Millisecond)
		s.ws.answer(t, "cp", first)
		close(blocker.release)
		eventually(t, "second request written", func() bool { return len(s.ws.calls("cp")) == 2 })
		// The second request was written just now; its own timeout is far away.
		select {
		case requestID := <-canceled:
			require.NotEqual(t, second, requestID, "attempt %d: the second request was canceled by the first request's timeout", i)
		case <-time.After(timeout / 3):
		}
		s.Stop()
	}
}

// When a charge point reconnects under the same ID while the pump is busy, the pump may
// read the new connection's request before the deletion of the old connection. The
// request must be written once, and must still time out.
func TestServerDispatcherReconnectWritesRequestOnce(t *testing.T) {
	const (
		attempts = 12
		timeout  = 150 * time.Millisecond
	)
	for i := 0; i < attempts; i++ {
		s := newLifecycleServer(timeout, nil)
		canceled := make(chan string, 4)
		s.SetCanceledRequestHandler(func(clientID string, requestID string, _ ocpp.Request, _ *ocpp.Error) {
			if clientID == "cp" {
				canceled <- requestID
			}
		})
		s.Start(0, "/")
		s.ws.connect("cp")
		blocker := blockPump(t, s)
		s.ws.disconnect("cp")
		s.ws.connect("cp")
		requestID := s.send(t, "cp")
		close(blocker.release)
		eventually(t, "request written", func() bool { return len(s.ws.calls("cp")) >= 1 })
		time.Sleep(timeout / 3)
		require.Len(t, s.ws.calls("cp"), 1, "attempt %d: request written more than once", i)
		select {
		case id := <-canceled:
			require.Equal(t, requestID, id)
		case <-time.After(4 * timeout):
			t.Fatalf("attempt %d: request never timed out", i)
		}
		s.Stop()
	}
}

// Taking a request off the queue must be a single step: when the answer and the timeout
// complete the same request at the same moment, the next request must stay queued.
func TestServerDispatcherConcurrentCompletionKeepsNextRequest(t *testing.T) {
	s := newLifecycleServer(0, nil)
	s.Start(0, "/")
	defer s.Stop()
	s.ws.connect("cp")
	q, ok := s.queueMap.Get("cp")
	require.True(t, ok)
	hq := &rendezvousPeekQueue{RequestQueue: q}
	s.queueMap.Add("cp", hq)
	bundle := func() ocppj.RequestBundle {
		call, err := s.CreateCall(newMockRequest("somevalue"))
		require.NoError(t, err)
		data, err := call.MarshalJSON()
		require.NoError(t, err)
		return ocppj.RequestBundle{Call: call, Data: data}
	}
	first := bundle()
	// Pushed directly, so the pump does not take part.
	require.NoError(t, hq.Push(first))
	require.NoError(t, hq.Push(bundle()))
	hq.arm(2)
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.dispatcher.CompleteRequest("cp", first.Call.UniqueId)
		}()
	}
	wg.Wait()
	require.Equal(t, 1, hq.Size(), "the next request was dropped by a second completion of the first one")
}

// rendezvousPeekQueue makes the next n Peek calls wait for each other (for a short
// while), so that concurrent completions are made to overlap.
type rendezvousPeekQueue struct {
	ocppj.RequestQueue
	mu      sync.Mutex
	waiting int
	met     chan struct{}
}

func (q *rendezvousPeekQueue) arm(n int) {
	q.mu.Lock()
	q.waiting, q.met = n, make(chan struct{})
	q.mu.Unlock()
}

func (q *rendezvousPeekQueue) Peek() interface{} {
	v := q.RequestQueue.Peek()
	q.mu.Lock()
	if q.waiting == 0 {
		q.mu.Unlock()
		return v
	}
	q.waiting--
	met := q.met
	if q.waiting == 0 {
		close(met)
	}
	q.mu.Unlock()
	select {
	case <-met:
	case <-time.After(200 * time.Millisecond):
	}
	return v
}

// stallingState delays the first pending-request lookup of the response path, which puts
// the timeout of the same request between the lookup and the completion.
type stallingState struct {
	ocppj.ServerState
	delay time.Duration
	once  sync.Once
}

func (s *stallingState) GetClientState(clientID string) ocppj.ClientState {
	return &stallingClientState{ClientState: s.ServerState.GetClientState(clientID), parent: s}
}

type stallingClientState struct {
	ocppj.ClientState
	parent *stallingState
}

func (c *stallingClientState) GetPendingRequest(requestID string) (ocpp.Request, bool) {
	request, ok := c.ClientState.GetPendingRequest(requestID)
	c.parent.once.Do(func() { time.Sleep(c.parent.delay) })
	return request, ok
}

// An answer that is accepted just before its request times out must not reach the
// application after the cancellation: one request, one outcome.
func TestServerResponseRacingTimeoutHasOneOutcome(t *testing.T) {
	const timeout = 150 * time.Millisecond
	s := newLifecycleServer(timeout, nil)
	stalling := &stallingState{ServerState: s.RequestState, delay: 4 * timeout}
	s.RequestState = stalling
	var mu sync.Mutex
	var outcomes []string
	s.SetCanceledRequestHandler(func(string, string, ocpp.Request, *ocpp.Error) {
		mu.Lock()
		outcomes = append(outcomes, "canceled")
		mu.Unlock()
	})
	s.SetResponseHandler(func(ws.Channel, ocpp.Response, string) {
		mu.Lock()
		outcomes = append(outcomes, "response")
		mu.Unlock()
	})
	s.Start(0, "/")
	defer s.Stop()
	s.ws.connect("cp")
	s.send(t, "cp")
	eventually(t, "request written", func() bool { return len(s.ws.calls("cp")) == 1 })
	s.ws.answer(t, "cp", s.ws.calls("cp")[0])
	time.Sleep(timeout / 2)
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []string{"canceled"}, outcomes)
}

// gatedState holds the first AddPendingRequest until released, which puts a disconnect
// between the pump looking up the queue and marking the request as pending.
type gatedState struct {
	ocppj.ServerState
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (g *gatedState) AddPendingRequest(clientID, requestID string, request ocpp.Request) {
	g.once.Do(func() {
		close(g.entered)
		<-g.release
	})
	g.ServerState.AddPendingRequest(clientID, requestID, request)
}

// A disconnect that races the dispatch of a request must not leave the request marked
// as pending: the next connection of the same charge point would never get an answer
// through.
func TestServerDisconnectRacingDispatchLeavesNoPendingRequest(t *testing.T) {
	gate := &gatedState{ServerState: ocppj.NewServerState(&sync.RWMutex{}), entered: make(chan struct{}), release: make(chan struct{})}
	s := newLifecycleServer(time.Minute, gate)
	responses := make(chan string, 4)
	s.SetResponseHandler(func(_ ws.Channel, _ ocpp.Response, requestID string) { responses <- requestID })
	s.Start(0, "/")
	defer s.Stop()
	s.ws.connect("cp")
	s.send(t, "cp")
	<-gate.entered
	// The dispatcher may hold back the disconnect until the request is marked pending.
	disconnected := make(chan struct{})
	go func() {
		s.ws.disconnect("cp")
		close(disconnected)
	}()
	time.Sleep(20 * time.Millisecond)
	close(gate.release)
	<-disconnected
	eventually(t, "write to the departed client", func() bool { return s.ws.failedWrites("cp") == 1 })
	eventually(t, "pending request cleared", func() bool { return !gate.HasPendingRequest("cp") })
	// The charge point comes back and answers the next request.
	s.ws.connect("cp")
	requestID := s.send(t, "cp")
	eventually(t, "request written", func() bool { return len(s.ws.calls("cp")) == 1 })
	s.ws.answer(t, "cp", s.ws.calls("cp")[0])
	select {
	case id := <-responses:
		require.Equal(t, requestID, id)
	case <-time.After(time.Second):
		t.Fatal("the answer from the new connection was discarded")
	}
}

// A pump that is still busy when the dispatcher is stopped and started again finds events
// of its own run waiting. It must not dispatch from the queues of the next run, whose own
// pump writes the same requests.
func TestServerDispatcherOldPumpDoesNotDispatchAfterRestart(t *testing.T) {
	for i := 0; i < 40; i++ {
		s := newLifecycleServer(time.Minute, nil)
		s.Start(0, "/")
		s.ws.connect("cp")
		blocker := blockPump(t, s)
		// Events for cp wait in the old run's request channel.
		for j := 0; j < 5; j++ {
			s.send(t, "cp")
		}
		s.dispatcher.Stop()
		s.dispatcher.Start()
		s.dispatcher.CreateClient("cp")
		s.send(t, "cp")
		close(blocker.release)
		eventually(t, "request written", func() bool { return len(s.ws.calls("cp")) >= 1 })
		time.Sleep(20 * time.Millisecond)
		require.Len(t, s.ws.calls("cp"), 1, "attempt %d: the request was written more than once", i)
		s.dispatcher.Stop()
	}
}

// Stop must clear the state itself. The pump only notices the stop later, possibly after
// the next Start has already created queues for new clients.
func TestServerDispatcherRestartKeepsNewQueues(t *testing.T) {
	for i := 0; i < 50; i++ {
		queueMap := ocppj.NewFIFOQueueMap(0)
		dispatcher := ocppj.NewDefaultServerDispatcher(queueMap)
		dispatcher.SetNetworkServer(newMemWsServer())
		dispatcher.Start()
		dispatcher.Stop()
		dispatcher.Start()
		dispatcher.CreateClient("cp")
		time.Sleep(5 * time.Millisecond)
		_, ok := queueMap.Get("cp")
		dispatcher.Stop()
		require.True(t, ok, "restart %d: the queue of a client created after the restart was removed", i)
	}
}

func countServerPumps() int {
	buf := make([]byte, 1<<20)
	buf = buf[:runtime.Stack(buf, true)]
	return strings.Count(string(buf), "(*DefaultServerDispatcher).messagePump(")
}

// Stop clears the pending requests, as documented.
func TestServerDispatcherStopClearsPendingRequests(t *testing.T) {
	s := newLifecycleServer(time.Minute, nil)
	s.Start(0, "/")
	s.ws.connect("cp")
	s.send(t, "cp")
	eventually(t, "request written", func() bool { return len(s.ws.calls("cp")) == 1 })
	require.True(t, s.RequestState.HasPendingRequests())
	s.dispatcher.Stop()
	require.False(t, s.RequestState.HasPendingRequests(), "Stop left a pending request behind")
}

// A second Start must not start a second pump, which no Stop would ever end.
func TestServerDispatcherSecondStartDoesNotLeakPump(t *testing.T) {
	pumps := countServerPumps()
	dispatcher := ocppj.NewDefaultServerDispatcher(ocppj.NewFIFOQueueMap(0))
	dispatcher.SetNetworkServer(newMemWsServer())
	dispatcher.Start()
	dispatcher.Start()
	dispatcher.Stop()
	eventually(t, "every pump to stop", func() bool { return countServerPumps() <= pumps })
}

// A CALL_RESULT that fails validation still answers the request in flight. The request
// is completed with the error at once, instead of holding back the requests queued
// behind it until the timeout.
func TestServerInvalidResponseCompletesRequest(t *testing.T) {
	const timeout = time.Second
	s := newLifecycleServer(timeout, nil)
	errorsC := make(chan *ocpp.Error, 4)
	s.SetErrorHandler(func(_ ws.Channel, err *ocpp.Error, _ interface{}) { errorsC <- err })
	s.SetCanceledRequestHandler(func(string, string, ocpp.Request, *ocpp.Error) {
		t.Error("unexpected cancellation")
	})
	s.Start(0, "/")
	defer s.Stop()
	s.ws.connect("cp")
	first := s.send(t, "cp")
	s.send(t, "cp")
	eventually(t, "first request written", func() bool { return len(s.ws.calls("cp")) == 1 })
	start := time.Now()
	// mockValue is too short for the confirmation's validation rules.
	require.Error(t, s.ws.deliver("cp", fmt.Sprintf(`[3,"%s",{"mockValue":"x"}]`, first)))
	select {
	case err := <-errorsC:
		require.Equal(t, first, err.MessageId)
	case <-time.After(timeout / 2):
		t.Fatal("the error handler was not invoked for the invalid response")
	}
	eventually(t, "second request written", func() bool { return len(s.ws.calls("cp")) == 2 })
	require.Less(t, time.Since(start), timeout/2, "the next request waited for the timeout of an answered request")
}

type wrappedServerDispatcher struct{ ocppj.ServerDispatcher }

// A server built with a dispatcher other than the default one gets a pending-request
// state of its own, which must still be safe for messages from many clients at once.
func TestServerWithCustomDispatcherHasSynchronizedState(t *testing.T) {
	if os.Getenv("OCPPJ_TEST_CHILD") != "custom-dispatcher" {
		// A concurrent map write is fatal and cannot be recovered, so run in a child process.
		cmd := exec.Command(os.Args[0], "-test.run=^TestServerWithCustomDispatcherHasSynchronizedState$")
		cmd.Env = append(os.Environ(), "OCPPJ_TEST_CHILD=custom-dispatcher")
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "child process failed:\n%s", out)
		return
	}
	wsServer := newMemWsServer()
	dispatcher := wrappedServerDispatcher{ocppj.NewDefaultServerDispatcher(ocppj.NewFIFOQueueMap(0))}
	server := ocppj.NewServer(wsServer, dispatcher, nil, ocpp.NewProfile("mock", &MockFeature{}))
	server.Start(0, "/")
	defer server.Stop()
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				_ = wsServer.deliver(fmt.Sprintf("cp%d-%d", i, j), `[3,"1234",{}]`)
			}
		}(i)
	}
	wg.Wait()
}

// runInChildProcess runs the calling test in a child process when it is not already
// the child, and fails if the child fails. For checks that, when they fail, would end the
// test binary instead of failing a test.
func runInChildProcess(t *testing.T) (isChild bool) {
	t.Helper()
	if os.Getenv("OCPPJ_TEST_CHILD") == t.Name() {
		return true
	}
	cmd := exec.Command(os.Args[0], "-test.run=^"+t.Name()+"$")
	cmd.Env = append(os.Environ(), "OCPPJ_TEST_CHILD="+t.Name())
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "child process failed:\n%s", out)
	return false
}

// A panic in the request-canceled handler runs on the pump, which serves every client of
// the server. It must not stop the pump.
func TestServerDispatcherSurvivesPanicInCancelHandler(t *testing.T) {
	if !runInChildProcess(t) {
		return
	}
	s := newLifecycleServer(50*time.Millisecond, nil)
	canceled := make(chan string, 4)
	s.SetCanceledRequestHandler(func(clientID string, _ string, _ ocpp.Request, _ *ocpp.Error) {
		canceled <- clientID
		if clientID == "cp1" {
			panic("handler bug")
		}
	})
	s.Start(0, "/")
	defer s.Stop()
	s.ws.connect("cp1")
	s.send(t, "cp1")
	require.Equal(t, "cp1", <-canceled)
	// The pump is still serving other clients.
	s.ws.connect("cp2")
	s.send(t, "cp2")
	select {
	case id := <-canceled:
		require.Equal(t, "cp2", id)
	case <-time.After(time.Second):
		t.Fatal("the dispatcher stopped after a panic in the cancel handler")
	}
}

// A panic in a request handler must not propagate to the connection's read goroutine,
// where nothing recovers it. The client gets an InternalError for its request.
func TestServerSurvivesPanicInRequestHandler(t *testing.T) {
	s := newLifecycleServer(time.Minute, nil)
	s.SetRequestHandler(func(ws.Channel, ocpp.Request, string, string) { panic("handler bug") })
	s.Start(0, "/")
	defer s.Stop()
	s.ws.connect("cp")
	require.NotPanics(t, func() {
		_ = s.ws.deliver("cp", `[2,"1234","Mock",{"mockValue":"somevalue"}]`)
	})
	require.Equal(t, 1, s.ws.writesStartingWith("cp", `[4,"1234","InternalError"`))
}

// The same holds for the response handler.
func TestServerSurvivesPanicInResponseHandler(t *testing.T) {
	s := newLifecycleServer(time.Minute, nil)
	s.SetResponseHandler(func(ws.Channel, ocpp.Response, string) { panic("handler bug") })
	s.Start(0, "/")
	defer s.Stop()
	s.ws.connect("cp")
	s.send(t, "cp")
	eventually(t, "request written", func() bool { return len(s.ws.calls("cp")) == 1 })
	require.NotPanics(t, func() { s.ws.answer(t, "cp", s.ws.calls("cp")[0]) })
	// The next request still goes out.
	s.send(t, "cp")
	eventually(t, "next request written", func() bool { return len(s.ws.calls("cp")) == 2 })
}

// Requests that are discarded because their client disconnected get the request-canceled
// callback, as DeleteClient documents: each one exactly once, in order, the request in
// flight included.
func TestServerDisconnectCancelsDiscardedRequests(t *testing.T) {
	s := newLifecycleServer(time.Minute, nil)
	var mu sync.Mutex
	var canceled []string
	s.SetCanceledRequestHandler(func(_ string, requestID string, _ ocpp.Request, err *ocpp.Error) {
		require.Equal(t, ocppj.GenericError, err.Code)
		mu.Lock()
		canceled = append(canceled, requestID)
		mu.Unlock()
	})
	s.Start(0, "/")
	defer s.Stop()
	s.ws.connect("cp")
	ids := []string{s.send(t, "cp"), s.send(t, "cp"), s.send(t, "cp")}
	eventually(t, "first request written", func() bool { return len(s.ws.calls("cp")) == 1 })
	s.ws.disconnect("cp")
	mu.Lock()
	require.Equal(t, ids, canceled)
	mu.Unlock()
	// The charge point comes back; nothing of the old connection is sent or canceled again.
	s.ws.connect("cp")
	next := s.send(t, "cp")
	eventually(t, "request of the new connection written", func() bool { return len(s.ws.calls("cp")) == 2 })
	require.Equal(t, next, uniqueIdOf(t, s.ws.calls("cp")[1]))
	mu.Lock()
	require.Len(t, canceled, 3)
	mu.Unlock()
}

// A response, a timeout and a disconnect racing each other end each request exactly once.
func TestServerRequestsEndOnceWhenResponseTimeoutAndDisconnectRace(t *testing.T) {
	const timeout = 20 * time.Millisecond
	for i := 0; i < 30; i++ {
		s := newLifecycleServer(timeout, nil)
		var mu sync.Mutex
		outcomes := map[string]int{}
		record := func(requestID string) {
			mu.Lock()
			outcomes[requestID]++
			mu.Unlock()
		}
		s.SetCanceledRequestHandler(func(_ string, requestID string, _ ocpp.Request, _ *ocpp.Error) { record(requestID) })
		s.SetResponseHandler(func(_ ws.Channel, _ ocpp.Response, requestID string) { record(requestID) })
		s.Start(0, "/")
		s.ws.connect("cp")
		ids := []string{s.send(t, "cp"), s.send(t, "cp"), s.send(t, "cp")}
		eventually(t, "first request written", func() bool { return len(s.ws.calls("cp")) == 1 })
		first := s.ws.calls("cp")[0]
		time.Sleep(timeout - time.Duration(i%5)*time.Millisecond)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			_ = s.ws.deliver("cp", fmt.Sprintf(`[3,"%s",{"mockValue":"abcdefgh"}]`, uniqueIdOf(t, first)))
		}()
		go func() { defer wg.Done(); s.ws.disconnect("cp") }()
		wg.Wait()
		time.Sleep(2 * timeout)
		s.Stop()
		mu.Lock()
		for _, id := range ids {
			require.Equal(t, 1, outcomes[id], "attempt %d: request %s ended %d times", i, id, outcomes[id])
		}
		mu.Unlock()
	}
}

// panickingState stands in for any failure while a received message is handled.
type panickingState struct{ ocppj.ServerState }

func (panickingState) GetClientState(string) ocppj.ClientState { panic("state bug") }

// A panic anywhere while a received message is handled must not reach the connection's
// read goroutine.
func TestServerRecoversFromPanicWhileHandlingMessage(t *testing.T) {
	s := newLifecycleServer(time.Minute, nil)
	s.RequestState = panickingState{s.RequestState}
	s.Start(0, "/")
	defer s.Stop()
	s.ws.connect("cp")
	var err error
	require.NotPanics(t, func() { err = s.ws.deliver("cp", `[2,"1234","Mock",{"mockValue":"somevalue"}]`) })
	require.Error(t, err)
}

// distinctChannel is a channel whose identity is its pointer, like a real connection.
type distinctChannel struct{ MockWebSocket }

// The cleanup of a closed connection can run after the charge point has already
// connected again under the same ID. It must leave the new connection alone.
func TestServerIgnoresDisconnectOfReplacedConnection(t *testing.T) {
	s := newLifecycleServer(time.Minute, nil)
	var disconnects int
	s.SetDisconnectedClientHandler(func(ws.Channel) { disconnects++ })
	canceled := make(chan string, 4)
	s.SetCanceledRequestHandler(func(_ string, requestID string, _ ocpp.Request, _ *ocpp.Error) { canceled <- requestID })
	responses := make(chan string, 4)
	s.SetResponseHandler(func(_ ws.Channel, _ ocpp.Response, requestID string) { responses <- requestID })
	s.Start(0, "/")
	defer s.Stop()
	oldConn := &distinctChannel{NewMockWebSocket("cp")}
	newConn := &distinctChannel{NewMockWebSocket("cp")}
	s.ws.mu.Lock()
	s.ws.connected["cp"] = true
	s.ws.mu.Unlock()
	s.ws.newHandler(oldConn)
	// The new connection comes up before the old one's cleanup has run.
	s.ws.newHandler(newConn)
	requestID := s.send(t, "cp")
	eventually(t, "request written", func() bool { return len(s.ws.calls("cp")) == 1 })
	s.ws.discHandler(oldConn)
	require.Zero(t, disconnects, "the disconnect of the replaced connection was passed on")
	s.ws.answer(t, "cp", s.ws.calls("cp")[0])
	select {
	case id := <-responses:
		require.Equal(t, requestID, id)
	case id := <-canceled:
		t.Fatalf("request %s of the new connection was canceled by the old connection's cleanup", id)
	case <-time.After(time.Second):
		t.Fatal("the answer on the new connection was discarded")
	}
	// The new connection's own disconnect is passed on as usual.
	s.ws.discHandler(newConn)
	require.Equal(t, 1, disconnects)
}
