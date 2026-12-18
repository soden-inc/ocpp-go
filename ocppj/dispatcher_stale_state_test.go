package ocppj_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/lorenzodonini/ocpp-go/ocpp"
	"github.com/lorenzodonini/ocpp-go/ocppj"
)

// messagePump must decide whether to dispatch from the event it is handling only.
// A readyForDispatch for client "x" with an empty queue used to leave rdy=true and
// clientQueue pointing at x's queue. If x's queue then got a request whose signal was
// still in flight and the next event was a timeout of client "b", the pump dispatched
// for "b" based on x's queue while b's queue was already empty, and panicked on the
// nil request in dispatchNextRequest.
func TestServerDispatcherTimeoutDoesNotReuseOtherClientReadyState(t *testing.T) {
	queueMap := ocppj.NewFIFOQueueMap(10)
	dispatcher := ocppj.NewDefaultServerDispatcher(queueMap)
	dispatcher.SetTimeout(300 * time.Millisecond)
	networkServer := &MockWebsocketServer{}
	endpoint := ocppj.NewServer(networkServer, dispatcher, nil, ocpp.NewProfile("mock", &MockFeature{}))
	networkServer.On("Write", mock.AnythingOfType("string"), mock.Anything).Return(nil)
	canceled := make(chan string, 4)
	dispatcher.SetOnRequestCanceled(func(cID, rID string, _ ocpp.Request, _ *ocpp.Error) { canceled <- cID })
	dispatcher.Start()
	defer stopDispatcher(dispatcher)
	newBundle := func() ocppj.RequestBundle {
		call, err := endpoint.CreateCall(newMockRequest("v"))
		require.NoError(t, err)
		data, err := call.MarshalJSON()
		require.NoError(t, err)
		return ocppj.RequestBundle{Call: call, Data: data}
	}
	dispatcher.CreateClient("b")
	dispatcher.CreateClient("x")
	// b: one request that is never answered -> times out after 300ms.
	require.NoError(t, dispatcher.SendRequest("b", newBundle()))
	// x: one request, answered right away -> readyForDispatch(x) with empty queue.
	bx := newBundle()
	require.NoError(t, dispatcher.SendRequest("x", bx))
	time.Sleep(50 * time.Millisecond)
	dispatcher.CompleteRequest("x", bx.Call.UniqueId)
	time.Sleep(50 * time.Millisecond)
	// A new request for x lands in its queue; its requestC signal has not been read yet.
	qx, _ := queueMap.Get("x")
	require.NoError(t, qx.Push(newBundle()))
	// b's timeout is the next event the pump handles.
	select {
	case id := <-canceled:
		require.Equal(t, "b", id)
	case <-time.After(2 * time.Second):
		t.Fatal("no timeout")
	}
	time.Sleep(100 * time.Millisecond)
}
