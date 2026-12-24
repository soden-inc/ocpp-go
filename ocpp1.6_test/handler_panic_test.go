package ocpp16_test

import (
	"fmt"

	"github.com/lorenzodonini/ocpp-go/ocpp"
	"github.com/lorenzodonini/ocpp-go/ocpp1.6/core"
	"github.com/lorenzodonini/ocpp-go/ocppj"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// A panic in a central system handler runs on a goroutine of its own, where nothing
// else recovers it. The charge point gets an InternalError for its request.
func (suite *OcppV16TestSuite) TestCentralSystemHandlerPanicIsAnsweredWithInternalError() {
	t := suite.T()
	wsId := "test_id"
	wsUrl := "someUrl"
	channel := NewMockWebSocket(wsId)
	coreListener := &MockCentralSystemCoreListener{}
	coreListener.On("OnHeartbeat", mock.AnythingOfType("string"), mock.Anything).Return(nil, nil).Run(func(args mock.Arguments) {
		panic("handler bug")
	})
	setupDefaultCentralSystemHandlers(suite, coreListener, expectedCentralSystemOptions{clientId: wsId, forwardWrittenMessage: true})
	setupDefaultChargePointHandlers(suite, nil, expectedChargePointOptions{serverUrl: wsUrl, clientId: wsId, createChannelOnStart: true, channel: channel, forwardWrittenMessage: true})
	suite.centralSystem.Start(8887, "somePath")
	require.Nil(t, suite.chargePoint.Start(wsUrl))
	confirmation, err := suite.chargePoint.Heartbeat()
	require.Nil(t, confirmation)
	require.Error(t, err)
	ocppErr, ok := err.(*ocpp.Error)
	require.True(t, ok, "unexpected error %v", err)
	assert.Equal(t, ocppj.InternalError, ocppErr.Code)
}

// After a panic in the callback of a request sent by the central system, later requests
// and their callbacks work as before.
func (suite *OcppV16TestSuite) TestCentralSystemCallbackPanicDoesNotStopLaterCallbacks() {
	t := suite.T()
	wsId := "test_id"
	wsUrl := "someUrl"
	status := core.AvailabilityStatusAccepted
	channel := NewMockWebSocket(wsId)
	coreListener := &MockChargePointCoreListener{}
	coreListener.On("OnChangeAvailability", mock.Anything).Return(core.NewChangeAvailabilityConfirmation(status), nil)
	setupDefaultCentralSystemHandlers(suite, nil, expectedCentralSystemOptions{clientId: wsId, forwardWrittenMessage: true})
	setupDefaultChargePointHandlers(suite, coreListener, expectedChargePointOptions{serverUrl: wsUrl, clientId: wsId, createChannelOnStart: true, channel: channel, forwardWrittenMessage: true})
	suite.centralSystem.Start(8887, "somePath")
	require.Nil(t, suite.chargePoint.Start(wsUrl))
	results := make(chan string, 2)
	err := suite.centralSystem.ChangeAvailability(wsId, func(confirmation *core.ChangeAvailabilityConfirmation, err error) {
		results <- "first"
		panic("callback bug")
	}, 1, core.AvailabilityTypeOperative)
	require.Nil(t, err)
	err = suite.centralSystem.ChangeAvailability(wsId, func(confirmation *core.ChangeAvailabilityConfirmation, err error) {
		require.Nil(t, err)
		results <- fmt.Sprintf("second %v", confirmation.Status)
	}, 1, core.AvailabilityTypeOperative)
	require.Nil(t, err)
	assert.Equal(t, "first", <-results)
	assert.Equal(t, fmt.Sprintf("second %v", status), <-results)
}
