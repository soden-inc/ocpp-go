package ocpp16_test

import (
	"errors"
	"fmt"
	"time"

	"github.com/lorenzodonini/ocpp-go/ocpp"
	"github.com/lorenzodonini/ocpp-go/ocpp1.6/core"
	"github.com/lorenzodonini/ocpp-go/ocpp1.6/types"
	"github.com/lorenzodonini/ocpp-go/ocppj"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func (suite *OcppV16TestSuite) TestChargePointSendResponseError() {
	t := suite.T()
	wsId := "test_id"
	channel := NewMockWebSocket(wsId)
	var ocppErr *ocpp.Error
	// Setup internal communication and listeners
	coreListener := &MockChargePointCoreListener{}
	suite.chargePoint.SetCoreHandler(coreListener)
	suite.mockWsClient.On("Start", mock.AnythingOfType("string")).Return(nil).Run(func(args mock.Arguments) {
		// Notify server of incoming connection
		suite.mockWsServer.NewClientHandler(channel)
	})
	suite.mockWsClient.On("Write", mock.Anything).Return(nil).Run(func(args mock.Arguments) {
		rawMsg := args.Get(0)
		bytes := rawMsg.([]byte)
		err := suite.mockWsServer.MessageHandler(channel, bytes)
		assert.Nil(t, err)
	})
	suite.mockWsServer.On("Start", mock.AnythingOfType("int"), mock.AnythingOfType("string")).Return(nil)
	suite.mockWsServer.On("Write", mock.AnythingOfType("string"), mock.Anything).Return(nil).Run(func(args mock.Arguments) {
		rawMsg := args.Get(1)
		bytes := rawMsg.([]byte)
		err := suite.mockWsClient.MessageHandler(bytes)
		assert.NoError(t, err)
	})
	// Run Tests
	suite.centralSystem.Start(8887, "somePath")
	err := suite.chargePoint.Start("someUrl")
	require.Nil(t, err)
	resultChannel := make(chan error, 1)
	// Test 1: occurrence validation error
	dataTransferConfirmation := core.NewDataTransferConfirmation(core.DataTransferStatusAccepted)
	dataTransferConfirmation.Data = CustomData{Field1: "", Field2: 42}
	coreListener.On("OnDataTransfer", mock.Anything).Return(dataTransferConfirmation, nil)
	err = suite.centralSystem.DataTransfer(wsId, func(confirmation *core.DataTransferConfirmation, err error) {
		require.Nil(t, confirmation)
		require.Error(t, err)
		resultChannel <- err
	}, "vendor1")
	require.Nil(t, err)
	result := <-resultChannel
	require.IsType(t, &ocpp.Error{}, result)
	ocppErr = result.(*ocpp.Error)
	assert.Equal(t, ocppj.OccurrenceConstraintViolationV16, ocppErr.Code)
	assert.Equal(t, "Field CallResult.Payload.Data.Field1 required but not found for feature DataTransfer", ocppErr.Description)
	// Test 2: marshaling error
	dataTransferConfirmation = core.NewDataTransferConfirmation(core.DataTransferStatusAccepted)
	dataTransferConfirmation.Data = make(chan struct{})
	coreListener.ExpectedCalls = nil
	coreListener.On("OnDataTransfer", mock.Anything).Return(dataTransferConfirmation, nil)
	err = suite.centralSystem.DataTransfer(wsId, func(confirmation *core.DataTransferConfirmation, err error) {
		require.Nil(t, confirmation)
		require.Error(t, err)
		resultChannel <- err
	}, "vendor1")
	require.Nil(t, err)
	result = <-resultChannel
	require.IsType(t, &ocpp.Error{}, result)
	ocppErr = result.(*ocpp.Error)
	assert.Equal(t, ocppj.GenericError, ocppErr.Code)
	assert.Equal(t, "json: unsupported type: chan struct {}", ocppErr.Description)
	// Test 3: no results in callback
	coreListener.ExpectedCalls = nil
	coreListener.On("OnDataTransfer", mock.Anything).Return(nil, nil)
	err = suite.centralSystem.DataTransfer(wsId, func(confirmation *core.DataTransferConfirmation, err error) {
		require.Nil(t, confirmation)
		require.Error(t, err)
		resultChannel <- err
	}, "vendor1")
	require.Nil(t, err)
	result = <-resultChannel
	require.IsType(t, &ocpp.Error{}, result)
	ocppErr = result.(*ocpp.Error)
	assert.Equal(t, ocppj.GenericError, ocppErr.Code)
	assert.Equal(t, "empty confirmation to request 1234", ocppErr.Description)
}

func (suite *OcppV16TestSuite) TestCentralSystemSendResponseError() {
	t := suite.T()
	wsId := "test_id"
	channel := NewMockWebSocket(wsId)
	var ocppErr *ocpp.Error
	var response *core.DataTransferConfirmation
	// Setup internal communication and listeners
	coreListener := &MockCentralSystemCoreListener{}
	suite.centralSystem.SetCoreHandler(coreListener)
	suite.mockWsClient.On("Start", mock.AnythingOfType("string")).Return(nil).Run(func(args mock.Arguments) {
		// Notify server of incoming connection
		suite.mockWsServer.NewClientHandler(channel)
	})
	suite.mockWsClient.On("Write", mock.Anything).Return(nil).Run(func(args mock.Arguments) {
		rawMsg := args.Get(0)
		bytes := rawMsg.([]byte)
		err := suite.mockWsServer.MessageHandler(channel, bytes)
		assert.Nil(t, err)
	})
	suite.mockWsServer.On("Start", mock.AnythingOfType("int"), mock.AnythingOfType("string")).Return(nil)
	suite.mockWsServer.On("Write", mock.AnythingOfType("string"), mock.Anything).Return(nil).Run(func(args mock.Arguments) {
		rawMsg := args.Get(1)
		bytes := rawMsg.([]byte)
		err := suite.mockWsClient.MessageHandler(bytes)
		assert.NoError(t, err)
	})
	// Run Tests
	suite.centralSystem.Start(8887, "somePath")
	err := suite.chargePoint.Start("someUrl")
	require.Nil(t, err)
	// Test 1: occurrence validation error
	dataTransferConfirmation := core.NewDataTransferConfirmation(core.DataTransferStatusAccepted)
	dataTransferConfirmation.Data = CustomData{Field1: "", Field2: 42}
	coreListener.On("OnDataTransfer", mock.AnythingOfType("string"), mock.Anything).Return(dataTransferConfirmation, nil)
	response, err = suite.chargePoint.DataTransfer("vendor1")
	require.Nil(t, response)
	require.Error(t, err)
	require.IsType(t, &ocpp.Error{}, err)
	ocppErr = err.(*ocpp.Error)
	assert.Equal(t, ocppj.OccurrenceConstraintViolationV16, ocppErr.Code)
	assert.Equal(t, "Field CallResult.Payload.Data.Field1 required but not found for feature DataTransfer", ocppErr.Description)
	// Test 2: marshaling error
	dataTransferConfirmation = core.NewDataTransferConfirmation(core.DataTransferStatusAccepted)
	dataTransferConfirmation.Data = make(chan struct{})
	coreListener.ExpectedCalls = nil
	coreListener.On("OnDataTransfer", mock.AnythingOfType("string"), mock.Anything).Return(dataTransferConfirmation, nil)
	response, err = suite.chargePoint.DataTransfer("vendor1")
	require.Nil(t, response)
	require.Error(t, err)
	require.IsType(t, &ocpp.Error{}, err)
	ocppErr = err.(*ocpp.Error)
	assert.Equal(t, ocppj.GenericError, ocppErr.Code)
	assert.Equal(t, "json: unsupported type: chan struct {}", ocppErr.Description)
	// Test 3: no results in callback
	coreListener.ExpectedCalls = nil
	coreListener.On("OnDataTransfer", mock.AnythingOfType("string"), mock.Anything).Return(nil, nil)
	response, err = suite.chargePoint.DataTransfer("vendor1")
	require.Nil(t, response)
	require.Error(t, err)
	require.IsType(t, &ocpp.Error{}, err)
	ocppErr = err.(*ocpp.Error)
	assert.Equal(t, ocppj.GenericError, ocppErr.Code)
	assert.Equal(t, fmt.Sprintf("empty confirmation to %s for request 1234", wsId), ocppErr.Description)
}

func (suite *OcppV16TestSuite) TestErrorCodes() {
	t := suite.T()
	suite.mockWsServer.On("Start", mock.AnythingOfType("int"), mock.AnythingOfType("string")).Return(nil)
	suite.centralSystem.Start(8887, "somePath")
	assert.Equal(t, ocppj.FormatViolationV16, ocppj.FormationViolation)
}

func (suite *OcppV16TestSuite) TestErrorCodesIndependentOfOtherVersions() {
	t := suite.T()
	wsId := "test_id"
	channel := NewMockWebSocket(wsId)
	// Another endpoint in the same process (e.g. an OCPP 2.0.1 one) switched the package-level code
	ocppj.FormationViolation = ocppj.FormatViolationV2
	defer func() { ocppj.FormationViolation = ocppj.FormatViolationV16 }()
	var written []string
	suite.centralSystem.SetCoreHandler(&MockCentralSystemCoreListener{})
	suite.mockWsServer.On("Start", mock.AnythingOfType("int"), mock.AnythingOfType("string")).Return(nil)
	suite.mockWsServer.On("Write", mock.AnythingOfType("string"), mock.Anything).Return(nil).Run(func(args mock.Arguments) {
		written = append(written, string(args.Get(1).([]byte)))
	})
	suite.centralSystem.Start(8887, "somePath")
	// Payload of the wrong type
	err := suite.mockWsServer.MessageHandler(channel, []byte(`[2,"1234","Heartbeat",[]]`))
	require.Error(t, err)
	// Missing required field
	err = suite.mockWsServer.MessageHandler(channel, []byte(`[2,"1235","StartTransaction",{"connectorId":1,"idTag":"tag1","meterStart":0}]`))
	require.Error(t, err)
	require.Len(t, written, 2)
	assert.Regexp(t, `^\[4,"1234","FormationViolation",`, written[0])
	assert.Regexp(t, `^\[4,"1235","OccurenceConstraintViolation",`, written[1])
}

func (suite *OcppV16TestSuite) TestHandlerErrorTextNotSent() {
	t := suite.T()
	wsId := "test_id"
	channel := NewMockWebSocket(wsId)
	var written []string
	coreListener := &MockCentralSystemCoreListener{}
	coreListener.On("OnBootNotification", mock.AnythingOfType("string"), mock.Anything).Return((*core.BootNotificationConfirmation)(nil), errors.New("query failed on db.internal.example")).Once()
	coreListener.On("OnBootNotification", mock.AnythingOfType("string"), mock.Anything).Return((*core.BootNotificationConfirmation)(nil), ocpp.NewError(ocppj.PropertyConstraintViolation, "unknown model", "")).Once()
	suite.centralSystem.SetCoreHandler(coreListener)
	writeC := make(chan string, 2)
	suite.mockWsServer.On("Start", mock.AnythingOfType("int"), mock.AnythingOfType("string")).Return(nil)
	suite.mockWsServer.On("Write", mock.AnythingOfType("string"), mock.Anything).Return(nil).Run(func(args mock.Arguments) {
		writeC <- string(args.Get(1).([]byte))
	})
	suite.centralSystem.Start(8887, "somePath")
	for _, id := range []string{"1234", "1235"} {
		err := suite.mockWsServer.MessageHandler(channel, []byte(fmt.Sprintf(`[2,"%v","BootNotification",{"chargePointVendor":"vendor1","chargePointModel":"model1"}]`, id)))
		require.NoError(t, err)
		written = append(written, <-writeC)
	}
	// A plain error is reported without its text
	assert.Equal(t, `[4,"1234","InternalError","internal error while handling the request",{}]`, written[0])
	// An *ocpp.Error is sent as returned by the handler
	assert.Equal(t, `[4,"1235","PropertyConstraintViolation","unknown model",{}]`, written[1])
}

func (suite *OcppV16TestSuite) TestChargePointHandlerErrorTextNotSent() {
	t := suite.T()
	coreListener := &MockChargePointCoreListener{}
	coreListener.On("OnDataTransfer", mock.Anything).Return(nil, errors.New("storage failure on /var/lib/data"))
	suite.chargePoint.SetCoreHandler(coreListener)
	writeC := make(chan string, 1)
	suite.mockWsClient.On("Start", mock.AnythingOfType("string")).Return(nil)
	suite.mockWsClient.On("Write", mock.Anything).Return(nil).Run(func(args mock.Arguments) {
		writeC <- string(args.Get(0).([]byte))
	})
	require.NoError(t, suite.chargePoint.Start("someUrl"))
	err := suite.mockWsClient.MessageHandler([]byte(`[2,"1234","DataTransfer",{"vendorId":"vendor1"}]`))
	require.NoError(t, err)
	assert.Equal(t, `[4,"1234","InternalError","internal error while handling the request",{}]`, <-writeC)
}

func (suite *OcppV16TestSuite) TestLenientLengthValidation() {
	t := suite.T()
	wsId := "test_id"
	channel := NewMockWebSocket(wsId)
	coreListener := &MockCentralSystemCoreListener{}
	coreListener.On("OnBootNotification", mock.AnythingOfType("string"), mock.Anything).Return(core.NewBootNotificationConfirmation(types.NewDateTime(time.Now()), 60, core.RegistrationStatusAccepted), nil)
	suite.centralSystem.SetCoreHandler(coreListener)
	writeC := make(chan string, 1)
	suite.mockWsServer.On("Start", mock.AnythingOfType("int"), mock.AnythingOfType("string")).Return(nil)
	suite.mockWsServer.On("Write", mock.AnythingOfType("string"), mock.Anything).Return(nil).Run(func(args mock.Arguments) {
		writeC <- string(args.Get(1).([]byte))
	})
	var violations []ocppj.LengthViolation
	ocppj.SetLenientLengthValidation(true, func(violation ocppj.LengthViolation) {
		violations = append(violations, violation)
	})
	defer ocppj.SetLenientLengthValidation(false, nil)
	suite.centralSystem.Start(8887, "somePath")
	err := suite.mockWsServer.MessageHandler(channel, []byte(`[2,"1234","BootNotification",{"chargePointVendor":"vendor1","chargePointModel":"model1","chargePointSerialNumber":"12345678901234567890123456","imsi":"123456789012345678901234567890123456"}]`))
	require.NoError(t, err)
	assert.Regexp(t, `^\[3,"1234",\{.*"status":"Accepted"`, <-writeC)
	coreListener.AssertCalled(t, "OnBootNotification", wsId, mock.MatchedBy(func(request *core.BootNotificationRequest) bool {
		return request.ChargePointSerialNumber == "12345678901234567890123456" && len(request.Imsi) == 36
	}))
	require.Len(t, violations, 2)
	fields := map[string]ocppj.LengthViolation{}
	for _, v := range violations {
		fields[v.Field] = v
	}
	assert.Equal(t, ocppj.LengthViolation{ClientID: wsId, MessageID: "1234", Feature: core.BootNotificationFeatureName, Field: "Call.Payload.ChargePointSerialNumber", MaxLength: 25, Length: 26}, fields["Call.Payload.ChargePointSerialNumber"])
	assert.Equal(t, 20, fields["Call.Payload.Imsi"].MaxLength)
	assert.Equal(t, 36, fields["Call.Payload.Imsi"].Length)
}
