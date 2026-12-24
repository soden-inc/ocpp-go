package ocpp16_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lorenzodonini/ocpp-go/ocpp"
	"github.com/lorenzodonini/ocpp-go/ocpp1.6/core"
	"github.com/lorenzodonini/ocpp-go/ocpp1.6/firmware"
	"github.com/lorenzodonini/ocpp-go/ocpp1.6/localauth"
	"github.com/lorenzodonini/ocpp-go/ocpp1.6/remotetrigger"
	"github.com/lorenzodonini/ocpp-go/ocpp1.6/reservation"
	"github.com/lorenzodonini/ocpp-go/ocpp1.6/smartcharging"
	"github.com/lorenzodonini/ocpp-go/ocppj"
)

func newOcpp16Endpoint() *ocppj.Endpoint {
	endpoint := &ocppj.Endpoint{}
	for _, profile := range []*ocpp.Profile{core.Profile, localauth.Profile, firmware.Profile, reservation.Profile, remotetrigger.Profile, smartcharging.Profile} {
		endpoint.AddProfile(profile)
	}
	endpoint.SetDialect(ocpp.V16)
	return endpoint
}

// Required string fields may be empty, but not missing or null, in either validation mode.
func TestMissingRequiredStringFieldsRejected(t *testing.T) {
	const timestamp = `"2020-01-01T00:00:00Z"`
	var testTable = []struct {
		action  string
		payload string
		field   string // empty: valid
	}{
		{core.AuthorizeFeatureName, `{}`, "Call.Payload.IdTag"},
		{core.AuthorizeFeatureName, `{"idTag":null}`, "Call.Payload.IdTag"},
		{core.AuthorizeFeatureName, `{"idTag":""}`, ""},
		{core.BootNotificationFeatureName, `{"chargePointModel":"model1"}`, "Call.Payload.ChargePointVendor"},
		{core.BootNotificationFeatureName, `{"chargePointVendor":"vendor1"}`, "Call.Payload.ChargePointModel"},
		{core.BootNotificationFeatureName, `{"chargePointVendor":"","chargePointModel":""}`, ""},
		{core.StartTransactionFeatureName, `{"connectorId":1,"meterStart":0,"timestamp":` + timestamp + `}`, "Call.Payload.IdTag"},
		{core.StartTransactionFeatureName, `{"connectorId":1,"idTag":"","meterStart":0,"timestamp":` + timestamp + `}`, ""},
		{core.DataTransferFeatureName, `{}`, "Call.Payload.VendorId"},
		{core.DataTransferFeatureName, `{"vendorId":""}`, ""},
		{core.MeterValuesFeatureName, `{"connectorId":1,"meterValue":[{"timestamp":` + timestamp + `,"sampledValue":[{}]}]}`, "Call.Payload.MeterValue[0].SampledValue[0].Value"},
		{core.MeterValuesFeatureName, `{"connectorId":1,"meterValue":[{"timestamp":` + timestamp + `,"sampledValue":[{"value":""}]}]}`, ""},
		{core.StopTransactionFeatureName, `{"transactionId":1,"meterStop":0,"timestamp":` + timestamp + `,"transactionData":[{"timestamp":` + timestamp + `,"sampledValue":[{"unit":"Wh"}]}]}`, "Call.Payload.TransactionData[0].SampledValue[0].Value"},
		{core.ChangeConfigurationFeatureName, `{"key":"key1"}`, "Call.Payload.Value"},
		{core.ChangeConfigurationFeatureName, `{"key":"key1","value":""}`, ""},
		{core.ChangeConfigurationFeatureName, `{"value":"value1"}`, "Call.Payload.Key"},
		{core.ChangeConfigurationFeatureName, `{"key":"","value":"value1"}`, ""},
		{core.RemoteStartTransactionFeatureName, `{}`, "Call.Payload.IdTag"},
		{core.RemoteStartTransactionFeatureName, `{"idTag":""}`, ""},
		{reservation.ReserveNowFeatureName, `{"connectorId":1,"expiryDate":` + timestamp + `,"reservationId":1}`, "Call.Payload.IdTag"},
		{reservation.ReserveNowFeatureName, `{"connectorId":1,"expiryDate":` + timestamp + `,"idTag":"","reservationId":1}`, ""},
		{localauth.SendLocalListFeatureName, `{"listVersion":1,"updateType":"Differential","localAuthorizationList":[{"idTagInfo":{"status":"Accepted"}}]}`, "Call.Payload.LocalAuthorizationList[0].IdTag"},
		{localauth.SendLocalListFeatureName, `{"listVersion":1,"updateType":"Differential","localAuthorizationList":[{"idTag":"","idTagInfo":{"status":"Accepted"}}]}`, ""},
	}
	for _, strict := range []bool{false, true} {
		ocppj.SetStrictIncomingValidation(strict)
		for i, test := range testTable {
			endpoint := newOcpp16Endpoint()
			id := fmt.Sprintf("%d", i)
			message, err := endpoint.ParseMessage([]interface{}{float64(ocppj.CALL), id, test.action, mustDecode(t, test.payload)}, ocppj.NewClientState())
			assertMissingField(t, message, err, test.field, test.action, fmt.Sprintf("strict=%v %s %s", strict, test.action, test.payload))
		}
		// Response: GetConfiguration.conf without the key of a configuration key
		for _, test := range []struct {
			payload string
			field   string
		}{
			{`{"configurationKey":[{"readonly":true}]}`, "CallResult.Payload.ConfigurationKey[0].Key"},
			{`{"configurationKey":[{"key":"","readonly":true}]}`, ""},
		} {
			endpoint := newOcpp16Endpoint()
			state := ocppj.NewClientState()
			state.AddPendingRequest("1234", core.NewGetConfigurationRequest(nil))
			message, err := endpoint.ParseMessage([]interface{}{float64(ocppj.CALL_RESULT), "1234", mustDecode(t, test.payload)}, state)
			assertMissingField(t, message, err, test.field, core.GetConfigurationFeatureName, fmt.Sprintf("strict=%v GetConfiguration.conf %s", strict, test.payload))
		}
	}
	ocppj.SetStrictIncomingValidation(false)
}

func mustDecode(t *testing.T, payload string) interface{} {
	arr, err := ocppj.ParseJsonMessage("[" + payload + "]")
	require.NoError(t, err)
	return arr[0]
}

func assertMissingField(t *testing.T, message ocppj.Message, err error, field string, action string, name string) {
	if field == "" {
		assert.NoError(t, err, name)
		assert.NotNil(t, message, name)
		return
	}
	require.Error(t, err, name)
	ocppErr, ok := err.(*ocpp.Error)
	require.True(t, ok, name)
	assert.Equal(t, ocppj.OccurrenceConstraintViolationV16, ocppErr.Code, name)
	assert.Equal(t, fmt.Sprintf("Field %s required but not found for feature %s", field, action), ocppErr.Description, name)
}
