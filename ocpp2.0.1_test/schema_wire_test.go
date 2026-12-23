package ocpp2_test

import (
	"encoding/json"
	"strings"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lorenzodonini/ocpp-go/ocpp2.0.1/authorization"
	"github.com/lorenzodonini/ocpp-go/ocpp2.0.1/availability"
	"github.com/lorenzodonini/ocpp-go/ocpp2.0.1/diagnostics"
	"github.com/lorenzodonini/ocpp-go/ocpp2.0.1/display"
	"github.com/lorenzodonini/ocpp-go/ocpp2.0.1/iso15118"
	"github.com/lorenzodonini/ocpp-go/ocpp2.0.1/meter"
	"github.com/lorenzodonini/ocpp-go/ocpp2.0.1/provisioning"
	"github.com/lorenzodonini/ocpp-go/ocpp2.0.1/smartcharging"
	"github.com/lorenzodonini/ocpp-go/ocpp2.0.1/tariffcost"
	"github.com/lorenzodonini/ocpp-go/ocpp2.0.1/transactions"
	"github.com/lorenzodonini/ocpp-go/ocpp2.0.1/types"
)

// Payloads must be sent the way the OCPP 2.0.1 JSON schemas define them: no null for optional
// properties, required properties always present, and only properties the schema defines.
func (suite *OcppV2TestSuite) TestPayloadsMarshalAsDefinedBySchema() {
	t := suite.T()
	ocspData := types.OCSPRequestDataType{HashAlgorithm: types.SHA256, IssuerNameHash: "h0", IssuerKeyHash: "h1", SerialNumber: "s0"}
	getReport := provisioning.NewGetReportRequest()
	getReport.ComponentVariable = []types.ComponentVariable{{Component: types.Component{Name: "EVSE"}}, {Component: types.Component{Name: "EVSE"}, Variable: types.Variable{Name: "Power"}}}
	setVariables := provisioning.SetVariablesResponse{SetVariableResult: []provisioning.SetVariableResult{{AttributeStatus: provisioning.SetVariableStatusRejected, Component: types.Component{Name: "c"}, Variable: types.Variable{Name: "v"}, StatusInfo: types.NewStatusInfo("ReadOnly", "")}}}
	var table = []struct {
		payload  interface{}
		expected string
	}{
		{provisioning.NewResetResponse(provisioning.ResetStatusAccepted), `{"status":"Accepted"}`},
		{provisioning.NewSetNetworkProfileResponse(provisioning.SetNetworkProfileStatusAccepted), `{"status":"Accepted"}`},
		{iso15118.NewGetInstalledCertificateIdsRequest(), `{}`},
		{iso15118.NewGetCertificateStatusRequest(ocspData), `{"ocspRequestData":{"hashAlgorithm":"SHA256","issuerNameHash":"h0","issuerKeyHash":"h1","serialNumber":"s0","responderURL":""}}`},
		{getReport, `{"componentVariable":[{"component":{"name":"EVSE"}},{"component":{"name":"EVSE"},"variable":{"name":"Power"}}]}`},
		{setVariables, `{"setVariableResult":[{"attributeStatus":"Rejected","component":{"name":"c"},"variable":{"name":"v"},"attributeStatusInfo":{"reasonCode":"ReadOnly"}}]}`},
	}
	for _, entry := range table {
		b, err := json.Marshal(entry.payload)
		require.NoError(t, err)
		assert.Equal(t, entry.expected, string(b))
	}
}

// Schema-valid payloads must be accepted and survive decoding and encoding without losing properties.
func (suite *OcppV2TestSuite) TestPayloadsRoundTripSchemaProperties() {
	t := suite.T()
	var table = []struct {
		payload interface{}
		json    string
	}{
		{&authorization.AuthorizeResponse{}, `{"idTokenInfo":{"status":"Accepted","groupIdToken":{"idToken":"g1","type":"Central","additionalInfo":[{"additionalIdToken":"a1","type":"t"}]},"evseId":[1,2]}}`},
		{&diagnostics.ClearVariableMonitoringResponse{}, `{"clearMonitoringResult":[{"id":3,"status":"NotFound","statusInfo":{"reasonCode":"NotFound","additionalInfo":"no such monitor"}}]}`},
		{&display.GetDisplayMessagesResponse{}, `{"status":"Unknown","statusInfo":{"reasonCode":"NoMessages"}}`},
		{&diagnostics.GetLogResponse{}, `{"status":"Rejected","statusInfo":{"reasonCode":"Busy"}}`},
		{&diagnostics.GetMonitoringReportResponse{}, `{"status":"Rejected","statusInfo":{"reasonCode":"Busy"}}`},
		{&provisioning.GetReportResponse{}, `{"status":"Rejected","statusInfo":{"reasonCode":"Busy"}}`},
		{&provisioning.GetVariablesResponse{}, `{"getVariableResult":[{"attributeStatus":"Rejected","component":{"name":"c"},"variable":{"name":"v"},"attributeStatusInfo":{"reasonCode":"WriteOnly"}}]}`},
		{&availability.HeartbeatRequest{}, `{"customData":{"vendorId":"com.example","counter":3,"nested":{"list":[1,"a",true]}}}`},
		{&provisioning.BootNotificationResponse{}, `{"currentTime":"2026-01-02T03:04:05Z","interval":300,"status":"Accepted","customData":{"vendorId":"com.example"}}`},
		{&transactions.TransactionEventRequest{}, `{"eventType":"Started","timestamp":"2026-01-02T03:04:05Z","triggerReason":"Authorized","seqNo":0,"transactionInfo":{"transactionId":"t1"},"idToken":{"idToken":"","type":"NoAuthorization"}}`},
		{&meter.MeterValuesRequest{}, `{"evseId":1,"meterValue":[{"timestamp":"2026-01-02T03:04:05Z","sampledValue":[{"value":1.5,"signedMeterValue":{"signedMeterData":"ZGF0YQ==","signingMethod":"","encodingMethod":"OCMF","publicKey":""}}]}]}`},
		{&provisioning.SetVariablesRequest{}, `{"setVariableData":[{"attributeValue":"","component":{"name":"c"},"variable":{"name":"v"}}]}`},
		{&provisioning.GetVariablesResponse{}, `{"getVariableResult":[{"attributeStatus":"Accepted","attributeValue":"` + strings.Repeat("a", 2500) + `","component":{"name":"c"},"variable":{"name":"v"}}]}`},
		{&iso15118.GetCertificateStatusResponse{}, `{"status":"Failed"}`},
		{&diagnostics.LogStatusNotificationRequest{}, `{"status":"AcceptedCanceled","requestId":1}`},
		{&diagnostics.ClearVariableMonitoringResponse{}, `{"clearMonitoringResult":[{"id":0,"status":"Accepted"}]}`},
		{&tariffcost.CostUpdatedRequest{}, `{"totalCost":0,"transactionId":"t1"}`},
		{&diagnostics.GetLogRequest{}, `{"logType":"DiagnosticsLog","requestId":1,"log":{"remoteLocation":"ftp-server/logs"}}`},
		{&smartcharging.SetChargingProfileRequest{}, `{"evseId":1,"chargingProfile":{"id":1,"stackLevel":0,"chargingProfilePurpose":"TxDefaultProfile","chargingProfileKind":"Relative","chargingSchedule":[{"id":1,"chargingRateUnit":"A","chargingSchedulePeriod":[{"startPeriod":0,"limit":16,"numberPhases":1,"phaseToUse":2}]}]}}`},
	}
	for _, entry := range table {
		require.NoError(t, json.Unmarshal([]byte(entry.json), entry.payload), entry.json)
		require.NoError(t, types.Validate.Struct(entry.payload), entry.json)
		b, err := json.Marshal(entry.payload)
		require.NoError(t, err)
		assert.JSONEq(t, entry.json, string(b))
	}
}

// A malformed customData object is not a reason to reject a message that is otherwise valid.
func (suite *OcppV2TestSuite) TestMalformedCustomDataIsIgnored() {
	t := suite.T()
	for _, raw := range []string{`{"customData":5}`, `{"customData":{"vendorId":5}}`, `{"customData":null}`} {
		var request availability.HeartbeatRequest
		require.NoError(t, json.Unmarshal([]byte(raw), &request), raw)
		require.NoError(t, types.Validate.Struct(request), raw)
	}
	customData := types.NewCustomData("com.example")
	customData.Properties = map[string]json.RawMessage{"vendorId": json.RawMessage(`"ignored"`), "x": json.RawMessage(`1`)}
	b, err := json.Marshal(availability.HeartbeatRequest{CustomData: customData})
	require.NoError(t, err)
	assert.JSONEq(t, `{"customData":{"vendorId":"com.example","x":1}}`, string(b))
}

// Properties that earlier versions of this package dropped are kept but not validated, so that messages
// accepted before are not rejected because of their content.
func (suite *OcppV2TestSuite) TestRecognisedPropertiesDoNotCauseRejection() {
	t := suite.T()
	long := strings.Repeat("x", 600)
	var table = []struct {
		payload interface{}
		json    string
	}{
		{&provisioning.GetReportResponse{}, `{"status":"Accepted","statusInfo":{"reasonCode":"` + long + `"}}`},
		{&provisioning.GetVariablesResponse{}, `{"getVariableResult":[{"attributeStatus":"Rejected","component":{"name":"c"},"variable":{"name":"v"},"attributeStatusInfo":{"reasonCode":"` + long + `"}}]}`},
		{&provisioning.SetVariablesResponse{}, `{"setVariableResult":[{"attributeStatus":"Rejected","component":{"name":"c"},"variable":{"name":"v"},"attributeStatusInfo":{"reasonCode":"` + long + `"}}]}`},
		{&authorization.AuthorizeResponse{}, `{"idTokenInfo":{"status":"Accepted","groupIdToken":{"idToken":"g","type":"Central","additionalInfo":[{"additionalIdToken":"` + long + `","type":"t"}]}}}`},
		{&smartcharging.GetCompositeScheduleResponse{}, `{"status":"Accepted","statusInfo":{"reasonCode":"` + long + `"},"schedule":{"evseId":-1,"duration":-1,"scheduleStart":"2026-01-02T03:04:05Z","chargingRateUnit":"X","chargingSchedulePeriod":[]}}`},
	}
	for _, entry := range table {
		require.NoError(t, json.Unmarshal([]byte(entry.json), entry.payload))
		assert.NoError(t, types.Validate.Struct(entry.payload))
	}
}
