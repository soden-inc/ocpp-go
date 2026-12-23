package ocpp2_test

import (
	"encoding/json"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lorenzodonini/ocpp-go/ocpp2.0.1/authorization"
	"github.com/lorenzodonini/ocpp-go/ocpp2.0.1/diagnostics"
	"github.com/lorenzodonini/ocpp-go/ocpp2.0.1/display"
	"github.com/lorenzodonini/ocpp-go/ocpp2.0.1/iso15118"
	"github.com/lorenzodonini/ocpp-go/ocpp2.0.1/provisioning"
	"github.com/lorenzodonini/ocpp-go/ocpp2.0.1/smartcharging"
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
