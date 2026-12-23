package ocpp2_test

import (
	"encoding/json"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lorenzodonini/ocpp-go/ocpp2.0.1/iso15118"
	"github.com/lorenzodonini/ocpp-go/ocpp2.0.1/provisioning"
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
