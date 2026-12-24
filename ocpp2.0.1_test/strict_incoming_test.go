package ocpp2_test

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lorenzodonini/ocpp-go/ocpp"
	"github.com/lorenzodonini/ocpp-go/ocpp2.0.1/diagnostics"
	"github.com/lorenzodonini/ocpp-go/ocppj"
)

// Strict incoming validation checks the presence of fields of OCPP 1.6 payloads only. A valid OCPP 2.0.1
// message without an optional field is accepted, with and without the OCPP 2.0.1 dialect.
func TestStrictIncomingValidationAcceptsValidOcpp201Message(t *testing.T) {
	// requestId is optional in the OCPP 2.0.1 schema
	const payload = `{"status":"Uploading"}`
	var raw interface{}
	require.NoError(t, json.Unmarshal([]byte(payload), &raw))
	defer ocppj.SetStrictIncomingValidation(false)
	for _, strict := range []bool{false, true} {
		ocppj.SetStrictIncomingValidation(strict)
		for _, dialect := range []ocpp.Dialect{0, ocpp.V2} {
			endpoint := &ocppj.Endpoint{}
			endpoint.AddProfile(diagnostics.Profile)
			if dialect != 0 {
				endpoint.SetDialect(dialect)
			}
			name := fmt.Sprintf("strict=%v dialect=%d", strict, dialect)
			message, err := endpoint.ParseMessage([]interface{}{float64(ocppj.CALL), "1234", diagnostics.LogStatusNotificationFeatureName, raw}, ocppj.NewClientState())
			require.NoError(t, err, name)
			call, ok := message.(*ocppj.Call)
			require.True(t, ok, name)
			request, ok := call.Payload.(*diagnostics.LogStatusNotificationRequest)
			require.True(t, ok, name)
			assert.Equal(t, diagnostics.UploadLogStatusUploading, request.Status, name)
		}
	}
}
