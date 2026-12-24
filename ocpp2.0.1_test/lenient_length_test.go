package ocpp2_test

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lorenzodonini/ocpp-go/ocpp"
	"github.com/lorenzodonini/ocpp-go/ocpp2.0.1/diagnostics"
	"github.com/lorenzodonini/ocpp-go/ocpp2.0.1/firmware"
	"github.com/lorenzodonini/ocpp-go/ocppj"
)

// With lenient length validation, an over-long value is only accepted if it passes the other validations
// of its field, e.g. url.
func TestLenientLengthValidationKeepsOtherRules(t *testing.T) {
	longURL := "https://example.com/" + strings.Repeat("a", 600)
	longText := strings.Repeat("a", 600)
	var testTable = []struct {
		action  string
		payload string
		valid   bool
	}{
		{diagnostics.GetLogFeatureName, fmt.Sprintf(`{"logType":"DiagnosticsLog","requestId":1,"log":{"remoteLocation":%q}}`, longURL), true},
		{diagnostics.GetLogFeatureName, fmt.Sprintf(`{"logType":"DiagnosticsLog","requestId":1,"log":{"remoteLocation":%q}}`, longText), false},
		{firmware.PublishFirmwareStatusNotificationFeatureName, fmt.Sprintf(`{"status":"Published","location":["ftp://example.com/fw",%q]}`, longText), true},
	}
	var violations []ocppj.LengthViolation
	ocppj.SetLenientLengthValidation(true, func(violation ocppj.LengthViolation) {
		violations = append(violations, violation)
	})
	defer ocppj.SetLenientLengthValidation(false, nil)
	for i, test := range testTable {
		var raw interface{}
		require.NoError(t, json.Unmarshal([]byte(test.payload), &raw))
		endpoint := &ocppj.Endpoint{}
		endpoint.AddProfile(diagnostics.Profile)
		endpoint.AddProfile(firmware.Profile)
		endpoint.SetDialect(ocpp.V2)
		violations = nil
		_, err := endpoint.ParseMessage([]interface{}{float64(ocppj.CALL), fmt.Sprintf("%d", i), test.action, raw}, ocppj.NewClientState())
		if test.valid {
			require.NoError(t, err, test.payload)
			assert.Len(t, violations, 1, test.payload)
		} else {
			require.Error(t, err, test.payload)
			assert.Empty(t, violations, test.payload)
		}
	}
}
