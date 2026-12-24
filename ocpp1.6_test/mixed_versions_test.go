package ocpp16_test

import (
	"testing"

	"github.com/lorenzodonini/ocpp-go/ocpp1.6/core"
	"github.com/lorenzodonini/ocpp-go/ocpp1.6/firmware"
	"github.com/lorenzodonini/ocpp-go/ocpp1.6/remotetrigger"
	// Linking OCPP 2.0.1 into the same binary registers its validators on the shared validator.
	_ "github.com/lorenzodonini/ocpp-go/ocpp2.0.1"
)

// The OCPP 1.6 validators must keep their meaning when OCPP 2.0.1 is linked into the same binary.
func TestValidationWithOcpp201Linked(t *testing.T) {
	var testTable = []GenericTestEntry{
		{remotetrigger.TriggerMessageRequest{RequestedMessage: firmware.DiagnosticsStatusNotificationFeatureName}, true},
		{remotetrigger.TriggerMessageRequest{RequestedMessage: "LogStatusNotification"}, false},
		{core.UnlockConnectorConfirmation{Status: core.UnlockStatusNotSupported}, true},
		{core.UnlockConnectorConfirmation{Status: "OngoingAuthorizedTransaction"}, false},
		{firmware.FirmwareStatusNotificationRequest{Status: firmware.FirmwareStatusInstalled}, true},
		{firmware.FirmwareStatusNotificationRequest{Status: "InstallScheduled"}, false},
	}
	ExecuteGenericTestTable(t, testTable)
}
