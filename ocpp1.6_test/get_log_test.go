package ocpp16_test

import (
	"time"

	"github.com/lorenzodonini/ocpp-go/ocpp1.6/logging"
	"github.com/lorenzodonini/ocpp-go/ocpp1.6/types"
)

func (suite *OcppV16TestSuite) TestGetLogRequestValidation() {
	t := suite.T()
	params := logging.LogParameters{
		RemoteLocation:  "ftp://someurl/diagnostics/1",
		OldestTimestamp: types.NewDateTime(time.Now().Add(-2 * time.Hour)),
		LatestTimestamp: types.NewDateTime(time.Now()),
	}
	var requestTable = []GenericTestEntry{
		{logging.GetLogRequest{LogType: logging.LogTypeDiagnostics, RequestID: 1, Retries: newInt(5), RetryInterval: newInt(120), Log: params}, true},
		{logging.GetLogRequest{LogType: logging.LogTypeSecurity, RequestID: 1, Log: params}, true},
		{logging.GetLogRequest{LogType: logging.LogTypeSecurity, Log: logging.LogParameters{RemoteLocation: "ftp://someurl/diagnostics/1"}}, true},
		{logging.GetLogRequest{LogType: logging.LogTypeSecurity, RequestID: 1}, false},
		{logging.GetLogRequest{RequestID: 1, Log: params}, false},
		{logging.GetLogRequest{LogType: "invalidLogType", RequestID: 1, Log: params}, false},
		{logging.GetLogRequest{LogType: logging.LogTypeSecurity, RequestID: -1, Log: params}, false},
		{logging.GetLogRequest{LogType: logging.LogTypeSecurity, RequestID: 1, Retries: newInt(-1), Log: params}, false},
		{logging.GetLogRequest{LogType: logging.LogTypeSecurity, RequestID: 1, RetryInterval: newInt(-1), Log: params}, false},
		{logging.GetLogRequest{LogType: logging.LogTypeSecurity, RequestID: 1, Log: logging.LogParameters{RemoteLocation: "ftp://someurl/" + newLongString(499)}}, false},
	}
	ExecuteGenericTestTable(t, requestTable)
}

func (suite *OcppV16TestSuite) TestGetLogResponseValidation() {
	t := suite.T()
	var responseTable = []GenericTestEntry{
		{logging.GetLogResponse{Status: logging.LogStatusAccepted, Filename: "logfile.zip"}, true},
		{logging.GetLogResponse{Status: logging.LogStatusAcceptedCanceled}, true},
		{logging.GetLogResponse{Status: logging.LogStatusRejected, Filename: newLongString(255)}, true},
		{logging.GetLogResponse{Status: logging.LogStatusAccepted, Filename: newLongString(256)}, false},
		{logging.GetLogResponse{Status: "invalidLogStatus"}, false},
		{logging.GetLogResponse{}, false},
	}
	ExecuteGenericTestTable(t, responseTable)
}
