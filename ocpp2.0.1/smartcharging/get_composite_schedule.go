package smartcharging

import (
	"reflect"

	"github.com/lorenzodonini/ocpp-go/ocpp2.0.1/types"
	"gopkg.in/go-playground/validator.v9"
)

// -------------------- Get Composite Schedule (CSMS -> CS) --------------------

const GetCompositeScheduleFeatureName = "GetCompositeSchedule"

// Status reported in GetCompositeScheduleResponse.
type GetCompositeScheduleStatus string

const (
	GetCompositeScheduleStatusAccepted GetCompositeScheduleStatus = "Accepted"
	GetCompositeScheduleStatusRejected GetCompositeScheduleStatus = "Rejected"
)

func isValidGetCompositeScheduleStatus(fl validator.FieldLevel) bool {
	status := GetCompositeScheduleStatus(fl.Field().String())
	switch status {
	case GetCompositeScheduleStatusAccepted, GetCompositeScheduleStatusRejected:
		return true
	default:
		return false
	}
}

// CompositeSchedule is the OCPP 2.0.1 CompositeScheduleType.
//
// The CompositeScheduleType fields are not validated, so that responses that were accepted before these
// fields existed are still accepted.
type CompositeSchedule struct {
	// Deprecated: not part of the OCPP 2.0.1 CompositeScheduleType. Use ScheduleStart instead.
	// It is only sent when set, and never filled by a peer that follows the specification.
	StartDateTime *types.DateTime `json:"startDateTime,omitempty" validate:"omitempty"`
	// Deprecated: not part of the OCPP 2.0.1 CompositeScheduleType. Use ChargingRateUnit,
	// ChargingSchedulePeriod and Duration instead. It is only sent when set, and never filled by a peer
	// that follows the specification.
	ChargingSchedule *types.ChargingSchedule `json:"chargingSchedule,omitempty" validate:"omitempty"`

	EvseID                 int                            `json:"evseId" validate:"-"`                           // The EVSE for which the schedule is requested. 0 is the whole Charging Station.
	Duration               int                            `json:"duration" validate:"-"`                         // Duration of the schedule in seconds.
	ScheduleStart          *types.DateTime                `json:"scheduleStart,omitempty" validate:"-"`          // Date and time at which the schedule becomes active. All time measurements within the schedule are relative to this timestamp.
	ChargingRateUnit       types.ChargingRateUnitType     `json:"chargingRateUnit,omitempty" validate:"-"`       // The unit of measure the limits are expressed in.
	ChargingSchedulePeriod []types.ChargingSchedulePeriod `json:"chargingSchedulePeriod,omitempty" validate:"-"` // List of charging schedule periods.
}

// The field definition of the GetCompositeSchedule request payload sent by the CSMS to the Charging System.
type GetCompositeScheduleRequest struct {
	Duration         int                        `json:"duration" validate:"gte=0"`
	ChargingRateUnit types.ChargingRateUnitType `json:"chargingRateUnit,omitempty" validate:"omitempty,chargingRateUnit201"`
	EvseID           int                        `json:"evseId" validate:"gte=0"`
	CustomData       *types.CustomData          `json:"customData,omitempty" validate:"omitempty"`
}

// This field definition of the GetCompositeSchedule response payload, sent by the Charging System to the CSMS in response to a GetCompositeScheduleRequest.
// In case the request was invalid, or couldn't be processed, an error will be sent instead.
type GetCompositeScheduleResponse struct {
	Status GetCompositeScheduleStatus `json:"status" validate:"required,getCompositeScheduleStatus"`
	// Deprecated: the OCPP 2.0.1 GetCompositeScheduleResponse has no evseId; it is part of the schedule
	// (CompositeSchedule.EvseID). The field is neither sent nor received.
	EvseID     int                `json:"-" validate:"gte=0"`
	StatusInfo *types.StatusInfo  `json:"statusInfo,omitempty" validate:"-"`
	Schedule   *CompositeSchedule `json:"schedule,omitempty" validate:"omitempty"`
	CustomData *types.CustomData  `json:"customData,omitempty" validate:"omitempty"`
}

// The CSMS MAY request the Charging System to report the Composite Charging Schedule by sending a GetCompositeScheduleRequest.
// The Charging System SHALL calculate the Composite Charging Schedule intervals, from the moment the request payload is received: Time X, up to X + Duration, and send them in the GetCompositeScheduleResponse to the CSMS.
// The reported schedule, in the GetCompositeScheduleResponse payload, is the result of the calculation of all active schedules and possible local limits present in the Charging System.
// If the ConnectorId in the request is set to '0', the Charging System SHALL report the total expected power or current the Charging System expects to consume from the grid during the requested time period.
// If the Charging System is not able to report the requested schedule, for instance if the connectorId is unknown, it SHALL respond with a status Rejected.
type GetCompositeScheduleFeature struct{}

func (f GetCompositeScheduleFeature) GetFeatureName() string {
	return GetCompositeScheduleFeatureName
}

func (f GetCompositeScheduleFeature) GetRequestType() reflect.Type {
	return reflect.TypeOf(GetCompositeScheduleRequest{})
}

func (f GetCompositeScheduleFeature) GetResponseType() reflect.Type {
	return reflect.TypeOf(GetCompositeScheduleResponse{})
}

func (r GetCompositeScheduleRequest) GetFeatureName() string {
	return GetCompositeScheduleFeatureName
}

func (c GetCompositeScheduleResponse) GetFeatureName() string {
	return GetCompositeScheduleFeatureName
}

// Creates a new GetCompositeScheduleRequest, containing all required fields. Optional fields may be set afterwards.
func NewGetCompositeScheduleRequest(duration int, evseId int) *GetCompositeScheduleRequest {
	return &GetCompositeScheduleRequest{Duration: duration, EvseID: evseId}
}

// Creates a new GetCompositeScheduleResponse, containing all required fields. Optional fields may be set afterwards.
// The evseId is kept for compatibility and is not sent; set the EVSE of the schedule in CompositeSchedule.EvseID.
func NewGetCompositeScheduleResponse(status GetCompositeScheduleStatus, evseId int) *GetCompositeScheduleResponse {
	return &GetCompositeScheduleResponse{Status: status, EvseID: evseId}
}

func init() {
	_ = types.Validate.RegisterValidation("getCompositeScheduleStatus", isValidGetCompositeScheduleStatus)
}
