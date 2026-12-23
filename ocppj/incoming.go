package ocppj

import (
	"reflect"
	"strconv"
	"sync"
	"unicode/utf8"

	"gopkg.in/go-playground/validator.v9"
)

// LengthViolation describes a string field of an incoming message that is longer than the
// maximum length defined for it, and that was accepted because lenient length validation is enabled.
type LengthViolation struct {
	ClientID  string // The endpoint ID the message belongs to: the charge point ID on a server, the client's own ID on a client
	MessageID string // The unique ID of the message
	Feature   string // The feature (action) of the message
	Field     string // The field namespace, e.g. Call.Payload.ChargePointSerialNumber
	MaxLength int    // The maximum length defined for the field
	Length    int    // The actual length of the value, in characters
}

var incomingSettings = struct {
	sync.RWMutex
	lenientLength          bool
	lengthViolationHandler func(violation LengthViolation)
}{}

// SetLenientLengthValidation enables or disables lenient length validation for incoming messages.
//
// By default, an incoming CALL or CALLRESULT with a string longer than the maximum length defined
// for its field is rejected like any other invalid message. With lenient length validation enabled,
// such a message is accepted if exceeding a maximum string length is its only violation, and the
// value is passed on unchanged. Every accepted violation is logged and, if handler is not nil,
// passed to handler. The handler runs on the goroutine reading the connection and must not block.
//
// Outgoing messages are always validated strictly. The setting applies to all endpoints of the process.
func SetLenientLengthValidation(enabled bool, handler func(violation LengthViolation)) {
	incomingSettings.Lock()
	defer incomingSettings.Unlock()
	incomingSettings.lenientLength = enabled
	incomingSettings.lengthViolationHandler = handler
}

func lenientLengthValidation() (bool, func(violation LengthViolation)) {
	incomingSettings.RLock()
	defer incomingSettings.RUnlock()
	return incomingSettings.lenientLength, incomingSettings.lengthViolationHandler
}

// tolerateLengthViolations removes the string maximum length violations from validationErrors,
// if lenient length validation is enabled, and reports them.
// It returns the violations that remain; the message is valid if none remain.
func tolerateLengthViolations(validationErrors validator.ValidationErrors, clientID, messageID, feature string) validator.ValidationErrors {
	enabled, handler := lenientLengthValidation()
	if !enabled {
		return validationErrors
	}
	var remaining validator.ValidationErrors
	var violations []LengthViolation
	for _, fieldError := range validationErrors {
		value, isString := fieldError.Value().(string)
		maxLength, err := strconv.Atoi(fieldError.Param())
		if fieldError.ActualTag() != "max" || fieldError.Kind() != reflect.String || !isString || err != nil {
			remaining = append(remaining, fieldError)
			continue
		}
		violations = append(violations, LengthViolation{
			ClientID:  clientID,
			MessageID: messageID,
			Feature:   feature,
			Field:     fieldError.Namespace(),
			MaxLength: maxLength,
			Length:    utf8.RuneCountInString(value),
		})
	}
	if len(remaining) > 0 {
		// The message is rejected anyway
		return remaining
	}
	for _, v := range violations {
		log.Infof("accepting over-long value in message [%s] %s from %s: field %s has %d characters, maximum is %d", v.MessageID, v.Feature, v.ClientID, v.Field, v.Length, v.MaxLength)
		if handler != nil {
			handler(v)
		}
	}
	return nil
}
