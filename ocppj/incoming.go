package ocppj

import (
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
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

var strictIncoming int32

// SetStrictIncomingValidation enables or disables additional checks of incoming messages, which the
// default validation does not perform because devices in the field commonly rely on them being absent:
//
//   - every payload field whose JSON tag has no omitempty option is required to be present (and not null)
//     in an incoming CALL or CALLRESULT. Without this check, a missing integer, number or boolean field
//     reads as zero or false, and a missing string reads as empty;
//   - the message type number must be an integer.
//
// A message failing a check is rejected like any other invalid message (with an occurrence constraint
// violation or a format violation). The checks only run while message validation is enabled.
// Strict incoming validation is disabled by default; the setting applies to all endpoints of the process.
func SetStrictIncomingValidation(enabled bool) {
	var v int32
	if enabled {
		v = 1
	}
	atomic.StoreInt32(&strictIncoming, v)
}

func strictIncomingValidation() bool {
	return isValidationEnabled() && atomic.LoadInt32(&strictIncoming) == 1
}

// missingField returns the path of the first field that the type requires, but that is absent from
// the decoded JSON value raw. It returns an empty string if no required field is missing.
// A field is required if its JSON tag has no omitempty option.
func missingField(raw interface{}, typ reflect.Type, path string) string {
	for typ.Kind() == reflect.Ptr {
		typ = typ.Elem()
	}
	switch typ.Kind() {
	case reflect.Struct:
		obj, ok := raw.(map[string]interface{})
		if !ok {
			// Types with their own JSON form, e.g. date-times; decoding has already checked them
			return ""
		}
		return missingStructField(obj, typ, path)
	case reflect.Slice, reflect.Array:
		arr, ok := raw.([]interface{})
		if !ok {
			return ""
		}
		for i, element := range arr {
			if field := missingField(element, typ.Elem(), fmt.Sprintf("%s[%d]", path, i)); field != "" {
				return field
			}
		}
	}
	return ""
}

func missingStructField(obj map[string]interface{}, typ reflect.Type, path string) string {
	for i := 0; i < typ.NumField(); i++ {
		f := typ.Field(i)
		tag := f.Tag.Get("json")
		if tag == "-" || (f.PkgPath != "" && !f.Anonymous) {
			continue
		}
		parts := strings.Split(tag, ",")
		name := parts[0]
		if name == "" && f.Anonymous {
			embedded := f.Type
			for embedded.Kind() == reflect.Ptr {
				embedded = embedded.Elem()
			}
			if embedded.Kind() == reflect.Struct {
				if field := missingStructField(obj, embedded, path); field != "" {
					return field
				}
			}
			continue
		}
		if name == "" {
			name = f.Name
		}
		omitempty := false
		for _, option := range parts[1:] {
			if option == "omitempty" {
				omitempty = true
			}
		}
		fieldPath := name
		if path != "" {
			fieldPath = path + "." + name
		}
		value, present := lookupJSONKey(obj, name)
		if !present || value == nil {
			if !omitempty {
				return fieldPath
			}
			continue
		}
		if field := missingField(value, f.Type, fieldPath); field != "" {
			return field
		}
	}
	return ""
}

// lookupJSONKey looks up a key the way encoding/json matches object keys to fields:
// an exact match first, then a case-insensitive one.
func lookupJSONKey(obj map[string]interface{}, name string) (interface{}, bool) {
	if value, ok := obj[name]; ok {
		return value, true
	}
	for key, value := range obj {
		if strings.EqualFold(key, name) {
			return value, true
		}
	}
	return nil, false
}
