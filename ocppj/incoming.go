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
// if lenient length validation is enabled, and reports them. A violation is only removed if the value
// passes the other validations of its field (e.g. url), which the validator skips after a failed max.
// It returns the violations that remain; the message is valid if none remain.
func tolerateLengthViolations(message interface{}, validationErrors validator.ValidationErrors, clientID, messageID, feature string) validator.ValidationErrors {
	enabled, handler := lenientLengthValidation()
	if !enabled {
		return validationErrors
	}
	var remaining validator.ValidationErrors
	var violations []LengthViolation
	for _, fieldError := range validationErrors {
		value, isString := fieldError.Value().(string)
		maxLength, err := strconv.Atoi(fieldError.Param())
		if fieldError.ActualTag() != "max" || fieldError.Kind() != reflect.String || !isString || err != nil ||
			!validWithoutMaxLength(message, fieldError.StructNamespace(), value) {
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

// validWithoutMaxLength reports whether value passes the validations of the field at the given struct
// namespace of message, except for the maximum length. It returns false if the field cannot be resolved.
func validWithoutMaxLength(message interface{}, structNamespace string, value string) bool {
	tag, ok := validationTag(message, structNamespace)
	if !ok {
		return false
	}
	var rules []string
	for _, rule := range strings.Split(tag, ",") {
		if strings.HasPrefix(rule, "max=") {
			continue
		}
		if strings.Contains(rule, "|") || rule == "dive" || rule == "keys" || rule == "endkeys" {
			// Not a plain list of rules for a single string
			return false
		}
		rules = append(rules, rule)
	}
	if len(rules) == 0 {
		return true
	}
	return Validate.Var(value, strings.Join(rules, ",")) == nil
}

// validationTag returns the validation rules that apply to the string at the given struct namespace of
// message, e.g. Call.Payload.Log.RemoteLocation or Call.Payload.Key[0].
func validationTag(message interface{}, structNamespace string) (string, bool) {
	parts := strings.Split(structNamespace, ".")
	if len(parts) < 2 {
		return "", false
	}
	v := reflect.ValueOf(message)
	for i, part := range parts[1:] {
		name := part
		indices := ""
		if idx := strings.Index(part, "["); idx >= 0 {
			name, indices = part[:idx], part[idx:]
		}
		v = indirect(v)
		if v.Kind() != reflect.Struct {
			return "", false
		}
		f, ok := v.Type().FieldByName(name)
		if !ok {
			return "", false
		}
		tag := f.Tag.Get("validate")
		if i == len(parts)-2 {
			switch {
			case indices == "":
				return tag, true
			case strings.Count(indices, "[") == 1:
				// An element of a slice: the rules after dive apply
				const dive = "dive,"
				idx := strings.Index(tag, dive)
				if idx < 0 {
					return "", false
				}
				return tag[idx+len(dive):], true
			default:
				return "", false
			}
		}
		v = v.FieldByIndex(f.Index)
		for indices != "" {
			end := strings.Index(indices, "]")
			if end < 0 {
				return "", false
			}
			n, err := strconv.Atoi(indices[1:end])
			v = indirect(v)
			if err != nil || (v.Kind() != reflect.Slice && v.Kind() != reflect.Array) || n < 0 || n >= v.Len() {
				return "", false
			}
			v = v.Index(n)
			indices = indices[end+1:]
		}
	}
	return "", false
}

func indirect(v reflect.Value) reflect.Value {
	for v.IsValid() && (v.Kind() == reflect.Ptr || v.Kind() == reflect.Interface) && !v.IsNil() {
		v = v.Elem()
	}
	return v
}

var strictIncoming int32

// SetStrictIncomingValidation enables or disables additional checks of incoming messages, which the
// default validation does not perform because devices in the field commonly rely on them being absent.
//
// By default, a required string field of an OCPP 1.6 message must be present (and not null) in an
// incoming CALL or CALLRESULT, although it may be empty. With strict incoming validation enabled:
//
//   - every field of an OCPP 1.6 payload whose JSON tag has no omitempty option is required to be present
//     (and not null) in an incoming CALL or CALLRESULT. Without this check, a missing integer, number or
//     boolean field reads as zero or false. The check has been verified against the OCPP 1.6 JSON schemas;
//     payloads of other versions, such as OCPP 2.0.1, and of custom profiles are not checked;
//   - the message type number must be an integer (for every OCPP version).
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

// ocpp16Package is the import path prefix of the OCPP 1.6 message types. For these types, a field without
// the omitempty option in its JSON tag is exactly a field that the OCPP 1.6 JSON schemas list as required.
const ocpp16Package = "github.com/lorenzodonini/ocpp-go/ocpp1.6/"

// presenceCheck selects the missing fields that missingField reports.
type presenceCheck int

const (
	// requiredStrings reports missing string fields of OCPP 1.6 message types. Such a field must be
	// present, although it may be empty.
	requiredStrings presenceCheck = iota
	// requiredFields reports every missing field whose JSON tag has no omitempty option.
	requiredFields
)

// missingField returns the namespace (e.g. Call.Payload.IdTag) of the first field that the type requires,
// but that is absent from the decoded JSON value raw, or null. It returns an empty string if no such field is missing.
func missingField(raw interface{}, typ reflect.Type, path string, check presenceCheck) string {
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
		return missingStructField(obj, typ, path, check)
	case reflect.Slice, reflect.Array:
		arr, ok := raw.([]interface{})
		if !ok {
			return ""
		}
		for i, element := range arr {
			if field := missingField(element, typ.Elem(), fmt.Sprintf("%s[%d]", path, i), check); field != "" {
				return field
			}
		}
	}
	return ""
}

func missingStructField(obj map[string]interface{}, typ reflect.Type, path string, check presenceCheck) string {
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
				if field := missingStructField(obj, embedded, path, check); field != "" {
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
		fieldPath := path + "." + f.Name
		value, present := lookupJSONKey(obj, name)
		if !present || value == nil {
			if !omitempty && isRequired(f, typ, check) {
				return fieldPath
			}
			continue
		}
		if field := missingField(value, f.Type, fieldPath, check); field != "" {
			return field
		}
	}
	return ""
}

// isRequired reports whether the field f of the struct type parent, whose JSON tag has no omitempty option,
// must be present. Only fields of OCPP 1.6 message types are required: other message types, such as the
// OCPP 2.0.1 ones, do not mark their optional fields consistently with omitempty.
func isRequired(f reflect.StructField, parent reflect.Type, check presenceCheck) bool {
	if !strings.HasPrefix(parent.PkgPath(), ocpp16Package) {
		return false
	}
	return check == requiredFields || f.Type.Kind() == reflect.String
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
