package types

import (
	"encoding/json"
	"errors"
	"strings"
	"time"
)

// ISO8601 time format, assuming Zulu timestamp.
const ISO8601 = "2006-01-02T15:04:05Z"

// DateTimeFormat to be used for all OCPP messages.
//
// The default dateTime format is RFC3339.
// Change this if another format is desired. Set it once, before starting any endpoint: changing it
// while messages are parsed or emitted is a data race.
var DateTimeFormat = time.RFC3339

// DateTime wraps a time.Time struct, allowing for improved dateTime JSON compatibility.
type DateTime struct {
	time.Time
}

// Creates a new DateTime struct, embedding a time.Time struct.
func NewDateTime(time time.Time) *DateTime {
	return &DateTime{Time: time}
}

// Layouts of ISO 8601 date-times accepted in addition to DateTimeFormat when parsing.
// Fractional seconds are accepted by all of them.
var lenientDateTimeLayouts = []string{
	time.RFC3339,               // 2006-01-02T15:04:05Z or with a +07:00 offset
	"2006-01-02T15:04:05Z0700", // offset without colon
	"2006-01-02T15:04:05Z07",   // offset in hours
	"2006-01-02T15:04:05",      // no offset: UTC is assumed
}

func parseDateTime(value string) (time.Time, error) {
	t, err := time.Parse(DateTimeFormat, value)
	if err == nil {
		return t, nil
	}
	// ISO 8601 also allows lower case designators
	normalized := strings.ToUpper(value)
	for _, layout := range lenientDateTimeLayouts {
		if t, err2 := time.ParseInLocation(layout, normalized, time.UTC); err2 == nil {
			return t, nil
		}
	}
	return time.Time{}, err
}

// UnmarshalJSON parses a JSON string with a date-time in DateTimeFormat or, failing that, in one of the
// common ISO 8601 forms: an offset with or without a colon, an offset in hours, lower case designators
// and fractional seconds. A date-time without an offset (e.g. 2020-01-02T03:04:05) is read as UTC,
// not as local time. As for any other value, the resulting time is set to the local time zone.
// A JSON null leaves the DateTime unchanged.
func (dt *DateTime) UnmarshalJSON(input []byte) error {
	// A null value leaves the DateTime unchanged
	if string(input) == "null" {
		return nil
	}
	if DateTimeFormat == "" {
		var defaultTime time.Time
		err := json.Unmarshal(input, &defaultTime)
		if err != nil {
			return err
		}
		dt.Time = defaultTime.Local()
	} else {
		var strInput string
		if err := json.Unmarshal(input, &strInput); err != nil {
			return err
		}
		newTime, err := parseDateTime(strInput)
		if err != nil {
			return err
		}
		dt.Time = newTime.Local()
	}
	return nil
}

func (dt *DateTime) MarshalJSON() ([]byte, error) {
	if DateTimeFormat == "" {
		return json.Marshal(dt.Time)
	}
	// Same limit as time.Time: other years cannot be represented as an ISO 8601 date-time
	if y := dt.UTC().Year(); y < 0 || y > 9999 {
		return nil, errors.New("DateTime.MarshalJSON: year outside of range [0,9999]")
	}
	timeStr := dt.FormatTimestamp()
	return json.Marshal(timeStr)
}

// Formats the UTC timestamp using the DateTimeFormat setting.
// This function is used during JSON marshaling as well.
func (dt *DateTime) FormatTimestamp() string {
	return dt.UTC().Format(DateTimeFormat)
}

func FormatTimestamp(t time.Time) string {
	return t.UTC().Format(DateTimeFormat)
}

// DateTime Validation

func DateTimeIsNull(dateTime *DateTime) bool {
	return dateTime != nil && dateTime.IsZero()
}
