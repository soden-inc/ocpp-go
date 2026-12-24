package ocpp16_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lorenzodonini/ocpp-go/ocpp1.6/types"
)

func TestDateTimeUnmarshalISO8601(t *testing.T) {
	expected := time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC)
	for _, input := range []string{
		`"2020-01-02T03:04:05Z"`,
		`"2020-01-02T12:04:05+09:00"`,
		`"2020-01-02T12:04:05+0900"`,
		`"2020-01-02T12:04:05+09"`,
		`"2020-01-02T03:04:05"`, // no offset: UTC
		`"2020-01-02t03:04:05z"`,
		`"2020-01-02T03:04:05\u005a"`,
	} {
		var dt types.DateTime
		err := json.Unmarshal([]byte(input), &dt)
		require.NoError(t, err, input)
		assert.True(t, expected.Equal(dt.Time), "%s parsed as %v", input, dt.Time)
	}
	// Fractional seconds
	var dt types.DateTime
	require.NoError(t, json.Unmarshal([]byte(`"2020-01-02T03:04:05.123+0000"`), &dt))
	assert.True(t, expected.Add(123*time.Millisecond).Equal(dt.Time))
	// Not a date-time
	for _, input := range []string{`""`, `"2020-01-02"`, `"2020-01-02 03:04:05"`, `"yesterday"`, `12`} {
		var dt types.DateTime
		assert.Error(t, json.Unmarshal([]byte(input), &dt), input)
	}
}

// A date-time without an offset is read as UTC, independently of the local time zone (run with e.g. TZ=Asia/Tokyo).
func TestDateTimeWithoutOffsetIsUTC(t *testing.T) {
	for input, expected := range map[string]time.Time{
		`"2020-01-02T03:04:05"`:     time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC),
		`"2020-01-02T03:04:05.250"`: time.Date(2020, 1, 2, 3, 4, 5, 250000000, time.UTC),
		`"2020-12-31t23:59:59"`:     time.Date(2020, 12, 31, 23, 59, 59, 0, time.UTC),
	} {
		var dt types.DateTime
		require.NoError(t, json.Unmarshal([]byte(input), &dt), input)
		assert.True(t, expected.Equal(dt.Time), "%s parsed as %v", input, dt.Time)
	}
}

func TestDateTimeUnmarshalNull(t *testing.T) {
	type withDateTime struct {
		Timestamp types.DateTime `json:"timestamp"`
	}
	var v withDateTime
	require.NoError(t, json.Unmarshal([]byte(`{"timestamp":null}`), &v))
	assert.True(t, v.Timestamp.IsZero())
}

func TestDateTimeMarshalOutOfRange(t *testing.T) {
	// Accepted on input, but its UTC representation has year -1
	var dt types.DateTime
	require.NoError(t, json.Unmarshal([]byte(`"0000-01-01T00:00:00+01:00"`), &dt))
	_, err := json.Marshal(&dt)
	assert.Error(t, err)
}

// FuzzDateTime checks that parsing never panics and that a value that is accepted and emitted again is accepted again.
func FuzzDateTime(f *testing.F) {
	for _, s := range []string{`"2020-01-01T00:00:00Z"`, `"2020-01-01T00:00:00.5+09:00"`, `"2020-01-01T00:00:00+0900"`, `null`, `""`, `"\u005a"`, `12`, `"a`, `"0000-01-01T00:00:00+01:00"`} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		var dt types.DateTime
		if err := json.Unmarshal(data, &dt); err != nil {
			return
		}
		out, err := json.Marshal(&dt)
		if err != nil {
			return
		}
		var again types.DateTime
		if err := json.Unmarshal(out, &again); err != nil {
			t.Fatalf("%s accepted, emitted as %s, which is rejected: %v", data, out, err)
		}
		if !again.Truncate(time.Second).Equal(dt.Truncate(time.Second)) {
			t.Fatalf("%s accepted, emitted as %s, which reads as %v", data, out, again.Time)
		}
	})
}

func TestDateTimeFormatConcurrentChange(t *testing.T) {
	t.Skip("DateTimeFormat is an exported package variable: changing it while messages are parsed or emitted is a data race, " +
		"which cannot be prevented without changing the variable into an accessor. Set it once, before starting any endpoint.")
	done := make(chan struct{})
	go func() {
		defer close(done)
		types.DateTimeFormat = time.RFC3339Nano
	}()
	var dt types.DateTime
	_ = json.Unmarshal([]byte(`"2020-01-02T03:04:05Z"`), &dt)
	<-done
	types.DateTimeFormat = time.RFC3339
}
