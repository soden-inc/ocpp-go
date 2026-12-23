package types

import "encoding/json"

// CustomData is the customData property that OCPP 2.0.1 allows on messages to carry vendor-specific
// extensions.
//
// VendorID identifies the extension. Properties holds all other properties of the object as raw JSON,
// so that they are preserved when a message is decoded and encoded again. A "vendorId" entry in
// Properties is ignored when encoding. The content is not validated.
type CustomData struct {
	VendorID   string                     `json:"vendorId"`
	Properties map[string]json.RawMessage `json:"-"`
}

// NewCustomData creates a CustomData object for the given vendor. Vendor-specific properties may be added
// to Properties afterwards.
func NewCustomData(vendorID string) *CustomData {
	return &CustomData{VendorID: vendorID}
}

func (c CustomData) MarshalJSON() ([]byte, error) {
	m := make(map[string]json.RawMessage, len(c.Properties)+1)
	for k, v := range c.Properties {
		m[k] = v
	}
	vendorID, err := json.Marshal(c.VendorID)
	if err != nil {
		return nil, err
	}
	m["vendorId"] = vendorID
	return json.Marshal(m)
}

// UnmarshalJSON reads a customData object. A value that is not an object, or a vendorId that is not a
// string, does not make decoding of the enclosing message fail: such a value is ignored, respectively
// kept in Properties.
func (c *CustomData) UnmarshalJSON(data []byte) error {
	*c = CustomData{}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(data, &m); err != nil {
		return nil
	}
	if v, ok := m["vendorId"]; ok {
		if err := json.Unmarshal(v, &c.VendorID); err == nil {
			delete(m, "vendorId")
		}
	}
	if len(m) > 0 {
		c.Properties = m
	}
	return nil
}
