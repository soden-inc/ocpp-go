package types

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// The ocpp1.6 packages must not rely on validators registered by the ocpp2.0.1 packages:
// this test binary only links ocpp1.6/types, so an unregistered tag would panic here.
func TestCertificateHashDataValidation(t *testing.T) {
	var testTable = []struct {
		data  CertificateHashData
		valid bool
	}{
		{CertificateHashData{HashAlgorithm: SHA256, IssuerNameHash: "hash00", IssuerKeyHash: "hash01", SerialNumber: "serial0"}, true},
		{CertificateHashData{HashAlgorithm: SHA384, IssuerNameHash: "hash00", IssuerKeyHash: "hash01", SerialNumber: "serial0"}, true},
		{CertificateHashData{HashAlgorithm: SHA512, IssuerNameHash: "hash00", IssuerKeyHash: "hash01", SerialNumber: "serial0"}, true},
		{CertificateHashData{HashAlgorithm: "SHA1", IssuerNameHash: "hash00", IssuerKeyHash: "hash01", SerialNumber: "serial0"}, false},
		{CertificateHashData{IssuerNameHash: "hash00", IssuerKeyHash: "hash01", SerialNumber: "serial0"}, false},
	}
	for i, entry := range testTable {
		var err error
		assert.NotPanics(t, func() { err = Validate.Struct(entry.data) }, "entry %d", i)
		if entry.valid {
			assert.NoError(t, err, "entry %d", i)
		} else {
			assert.Error(t, err, "entry %d", i)
		}
	}
}
