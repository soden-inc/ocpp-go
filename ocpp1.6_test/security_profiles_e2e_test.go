package ocpp16_test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ocpp16 "github.com/lorenzodonini/ocpp-go/ocpp1.6"
	"github.com/lorenzodonini/ocpp-go/ocpp1.6/core"
	"github.com/lorenzodonini/ocpp-go/ocpp1.6/extendedtriggermessage"
	"github.com/lorenzodonini/ocpp-go/ocpp1.6/security"
	"github.com/lorenzodonini/ocpp-go/ocpp1.6/types"
	"github.com/lorenzodonini/ocpp-go/ws"
)

// The tests in this file run a central system and a charge point over a real local websocket
// and show how the pieces needed for the security profiles of the OCPP 1.6 Security Whitepaper
// are wired together with this library:
//
//   - profile 1 (HTTP Basic auth): the central system checks the Basic auth credentials against
//     the charge point identity in its connection validation handler, and rolls out a new
//     AuthorizationKey with ChangeConfiguration;
//   - profile 3 (TLS with client certificates): the central system binds the verified client
//     certificate to the charge point identity, and renews the charge point certificate with
//     ExtendedTriggerMessage(SignChargePointCertificate) -> SignCertificate -> CertificateSigned.
//
// Both variants exercise BootNotification, SecurityEventNotification, ExtendedTriggerMessage,
// SignCertificate and CertificateSigned.

const securityE2ETimeout = 10 * time.Second

// ---------------------- test PKI ----------------------

type testPKI struct {
	caCert *x509.Certificate
	caKey  *ecdsa.PrivateKey
	caPool *x509.CertPool
	serial int64
	mutex  sync.Mutex
}

func newTestPKI(t *testing.T) *testPKI {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "Test Root CA", Organization: []string{"Test"}},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)
	caCert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	pool := x509.NewCertPool()
	pool.AddCert(caCert)
	return &testPKI{caCert: caCert, caKey: key, caPool: pool, serial: 1}
}

// issue signs a leaf certificate for the given subject and public key with the test CA.
func (pki *testPKI) issue(subject pkix.Name, publicKey interface{}, usage x509.ExtKeyUsage, ips []net.IP) (*x509.Certificate, error) {
	pki.mutex.Lock()
	pki.serial++
	serial := pki.serial
	pki.mutex.Unlock()
	template := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      subject,
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyAgreement,
		ExtKeyUsage:  []x509.ExtKeyUsage{usage},
		IPAddresses:  ips,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, pki.caCert, publicKey, pki.caKey)
	if err != nil {
		return nil, err
	}
	return x509.ParseCertificate(der)
}

// issueKeyPair creates a new key and a certificate signed by the test CA, as a tls.Certificate.
func (pki *testPKI) issueKeyPair(t *testing.T, commonName string, usage x509.ExtKeyUsage, ips []net.IP) tls.Certificate {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	cert, err := pki.issue(pkix.Name{CommonName: commonName, Organization: []string{"Test"}}, &key.PublicKey, usage, ips)
	require.NoError(t, err)
	return tls.Certificate{Certificate: [][]byte{cert.Raw}, PrivateKey: key, Leaf: cert}
}

// writeKeyPair stores a key pair as PEM files, as expected by ws.NewTLSServer.
func writeKeyPair(t *testing.T, dir string, cert tls.Certificate) (string, string) {
	certFile := filepath.Join(dir, "cert.pem")
	keyFile := filepath.Join(dir, "key.pem")
	keyDer, err := x509.MarshalECPrivateKey(cert.PrivateKey.(*ecdsa.PrivateKey))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Certificate[0]}), 0600))
	require.NoError(t, os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDer}), 0600))
	return certFile, keyFile
}

// ---------------------- central system side ----------------------

type securityTestCentralSystem struct {
	core.CentralSystemHandler // only the methods used by the tests are implemented
	t                         *testing.T
	centralSystem             ocpp16.CentralSystem
	pki                       *testPKI
	bootC                     chan string
	securityEventC            chan *security.SecurityEventNotificationRequest
	certificateSignedC        chan *security.CertificateSignedResponse
	issuedC                   chan *x509.Certificate
}

func newSecurityTestCentralSystem(t *testing.T, centralSystem ocpp16.CentralSystem, pki *testPKI) *securityTestCentralSystem {
	handler := &securityTestCentralSystem{
		t:                  t,
		centralSystem:      centralSystem,
		pki:                pki,
		bootC:              make(chan string, 1),
		securityEventC:     make(chan *security.SecurityEventNotificationRequest, 2),
		certificateSignedC: make(chan *security.CertificateSignedResponse, 1),
		issuedC:            make(chan *x509.Certificate, 1),
	}
	centralSystem.SetCoreHandler(handler)
	centralSystem.SetSecurityHandler(handler)
	return handler
}

func (h *securityTestCentralSystem) OnBootNotification(chargePointId string, request *core.BootNotificationRequest) (*core.BootNotificationConfirmation, error) {
	h.bootC <- chargePointId
	return core.NewBootNotificationConfirmation(types.NewDateTime(time.Now()), 60, core.RegistrationStatusAccepted), nil
}

func (h *securityTestCentralSystem) OnSecurityEventNotification(chargePointId string, request *security.SecurityEventNotificationRequest) (*security.SecurityEventNotificationResponse, error) {
	h.securityEventC <- request
	return security.NewSecurityEventNotificationResponse(), nil
}

// OnSignCertificate accepts a CSR only if it is validly self-signed and names the identity of the
// connection it arrived on. The certificate is then issued and sent with a CertificateSigned
// request, after the SignCertificate response has been returned.
func (h *securityTestCentralSystem) OnSignCertificate(chargePointId string, request *security.SignCertificateRequest) (*security.SignCertificateResponse, error) {
	block, _ := pem.Decode([]byte(request.CSR))
	if block == nil || block.Type != "CERTIFICATE REQUEST" {
		return security.NewSignCertificateResponse(types.GenericStatusRejected), nil
	}
	csr, err := x509.ParseCertificateRequest(block.Bytes)
	if err != nil || csr.CheckSignature() != nil || csr.Subject.CommonName != chargePointId {
		return security.NewSignCertificateResponse(types.GenericStatusRejected), nil
	}
	go func() {
		cert, err := h.pki.issue(csr.Subject, csr.PublicKey, x509.ExtKeyUsageClientAuth, nil)
		if !assert.NoError(h.t, err) {
			return
		}
		h.issuedC <- cert
		chain := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw}))
		err = h.centralSystem.CertificateSigned(chargePointId, func(response *security.CertificateSignedResponse, err error) {
			assert.NoError(h.t, err)
			h.certificateSignedC <- response
		}, chain)
		assert.NoError(h.t, err)
	}()
	return security.NewSignCertificateResponse(types.GenericStatusAccepted), nil
}

// ---------------------- charge point side ----------------------

type securityTestChargePoint struct {
	core.ChargePointHandler // only the methods used by the tests are implemented
	t                       *testing.T
	id                      string
	chargePoint             ocpp16.ChargePoint
	caPool                  *x509.CertPool
	mutex                   sync.Mutex
	pendingKey              *ecdsa.PrivateKey
	installed               *tls.Certificate
	authorizationKey        string
	signCertificateC        chan *security.SignCertificateResponse
	installedC              chan tls.Certificate
}

func newSecurityTestChargePoint(t *testing.T, id string, wsClient ws.WsClient, caPool *x509.CertPool) *securityTestChargePoint {
	chargePoint := ocpp16.NewChargePoint(id, nil, wsClient)
	handler := &securityTestChargePoint{
		t:                t,
		id:               id,
		chargePoint:      chargePoint,
		caPool:           caPool,
		signCertificateC: make(chan *security.SignCertificateResponse, 1),
		installedC:       make(chan tls.Certificate, 1),
	}
	chargePoint.SetCoreHandler(handler)
	chargePoint.SetSecurityHandler(handler)
	chargePoint.SetExtendedTriggerMessageHandler(handler)
	return handler
}

func (h *securityTestChargePoint) OnChangeConfiguration(request *core.ChangeConfigurationRequest) (*core.ChangeConfigurationConfirmation, error) {
	if request.Key != "AuthorizationKey" {
		return core.NewChangeConfigurationConfirmation(core.ConfigurationStatusNotSupported), nil
	}
	h.mutex.Lock()
	h.authorizationKey = request.Value
	h.mutex.Unlock()
	return core.NewChangeConfigurationConfirmation(core.ConfigurationStatusAccepted), nil
}

func (h *securityTestChargePoint) OnExtendedTriggerMessage(request *extendedtriggermessage.ExtendedTriggerMessageRequest) (*extendedtriggermessage.ExtendedTriggerMessageResponse, error) {
	if request.RequestedMessage != extendedtriggermessage.ExtendedTriggerMessageTypeSignChargingStationCertificate {
		return extendedtriggermessage.NewExtendedTriggerMessageResponse(extendedtriggermessage.ExtendedTriggerMessageStatusNotImplemented), nil
	}
	// The triggered message is sent after the response to the trigger.
	go h.sendSignCertificate()
	return extendedtriggermessage.NewExtendedTriggerMessageResponse(extendedtriggermessage.ExtendedTriggerMessageStatusAccepted), nil
}

func (h *securityTestChargePoint) sendSignCertificate() {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if !assert.NoError(h.t, err) {
		return
	}
	csrDer, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{
		Subject: pkix.Name{CommonName: h.id, Organization: []string{"Test"}},
	}, key)
	if !assert.NoError(h.t, err) {
		return
	}
	h.mutex.Lock()
	h.pendingKey = key
	h.mutex.Unlock()
	csr := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: csrDer}))
	response, err := h.chargePoint.SignCertificate(csr)
	assert.NoError(h.t, err)
	h.signCertificateC <- response
}

// OnCertificateSigned installs the certificate only if it chains to the trusted CA and belongs to
// the key of the pending CSR.
func (h *securityTestChargePoint) OnCertificateSigned(request *security.CertificateSignedRequest) (*security.CertificateSignedResponse, error) {
	rejected := security.NewCertificateSignedResponse(security.CertificateSignedStatusRejected)
	block, _ := pem.Decode([]byte(request.CertificateChain))
	if block == nil {
		return rejected, nil
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		return rejected, nil
	}
	if _, err = cert.Verify(x509.VerifyOptions{Roots: h.caPool, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}); err != nil {
		return rejected, nil
	}
	h.mutex.Lock()
	defer h.mutex.Unlock()
	publicKey, ok := cert.PublicKey.(*ecdsa.PublicKey)
	if h.pendingKey == nil || !ok || !h.pendingKey.PublicKey.Equal(publicKey) {
		return rejected, nil
	}
	installed := tls.Certificate{Certificate: [][]byte{cert.Raw}, PrivateKey: h.pendingKey, Leaf: cert}
	h.installed = &installed
	h.pendingKey = nil
	h.installedC <- installed
	return security.NewCertificateSignedResponse(security.CertificateSignedStatusAccepted), nil
}

// ---------------------- helpers ----------------------

func getFreeLocalPort(t *testing.T) int {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := listener.Addr().(*net.TCPAddr).Port
	require.NoError(t, listener.Close())
	return port
}

// startCentralSystem starts the central system in the background and returns once it serves
// HTTP requests. Waiting on a request handled by the server also orders the start-up of the
// central system before everything the test does next.
func startCentralSystem(t *testing.T, centralSystem ocpp16.CentralSystem, wsServer *ws.Server, port int, client *http.Client, scheme string) {
	readyC := make(chan struct{})
	var once sync.Once
	wsServer.AddHttpHandler("/ready", func(w http.ResponseWriter, r *http.Request) {
		once.Do(func() { close(readyC) })
		w.WriteHeader(http.StatusOK)
	})
	go centralSystem.Start(port, "/ocpp/{ws}")
	deadline := time.Now().Add(securityE2ETimeout)
	for time.Now().Before(deadline) {
		response, err := client.Get(fmt.Sprintf("%s://127.0.0.1:%d/ready", scheme, port))
		if err == nil {
			_ = response.Body.Close()
			<-readyC
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("central system did not start on port %d", port)
}

// receiveWithin receives a value from channel c, failing the test after securityE2ETimeout.
func receiveWithin(t *testing.T, c interface{}, what string) interface{} {
	t.Helper()
	chosen, value, _ := reflect.Select([]reflect.SelectCase{
		{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(c)},
		{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(time.After(securityE2ETimeout))},
	})
	if chosen != 0 {
		t.Fatalf("timeout waiting for %s", what)
	}
	return value.Interface()
}

// runCertificateSigningFlow runs BootNotification, SecurityEventNotification and the charge point
// certificate renewal triggered by the central system, and returns the certificate installed on
// the charge point.
func runCertificateSigningFlow(t *testing.T, csHandler *securityTestCentralSystem, cpHandler *securityTestChargePoint) tls.Certificate {
	id := cpHandler.id
	bootConf, err := cpHandler.chargePoint.BootNotification("model1", "vendor1")
	require.NoError(t, err)
	assert.Equal(t, core.RegistrationStatusAccepted, bootConf.Status)
	assert.Equal(t, id, receiveWithin(t, csHandler.bootC, "BootNotification").(string))

	_, err = cpHandler.chargePoint.SecurityEventNotification("StartupOfTheDevice", types.NewDateTime(time.Now()), func(request *security.SecurityEventNotificationRequest) {
		request.TechInfo = "test"
	})
	require.NoError(t, err)
	event := receiveWithin(t, csHandler.securityEventC, "SecurityEventNotification").(*security.SecurityEventNotificationRequest)
	assert.Equal(t, "StartupOfTheDevice", event.Type)
	assert.Equal(t, "test", event.TechInfo)

	triggerC := make(chan *extendedtriggermessage.ExtendedTriggerMessageResponse, 1)
	err = csHandler.centralSystem.TriggerMessageExtended(id, func(response *extendedtriggermessage.ExtendedTriggerMessageResponse, err error) {
		assert.NoError(t, err)
		triggerC <- response
	}, extendedtriggermessage.ExtendedTriggerMessageTypeSignChargingStationCertificate)
	require.NoError(t, err)
	triggerResponse := receiveWithin(t, triggerC, "ExtendedTriggerMessage response").(*extendedtriggermessage.ExtendedTriggerMessageResponse)
	require.NotNil(t, triggerResponse)
	assert.Equal(t, extendedtriggermessage.ExtendedTriggerMessageStatusAccepted, triggerResponse.Status)

	signResponse := receiveWithin(t, cpHandler.signCertificateC, "SignCertificate response").(*security.SignCertificateResponse)
	require.NotNil(t, signResponse)
	assert.Equal(t, types.GenericStatusAccepted, signResponse.Status)

	issued := receiveWithin(t, csHandler.issuedC, "issued certificate").(*x509.Certificate)
	signedResponse := receiveWithin(t, csHandler.certificateSignedC, "CertificateSigned response").(*security.CertificateSignedResponse)
	require.NotNil(t, signedResponse)
	assert.Equal(t, security.CertificateSignedStatusAccepted, signedResponse.Status)

	installed := receiveWithin(t, cpHandler.installedC, "installed certificate").(tls.Certificate)
	assert.Equal(t, issued.SerialNumber, installed.Leaf.SerialNumber)
	assert.Equal(t, id, installed.Leaf.Subject.CommonName)
	return installed
}

// ---------------------- profile 1: Basic auth ----------------------

type authorizationKeyStore struct {
	mutex sync.Mutex
	keys  map[string]string
}

func (s *authorizationKeyStore) set(id string, key string) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.keys[id] = key
}

func (s *authorizationKeyStore) check(id string, key string) bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	expected, ok := s.keys[id]
	return ok && expected == key
}

func TestSecurityProfileBasicAuthE2E(t *testing.T) {
	id := "basic-auth-cp"
	initialKey := "0123456789abcdef0123"
	rotatedKey := "fedcba9876543210fedc"
	keys := &authorizationKeyStore{keys: map[string]string{id: initialKey}}
	pki := newTestPKI(t)

	wsServer := ws.NewServer()
	centralSystem := ocpp16.NewCentralSystem(nil, wsServer)
	// Profile 1: the username must be the charge point identity of the connection URL, and the
	// password the AuthorizationKey of that charge point.
	centralSystem.SetNewChargingStationValidationHandler(func(clientId string, r *http.Request) bool {
		username, password, ok := r.BasicAuth()
		return ok && username == clientId && keys.check(clientId, password)
	})
	csHandler := newSecurityTestCentralSystem(t, centralSystem, pki)
	port := getFreeLocalPort(t)
	startCentralSystem(t, centralSystem, wsServer, port, http.DefaultClient, "http")
	defer wsServer.Stop()
	url := fmt.Sprintf("ws://127.0.0.1:%d/ocpp", port) // the charge point appends its identity

	connect := func(username string, password string) (*securityTestChargePoint, error) {
		wsClient := ws.NewClient()
		wsClient.SetBasicAuth(username, password)
		cpHandler := newSecurityTestChargePoint(t, id, wsClient, pki.caPool)
		return cpHandler, cpHandler.chargePoint.Start(url)
	}

	// Wrong password and a username that is not the charge point identity are rejected.
	_, err := connect(id, "wrong-password-00000")
	require.Error(t, err)
	_, err = connect("another-cp", initialKey)
	require.Error(t, err)

	cpHandler, err := connect(id, initialKey)
	require.NoError(t, err)
	runCertificateSigningFlow(t, csHandler, cpHandler)

	// AuthorizationKey rollout: the central system stores the new key once the charge point
	// has accepted it, and the charge point uses it for its next connection.
	configC := make(chan *core.ChangeConfigurationConfirmation, 1)
	err = centralSystem.ChangeConfiguration(id, func(confirmation *core.ChangeConfigurationConfirmation, err error) {
		assert.NoError(t, err)
		if confirmation != nil && confirmation.Status == core.ConfigurationStatusAccepted {
			keys.set(id, rotatedKey)
		}
		configC <- confirmation
	}, "AuthorizationKey", rotatedKey)
	require.NoError(t, err)
	confirmation := receiveWithin(t, configC, "ChangeConfiguration response").(*core.ChangeConfigurationConfirmation)
	require.NotNil(t, confirmation)
	assert.Equal(t, core.ConfigurationStatusAccepted, confirmation.Status)
	cpHandler.mutex.Lock()
	storedKey := cpHandler.authorizationKey
	cpHandler.mutex.Unlock()
	assert.Equal(t, rotatedKey, storedKey)
	cpHandler.chargePoint.Stop()

	_, err = connect(id, initialKey)
	require.Error(t, err)
	cpHandler, err = connect(id, storedKey)
	require.NoError(t, err)
	_, err = cpHandler.chargePoint.SecurityEventNotification("ReconfigurationOfSecurityParameters", types.NewDateTime(time.Now()))
	require.NoError(t, err)
	event := receiveWithin(t, csHandler.securityEventC, "SecurityEventNotification").(*security.SecurityEventNotificationRequest)
	assert.Equal(t, "ReconfigurationOfSecurityParameters", event.Type)
	cpHandler.chargePoint.Stop()
}

// ---------------------- profile 3: TLS with client certificates ----------------------

func TestSecurityProfileClientCertificateE2E(t *testing.T) {
	id := "client-cert-cp"
	pki := newTestPKI(t)
	localhost := []net.IP{net.ParseIP("127.0.0.1")}
	serverCertFile, serverKeyFile := writeKeyPair(t, t.TempDir(), pki.issueKeyPair(t, "localhost", x509.ExtKeyUsageServerAuth, localhost))
	initialCert := pki.issueKeyPair(t, id, x509.ExtKeyUsageClientAuth, nil)
	otherCert := pki.issueKeyPair(t, "another-cp", x509.ExtKeyUsageClientAuth, nil)

	wsServer := ws.NewTLSServer(serverCertFile, serverKeyFile, &tls.Config{
		ClientAuth: tls.RequireAndVerifyClientCert,
		ClientCAs:  pki.caPool,
		MinVersion: tls.VersionTLS12,
	})
	centralSystem := ocpp16.NewCentralSystem(nil, wsServer)
	// Profile 3: the verified client certificate must name the charge point identity of the
	// connection URL.
	centralSystem.SetNewChargingStationValidationHandler(func(clientId string, r *http.Request) bool {
		if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 || len(r.TLS.VerifiedChains[0]) == 0 {
			return false
		}
		return r.TLS.VerifiedChains[0][0].Subject.CommonName == clientId
	})
	// The verified certificate stays available on the connection.
	connectedC := make(chan *x509.Certificate, 2)
	centralSystem.SetNewChargePointHandler(func(chargePoint ocpp16.ChargePointConnection) {
		state := chargePoint.TLSConnectionState()
		if assert.NotNil(t, state) && assert.NotEmpty(t, state.PeerCertificates) {
			connectedC <- state.PeerCertificates[0]
		}
	})
	csHandler := newSecurityTestCentralSystem(t, centralSystem, pki)
	port := getFreeLocalPort(t)
	startCentralSystem(t, centralSystem, wsServer, port, &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{
		RootCAs:      pki.caPool,
		Certificates: []tls.Certificate{initialCert},
		MinVersion:   tls.VersionTLS12,
	}}}, "https")
	defer wsServer.Stop()
	url := fmt.Sprintf("wss://127.0.0.1:%d/ocpp", port) // the charge point appends its identity

	connect := func(cert tls.Certificate) (*securityTestChargePoint, error) {
		wsClient := ws.NewTLSClient(&tls.Config{
			RootCAs:      pki.caPool,
			Certificates: []tls.Certificate{cert},
			MinVersion:   tls.VersionTLS12,
		})
		cpHandler := newSecurityTestChargePoint(t, id, wsClient, pki.caPool)
		return cpHandler, cpHandler.chargePoint.Start(url)
	}

	// A valid certificate issued to another identity is rejected.
	_, err := connect(otherCert)
	require.Error(t, err)

	cpHandler, err := connect(initialCert)
	require.NoError(t, err)
	assert.Equal(t, initialCert.Leaf.SerialNumber, receiveWithin(t, connectedC, "connection").(*x509.Certificate).SerialNumber)
	renewed := runCertificateSigningFlow(t, csHandler, cpHandler)
	cpHandler.chargePoint.Stop()

	// The charge point reconnects with the certificate it received via CertificateSigned.
	cpHandler, err = connect(renewed)
	require.NoError(t, err)
	assert.Equal(t, renewed.Leaf.SerialNumber, receiveWithin(t, connectedC, "reconnection").(*x509.Certificate).SerialNumber)
	_, err = cpHandler.chargePoint.BootNotification("model1", "vendor1")
	require.NoError(t, err)
	assert.Equal(t, id, receiveWithin(t, csHandler.bootC, "BootNotification").(string))
	cpHandler.chargePoint.Stop()
}
