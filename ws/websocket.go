// The package is a wrapper around gorilla websockets,
// aimed at simplifying the creation and usage of a websocket client/server.
//
// Check the Client and Server structure to get started.
package ws

import (
	"context"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"path"
	"runtime/debug"
	"sync"
	"time"

	"github.com/gorilla/mux"
	"github.com/gorilla/websocket"
	"github.com/lorenzodonini/ocpp-go/logging"
)

const (
	// Time allowed to write a message to the peer.
	defaultWriteWait = 10 * time.Second
	// Default upper bound for a single incoming message on the server side.
	// OCPP frames are small JSON documents; without a limit gorilla/websocket
	// buffers a frame of any size, so one client can exhaust process memory.
	defaultServerMaxMessageSize = 1 << 20
	// Time allowed to read the next pong message from the peer.
	defaultPongWait = 60 * time.Second
	// Time allowed to wait for a ping on the server, before closing a connection due to inactivity.
	defaultPingWait = defaultPongWait
	// Send pings to peer with this period. Must be less than pongWait.
	defaultPingPeriod = (defaultPongWait * 9) / 10
	// Time allowed for the initial handshake to complete.
	defaultHandshakeTimeout = 30 * time.Second
	// The base delay to be used for automatic reconnection. Will double for every attempt up to maxReconnectionDelay.
	defaultReconnectBackoff = 5 * time.Second
	// Default maximum reconnection delay for websockets
	defaultReconnectMaxBackoff = 2 * time.Minute
)

// The internal verbose logger
var log logging.Logger

// Sets a custom Logger implementation, allowing the package to log events.
// By default, a VoidLogger is used, so no logs will be sent to any output.
//
// The function panics, if a nil logger is passed.
func SetLogger(logger logging.Logger) {
	if logger == nil {
		panic("cannot set a nil logger")
	}
	log = logger
}

// Config contains optional configuration parameters for a websocket server.
// Setting the parameter allows to define custom timeout intervals for websocket network operations.
//
// To set a custom configuration, refer to the server's SetTimeoutConfig method.
// If no configuration is passed, a default configuration is generated via the NewServerTimeoutConfig function.
type ServerTimeoutConfig struct {
	WriteWait time.Duration
	PingWait  time.Duration
	// MaxMessageSize is the maximum size in bytes of a message read from a client.
	// A larger message closes the connection. Zero or a negative value disables the limit.
	MaxMessageSize int64
	// HandshakeTimeout is the time a client may take to send the headers of its HTTP
	// upgrade request (http.Server.ReadHeaderTimeout). It bounds how long a connection
	// that never completes its request is held open; established websocket connections
	// are not affected. Zero or a negative value disables the limit.
	HandshakeTimeout time.Duration
}

// NewServerTimeoutConfig creates a default timeout configuration for a websocket endpoint.
//
// You may change fields arbitrarily and pass the struct to a SetTimeoutConfig method.
func NewServerTimeoutConfig() ServerTimeoutConfig {
	return ServerTimeoutConfig{
		WriteWait:        defaultWriteWait,
		PingWait:         defaultPingWait,
		MaxMessageSize:   defaultServerMaxMessageSize,
		HandshakeTimeout: defaultHandshakeTimeout,
	}
}

// Config contains optional configuration parameters for a websocket client.
// Setting the parameter allows to define custom timeout intervals for websocket network operations.
//
// To set a custom configuration, refer to the client's SetTimeoutConfig method.
// If no configuration is passed, a default configuration is generated via the NewClientTimeoutConfig function.
type ClientTimeoutConfig struct {
	WriteWait        time.Duration
	HandshakeTimeout time.Duration
	PongWait         time.Duration
	// PingPeriod is the interval of the pings sent to the server. Zero or a
	// negative value disables pings.
	PingPeriod          time.Duration
	ReconnectBackoff    time.Duration
	ReconnectMaxBackoff time.Duration
}

// NewClientTimeoutConfig creates a default timeout configuration for a websocket endpoint.
//
// You may change fields arbitrarily and pass the struct to a SetTimeoutConfig method.
func NewClientTimeoutConfig() ClientTimeoutConfig {
	return ClientTimeoutConfig{
		WriteWait:           defaultWriteWait,
		HandshakeTimeout:    defaultHandshakeTimeout,
		PongWait:            defaultPongWait,
		PingPeriod:          defaultPingPeriod,
		ReconnectBackoff:    defaultReconnectBackoff,
		ReconnectMaxBackoff: defaultReconnectMaxBackoff,
	}
}

// Channel represents a bi-directional communication channel, which provides at least a unique ID.
type Channel interface {
	ID() string
	RemoteAddr() net.Addr
	TLSConnectionState() *tls.ConnectionState
}

// WebSocket is a wrapper for a single websocket channel.
// The connection itself is provided by the gorilla websocket package.
//
// Don't use a websocket directly, but refer to WsServer and WsClient.
type WebSocket struct {
	connection         *websocket.Conn
	id                 string
	outQueue           chan []byte
	closeC             chan websocket.CloseError // used to gracefully close a websocket connection.
	forceCloseC        chan error                // used by the readPump to notify a forcefully closed connection to the writePump.
	pingMessage        chan []byte
	tlsConnectionState *tls.ConnectionState
	// sendMutex guards sends on outQueue/closeC against a concurrent channel
	// close in cleanupConnection, so a late Write/StopConnection can never
	// panic on a closed channel.
	sendMutex sync.Mutex
	// closed is set (under sendMutex) once the connection's channels have
	// been closed.
	closed bool
	// Server side only. ready is closed once it is decided whether the
	// connection is announced and, if so, once the new-client handler for it
	// has returned. handlerMutex is held while the message handler runs; ended
	// is set under it when the connection is reported as disconnected, after
	// which no message is delivered any more.
	ready        chan struct{}
	handlerMutex sync.Mutex
	ended        bool
	// Guarded by the server's connMutex: announced is set when the
	// new-client handler is about to be called. Before that, superseded is
	// set when a newer connection with the same id replaced this one, and
	// abandoned when the connection closed or the server stopped; wakeC is
	// closed (once, see wakeLocked) on either, to end the wait for the
	// predecessor. disconnectClaimed is set when somebody took over running
	// the disconnected handler, which closes disconnected when it is done.
	// predecessor is the connection whose disconnected handler must complete
	// before this one is announced.
	predecessor       *WebSocket
	announced         bool
	superseded        bool
	abandoned         bool
	woken             bool
	wakeC             chan struct{}
	disconnectClaimed bool
	disconnected      chan struct{}
}

// Retrieves the unique Identifier of the websocket (typically, the URL suffix).
func (websocket *WebSocket) ID() string {
	return websocket.id
}

// Returns the address of the remote peer.
func (websocket *WebSocket) RemoteAddr() net.Addr {
	return websocket.connection.RemoteAddr()
}

// Returns the TLS connection state of the connection, if any.
func (websocket *WebSocket) TLSConnectionState() *tls.ConnectionState {
	return websocket.tlsConnectionState
}

// ConnectionError is a websocket
type HttpConnectionError struct {
	Message    string
	HttpStatus string
	HttpCode   int
	Details    string
}

func (e HttpConnectionError) Error() string {
	return fmt.Sprintf("%v, http status: %v", e.Message, e.HttpStatus)
}

// ---------------------- SERVER ----------------------

type CheckClientHandler func(id string, r *http.Request) bool

// WsServer defines a websocket server, which passively listens for incoming connections on ws or wss protocol.
// The offered API are of asynchronous nature, and each incoming connection/message is handled using callbacks.
//
// To create a new ws server, use:
//
//	server := NewServer()
//
// If you need a TLS ws server instead, use:
//
//	server := NewTLSServer("cert.pem", "privateKey.pem")
//
// To support client basic authentication, use:
//
//	server.SetBasicAuthHandler(func (user, pass) bool {
//		ok := authenticate(user, pass) // ... check for user and pass correctness
//		return ok
//	})
//
// To specify supported sub-protocols, use:
//
//	server.AddSupportedSubprotocol("ocpp1.6")
//
// If you need to set a specific timeout configuration, refer to the SetTimeoutConfig method.
//
// Using Start and Stop you can respectively start and stop listening for incoming client websocket connections.
//
// To be notified of new and terminated connections,
// refer to SetNewClientHandler and SetDisconnectedClientHandler functions.
//
// To receive incoming messages, you will need to set your own handler using SetMessageHandler.
// To write data on the open socket, simply call the Write function.
//
// # Callback ordering
//
// The server calls the new-client, message and disconnected handlers with
// these guarantees:
//
//  1. The new-client handler of a connection returns before any message of
//     that connection is passed to the message handler.
//  2. Messages of one connection are handled one at a time, in the order they
//     were received.
//  3. The disconnected handler of a connection runs once, after its
//     new-client handler and any running message handler of it returned. No
//     message of the connection is handled afterwards.
//  4. When a new connection arrives for an id that is still connected (or
//     whose disconnected handler is still running), the disconnected handler
//     of the old connection returns before the new-client handler of the new
//     one is called. This holds within one run of the server, not across
//     Stop and Start.
//  5. A connection that is replaced by a newer one with the same id while it
//     still waits for its predecessor is closed without being announced:
//     neither its new-client handler nor its disconnected handler runs. The
//     same holds for a connection still waiting when the server stops. So at
//     most one connection per id waits.
//
// These guarantees have a cost that handlers must account for:
//
//   - The read pump of a connection starts only once its new-client handler
//     returned. The new-client handler must therefore not wait for messages
//     of its own connection (for example, for the reply to a request it sent):
//     they are not read until it returns.
//   - A new connection with the same id is not read from, and is not answered
//     to pings, until the disconnected handler of its predecessor returned. A
//     slow disconnected handler delays the next connection of that id; one
//     that never returns (or a message handler that never returns) keeps the
//     id from being served at all.
//
// Keep all three handlers short and bounded (for example, with a deadline on
// database calls), and move slow work to a queue of the application.
//
// A panic in the message handler or the disconnected handler is recovered and
// reported on Errors(); after a panic in the message handler, the connection
// whose message was handled is closed.
type WsServer interface {
	// Starts and runs the websocket server on a specific port and URL.
	// After start, incoming connections and messages are handled automatically, so no explicit read operation is required.
	//
	// The functions blocks forever, hence it is suggested to invoke it in a goroutine, if the caller thread needs to perform other work, e.g.:
	//	go server.Start(8887, "/ws/{id}")
	//	doStuffOnMainThread()
	//	...
	//
	// To stop a running server, call the Stop function.
	Start(port int, listenPath string)
	// Shuts down a running websocket server.
	// All open channels will be forcefully closed, and the previously called Start function will return.
	Stop()
	// Closes a specific websocket connection.
	StopConnection(id string, closeError websocket.CloseError) error
	// Errors returns a channel for error messages. If it doesn't exist it es created.
	// The channel is closed by the server when stopped.
	//
	// Errors are reported without blocking: if the channel's buffer is full, the error is
	// dropped (it is still logged), so a slow or absent reader never stalls a connection.
	Errors() <-chan error
	// Sets a callback function for all incoming messages.
	// The callbacks accept a Channel and the received data.
	// It is up to the callback receiver, to check the identifier of the channel, to determine the source of the message.
	//
	// See "Callback ordering" in the WsServer documentation.
	SetMessageHandler(handler func(ws Channel, data []byte) error)
	// Sets a callback function for all new incoming client connections.
	// It is recommended to store a reference to the Channel in the received entity, so that the Channel may be recognized later on.
	//
	// Messages of the connection are read only after the handler returned, so
	// it must not wait for them. See "Callback ordering" in the WsServer
	// documentation.
	SetNewClientHandler(handler func(ws Channel))
	// Sets a callback function for all client disconnection events.
	// Once a client is disconnected, it is not possible to read/write on the respective Channel any longer.
	//
	// The next connection with the same id is announced only after the
	// handler returned, so keep it short. See "Callback ordering" in the
	// WsServer documentation.
	SetDisconnectedClientHandler(handler func(ws Channel))
	// Set custom timeout configuration parameters. If not passed, a default ServerTimeoutConfig struct will be used.
	//
	// This function must be called before starting the server, otherwise it may lead to unexpected behavior.
	SetTimeoutConfig(config ServerTimeoutConfig)
	// Sends a message on a specific Channel, identifier by the webSocketId parameter.
	// If the passed ID is invalid, an error is returned.
	//
	// The data is queued and will be sent asynchronously in the background.
	Write(webSocketId string, data []byte) error
	// Adds support for a specified subprotocol.
	// This is recommended in order to communicate the capabilities to the client during the handshake.
	// If left empty, any subprotocol will be accepted.
	//
	// Duplicates will be removed automatically.
	AddSupportedSubprotocol(subProto string)
	// SetBasicAuthHandler enables HTTP Basic Authentication and requires clients to pass credentials.
	// The handler function is called whenever a new client attempts to connect, to check for credentials correctness.
	// The handler must return true if the credentials were correct, false otherwise.
	SetBasicAuthHandler(handler func(username string, password string) bool)
	// SetCheckOriginHandler sets a handler for incoming websocket connections, allowing to perform
	// custom cross-origin checks.
	//
	// By default, if the Origin header is present in the request, and the Origin host is not equal
	// to the Host request header, the websocket handshake fails.
	SetCheckOriginHandler(handler func(r *http.Request) bool)
	// SetCheckClientHandler sets a handler for validate incoming websocket connections, allowing to perform
	// custom client connection checks.
	SetCheckClientHandler(handler func(id string, r *http.Request) bool)
	// Addr gives the address on which the server is listening, useful if, for
	// example, the port is system-defined (set to 0).
	Addr() *net.TCPAddr
}

// Default implementation of a Websocket server.
//
// Use the NewServer or NewTLSServer functions to create a new server.
type Server struct {
	connections         map[string]*WebSocket
	httpServer          *http.Server
	messageHandler      func(ws Channel, data []byte) error
	checkClientHandler  func(id string, r *http.Request) bool
	newClientHandler    func(ws Channel)
	disconnectedHandler func(ws Channel)
	basicAuthHandler    func(username string, password string) bool
	tlsCertificatePath  string
	tlsCertificateKey   string
	timeoutConfig       ServerTimeoutConfig
	upgrader            websocket.Upgrader
	errC                chan error
	errMutex            sync.Mutex
	connMutex           sync.RWMutex
	addr                *net.TCPAddr
	httpHandler         *mux.Router
	// stopped is set by Stop, so that a handshake still in progress cannot
	// register a connection that would outlive it. Guarded by connMutex.
	stopped bool
	// httpServerStarted records that Start configured httpServer (whether or
	// not its listen succeeded); httpServerStopped that Stop then shut it
	// down, so the next Start needs a fresh one (an http.Server cannot be
	// started again after Shutdown). Guarded by connMutex.
	httpServerStarted bool
	httpServerStopped bool
	// wsPaths holds the listen paths already routed to the websocket handler,
	// so that a restart does not add the same route again. Guarded by
	// connMutex.
	wsPaths map[string]bool
}

// Creates a new simple websocket server (the websockets are not secured).
func NewServer() *Server {
	router := mux.NewRouter()
	return &Server{
		httpServer:    &http.Server{},
		timeoutConfig: NewServerTimeoutConfig(),
		upgrader:      websocket.Upgrader{Subprotocols: []string{}},
		httpHandler:   router,
	}
}

// NewTLSServer creates a new secure websocket server. All created websocket channels will use TLS.
//
// You need to pass a filepath to the server TLS certificate and key.
//
// It is recommended to pass a valid TLSConfig for the server to use.
// For example to require client certificate verification:
//
//	tlsConfig := &tls.Config{
//		ClientAuth: tls.RequireAndVerifyClientCert,
//		ClientCAs: clientCAs,
//	}
//
// If no tlsConfig parameter is passed, the server will by default
// not perform any client certificate verification.
func NewTLSServer(certificatePath string, certificateKey string, tlsConfig *tls.Config) *Server {
	router := mux.NewRouter()
	return &Server{
		tlsCertificatePath: certificatePath,
		tlsCertificateKey:  certificateKey,
		httpServer: &http.Server{
			TLSConfig: tlsConfig,
		},
		timeoutConfig: NewServerTimeoutConfig(),
		upgrader:      websocket.Upgrader{Subprotocols: []string{}},
		httpHandler:   router,
	}
}

func (server *Server) SetMessageHandler(handler func(ws Channel, data []byte) error) {
	server.messageHandler = handler
}

func (server *Server) SetCheckClientHandler(handler func(id string, r *http.Request) bool) {
	server.checkClientHandler = handler
}

func (server *Server) SetNewClientHandler(handler func(ws Channel)) {
	server.newClientHandler = handler
}

func (server *Server) SetDisconnectedClientHandler(handler func(ws Channel)) {
	server.disconnectedHandler = handler
}

func (server *Server) SetTimeoutConfig(config ServerTimeoutConfig) {
	server.timeoutConfig = config
}

func (server *Server) AddSupportedSubprotocol(subProto string) {
	for _, sub := range server.upgrader.Subprotocols {
		if sub == subProto {
			// Don't add duplicates
			return
		}
	}
	server.upgrader.Subprotocols = append(server.upgrader.Subprotocols, subProto)
}

func (server *Server) SetBasicAuthHandler(handler func(username string, password string) bool) {
	server.basicAuthHandler = handler
}

func (server *Server) SetCheckOriginHandler(handler func(r *http.Request) bool) {
	server.upgrader.CheckOrigin = handler
}

// Capacity of the channel returned by Errors.
const errorChannelSize = 32

// error reports err on the error channel, if one was requested. The send never
// blocks: it is made from connection pumps and HTTP handlers, which must keep
// running when nobody reads the channel. errMutex orders the send against the
// close in Stop.
func (server *Server) error(err error) {
	log.Error(err)
	server.errMutex.Lock()
	defer server.errMutex.Unlock()
	if server.errC != nil {
		select {
		case server.errC <- err:
		default:
		}
	}
}

func (server *Server) Errors() <-chan error {
	server.errMutex.Lock()
	defer server.errMutex.Unlock()
	if server.errC == nil {
		server.errC = make(chan error, errorChannelSize)
	}
	return server.errC
}

func (server *Server) Addr() *net.TCPAddr {
	server.connMutex.RLock()
	defer server.connMutex.RUnlock()
	return server.addr
}

func (server *Server) AddHttpHandler(listenPath string, handler func(w http.ResponseWriter, r *http.Request)) {
	server.httpHandler.HandleFunc(listenPath, handler)
}

func (server *Server) Start(port int, listenPath string) {

	server.connMutex.Lock()
	if server.httpServer == nil || server.httpServerStopped {
		// A previous Start/Stop cycle shut the old http.Server down for good.
		var tlsConfig *tls.Config
		if server.httpServer != nil {
			tlsConfig = server.httpServer.TLSConfig
		}
		server.httpServer = &http.Server{TLSConfig: tlsConfig}
		server.httpServerStarted = false
		server.httpServerStopped = false
	}
	addr := fmt.Sprintf(":%v", port)
	// The http.Server is configured once, completely and before any listen,
	// so that a Start that fails to listen, a retried Start or a concurrent
	// Start all serve with the same configuration and the shutdown hook. A
	// further Start while the server runs only fails to listen below; it must
	// not reconfigure the running http.Server or drop its connections.
	if !server.httpServerStarted {
		server.connections = make(map[string]*WebSocket)
		server.stopped = false
		httpServer := server.httpServer
		httpServer.Addr = addr
		if server.timeoutConfig.HandshakeTimeout > 0 {
			httpServer.ReadHeaderTimeout = server.timeoutConfig.HandshakeTimeout
		} else {
			httpServer.ReadHeaderTimeout = 0
		}
		if server.wsPaths == nil {
			server.wsPaths = map[string]bool{}
		}
		if !server.wsPaths[listenPath] {
			server.wsPaths[listenPath] = true
			server.AddHttpHandler(listenPath, func(w http.ResponseWriter, r *http.Request) {
				server.wsHandler(w, r)
			})
		}
		httpServer.Handler = server.httpHandler
		httpServer.RegisterOnShutdown(server.stopConnections)
		server.httpServerStarted = true
	}
	httpServer := server.httpServer
	server.connMutex.Unlock()

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		server.error(fmt.Errorf("failed to listen: %w", err))
		return
	}

	server.connMutex.Lock()
	server.addr = ln.Addr().(*net.TCPAddr)
	server.connMutex.Unlock()

	defer ln.Close()

	log.Infof("listening on tcp network %v", addr)
	if server.tlsCertificatePath != "" && server.tlsCertificateKey != "" {
		err = httpServer.ServeTLS(ln, server.tlsCertificatePath, server.tlsCertificateKey)
	} else {
		err = httpServer.Serve(ln)
	}

	if err != http.ErrServerClosed {
		server.error(fmt.Errorf("failed to listen: %w", err))
	}
}

func (server *Server) Stop() {
	log.Info("stopping websocket server")
	server.connMutex.Lock()
	server.stopped = true
	// Connections still waiting for a predecessor are not announced any more.
	for _, ws := range server.connections {
		if !ws.announced {
			ws.abandoned = true
			ws.wakeLocked()
		}
	}
	if server.httpServerStarted {
		server.httpServerStopped = true
	}
	httpServer := server.httpServer
	server.connMutex.Unlock()
	err := httpServer.Shutdown(context.TODO())
	if err != nil {
		server.error(fmt.Errorf("shutdown failed: %w", err))
	}

	server.errMutex.Lock()
	if server.errC != nil {
		close(server.errC)
		server.errC = nil
	}
	server.errMutex.Unlock()
}

func (server *Server) StopConnection(id string, closeError websocket.CloseError) error {
	server.connMutex.RLock()
	ws, ok := server.connections[id]
	server.connMutex.RUnlock()

	if !ok {
		return fmt.Errorf("couldn't stop websocket connection. No connection with id %s is open", id)
	}
	log.Debugf("sending stop signal for websocket %s", ws.ID())
	ws.sendMutex.Lock()
	defer ws.sendMutex.Unlock()
	if ws.closed {
		return fmt.Errorf("couldn't stop websocket connection. Socket with id %s is already closed", id)
	}
	select {
	case ws.closeC <- closeError:
		return nil
	default:
		return fmt.Errorf("couldn't stop websocket connection. Close already signaled for socket with id %s", id)
	}
}

func (server *Server) stopConnections() {
	server.connMutex.RLock()
	conns := make([]*WebSocket, 0, len(server.connections))
	for _, conn := range server.connections {
		conns = append(conns, conn)
	}
	server.connMutex.RUnlock()
	for _, ws := range conns {
		ws.sendMutex.Lock()
		if !ws.closed {
			select {
			case ws.closeC <- websocket.CloseError{Code: websocket.CloseNormalClosure, Text: ""}:
			default:
			}
		}
		ws.sendMutex.Unlock()
	}
}

// Write queues data for the given connection without ever blocking the whole
// server: the previous implementation held the global connMutex while doing a
// blocking send on a 1-slot channel, so a single stalled connection could
// freeze every other connection (2026-07-28 outage, amplification factor).
// The send is non-blocking; a full queue means the connection is stalled or
// dead, and the error propagates to the caller like any other write failure.
func (server *Server) Write(webSocketId string, data []byte) error {
	server.connMutex.RLock()
	ws, ok := server.connections[webSocketId]
	server.connMutex.RUnlock()
	if !ok {
		return fmt.Errorf("couldn't write to websocket. No socket with id %v is open", webSocketId)
	}
	log.Debugf("queuing data for websocket %s", webSocketId)
	ws.sendMutex.Lock()
	defer ws.sendMutex.Unlock()
	if ws.closed {
		return fmt.Errorf("couldn't write to websocket. Socket with id %v is closed", webSocketId)
	}
	select {
	case ws.outQueue <- data:
		return nil
	default:
		return fmt.Errorf("couldn't write to websocket. Output queue for socket with id %v is full", webSocketId)
	}
}

func (server *Server) wsHandler(w http.ResponseWriter, r *http.Request) {
	responseHeader := http.Header{}
	url := r.URL
	id := path.Base(url.Path)
	log.Debugf("handling new connection for %s from %s", id, r.RemoteAddr)
	// Negotiate sub-protocol
	clientSubprotocols := websocket.Subprotocols(r)
	negotiatedSuprotocol := ""
out:
	for _, requestedProto := range clientSubprotocols {
		if len(server.upgrader.Subprotocols) == 0 {
			// All subProtocols are accepted, pick first
			negotiatedSuprotocol = requestedProto
			break
		}
		// Check if requested suprotocol is supported by server
		for _, supportedProto := range server.upgrader.Subprotocols {
			if requestedProto == supportedProto {
				negotiatedSuprotocol = requestedProto
				break out
			}
		}
	}
	if negotiatedSuprotocol != "" {
		responseHeader.Add("Sec-WebSocket-Protocol", negotiatedSuprotocol)
	}
	// Handle client authentication
	if server.basicAuthHandler != nil {
		username, password, ok := r.BasicAuth()
		if ok {
			ok = server.basicAuthHandler(username, password)
		}
		if !ok {
			server.error(fmt.Errorf("basic auth failed: credentials invalid"))
			w.Header().Set("WWW-Authenticate", `Basic realm="Restricted"`)
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
			return
		}
	}

	if server.checkClientHandler != nil {
		ok := server.checkClientHandler(id, r)
		if !ok {
			server.error(fmt.Errorf("client validation: invalid client"))
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
			return
		}
	}

	// Upgrade websocket
	conn, err := server.upgrader.Upgrade(w, r, responseHeader)
	if err != nil {
		server.error(fmt.Errorf("upgrade failed: %w", err))
		return
	}
	if server.timeoutConfig.MaxMessageSize > 0 {
		conn.SetReadLimit(server.timeoutConfig.MaxMessageSize)
	}

	// The id of the charge point is the final path element
	ws := WebSocket{
		connection: conn,
		id:         id,
		// Generously buffered so that Write's non-blocking send only fails
		// when the connection is genuinely stalled (writePump not draining),
		// not on ordinary bursts of queued messages.
		outQueue:           make(chan []byte, 32),
		closeC:             make(chan websocket.CloseError, 1),
		forceCloseC:        make(chan error, 1),
		pingMessage:        make(chan []byte, 1),
		tlsConnectionState: r.TLS,
		ready:              make(chan struct{}),
		wakeC:              make(chan struct{}),
		disconnected:       make(chan struct{}),
	}
	log.Debugf("upgraded websocket connection for %s from %s", id, conn.RemoteAddr().String())
	// If unsupported subprotocol, terminate the connection immediately
	if negotiatedSuprotocol == "" {
		server.error(fmt.Errorf("unsupported subprotocols %v for new client %v (%v)", clientSubprotocols, id, r.RemoteAddr))
		_ = conn.WriteControl(websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseProtocolError, "invalid or unsupported subprotocol"),
			time.Now().Add(server.timeoutConfig.WriteWait))
		_ = conn.Close()
		return
	}
	// Check whether client exists. Last-wins policy: the NEW connection takes
	// over the slot and the old one is closed. A charger that lost its
	// previous connection re-dials, and a stale (often already dead) entry
	// must never lock it out — the previous first-wins policy turned a
	// fleet-wide reconnect burst into a permanent lockout (central-system
	// production incident, 2026-07-28).
	server.connMutex.Lock()
	if server.stopped {
		// Stop already closed the registered connections; this handshake
		// completed too late and must not leave a live connection behind.
		server.connMutex.Unlock()
		log.Infof("server is stopping, closing new connection for %s", id)
		_ = conn.WriteControl(websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseGoingAway, "server is shutting down"),
			time.Now().Add(server.timeoutConfig.WriteWait))
		_ = conn.Close()
		return
	}
	oldWs, exists := server.connections[id]
	server.connections[ws.id] = &ws
	var predecessor *WebSocket
	replaceAnnounced := false
	if exists {
		if oldWs.announced {
			predecessor = oldWs
			replaceAnnounced = true
			if !oldWs.disconnectClaimed {
				oldWs.disconnectClaimed = true
				go server.runDisconnected(oldWs)
			}
		} else {
			// The old connection is itself still waiting for its own
			// predecessor. It is never announced: it is dropped, and this
			// connection waits for that predecessor instead. So at most one
			// connection per id waits, and the application is not told about
			// connections that were already gone when it could hear of them.
			oldWs.superseded = true
			oldWs.wakeLocked()
			predecessor = oldWs.predecessor
		}
	}
	ws.predecessor = predecessor
	server.connMutex.Unlock()
	if replaceAnnounced {
		server.error(fmt.Errorf("client %s already exists, closing stale connection and keeping the new one", id))
		// Politely close the old connection (WriteControl is documented safe
		// for concurrent use with the old connection's pumps), then
		// force-close it so its pumps exit and run cleanupConnection — whose
		// pointer guard keeps it from deleting the new entry. This happens in
		// the background: if the old peer stopped reading, WriteControl waits
		// up to WriteWait for the write pump's pending write, and the new
		// connection must not wait for that.
		go func(old *WebSocket) {
			_ = old.connection.WriteControl(websocket.CloseMessage,
				websocket.FormatCloseMessage(websocket.ClosePolicyViolation, "replaced by a new connection with the same ID"),
				time.Now().Add(server.timeoutConfig.WriteWait))
			_ = old.connection.Close()
		}(oldWs)
	}
	go server.writePump(&ws)
	announced := false
	// The read pump starts only after the new-client handler returned, so the
	// application hears about a connection before any of its messages. The
	// defer is registered before anything below can fail, so that ready is
	// closed whatever happens: the disconnect of this connection waits on it.
	defer func() {
		close(ws.ready)
		if announced {
			go server.readPump(&ws)
		}
	}()
	// Whether the old connection was replaced here or is still being cleaned
	// up after it closed on its own (its entry stays in the map until its
	// disconnected handler returned), its disconnected handler completes
	// before the new-client handler below runs.
	if predecessor != nil {
		select {
		case <-predecessor.disconnected:
		case <-ws.wakeC:
		}
	}
	server.connMutex.Lock()
	superseded := ws.superseded
	drop := superseded || ws.abandoned || server.stopped
	if !drop {
		ws.announced = true
	}
	server.connMutex.Unlock()
	if drop {
		// Replaced by a newer connection, closed, or the server stopped,
		// while this connection waited: it is closed without being announced,
		// and its disconnected handler does not run either.
		ws.handlerMutex.Lock()
		ws.ended = true
		ws.handlerMutex.Unlock()
		reason := websocket.CloseError{Code: websocket.ClosePolicyViolation, Text: "replaced by a new connection with the same ID"}
		if !superseded {
			reason = websocket.CloseError{Code: websocket.CloseGoingAway, Text: "server is shutting down"}
		}
		ws.sendMutex.Lock()
		if !ws.closed {
			select {
			case ws.closeC <- reason:
			default:
			}
		}
		ws.sendMutex.Unlock()
		log.Infof("closing connection for %s without announcing it", id)
		return
	}
	announced = true
	if server.newClientHandler != nil {
		var channel Channel = &ws
		server.newClientHandler(channel)
	}
}

// wakeLocked ends the wait of ws for its predecessor. Must be called with the
// server's connMutex held.
func (ws *WebSocket) wakeLocked() {
	if !ws.woken {
		ws.woken = true
		close(ws.wakeC)
	}
}

// claimDisconnected reports whether the caller is the one to run the
// disconnected handler for ws.
func (server *Server) claimDisconnected(ws *WebSocket) bool {
	server.connMutex.Lock()
	defer server.connMutex.Unlock()
	if ws.disconnectClaimed {
		return false
	}
	ws.disconnectClaimed = true
	return true
}

// runDisconnected invokes the disconnected handler for ws, if ws was
// announced. It is run once per connection, by whoever claimed it. The call
// waits until the new-client handler for ws has returned and until a message
// handler running for ws has returned; no message of ws is delivered
// afterwards.
func (server *Server) runDisconnected(ws *WebSocket) {
	defer close(ws.disconnected)
	<-ws.ready
	server.connMutex.RLock()
	announced := ws.announced
	server.connMutex.RUnlock()
	if !announced {
		return
	}
	ws.handlerMutex.Lock()
	ws.ended = true
	ws.handlerMutex.Unlock()
	server.callDisconnectedHandler(ws)
}

// callDisconnectedHandler invokes the disconnected handler. A panic in the
// handler is recovered and reported, so that it neither ends the process nor
// keeps later connections with the same id waiting.
func (server *Server) callDisconnectedHandler(ws *WebSocket) {
	if server.disconnectedHandler == nil {
		return
	}
	defer func() {
		if r := recover(); r != nil {
			log.Errorf("disconnected handler panicked for %s: %v\n%s", ws.ID(), r, debug.Stack())
			server.error(fmt.Errorf("disconnected handler panicked for %s: %v", ws.ID(), r))
		}
	}()
	server.disconnectedHandler(ws)
}

func (server *Server) getReadTimeout() time.Time {
	if server.timeoutConfig.PingWait == 0 {
		return time.Time{}
	}
	return time.Now().Add(server.timeoutConfig.PingWait)
}

func (server *Server) readPump(ws *WebSocket) {
	conn := ws.connection

	conn.SetPingHandler(func(appData string) error {
		log.Debugf("ping received from %s", ws.ID())
		// Never block the read loop: if a pong is already pending (the client
		// floods pings, or writePump has exited), drop this one.
		select {
		case ws.pingMessage <- []byte(appData):
		default:
		}
		err := conn.SetReadDeadline(server.getReadTimeout())
		return err
	})
	_ = conn.SetReadDeadline(server.getReadTimeout())

	for {
		_, message, err := conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure, websocket.CloseNormalClosure) {
				server.error(fmt.Errorf("read failed unexpectedly for %s: %w", ws.ID(), err))
			}
			log.Debugf("handling read error for %s: %v", ws.ID(), err.Error())
			// Notify writePump of error. Force close will be handled there
			ws.forceCloseC <- err
			return
		}

		if server.messageHandler != nil {
			panicked, err := server.handleMessage(ws, message)
			if panicked {
				// The handler's state for this connection is unknown: close
				// only this connection and stop reading from it.
				server.error(fmt.Errorf("handling failed for %s: %w", ws.ID(), err))
				ws.sendMutex.Lock()
				if !ws.closed {
					select {
					case ws.closeC <- websocket.CloseError{Code: websocket.CloseInternalServerErr, Text: "internal error"}:
					default:
					}
				}
				ws.sendMutex.Unlock()
				return
			}
			if err != nil {
				// The message was received, so the peer is alive: report the
				// error and still extend the read deadline below.
				server.error(fmt.Errorf("handling failed for %s: %w", ws.ID(), err))
			}
		}
		_ = conn.SetReadDeadline(server.getReadTimeout())
	}
}

// handleMessage invokes the message handler. A panic in the handler is
// recovered and returned as an error, so that it affects only the connection
// whose message was being handled rather than the whole process.
//
// Messages that arrive after the connection was reported as disconnected are
// dropped.
func (server *Server) handleMessage(ws *WebSocket, message []byte) (panicked bool, err error) {
	ws.handlerMutex.Lock()
	defer ws.handlerMutex.Unlock()
	if ws.ended {
		log.Debugf("dropping message from %s received after its disconnection", ws.ID())
		return false, nil
	}
	defer func() {
		if r := recover(); r != nil {
			log.Errorf("message handler panicked for %s: %v\n%s", ws.ID(), r, debug.Stack())
			err = fmt.Errorf("message handler panicked: %v", r)
			panicked = true
		}
	}()
	return false, server.messageHandler(ws, message)
}

func (server *Server) writePump(ws *WebSocket) {
	conn := ws.connection

	for {
		select {
		case data, ok := <-ws.outQueue:
			_ = conn.SetWriteDeadline(time.Now().Add(server.timeoutConfig.WriteWait))
			if !ok {
				// Unexpected closed queue, should never happen
				server.error(fmt.Errorf("output queue for socket %v was closed, forcefully closing", ws.id))
				// Don't invoke cleanup
				return
			}
			// Send data
			err := conn.WriteMessage(websocket.TextMessage, data)
			if err != nil {
				server.error(fmt.Errorf("write failed for %s: %w", ws.ID(), err))
				// Invoking cleanup, as socket was forcefully closed
				server.cleanupConnection(ws)
				return
			}
			log.Debugf("written %d bytes to %s", len(data), ws.ID())
		case ping := <-ws.pingMessage:
			_ = conn.SetWriteDeadline(time.Now().Add(server.timeoutConfig.WriteWait))
			err := conn.WriteMessage(websocket.PongMessage, ping)
			if err != nil {
				server.error(fmt.Errorf("write failed for %s: %w", ws.ID(), err))
				// Invoking cleanup, as socket was forcefully closed
				server.cleanupConnection(ws)
				return
			}
			log.Debugf("pong sent to %s", ws.ID())
		case closeErr := <-ws.closeC:
			log.Debugf("closing connection to %s", ws.ID())
			// Closing connection gracefully
			if err := conn.WriteControl(
				websocket.CloseMessage,
				websocket.FormatCloseMessage(closeErr.Code, closeErr.Text),
				time.Now().Add(server.timeoutConfig.WriteWait),
			); err != nil {
				server.error(fmt.Errorf("failed to write close message for connection %s: %w", ws.id, err))
			}
			// Invoking cleanup
			server.cleanupConnection(ws)
			return
		case closed, ok := <-ws.forceCloseC:
			if !ok || closed != nil {
				// Connection was forcefully closed, invoke cleanup
				log.Debugf("handling forced close signal for %s", ws.ID())
				server.cleanupConnection(ws)
			}
			return
		}
	}
}

// Frees internal resources after a websocket connection was signaled to be closed.
// From this moment onwards, no new messages may be sent.
func (server *Server) cleanupConnection(ws *WebSocket) {
	_ = ws.connection.Close()
	ws.sendMutex.Lock()
	ws.closed = true
	close(ws.outQueue)
	close(ws.closeC)
	ws.sendMutex.Unlock()
	server.connMutex.RLock()
	replaced := server.connections[ws.id] != ws
	server.connMutex.RUnlock()
	if replaced {
		log.Infof("closed stale connection to %s (id taken over by a newer connection)", ws.ID())
	} else {
		log.Infof("closed connection to %s", ws.ID())
	}
	// The entry stays in the map until the disconnected handler returned: a
	// connection with the same id arriving meanwhile takes the replacement
	// path and waits for it, so the application sees the disconnect of this
	// connection before the connect of the next one. Under the last-wins
	// policy the takeover path may already have started the handler; it runs
	// once either way.
	server.connMutex.Lock()
	if !ws.announced {
		// Closed while it still waited for its predecessor: it is not
		// announced any more.
		ws.abandoned = true
		ws.wakeLocked()
	}
	server.connMutex.Unlock()
	if server.claimDisconnected(ws) {
		server.runDisconnected(ws)
	}
	// Pointer guard: only delete the map entry if it still belongs to THIS
	// connection. A newer connection may have taken over the id, and a late
	// cleanup of the replaced connection must not remove the newer one.
	server.connMutex.Lock()
	if server.connections[ws.id] == ws {
		delete(server.connections, ws.id)
	}
	server.connMutex.Unlock()
}

// ---------------------- CLIENT ----------------------

// WsClient defines a websocket client, needed to connect to a websocket server.
// The offered API are of asynchronous nature, and each incoming message is handled using callbacks.
//
// To create a new ws client, use:
//
//	client := NewClient()
//
// If you need a TLS ws client instead, use:
//
//	certPool, err := x509.SystemCertPool()
//	if err != nil {
//		log.Fatal(err)
//	}
//	// You may add more trusted certificates to the pool before creating the TLSClientConfig
//	client := NewTLSClient(&tls.Config{
//		RootCAs: certPool,
//	})
//
// To add additional dial options, use:
//
//	client.AddOption(func(*websocket.Dialer) {
//		// Your option ...
//	)}
//
// To add basic HTTP authentication, use:
//
//	client.SetBasicAuth("username","password")
//
// If you need to set a specific timeout configuration, refer to the SetTimeoutConfig method.
//
// Using Start and Stop you can respectively open/close a websocket to a websocket server.
//
// To receive incoming messages, you will need to set your own handler using SetMessageHandler.
// To write data on the open socket, simply call the Write function.
type WsClient interface {
	// Starts the client and attempts to connect to the server on a specified URL.
	// If the connection fails, an error is returned.
	//
	// For example:
	//	err := client.Start("ws://localhost:8887/ws/1234")
	//
	// The function returns immediately, after the connection has been established.
	// Incoming messages are passed automatically to the callback function, so no explicit read operation is required.
	//
	// To stop a running client, call the Stop function.
	Start(url string) error
	// Closes the output of the websocket Channel, effectively closing the connection to the server with a normal closure.
	Stop()
	// Errors returns a channel for error messages. If it doesn't exist it es created.
	// The channel is closed by the client when stopped.
	//
	// Errors are reported without blocking: if the channel's buffer is full, the error is
	// dropped (it is still logged).
	Errors() <-chan error
	// Sets a callback function for all incoming messages.
	SetMessageHandler(handler func(data []byte) error)
	// Set custom timeout configuration parameters. If not passed, a default ClientTimeoutConfig struct will be used.
	//
	// This function must be called before connecting to the server, otherwise it may lead to unexpected behavior.
	SetTimeoutConfig(config ClientTimeoutConfig)
	// Sets a callback function for receiving notifications about an unexpected disconnection from the server.
	// The callback is invoked even if the automatic reconnection mechanism is active.
	//
	// If the client was stopped using the Stop function, the callback will NOT be invoked.
	SetDisconnectedHandler(handler func(err error))
	// Sets a callback function for receiving notifications whenever the connection to the server is re-established.
	// Connections are re-established automatically thanks to the auto-reconnection mechanism.
	//
	// If set, the DisconnectedHandler will always be invoked before the Reconnected callback is invoked.
	SetReconnectedHandler(handler func())
	// IsConnected Returns information about the current connection status.
	// If the client is currently attempting to auto-reconnect to the server, the function returns false.
	IsConnected() bool
	// Sends a message to the server over the websocket.
	//
	// The data is queued and will be sent asynchronously in the background.
	Write(data []byte) error
	// Adds a websocket option to the client.
	AddOption(option interface{})
	// SetRequestedSubProtocol will negotiate the specified sub-protocol during the websocket handshake.
	// Internally this creates a dialer option and invokes the AddOption method on the client.
	//
	// Duplicates generated by invoking this method multiple times will be ignored.
	SetRequestedSubProtocol(subProto string)
	// SetBasicAuth adds basic authentication credentials, to use when connecting to the server.
	// The credentials are automatically encoded in base64.
	SetBasicAuth(username string, password string)
	// SetHeaderValue sets a value on the HTTP header sent when opening a websocket connection to the server.
	//
	// The function overwrites previous header fields with the same key.
	SetHeaderValue(key string, value string)
}

// Client is the default implementation of a Websocket client.
//
// Use the NewClient or NewTLSClient functions to create a new client.
type Client struct {
	// webSocket is the current connection. Each connection gets its own
	// WebSocket, which its pumps keep using after a reconnection replaced it
	// here. Guarded by mutex.
	webSocket      *WebSocket
	url            url.URL
	messageHandler func(data []byte) error
	dialOptions    []func(*websocket.Dialer)
	header         http.Header
	timeoutConfig  ClientTimeoutConfig
	connected      bool
	onDisconnected func(err error)
	onReconnected  func()
	mutex          sync.Mutex
	errC           chan error
	errMutex       sync.Mutex
	reconnectC     chan struct{} // used for signaling, that a reconnection attempt should be interrupted
}

// Creates a new simple websocket client (the channel is not secured).
//
// Additional options may be added using the AddOption function.
//
// Basic authentication can be set using the SetBasicAuth function.
//
// By default, the client will not neogtiate any subprotocol. This value needs to be set via the
// respective SetRequestedSubProtocol method.
func NewClient() *Client {
	return &Client{
		dialOptions:   []func(*websocket.Dialer){},
		timeoutConfig: NewClientTimeoutConfig(),
		header:        http.Header{},
	}
}

// NewTLSClient creates a new secure websocket client. If supported by the server, the websocket channel will use TLS.
//
// Additional options may be added using the AddOption function.
// Basic authentication can be set using the SetBasicAuth function.
//
// To set a client certificate, you may do:
//
//	certificate, _ := tls.LoadX509KeyPair(clientCertPath, clientKeyPath)
//	clientCertificates := []tls.Certificate{certificate}
//	client := ws.NewTLSClient(&tls.Config{
//		RootCAs:      certPool,
//		Certificates: clientCertificates,
//	})
//
// You can set any other TLS option within the same constructor as well.
// For example, if you wish to test connecting to a server having a
// self-signed certificate (do not use in production!), pass:
//
//	InsecureSkipVerify: true
func NewTLSClient(tlsConfig *tls.Config) *Client {
	client := &Client{dialOptions: []func(*websocket.Dialer){}, timeoutConfig: NewClientTimeoutConfig(), header: http.Header{}}
	client.dialOptions = append(client.dialOptions, func(dialer *websocket.Dialer) {
		dialer.TLSClientConfig = tlsConfig
	})
	return client
}

func (client *Client) SetMessageHandler(handler func(data []byte) error) {
	client.messageHandler = handler
}

func (client *Client) SetTimeoutConfig(config ClientTimeoutConfig) {
	client.timeoutConfig = config
}

func (client *Client) SetDisconnectedHandler(handler func(err error)) {
	client.onDisconnected = handler
}

func (client *Client) SetReconnectedHandler(handler func()) {
	client.onReconnected = handler
}

func (client *Client) AddOption(option interface{}) {
	dialOption, ok := option.(func(*websocket.Dialer))
	if ok {
		client.dialOptions = append(client.dialOptions, dialOption)
	}
}

func (client *Client) SetRequestedSubProtocol(subProto string) {
	opt := func(dialer *websocket.Dialer) {
		alreadyExists := false
		for _, proto := range dialer.Subprotocols {
			if proto == subProto {
				alreadyExists = true
				break
			}
		}
		if !alreadyExists {
			dialer.Subprotocols = append(dialer.Subprotocols, subProto)
		}
	}
	client.AddOption(opt)
}

func (client *Client) SetBasicAuth(username string, password string) {
	client.header.Set("Authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte(username+":"+password)))
}

func (client *Client) SetHeaderValue(key string, value string) {
	client.header.Set(key, value)
}

func (client *Client) getReadTimeout() time.Time {
	if client.timeoutConfig.PongWait == 0 {
		return time.Time{}
	}
	return time.Now().Add(client.timeoutConfig.PongWait)
}

func (client *Client) writePump(ws *WebSocket) {
	// A PingPeriod of zero or less disables pings (like PongWait == 0
	// disables the read deadline); time.NewTicker would panic on it.
	var pingC <-chan time.Time
	stopPings := func() {}
	if client.timeoutConfig.PingPeriod > 0 {
		ticker := time.NewTicker(client.timeoutConfig.PingPeriod)
		pingC = ticker.C
		stopPings = ticker.Stop
	}
	conn := ws.connection
	// Closure function correctly closes the current connection
	closure := func(err error) {
		stopPings()
		client.cleanup(ws)
		// Invoke callback
		if client.onDisconnected != nil {
			client.onDisconnected(err)
		}
	}

	for {
		select {
		case data := <-ws.outQueue:
			// Send data
			log.Debugf("sending data")
			_ = conn.SetWriteDeadline(time.Now().Add(client.timeoutConfig.WriteWait))
			err := conn.WriteMessage(websocket.TextMessage, data)
			if err != nil {
				client.error(fmt.Errorf("write failed: %w", err))
				closure(err)
				client.handleReconnection()
				return
			}
			log.Debugf("written %d bytes", len(data))
		case <-pingC:
			// Send periodic ping
			_ = conn.SetWriteDeadline(time.Now().Add(client.timeoutConfig.WriteWait))
			if err := conn.WriteMessage(websocket.PingMessage, []byte{}); err != nil {
				client.error(fmt.Errorf("failed to send ping message: %w", err))
				closure(err)
				client.handleReconnection()
				return
			}
			log.Debugf("ping sent")
		case closeErr := <-ws.closeC:
			log.Debugf("closing connection")
			// Closing connection gracefully
			if err := conn.WriteControl(
				websocket.CloseMessage,
				websocket.FormatCloseMessage(closeErr.Code, closeErr.Text),
				time.Now().Add(client.timeoutConfig.WriteWait),
			); err != nil {
				client.error(fmt.Errorf("failed to write close message: %w", err))
			}
			// Disconnected by user command. Not calling auto-reconnect.
			// Passing nil will also not call onDisconnected.
			closure(nil)
			return
		case closed, ok := <-ws.forceCloseC:
			log.Debugf("handling forced close signal")
			// Read pump sent a forceClose signal (reading failed -> aborting the connection)
			if !ok || closed != nil {
				closure(closed)
				client.handleReconnection()
				return
			}
		}
	}
}

func (client *Client) readPump(ws *WebSocket) {
	conn := ws.connection
	_ = conn.SetReadDeadline(client.getReadTimeout())
	conn.SetPongHandler(func(string) error {
		log.Debugf("pong received")
		return conn.SetReadDeadline(client.getReadTimeout())
	})
	for {
		_, message, err := conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure, websocket.CloseNormalClosure) {
				client.error(fmt.Errorf("read failed: %w", err))
			}
			// Notify this connection's writePump of the error. Forced close
			// will be handled there. After a reconnection client.webSocket is
			// another connection, which this error must not tear down.
			ws.forceCloseC <- err
			return
		}

		log.Debugf("received %v bytes", len(message))
		if client.messageHandler != nil {
			panicked, err := client.handleMessage(message)
			if panicked {
				// Close this connection like a failed read: the disconnected
				// handler and the automatic reconnection follow.
				client.error(fmt.Errorf("handle failed: %w", err))
				_ = conn.WriteControl(websocket.CloseMessage,
					websocket.FormatCloseMessage(websocket.CloseInternalServerErr, "internal error"),
					time.Now().Add(client.timeoutConfig.WriteWait))
				ws.forceCloseC <- err
				return
			}
			if err != nil {
				client.error(fmt.Errorf("handle failed: %w", err))
				continue
			}
		}
	}
}

// handleMessage invokes the message handler and recovers a panic raised by
// it, so that it ends only the current connection rather than the process.
func (client *Client) handleMessage(message []byte) (panicked bool, err error) {
	defer func() {
		if r := recover(); r != nil {
			log.Errorf("message handler panicked: %v\n%s", r, debug.Stack())
			err = fmt.Errorf("message handler panicked: %v", r)
			panicked = true
		}
	}()
	return false, client.messageHandler(message)
}

// Frees internal resources after a websocket connection was signaled to be closed.
// From this moment onwards, no new messages may be sent.
func (client *Client) cleanup(ws *WebSocket) {
	_ = ws.connection.Close()
	client.mutex.Lock()
	defer client.mutex.Unlock()
	if client.webSocket == ws {
		client.connected = false
	}
	ws.sendMutex.Lock()
	defer ws.sendMutex.Unlock()
	if ws.closed {
		return
	}
	ws.closed = true
	close(ws.outQueue)
	close(ws.closeC)
}

func (client *Client) handleReconnection() {
	log.Info("started automatic reconnection handler")
	client.mutex.Lock()
	reconnectC := client.reconnectC
	urlStr := client.url.String()
	client.mutex.Unlock()
	if reconnectC == nil {
		// Stopped already
		return
	}
	delay := client.timeoutConfig.ReconnectBackoff
	for {
		// Wait before reconnecting
		select {
		case <-time.After(delay):
		case <-reconnectC:
			return
		}

		err := client.connect(urlStr, reconnectC)
		if errors.Is(err, errClientStopped) {
			log.Info("client stopped during reconnection")
			return
		}
		if err == nil {
			// Re-connection was successful
			log.Info("reconnected successfully to server")
			if client.onReconnected != nil {
				client.onReconnected()
			}
			return
		}
		client.error(fmt.Errorf("reconnection failed: %w", err))
		// Re-connection failed, double the delay
		delay *= 2
		if delay >= client.timeoutConfig.ReconnectMaxBackoff {
			delay = client.timeoutConfig.ReconnectMaxBackoff
		}
	}
}

func (client *Client) setConnected(connected bool) {
	client.mutex.Lock()
	defer client.mutex.Unlock()
	client.connected = connected
}

func (client *Client) IsConnected() bool {
	client.mutex.Lock()
	defer client.mutex.Unlock()
	return client.connected
}

// Write queues data for the server.
//
// The connection can go away between the connected check and the send — a
// server-side disconnect while a heartbeat is on its way out is an ordinary
// event on a mobile link — so the send is guarded the same way the server side
// is: a caller that loses the race gets an error instead of taking the process
// down on a closed channel.
func (client *Client) Write(data []byte) error {
	client.mutex.Lock()
	connected, ws := client.connected, client.webSocket
	client.mutex.Unlock()
	if !connected {
		return fmt.Errorf("client is currently not connected, cannot send data")
	}
	ws.sendMutex.Lock()
	defer ws.sendMutex.Unlock()
	if ws.closed {
		return fmt.Errorf("client is currently not connected, cannot send data")
	}
	log.Debugf("queuing data for server")
	// Non-blocking, like the server side: blocking here would hold the guard while
	// the writePump is gone, and cleanup would then wait on it forever. A full
	// queue means this connection is stalled, which the caller handles as a write
	// failure.
	select {
	case ws.outQueue <- data:
		return nil
	default:
		return fmt.Errorf("couldn't write to websocket. Send queue is full")
	}
}

// errClientStopped is returned by connect when Stop was called while a
// reconnection attempt was dialing.
var errClientStopped = errors.New("client was stopped")

func (client *Client) Start(urlStr string) error {
	return client.connect(urlStr, nil)
}

// connect dials the server and starts the pumps of the new connection. A
// reconnection attempt passes the reconnectC of the session it belongs to;
// if Stop closed that session while the attempt was dialing, the new
// connection is closed again and errClientStopped is returned.
func (client *Client) connect(urlStr string, session chan struct{}) error {
	url, err := url.Parse(urlStr)
	if err != nil {
		return err
	}

	dialer := websocket.Dialer{
		ReadBufferSize:   1024,
		WriteBufferSize:  1024,
		HandshakeTimeout: client.timeoutConfig.HandshakeTimeout,
		Subprotocols:     []string{},
	}
	for _, option := range client.dialOptions {
		option(&dialer)
	}
	// Connect
	log.Info("connecting to server")
	ws, resp, err := dialer.Dial(urlStr, client.header)
	if err != nil {
		if resp != nil {
			httpError := HttpConnectionError{Message: err.Error(), HttpStatus: resp.Status, HttpCode: resp.StatusCode}
			// Parse http response details
			defer resp.Body.Close()
			body, _ := io.ReadAll(resp.Body)
			if body != nil {
				httpError.Details = string(body)
			}
			err = httpError
		}
		return err
	}

	// The id of the charge point is the final path element
	id := path.Base(url.Path)
	webSocket := &WebSocket{
		connection: ws,
		id:         id,
		// Room to absorb a burst while the writePump drains; the send itself is
		// non-blocking, so this is the buffer the caller writes into.
		outQueue:           make(chan []byte, 32),
		closeC:             make(chan websocket.CloseError, 1),
		forceCloseC:        make(chan error, 1),
		tlsConnectionState: resp.TLS,
	}
	client.mutex.Lock()
	if session != nil && client.reconnectC != session {
		client.mutex.Unlock()
		_ = ws.WriteControl(websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""),
			time.Now().Add(client.timeoutConfig.WriteWait))
		_ = ws.Close()
		return errClientStopped
	}
	log.Infof("connected to server as %s", id)
	client.url = *url
	client.webSocket = webSocket
	if client.reconnectC == nil {
		client.reconnectC = make(chan struct{})
	}
	client.connected = true
	client.mutex.Unlock()
	//Start reader and write routine
	go client.writePump(webSocket)
	go client.readPump(webSocket)
	return nil
}

func (client *Client) Stop() {
	log.Infof("closing connection to server")
	client.mutex.Lock()
	if client.connected {
		client.connected = false
		// Send signal for gracefully shutting down the connection
		ws := client.webSocket
		ws.sendMutex.Lock()
		if !ws.closed {
			select {
			case ws.closeC <- websocket.CloseError{Code: websocket.CloseNormalClosure, Text: ""}:
			default:
			}
		}
		ws.sendMutex.Unlock()
	}
	// Notify reconnection goroutine to stop (if any). Closed once; a
	// reconnection attempt that is dialing right now sees the change under
	// the same mutex and closes its connection instead of resuming.
	if client.reconnectC != nil {
		close(client.reconnectC)
		client.reconnectC = nil
	}
	client.mutex.Unlock()
	client.errMutex.Lock()
	if client.errC != nil {
		close(client.errC)
		client.errC = nil
	}
	client.errMutex.Unlock()
	// Wait for connection to actually close
}

// error reports err on the error channel, if one was requested, without
// blocking (see Server.error).
func (client *Client) error(err error) {
	log.Error(err)
	client.errMutex.Lock()
	defer client.errMutex.Unlock()
	if client.errC != nil {
		select {
		case client.errC <- err:
		default:
		}
	}
}

func (client *Client) Errors() <-chan error {
	client.errMutex.Lock()
	defer client.errMutex.Unlock()
	if client.errC == nil {
		client.errC = make(chan error, errorChannelSize)
	}
	return client.errC
}

func init() {
	log = &logging.VoidLogger{}
}
