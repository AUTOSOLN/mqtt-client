// Package cli holds what the manual test tools under cmd share: the
// connection flags, building a client from them (or from a -config file of
// servers), connect and disconnect with logging, and output helpers.
package cli

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	mqttclient "github.com/AUTOSOLN/mqtt-client"
)

// ConnFlags are the flags that describe a connection. The yaml tags name
// the keys of a server in a -config file (see loadServers); "-" marks the
// flags that apply to the whole client rather than to one server.
type ConnFlags struct {
	Config string `yaml:"-"`

	Address       string        `yaml:"address"`
	TLS           bool          `yaml:"tls"`
	Version       string        `yaml:"version"`
	ClientID      string        `yaml:"client-id"`
	Clean         bool          `yaml:"clean"`
	KeepAlive     uint          `yaml:"keepalive"`
	SessionExpiry uint          `yaml:"session-expiry"`
	Username      string        `yaml:"username"`
	Password      string        `yaml:"password"`
	Timeout       time.Duration `yaml:"-"`
	Debug         bool          `yaml:"-"`

	CAFile     string `yaml:"cafile"`
	CertFile   string `yaml:"cert"`
	KeyFile    string `yaml:"key"`
	Insecure   bool   `yaml:"insecure"`
	ServerName string `yaml:"servername"`

	WillTopic   string `yaml:"will-topic"`
	WillPayload string `yaml:"will-payload"`
	WillQoS     uint   `yaml:"will-qos"`
	WillRetain  bool   `yaml:"will-retain"`

	// Reconnect has flags only in tools that call Reconnect.Register, but
	// a -config file may set it for any tool.
	Reconnect ReconnectFlags `yaml:",inline"`

	NoTopicCheck bool `yaml:"-"`

	// -replay serves a capture file to the client in place of a broker;
	// see replay.go.
	Replay        string `yaml:"-"`
	ReplayConns   string `yaml:"-"`
	ReplayInbound bool   `yaml:"-"` // only in tools that call RegisterReplayInbound

	fs *flag.FlagSet
}

// Register adds the connection flags to fs.
func (f *ConnFlags) Register(fs *flag.FlagSet) {
	f.fs = fs
	f.Reconnect = defaultReconnect
	fs.StringVar(&f.Config, "config", "", "YAML file of servers to connect to, reconnecting and failing over between them (replaces -address)")
	fs.StringVar(&f.Address, "address", "localhost:1883", "broker address as host:port")
	fs.BoolVar(&f.TLS, "tls", false, "connect with TLS")
	fs.StringVar(&f.Version, "v", "311", "MQTT protocol version: 31, 311 or 5")
	fs.StringVar(&f.ClientID, "id", "", "client id (empty requires -clean)")
	fs.BoolVar(&f.Clean, "clean", true, "clean session / clean start")
	fs.UintVar(&f.KeepAlive, "keepalive", 60, "keepalive in seconds (0 or >= 5)")
	fs.UintVar(&f.SessionExpiry, "session-expiry", 0, "session expiry interval in seconds (MQTT 5)")
	fs.StringVar(&f.Username, "u", "", "username")
	fs.StringVar(&f.Password, "P", "", "password")
	fs.DurationVar(&f.Timeout, "timeout", 10*time.Second, "timeout for each network step")
	fs.BoolVar(&f.Debug, "debug", false, "log client debug output")
	fs.StringVar(&f.CAFile, "cafile", "", "PEM file of CA certificates to trust (TLS)")
	fs.StringVar(&f.CertFile, "cert", "", "PEM client certificate (TLS)")
	fs.StringVar(&f.KeyFile, "key", "", "PEM client private key (TLS)")
	fs.BoolVar(&f.Insecure, "insecure", false, "skip server certificate verification (TLS)")
	fs.StringVar(&f.ServerName, "servername", "", "TLS server name, if different from the -address host")
	fs.StringVar(&f.WillTopic, "will-topic", "", "Will topic (enables the Will)")
	fs.StringVar(&f.WillPayload, "will-payload", "", "Will payload")
	fs.UintVar(&f.WillQoS, "will-qos", 0, "Will QoS")
	fs.BoolVar(&f.WillRetain, "will-retain", false, "Will retain flag")
	fs.BoolVar(&f.NoTopicCheck, "no-topic-check", false, "send topics and topic filters unchecked, even if invalid (for testing a broker)")
	fs.StringVar(&f.Replay, "replay", "", "replay this capture file (pcap or pcapng, maybe gzipped) in place of a broker; see README")
	fs.StringVar(&f.ReplayConns, "replay-conn", "", "with -replay, the connections to replay: comma-separated indexes from mqttpcap -list (default: every plain-TCP connection)")
}

// ProtocolVersion parses -v.
func (f *ConnFlags) ProtocolVersion() (byte, error) {
	switch f.Version {
	case "31", "3":
		return mqttclient.MQTT31, nil
	case "311", "4":
		return mqttclient.MQTT311, nil
	case "5":
		return mqttclient.MQTT5, nil
	}
	return 0, fmt.Errorf("unknown protocol version %q", f.Version)
}

// TLSConfig builds the TLS configuration from the flags, or returns nil
// when no TLS flag is set.
func (f *ConnFlags) TLSConfig() (*tls.Config, error) {
	if f.CAFile == "" && f.CertFile == "" && f.KeyFile == "" && !f.Insecure && f.ServerName == "" {
		return nil, nil
	}
	tc := &tls.Config{InsecureSkipVerify: f.Insecure, ServerName: f.ServerName}
	if f.CAFile != "" {
		pem, err := os.ReadFile(f.CAFile)
		if err != nil {
			return nil, err
		}
		tc.RootCAs = x509.NewCertPool()
		if !tc.RootCAs.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("no certificates found in %s", f.CAFile)
		}
	}
	if f.CertFile != "" || f.KeyFile != "" {
		cert, err := tls.LoadX509KeyPair(f.CertFile, f.KeyFile)
		if err != nil {
			return nil, err
		}
		tc.Certificates = []tls.Certificate{cert}
	}
	return tc, nil
}

// Options builds client options from the flags: one server from -address,
// or the servers listed in the -config file.
func (f *ConnFlags) Options() (mqttclient.Options, error) {
	opts := mqttclient.Options{NoTopicCheck: f.NoTopicCheck}
	if f.Config != "" {
		servers, err := f.loadServers()
		if err != nil {
			return mqttclient.Options{}, err
		}
		opts.Servers = servers
	} else {
		srv, err := f.Server()
		if err != nil {
			return mqttclient.Options{}, err
		}
		opts.Servers = []mqttclient.Server{srv}
	}
	if f.Debug {
		opts.Logger = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	return opts, nil
}

// Server builds one server's settings from the flags.
func (f *ConnFlags) Server() (mqttclient.Server, error) {
	version, err := f.ProtocolVersion()
	if err != nil {
		return mqttclient.Server{}, err
	}
	tc, err := f.TLSConfig()
	if err != nil {
		return mqttclient.Server{}, err
	}
	srv := mqttclient.Server{
		Address:              f.Address,
		TLS:                  f.TLS,
		ProtocolVersion:      version,
		ClientID:             f.ClientID,
		CleanStart:           f.Clean,
		KeepAlive:            uint16(f.KeepAlive),
		Username:             f.Username,
		TLSConfig:            tc,
		ReconnectDelay:       f.Reconnect.Delay,
		ReconnectDelayMax:    f.Reconnect.DelayMax,
		ReconnectExponential: f.Reconnect.Exponential,
		ConnectTimeout:       f.Reconnect.ConnectTimeout,
	}
	if f.Password != "" {
		srv.Password = []byte(f.Password)
	}
	if f.SessionExpiry > 0 {
		if version != mqttclient.MQTT5 {
			return mqttclient.Server{}, errors.New("-session-expiry requires -v 5")
		}
		srv.ConnectProperties = &mqttclient.Properties{SessionExpiryInterval: uint32(f.SessionExpiry), SessionExpiryIntervalFlag: true}
	}
	if f.WillTopic != "" {
		srv.Will = &mqttclient.Message{
			Topic:   f.WillTopic,
			Payload: []byte(f.WillPayload),
			QoS:     byte(f.WillQoS),
			Retain:  f.WillRetain,
		}
	}
	return srv, nil
}

// ReconnectFlags are Run's reconnect settings. Only tools that always run
// Session.Run register them as flags; with -config, any tool reconnects and
// takes them from the file.
type ReconnectFlags struct {
	Delay          time.Duration `yaml:"reconnect-delay"`
	DelayMax       time.Duration `yaml:"reconnect-delay-max"`
	Exponential    bool          `yaml:"reconnect-exponential"`
	ConnectTimeout time.Duration `yaml:"connect-timeout"`
}

var defaultReconnect = ReconnectFlags{Delay: time.Second, DelayMax: 30 * time.Second, ConnectTimeout: 30 * time.Second}

// Register adds the reconnect flags to fs.
func (r *ReconnectFlags) Register(fs *flag.FlagSet) {
	d := defaultReconnect
	fs.DurationVar(&r.Delay, "reconnect-delay", d.Delay, "wait before reconnecting")
	fs.DurationVar(&r.DelayMax, "reconnect-delay-max", d.DelayMax, "longest wait before reconnecting")
	fs.BoolVar(&r.Exponential, "reconnect-exponential", d.Exponential, "grow the wait quadratically instead of linearly")
	fs.DurationVar(&r.ConnectTimeout, "connect-timeout", d.ConnectTimeout, "limit for each connection attempt")
}

// Session is a client whose OnConnect, OnDisconnect and OnConnectError are
// logged.
//
// With -config it reconnects by itself: Start runs the client's supervisor
// (Client.Run), which reconnects and fails over between the servers, and
// Lost reports only that Run gave up. Without -config, Start connects once
// and Lost reports the end of that connection.
type Session struct {
	C          *mqttclient.Client
	Version    byte // of the first server
	reconnects bool
	timeout    time.Duration
	lost       chan mqttclient.DisconnectEvent
	closed     chan mqttclient.DisconnectEvent // every OnDisconnect, for Disconnect
	up         chan struct{}                   // closed on the first accepted connection
	upOnce     sync.Once
	stopRun    context.CancelFunc // ends Start's Run
	runDone    chan struct{}      // closed when Start's Run returns
	servers    []mqttclient.Server

	replay        *replayRun // nil without -replay
	replayInbound bool

	mu     sync.Mutex
	ack    *mqttclient.ConnAck // the latest CONNACK
	server int                 // index of its server
	first  *mqttclient.ConnAck // the first accepted CONNACK
}

// SetupError is an error that is not a test result: arguments found to be
// invalid after parsing, or failing to build the client, to connect, or
// (with -config) to reconnect at all. The tools exit 2 for it (see
// ExitCode), so that a test harness can tell a rig that never had a broker
// session from a failed test. Losing an established connection is a test
// result, not a SetupError.
type SetupError struct{ Err error }

func (e *SetupError) Error() string { return e.Err.Error() }
func (e *SetupError) Unwrap() error { return e.Err }

// Setup marks err as a *SetupError. It returns nil for nil.
func Setup(err error) error {
	if err == nil {
		return nil
	}
	return &SetupError{err}
}

// ExitCode is the exit status for an error that ended a run: 2 for a
// *SetupError, otherwise 1.
func ExitCode(err error) int {
	var se *SetupError
	if errors.As(err, &se) {
		return 2
	}
	return 1
}

// NewSession creates a client from the flags. h supplies the other
// handlers; its OnConnect, OnDisconnect and OnConnectError, if set, run
// after the logging. Its errors, and those of Start and Run, are
// *SetupError.
func NewSession(f *ConnFlags, h mqttclient.Handlers) (*Session, error) {
	if err := f.checkReplayFlags(); err != nil {
		return nil, Setup(err)
	}
	opts, err := f.Options()
	if err != nil {
		return nil, Setup(err)
	}
	var rr *replayRun
	if f.Replay != "" {
		setup, err := f.loadReplay()
		if err != nil {
			return nil, Setup(err)
		}
		rr = &replayRun{setup: setup}
		opts.Servers[0].Dial = setup.rp.Dial
		if !f.addressSet() {
			opts.Servers[0].Address = setup.server.String()
		}
		Logf("replaying %d captured connections from %s", setup.timelines, f.Replay)
	}
	s := &Session{
		Version: opts.Servers[0].ProtocolVersion,
		// Several captured connections are replayed by reconnecting.
		reconnects:    f.Config != "" || (rr != nil && rr.setup.timelines > 1),
		replay:        rr,
		replayInbound: f.ReplayInbound,
		timeout:       f.Timeout,
		lost:          make(chan mqttclient.DisconnectEvent, 1),
		closed:        make(chan mqttclient.DisconnectEvent, 1),
		up:            make(chan struct{}),
		servers:       opts.Servers,
	}
	onPreConnect, onConnect, onDisconnect, onConnectError := h.OnPreConnect, h.OnConnect, h.OnDisconnect, h.OnConnectError
	if s.reconnects {
		h.OnPreConnect = func(c *mqttclient.Client) {
			i := c.ServerIndex()
			Logf("connecting to server %d of %d: %s", i+1, len(opts.Servers), opts.Servers[i].Address)
			if onPreConnect != nil {
				onPreConnect(c)
			}
		}
	}
	h.OnConnectError = func(c *mqttclient.Client, err error) {
		Logf("OnConnectError %v", err)
		if onConnectError != nil {
			onConnectError(c, err)
		}
	}
	h.OnConnect = func(c *mqttclient.Client, ack mqttclient.ConnAck) {
		Logf("OnConnect reason=0x%02x session_present=%v", ack.ReasonCode, ack.SessionPresent)
		s.setConnAck(c.ServerIndex(), ack)
		if s.reconnects && ack.ReasonCode == 0 {
			// Connect is not called, so log what it would.
			Logf("  connected to %s client_id=%q", opts.Servers[c.ServerIndex()].Address, c.ClientID())
			if p := ack.Properties; p != nil {
				Logf("  CONNACK properties:%s", ConnackProps(p))
				Logf("  in effect:%s", Negotiated(&opts.Servers[c.ServerIndex()], p))
			}
			s.upOnce.Do(func() { close(s.up) })
		}
		if onConnect != nil {
			onConnect(c, ack)
		}
	}
	h.OnDisconnect = func(c *mqttclient.Client, ev mqttclient.DisconnectEvent) {
		Logf("OnDisconnect err=%v reason=0x%02x", ev.Err, ev.ReasonCode)
		if ev.Properties != nil && ev.Properties.ReasonString != "" {
			Logf("  server reason string: %q", ev.Properties.ReasonString)
		}
		if onDisconnect != nil {
			onDisconnect(c, ev)
		}
		send(s.closed, ev)
		if !s.reconnects {
			send(s.lost, ev)
		}
	}
	s.C, err = mqttclient.New(opts, h)
	if err != nil {
		return nil, Setup(err)
	}
	return s, nil
}

// send delivers ev if ch has room. Only the first undelivered event matters.
func send(ch chan mqttclient.DisconnectEvent, ev mqttclient.DisconnectEvent) {
	select {
	case ch <- ev:
	default:
	}
}

func (s *Session) setConnAck(server int, ack mqttclient.ConnAck) {
	s.mu.Lock()
	s.ack, s.server = &ack, server
	if s.first == nil && ack.ReasonCode == 0 {
		s.first = &ack
	}
	s.mu.Unlock()
}

// Connection returns the latest CONNACK, or nil before one, and its server
// (before one, the first server).
func (s *Session) Connection() (mqttclient.Server, *mqttclient.ConnAck) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.servers[s.server], s.ack
}

// ParseExpectSession parses -expect-session: "" checks nothing; "0" or
// "1" is the Session Present flag that the first accepted CONNACK must
// have (see CheckSessionPresent).
func ParseExpectSession(v string, f *ConnFlags) (*bool, error) {
	var want bool
	switch v {
	case "":
		return nil, nil
	case "0":
	case "1":
		want = true
		if f.Clean && f.Config == "" {
			return nil, errors.New("-expect-session 1 needs -clean=false: a clean start never resumes a session")
		}
	default:
		return nil, fmt.Errorf("-expect-session must be 0 or 1, not %q", v)
	}
	return &want, nil
}

// CheckSessionPresent fails unless the Session Present flag of the first
// accepted CONNACK is want. With -config, later CONNACKs are not checked.
// A nil want checks nothing. Call it after Start.
func (s *Session) CheckSessionPresent(want *bool) error {
	if want == nil {
		return nil
	}
	s.mu.Lock()
	ack := s.first
	s.mu.Unlock()
	if ack == nil {
		return errors.New("-expect-session: no CONNACK accepted")
	}
	if ack.SessionPresent != *want {
		return fmt.Errorf("CONNACK session present is %d, want %d (-expect-session)", b2i(ack.SessionPresent), b2i(*want))
	}
	Logf("session present is %d, as expected", b2i(*want))
	return nil
}

func b2i(b bool) int {
	if b {
		return 1
	}
	return 0
}

// Reconnects reports whether the session reconnects by itself (-config).
func (s *Session) Reconnects() bool { return s.reconnects }

// Lost receives an event when the session is over without Disconnect: the
// connection ended or, with -config, Run gave up on every server (an Err
// that is a *SetupError).
func (s *Session) Lost() <-chan mqttclient.DisconnectEvent { return s.lost }

// Start connects. Without -config it is Connect. With -config it starts
// Run, which keeps reconnecting until Disconnect, and returns once the
// first connection is accepted.
func (s *Session) Start(ctx context.Context) error {
	s.startReplay()
	err := s.start(ctx)
	if err != nil {
		s.finishReplay()
	}
	return err
}

func (s *Session) start(ctx context.Context) error {
	if !s.reconnects {
		_, err := s.Connect(ctx)
		return err
	}
	// Run gets its own context so that Ctrl-C (ctx) ends only this wait:
	// once connected, the tool decides when to Disconnect, as without
	// -config.
	runCtx, stopRun := context.WithCancel(context.Background())
	s.stopRun = stopRun
	s.runDone = make(chan struct{})
	go func() {
		defer close(s.runDone)
		if err := s.C.Run(runCtx); err != nil && !errors.Is(err, context.Canceled) {
			Logf("giving up: %v", err)
			send(s.lost, mqttclient.DisconnectEvent{Err: Setup(err)})
		}
	}()
	select {
	case <-s.up:
		return nil
	case ev := <-s.lost:
		stopRun()
		return fmt.Errorf("connect: %w", ev.Err)
	case <-ctx.Done():
		stopRun()
		<-s.runDone
		return Setup(fmt.Errorf("connect: %w", ctx.Err()))
	}
}

// Connect connects once and logs the result.
func (s *Session) Connect(ctx context.Context) (mqttclient.ConnAck, error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	start := time.Now()
	ack, err := s.C.Connect(ctx)
	if err != nil {
		return ack, Setup(fmt.Errorf("connect: %w", err))
	}
	s.setConnAck(s.C.ServerIndex(), ack)
	Logf("connected in %v client_id=%q session_present=%v", Since(start), s.C.ClientID(), ack.SessionPresent)
	if p := ack.Properties; p != nil {
		Logf("  CONNACK properties:%s", ConnackProps(p))
		Logf("  in effect:%s", Negotiated(&s.servers[s.C.ServerIndex()], p))
	}
	return ack, nil
}

// Run runs the client's supervisor (Client.Run) until ctx ends, Disconnect
// is called or a permanent error. Ending ctx is not an error.
func (s *Session) Run(ctx context.Context) error {
	err := s.C.Run(ctx)
	if errors.Is(err, context.Canceled) {
		Logf("stopped")
		return nil
	}
	return Setup(err)
}

// Hold stays connected for d, until ctx ends (Ctrl-C), until a -replay
// capture has been played (see Played), or until the session is lost (see
// Lost), which is an error.
func (s *Session) Hold(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	Logf("holding connection for %v", d)
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
		Logf("interrupted")
	case <-s.Played():
		Logf("capture replayed")
	case ev := <-s.lost:
		return fmt.Errorf("connection lost: %w", ev.Err)
	}
	return nil
}

// Disconnect sends DISCONNECT with reason (with -config, it also stops Run)
// and waits for OnDisconnect, which runs on the client's dispatcher
// goroutine, so that its output is not lost when the process exits.
func (s *Session) Disconnect(reason byte) error {
	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()
	select {
	case <-s.closed: // an earlier connection's, with -config
	default:
	}
	connected := s.C.IsConnected()
	if err := s.C.Disconnect(ctx, reason, nil); err != nil {
		return fmt.Errorf("disconnect: %w", err)
	}
	if connected {
		Logf("disconnected")
		select {
		case <-s.closed:
		case <-ctx.Done():
			Logf("OnDisconnect not called within %v", s.timeout)
		}
	} else {
		Logf("stopped reconnecting")
	}
	if s.runDone != nil {
		s.stopRun()
		<-s.runDone
	}
	s.finishReplay()
	return nil
}

// ConnackProps lists the MQTT 5 CONNACK properties the server sent, in the
// order of the spec (MQTT 5.0 section 3.2.2.3). Absent properties keep their
// spec defaults and are not shown; an absent session_expiry means the server
// accepted the client's Session Expiry Interval. Authentication Data is never
// shown, since it may hold a credential.
func ConnackProps(p *mqttclient.Properties) string {
	var b strings.Builder
	if p.SessionExpiryIntervalFlag {
		fmt.Fprintf(&b, " session_expiry=%d", p.SessionExpiryInterval)
	}
	if p.ReceiveMaximum != 0 {
		fmt.Fprintf(&b, " receive_max=%d", p.ReceiveMaximum)
	}
	if p.MaximumQosFlag {
		fmt.Fprintf(&b, " max_qos=%d", p.MaximumQos)
	}
	if p.RetainAvailableFlag {
		fmt.Fprintf(&b, " retain_available=%d", p.RetainAvailable)
	}
	if p.MaximumPacketSize != 0 {
		fmt.Fprintf(&b, " max_packet=%d", p.MaximumPacketSize)
	}
	if p.AssignedClientID != "" {
		fmt.Fprintf(&b, " assigned_id=%q", p.AssignedClientID)
	}
	if p.TopicAliasMaximum != 0 {
		fmt.Fprintf(&b, " topic_alias_max=%d", p.TopicAliasMaximum)
	}
	if p.ReasonString != "" {
		fmt.Fprintf(&b, " reason_string=%q", p.ReasonString)
	}
	for _, u := range p.User {
		fmt.Fprintf(&b, " user[%q]=%q", u.Key, u.Val)
	}
	if p.WildcardSubAvailableFlag {
		fmt.Fprintf(&b, " wildcard_sub_available=%d", p.WildcardSubAvailable)
	}
	if p.SubIDAvailableFlag {
		fmt.Fprintf(&b, " sub_id_available=%d", p.SubIDAvailable)
	}
	if p.SharedSubAvailableFlag {
		fmt.Fprintf(&b, " shared_sub_available=%d", p.SharedSubAvailable)
	}
	if p.ServerKeepAliveFlag {
		fmt.Fprintf(&b, " server_keepalive=%d", p.ServerKeepAlive)
	}
	if p.ResponseInfo != "" {
		fmt.Fprintf(&b, " response_info=%q", p.ResponseInfo)
	}
	if p.ServerReference != "" {
		fmt.Fprintf(&b, " server_reference=%q", p.ServerReference)
	}
	if p.AuthenticationMethod != "" {
		fmt.Fprintf(&b, " auth_method=%q", p.AuthenticationMethod)
	}
	if b.Len() == 0 {
		return " (none)"
	}
	return b.String()
}

// Negotiated gives the session expiry and keepalive in effect after an MQTT 5
// CONNACK p from srv, in seconds, and where each came from. The server's value
// applies when the CONNACK carries one; otherwise the server accepted what srv
// requested. A Session Expiry Interval absent from CONNECT requests 0, and a
// keepalive of 0 means keepalive is off.
func Negotiated(srv *mqttclient.Server, p *mqttclient.Properties) string {
	var expiry uint32
	if cp := srv.ConnectProperties; cp != nil && cp.SessionExpiryIntervalFlag {
		expiry = cp.SessionExpiryInterval
	}
	return effective("session_expiry", expiry, p.SessionExpiryInterval, p.SessionExpiryIntervalFlag) +
		effective("keepalive", uint32(srv.KeepAlive), uint32(p.ServerKeepAlive), p.ServerKeepAliveFlag)
}

// effective formats one value for Negotiated.
func effective(name string, requested, server uint32, sent bool) string {
	if !sent {
		return fmt.Sprintf(" %s=%d (requested, accepted)", name, requested)
	}
	return fmt.Sprintf(" %s=%d (server, requested %d)", name, server, requested)
}

var (
	logMu  sync.Mutex
	logOut io.Writer = os.Stdout
)

// SetLogOutput directs Logf to w (stdout by default).
func SetLogOutput(w io.Writer) {
	logMu.Lock()
	logOut = w
	logMu.Unlock()
}

// Logf prints a timestamped line to stdout, or where SetLogOutput says.
func Logf(format string, args ...any) {
	line := fmt.Sprintf("%s %s\n", time.Now().Format("15:04:05.000"), fmt.Sprintf(format, args...))
	logMu.Lock()
	defer logMu.Unlock()
	io.WriteString(logOut, line)
}

// Since is the time since start, rounded for printing.
func Since(start time.Time) time.Duration {
	return time.Since(start).Round(time.Microsecond)
}
