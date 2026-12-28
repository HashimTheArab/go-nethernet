package nethernet

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"net"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/pion/sdp/v3"
	"github.com/pion/webrtc/v5"
)

// A dial fails once no answer arrives within the negotiation timeout, well before the caller's
// deadline, and does not signal an error to the server.
func TestDialFailsWithoutAnswerWithinNegotiationTimeout(t *testing.T) {
	const timeout = 200 * time.Millisecond
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	signaling := &recordingSignaling{id: "client", ctx: t.Context(), signals: make(chan *Signal, 64)}
	start := time.Now()
	_, err := (Dialer{NegotiationTimeout: timeout}).DialContext(ctx, "server", signaling)
	if !errors.Is(err, ErrNoAnswer) {
		t.Fatalf("DialContext() error = %v, want %v", err, ErrNoAnswer)
	}
	var signalErr *signalError
	if errors.As(err, &signalErr) {
		t.Fatalf("DialContext() error = %v, want no code signaled to the server", err)
	}
	if elapsed := time.Since(start); elapsed < timeout {
		t.Fatalf("dial failed after %s, before the %s timeout", elapsed, timeout)
	}
	for {
		select {
		case signal := <-signaling.signals:
			if signal.Type == SignalTypeError {
				t.Fatalf("signaled error %s to the server", signal.Data)
			}
		default:
			return
		}
	}
}

// A dial whose ICE never connects fails with ErrICEConnectFailed so a caller can fall back.
func TestDialICEConnectFailureReturnsSentinel(t *testing.T) {
	t.Parallel()
	// A UDP socket that drops every packet: the dialer's connectivity checks get no reply.
	silent, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = silent.Close() })
	host, port, _ := net.SplitHostPort(silent.LocalAddr().String())

	client, server := newMemorySignalingPair("client", "server")
	t.Cleanup(client.close)
	t.Cleanup(server.close)

	// The listener bundles its candidates in the answer (non-trickle); the wrapper rewrites them to
	// the silent socket. Dropping the dialer's own candidates keeps the listener from reaching it
	// through a peer-reflexive check, so ICE has nowhere to connect.
	l, err := (ListenConfig{AllowAnonymous: true, DisableTrickleICE: true, Log: slog.New(slog.DiscardHandler)}).
		Listen(silentCandidateSignaling{Signaling: server, host: host, port: port})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })

	settings := NewSettingEngine()
	settings.SetICETimeouts(100*time.Millisecond, 300*time.Millisecond, 50*time.Millisecond)
	d := Dialer{
		API:                     webrtc.NewAPI(webrtc.WithSettingEngine(settings)),
		AllowIdentitylessServer: true,
		Log:                     slog.New(slog.DiscardHandler),
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	conn, err := d.DialContext(ctx, server.NetworkID(), noCandidatesSignaling{client})
	if conn != nil {
		_ = conn.Close()
	}
	if !errors.Is(err, ErrICEConnectFailed) {
		t.Fatalf("DialContext() error = %v, want ErrICEConnectFailed", err)
	}
	if errors.Is(err, ErrNoAnswer) {
		t.Fatalf("DialContext() error = %v, want an ICE failure, not a missing answer", err)
	}
	// The listener's answer carried its host candidates, all rewritten to the silent IPv4 socket.
	var iceErr *ICEConnectError
	if !errors.As(err, &iceErr) {
		t.Fatalf("DialContext() error = %v, want an *ICEConnectError", err)
	}
	if iceErr.Remote.HostIPv4 == 0 || iceErr.Remote.Relay != 0 {
		t.Fatalf("ICEConnectError.Remote = %+v, want IPv4 host candidates only", iceErr.Remote)
	}
	// The agent drops its candidates when it fails; the dialer's own host candidates still count.
	if iceErr.Local.HostIPv4+iceErr.Local.HostIPv6 == 0 {
		t.Fatalf("ICEConnectError.Local = %+v, want the dialer's host candidates", iceErr.Local)
	}
	if strings.Contains(err.Error(), host) || strings.Contains(err.Error(), port) {
		t.Fatalf("DialContext() error = %q, want no candidate address", err)
	}
}

// A candidate summary counts each kind without its address and names only the kinds present.
func TestCandidateSummary(t *testing.T) {
	t.Parallel()
	got := summarizeCandidates([]webrtc.ICECandidate{
		{Typ: webrtc.ICECandidateTypeHost, Address: "192.0.2.1"},
		{Typ: webrtc.ICECandidateTypeHost, Address: "192.0.2.2"},
		{Typ: webrtc.ICECandidateTypeHost, Address: "2001:db8::1"},
		{Typ: webrtc.ICECandidateTypeHost, Address: "0b9f6d4e-3f0a-4c6e-9b1a-1e2f3a4b5c6d.local"},
		{Typ: webrtc.ICECandidateTypeHost, Address: "::ffff:192.0.2.3"},
		{Typ: webrtc.ICECandidateTypeHost, Address: "redacted-ip.invalid"},
		{Typ: webrtc.ICECandidateTypeSrflx, Address: "198.51.100.1"},
		{Typ: webrtc.ICECandidateTypePrflx, Address: "198.51.100.2"},
		{Typ: webrtc.ICECandidateTypeRelay, Address: "203.0.113.1"},
	})
	want := CandidateSummary{HostIPv4: 3, HostIPv6: 1, HostMDNS: 2, ServerReflexive: 1, Relay: 1}
	if got != want {
		t.Fatalf("summarizeCandidates() = %+v, want %+v", got, want)
	}
	for i := range reflect.TypeFor[CandidateSummary]().NumField() {
		if reflect.ValueOf(got).Field(i).IsZero() {
			t.Fatalf("summarizeCandidates() left %v zero, want a fixture candidate for every field", reflect.TypeFor[CandidateSummary]().Field(i).Name)
		}
	}
	if s := got.String(); s != "host4=3 host6=1 mdns=2 srflx=1 relay=1" {
		t.Fatalf("String() = %q", s)
	}
	if s := (CandidateSummary{ServerReflexive: 1}).String(); s != "srflx=1" {
		t.Fatalf("String() = %q, want only the non-zero kind", s)
	}
	if s := (CandidateSummary{}).String(); s != "none" {
		t.Fatalf("String() = %q, want none", s)
	}
}

// String names every CandidateSummary field, so a new kind cannot be left out of its hand-kept list.
func TestCandidateSummaryStringNamesEveryField(t *testing.T) {
	t.Parallel()
	seen := make(map[string]string)
	for i := range reflect.TypeFor[CandidateSummary]().NumField() {
		var s CandidateSummary
		reflect.ValueOf(&s).Elem().Field(i).SetInt(7)
		name := reflect.TypeFor[CandidateSummary]().Field(i).Name
		got := s.String()
		kind, ok := strings.CutSuffix(got, "=7")
		if !ok || strings.Contains(kind, " ") {
			t.Fatalf("String() with only %v set = %q, want one kind=7", name, got)
		}
		if other, dup := seen[kind]; dup {
			t.Fatalf("String() names %v and %v both %q", other, name, kind)
		}
		seen[kind] = name
	}
}

// A dial the server rejects with a terminal error signal is not mistaken for unreachability: it is
// neither ErrICEConnectFailed nor ErrNoAnswer, so a caller keeps probing instead of falling back.
func TestDialRemoteRejectionIsNotUnreachable(t *testing.T) {
	t.Parallel()
	client, server := newMemorySignalingPair("client", "server")
	t.Cleanup(client.close)
	t.Cleanup(server.close)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	_, err := (Dialer{ConnectionID: 7, Log: slog.New(slog.DiscardHandler)}).
		DialContext(ctx, server.NetworkID(), rejectingSignaling{memorySignaling: client, code: ErrorCodeGenericFailure})
	if err == nil {
		t.Fatal("DialContext() succeeded, want the remote rejection")
	}
	if errors.Is(err, ErrICEConnectFailed) || errors.Is(err, ErrNoAnswer) {
		t.Fatalf("DialContext() error = %v, want neither ErrICEConnectFailed nor ErrNoAnswer", err)
	}
}

// silentCandidateSignaling rewrites a listener's answer candidate addresses to a socket that drops
// every packet, so a dialer's ICE can never connect to it.
type silentCandidateSignaling struct {
	Signaling
	host, port string
}

// Signal rewrites answer candidates before forwarding; other signals pass through unchanged.
func (s silentCandidateSignaling) Signal(ctx context.Context, signal *Signal) error {
	if signal.Type == SignalTypeAnswer {
		rewritten := *signal
		rewritten.Data = rewriteCandidateAddresses(signal.Data, s.host, s.port)
		signal = &rewritten
	}
	return s.Signaling.Signal(ctx, signal)
}

// rewriteCandidateAddresses points every a=candidate line in an SDP at host:port.
func rewriteCandidateAddresses(sdp, host, port string) string {
	lines := strings.Split(sdp, "\r\n")
	for i, line := range lines {
		if fields := strings.Fields(line); strings.HasPrefix(line, "a=candidate:") && len(fields) > 5 {
			fields[4], fields[5] = host, port
			lines[i] = strings.Join(fields, " ")
		}
	}
	return strings.Join(lines, "\r\n")
}

// Like vanilla, a client that cannot use an answer closes locally and tells the server nothing.
func TestDialBadAnswerSignalsNoError(t *testing.T) {
	client, server := newMemorySignalingPair("client", "server")
	t.Cleanup(client.close)
	t.Cleanup(server.close)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if _, err := (Dialer{}).DialContext(ctx, "server", badAnswerSignaling{client}); err == nil {
		t.Fatal("DialContext() accepted a malformed answer")
	}
	time.Sleep(50 * time.Millisecond)
	if got := client.signalCount(SignalTypeError); got != 0 {
		t.Fatalf("signaled %d errors to the server, want none", got)
	}
}

// badAnswerSignaling answers a dialer's offer with something that is not an SDP.
type badAnswerSignaling struct{ *memorySignaling }

// Signal forwards the signal and answers an offer with a malformed answer.
func (s badAnswerSignaling) Signal(ctx context.Context, signal *Signal) error {
	if err := s.memorySignaling.Signal(ctx, signal); err != nil {
		return err
	}
	if signal.Type == SignalTypeOffer {
		s.deliver(ctx, &Signal{
			Type:         SignalTypeAnswer,
			Data:         "not an sdp",
			NetworkID:    signal.NetworkID,
			ConnectionID: signal.ConnectionID,
		})
	}
	return nil
}

// rejectingSignaling answers a dialer's offer with a terminal error signal, as a server refusing
// the connection does.
type rejectingSignaling struct {
	*memorySignaling
	code int
}

// Signal forwards the offer and then notifies the dialer of a rejection.
func (s rejectingSignaling) Signal(ctx context.Context, signal *Signal) error {
	if err := s.memorySignaling.Signal(ctx, signal); err != nil {
		return err
	}
	if signal.Type == SignalTypeOffer {
		s.deliver(ctx, &Signal{
			Type:         SignalTypeError,
			Data:         strconv.Itoa(s.code),
			NetworkID:    signal.NetworkID,
			ConnectionID: signal.ConnectionID,
		})
	}
	return nil
}

// The default negotiation timeout is vanilla's ten seconds.
func TestDefaultNegotiationTimeout(t *testing.T) {
	if DefaultNegotiationTimeout != 10*time.Second {
		t.Fatalf("DefaultNegotiationTimeout = %s, want 10s", DefaultNegotiationTimeout)
	}
}

// A server that trickles no candidates is still reached through peer-reflexive checks.
func TestDialConnectsWithoutRemoteCandidates(t *testing.T) {
	client, server := newMemorySignalingPair("client", "server")
	t.Cleanup(client.close)
	t.Cleanup(server.close)
	_, clientConn, serverConn := dialAcceptedListener(t, client, noCandidatesSignaling{server})
	checkConnPayload(t, clientConn, serverConn, []byte("reached without server candidates"))
}

// Unreliable messages ignore their segment header and arrive through the same queue as reliable ones.
func TestUnreliableMessagesShareTheReceiveQueue(t *testing.T) {
	conn := &Conn{packets: make(chan []byte, 1)}
	conn.ctx, conn.cancel = context.WithCancelCause(t.Context())
	ch := &dataChannel{reliability: MessageReliabilityUnreliable, message: &message{}, packets: conn.packets, close: make(chan struct{})}
	if err := ch.handleMessage([]byte{5, 'x'}); err != nil {
		t.Fatalf("handleMessage([5 x]) error = %v", err)
	}
	got, err := conn.ReadPacket()
	if err != nil || string(got) != "x" {
		t.Fatalf("ReadPacket() = %q, %v, want %q", got, err, "x")
	}
	if err := ch.handleMessage([]byte{0}); err == nil {
		t.Fatal("handleMessage accepted a message without payload")
	}
}

// noCandidatesSignaling drops the candidates a server trickles.
type noCandidatesSignaling struct{ Signaling }

// Signal forwards every signal except candidates.
func (s noCandidatesSignaling) Signal(ctx context.Context, signal *Signal) error {
	if signal.Type == SignalTypeCandidate {
		return nil
	}
	return s.Signaling.Signal(ctx, signal)
}

// recordingSignaling accepts every signal and never answers.
type recordingSignaling struct {
	id      string
	ctx     context.Context
	signals chan *Signal
}

func (s *recordingSignaling) Signal(ctx context.Context, signal *Signal) error {
	select {
	case s.signals <- signal:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

func (*recordingSignaling) Notify(Notifier) func()                            { return func() {} }
func (s *recordingSignaling) Context() context.Context                        { return s.ctx }
func (*recordingSignaling) Credentials(context.Context) (*Credentials, error) { return nil, nil }
func (s *recordingSignaling) NetworkID() string                               { return s.id }
func (*recordingSignaling) PongData([]byte)                                   {}

// TestOfferValuesMatchVanilla checks the values of a default Dialer's offer against those of 1.26.71 on Windows,
// whose first IPv4 host candidate has priority 2122260223.
func TestOfferValuesMatchVanilla(t *testing.T) {
	credentials := map[string]bool{}
	for range 8 { // a random session ID exceeds an int64 half of the time
		signaling := &recordingSignaling{id: "1", ctx: context.Background(), signals: make(chan *Signal, 64)}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			defer close(done)
			_, _ = Dialer{DisableTrickleICE: true}.DialContext(ctx, "2", signaling)
		}()
		var offer *Signal
		select {
		case offer = <-signaling.signals:
		case <-time.After(10 * time.Second):
		}
		cancel()
		<-done
		if offer == nil {
			t.Fatal("no offer was signaled")
		}

		var d sdp.SessionDescription
		if err := d.UnmarshalString(offer.Data); err != nil {
			t.Fatal(err)
		}
		if d.Origin.SessionID > math.MaxInt64 {
			t.Errorf("session ID %d exceeds an int64", d.Origin.SessionID)
		}
		media := d.MediaDescriptions[0]
		ufrag, _ := media.Attribute("ice-ufrag")
		pwd, _ := media.Attribute("ice-pwd")
		if !regexp.MustCompile(`^[A-Za-z0-9+/]{4} [A-Za-z0-9+/]{24}$`).MatchString(ufrag + " " + pwd) {
			t.Errorf("credentials %q %q are not 4 and 24 ICE characters", ufrag, pwd)
		}
		if credentials[pwd] {
			t.Error("two dials share a password")
		}
		credentials[pwd] = true
		candidates := 0
		for _, attribute := range media.Attributes {
			if attribute.Key != sdp.AttrKeyCandidate {
				continue
			}
			candidates++
			if strings.Contains(attribute.Value+" ", " network-id 0 ") {
				t.Errorf("candidate %q has network ID 0", attribute.Value)
			}
			priority, err := strconv.ParseUint(strings.Fields(attribute.Value)[3], 10, 32)
			if err != nil {
				t.Fatal(err)
			}
			if adapter := priority >> 16 & 0xff; adapter > 127 {
				t.Errorf("candidate %q ranks its adapter %d, above libwebrtc's 127", attribute.Value, adapter)
			}
		}
		if candidates == 0 {
			t.Skip("this machine has no host candidate to offer")
		}
	}
	// pion's priority for a first IPv4 host candidate becomes the game's.
	first := webrtc.ICECandidate{Typ: webrtc.ICECandidateTypeHost, Protocol: webrtc.ICEProtocolUDP, Priority: 126<<24 | 0xff1e<<8 | 255}
	if got := vanillaPriority(first); got != 2122260223 {
		t.Errorf("first host priority = %d, want 2122260223", got)
	}
	relay := webrtc.ICECandidate{Typ: webrtc.ICECandidateTypeRelay, Protocol: webrtc.ICEProtocolUDP, Priority: 1<<23 | 5}
	if got := vanillaPriority(relay); got != relay.Priority {
		t.Errorf("relay priority = %d, want it unchanged", got)
	}
}
