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

	"github.com/pion/ice/v5"
	"github.com/pion/sdp/v3"
	"github.com/pion/stun/v5"
	"github.com/pion/transport/v5"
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

// TestCandidateValuesBySignalingRole checks the offer and answer on the wire in both gathering modes.
func TestCandidateValuesBySignalingRole(t *testing.T) {
	for _, mode := range []struct {
		name   string
		inline bool
		reuse  bool
	}{
		{name: "trickle"},
		{name: "inline", inline: true},
		{name: "trickle-reused-signals", reuse: true},
	} {
		t.Run(mode.name, func(t *testing.T) {
			inline := mode.inline
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			client, server := newMemorySignalingPair("client", "server")
			defer client.close()
			defer server.close()
			offers, answers := make(candidateSignals, 2), make(candidateSignals, 2)
			defer server.Notify(offers)()
			defer client.Notify(answers)()

			settings := NewSettingEngine()
			settings.SetIncludeLoopbackCandidate(true)
			settings.SetNetworkTypes([]webrtc.NetworkType{webrtc.NetworkTypeUDP4})
			settings.SetNet(&listedNet{all: []*transport.Interface{
				testInterface(t, "lo", running|net.FlagLoopback, "127.0.0.1/8"),
			}})
			api := webrtc.NewAPI(webrtc.WithSettingEngine(settings))
			var dialSignaling, listenSignaling Signaling = client, server
			if mode.reuse {
				dialSignaling = reuseNegotiationSignal{client}
				listenSignaling = reuseNegotiationSignal{server}
			}
			listener, err := (ListenConfig{API: api, AllowAnonymous: true, DisableTrickleICE: inline}).Listen(listenSignaling)
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			conn, err := (Dialer{API: api, DisableTrickleICE: inline}).DialContext(ctx, server.NetworkID(), dialSignaling)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()

			for _, side := range []struct {
				signals    candidateSignals
				signalType string
				networkID  string
			}{{offers, SignalTypeOffer, "1"}, {answers, SignalTypeAnswer, "0"}} {
				signal := side.signals.next(t, ctx)
				if signal.Type != side.signalType {
					t.Fatalf("signal type = %s, want %s", signal.Type, side.signalType)
				}
				var desc sdp.SessionDescription
				if err := desc.UnmarshalString(signal.Data); err != nil {
					t.Fatal(err)
				}
				line, bundled := desc.MediaDescriptions[0].Attribute(sdp.AttrKeyCandidate)
				if bundled != inline {
					t.Fatalf("%s contains an inline candidate = %v, want %v", side.signalType, bundled, inline)
				}
				if !inline {
					candidate := side.signals.next(t, ctx)
					if candidate.Type != SignalTypeCandidate {
						t.Fatalf("signal after %s = %s, want candidate", side.signalType, candidate.Type)
					}
					line = strings.TrimPrefix(candidate.Data, "candidate:")
				}
				candidate, err := ice.UnmarshalCandidate(line)
				if err != nil {
					t.Fatal(err)
				}
				if id, ok := candidate.GetExtension("network-id"); !ok || id.Value != side.networkID {
					t.Errorf("%s candidate network-id = %q, want %s", side.signalType, id.Value, side.networkID)
				}
				const wantPriority = 0x7eff1eff
				if candidate.Priority() != wantPriority {
					t.Errorf("%s candidate priority = %#x, want %#x", side.signalType, candidate.Priority(), wantPriority)
				}
			}
		})
	}
}

// reuseNegotiationSignal overwrites the signal after the peer receives its copy.
type reuseNegotiationSignal struct{ *memorySignaling }

func (s reuseNegotiationSignal) Signal(ctx context.Context, signal *Signal) error {
	if err := s.memorySignaling.Signal(ctx, signal); err != nil {
		return err
	}
	switch signal.Type {
	case SignalTypeOffer:
		signal.Type = SignalTypeAnswer
	case SignalTypeAnswer:
		signal.Type = SignalTypeOffer
	}
	return nil
}

// candidateSignals records negotiation messages alongside the real signaling subscriber.
type candidateSignals chan Signal

// NotifySignal records a signal without blocking its delivery to other subscribers.
func (signals candidateSignals) NotifySignal(signal *Signal) bool {
	switch signal.Type {
	case SignalTypeOffer, SignalTypeAnswer, SignalTypeCandidate:
		select {
		case signals <- *signal:
			return true
		default:
		}
	}
	return false
}

// next reads a recorded signal within the test's negotiation deadline.
func (signals candidateSignals) next(t *testing.T, ctx context.Context) Signal {
	t.Helper()
	select {
	case signal := <-signals:
		return signal
	case <-ctx.Done():
		t.Fatal("timed out receiving a signaling message")
		return Signal{}
	}
}

// A default dialer uses fresh ICE credentials and a session ID that fits an int64.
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
		checkOfferCandidates(t, media)
	}
}

// checkOfferCandidates returns the first UDP IPv4 host, if the machine has one.
func checkOfferCandidates(t *testing.T, media *sdp.MediaDescription) ice.Candidate {
	t.Helper()
	var first ice.Candidate
	id := 0
	for _, attr := range media.Attributes {
		if !attr.IsICECandidate() {
			continue
		}
		candidate, err := ice.UnmarshalCandidate(attr.Value)
		if err != nil {
			t.Fatal(err)
		}
		id++
		if network, ok := candidate.GetExtension("network-id"); !ok || network.Value != strconv.Itoa(id) {
			t.Errorf("candidate %d has network-id %q, want %d", id, network.Value, id)
		}
		if first == nil && candidate.Type() == ice.CandidateTypeHost && candidate.NetworkType() == ice.NetworkTypeUDP4 {
			first = candidate
			// ICE computes a default for a zero priority, so check the wire value.
			if got := strings.Fields(attr.Value)[3]; got != "2130648831" {
				t.Errorf("first UDP IPv4 host priority = %s, want 2130648831", got)
			}
		}
	}
	return first
}

// A connectivity check keeps the offered local preference and uses the peer-reflexive type (RFC 8445 §7.1.1).
func TestOfferPriorityMatchesBindingRequest(t *testing.T) {
	probe, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer probe.Close()
	addr := probe.LocalAddr().(*net.UDPAddr)
	answer := testAnswerDescription([]string{addr.IP.String()})
	answer.Candidates[0].Port = uint16(addr.Port)
	data, err := answer.Encode()
	if err != nil {
		t.Fatal(err)
	}

	settings := NewSettingEngine()
	settings.SetIncludeLoopbackCandidate(true)
	settings.SetNet(&listedNet{all: []*transport.Interface{
		testInterface(t, "lo", running|net.FlagLoopback, "127.0.0.1/8"),
	}})
	dialer := Dialer{
		API:                     webrtc.NewAPI(webrtc.WithSettingEngine(settings)),
		ConnectionID:            1,
		AllowIdentitylessServer: true,
		DisableTrickleICE:       true,
	}
	client, server := newMemorySignalingPair("client", "server")
	defer client.close()
	defer server.close()
	offers, stop := dialer.notifySignals(client.NetworkID(), server)
	defer stop()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	done := make(chan struct{})
	go func() {
		defer close(done)
		if _, err := dialer.DialContext(ctx, server.NetworkID(), client); ctx.Err() == nil {
			t.Errorf("dial ended before cancellation: %v", err)
		}
	}()
	defer func() {
		cancel()
		<-done
	}()

	var offer sdp.SessionDescription
	select {
	case signal := <-offers:
		if err := offer.UnmarshalString(signal.Data); err != nil {
			t.Fatal(err)
		}
	case <-done:
		t.Fatal("dial ended without an offer")
	}
	host := checkOfferCandidates(t, offer.MediaDescriptions[0])
	if host == nil {
		t.Fatal("offer has no UDP IPv4 host candidate")
	}
	if err := server.Signal(ctx, &Signal{
		Type:         SignalTypeAnswer,
		NetworkID:    client.NetworkID(),
		ConnectionID: dialer.ConnectionID,
		Data:         string(data),
	}); err != nil {
		t.Fatal(err)
	}

	deadline, _ := ctx.Deadline()
	if err := probe.SetReadDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	var buf [1500]byte
	n, from, err := probe.ReadFromUDP(buf[:])
	if err != nil {
		t.Fatal(err)
	}
	if from.IP.String() != host.Address() || from.Port != host.Port() {
		t.Fatalf("check from %s, want offered host %s:%d", from, host.Address(), host.Port())
	}
	var request stun.Message
	if err := stun.Decode(buf[:n], &request); err != nil {
		t.Fatal(err)
	}
	if request.Type != stun.BindingRequest {
		t.Fatalf("STUN type = %v, want Binding Request", request.Type)
	}
	var priority ice.PriorityAttr
	if err := priority.GetFrom(&request); err != nil {
		t.Fatal(err)
	}
	if want := 0x6e000000 | host.Priority()&0xffffff; uint32(priority) != want {
		t.Errorf("Binding Request PRIORITY = %#08x, want %#08x for SDP priority %#08x", priority, want, host.Priority())
	}
}
