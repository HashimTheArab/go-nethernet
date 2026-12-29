package nethernet

import (
	"context"
	"errors"
	"net"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/pion/sdp/v3"
	"github.com/pion/turn/v6"
	"github.com/pion/webrtc/v5"
)

func TestClosedWriteError(t *testing.T) {
	t.Run("preserves cause", func(t *testing.T) {
		cause := errors.New("nethernet transport closed")
		err := closedWriteError(cause)
		if !errors.Is(err, net.ErrClosed) {
			t.Fatalf("closedWriteError(cause) = %v, want net.ErrClosed", err)
		}
		if !errors.Is(err, cause) {
			t.Fatalf("closedWriteError(cause) = %v, want cause %v", err, cause)
		}
	})

	t.Run("already closed", func(t *testing.T) {
		err := closedWriteError(net.ErrClosed)
		if !errors.Is(err, net.ErrClosed) {
			t.Fatalf("closedWriteError(net.ErrClosed) = %v, want net.ErrClosed", err)
		}
	})
}

func TestConnReadKeepsRemainderWhenBufferIsShort(t *testing.T) {
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)

	conn := &Conn{ctx: ctx, packets: make(chan []byte, 1)}
	conn.packets <- []byte("hello")

	b := make([]byte, 2)
	n, err := conn.Read(b)
	if err != nil {
		t.Fatalf("first Read() error = %v, want nil", err)
	}
	if got := string(b[:n]); got != "he" {
		t.Fatalf("first Read() = %q, want %q", got, "he")
	}

	n, err = conn.Read(b)
	if err != nil {
		t.Fatalf("second Read() error = %v, want nil", err)
	}
	if got := string(b[:n]); got != "ll" {
		t.Fatalf("second Read() = %q, want %q", got, "ll")
	}

	n, err = conn.Read(b)
	if err != nil {
		t.Fatalf("third Read() error = %v, want nil", err)
	}
	if got := string(b[:n]); got != "o" {
		t.Fatalf("third Read() = %q, want %q", got, "o")
	}
}

// TestReceiveKeepsOrderAfterStop covers a reader still waiting for a packet while the Conn closes:
// a packet completed after stop must not overtake one already queued in pending.
func TestReceiveKeepsOrderAfterStop(t *testing.T) {
	for range 200 {
		ctx, cancel := context.WithCancelCause(context.Background())
		ch := &dataChannel{
			message:  &message{},
			packets:  make(chan []byte),
			close:    make(chan struct{}),
			readDone: make(chan struct{}),
		}
		conn := &Conn{ctx: ctx}
		conn.storeChannel(MessageReliabilityReliable, ch)

		ch.stop()
		if err := ch.handleMessage([]byte("\x00first")); err != nil {
			t.Fatalf("handleMessage(first) error = %v", err)
		}
		got := make(chan string, 1)
		go func() {
			pk, _ := conn.ReadPacket()
			got <- string(pk)
		}()
		runtime.Gosched()
		if err := ch.handleMessage([]byte("\x00second")); err != nil {
			t.Fatalf("handleMessage(second) error = %v", err)
		}
		ch.endRead()
		cancel(net.ErrClosed)
		if pk := <-got; pk != "first" {
			t.Fatalf("ReadPacket() = %q, want %q", pk, "first")
		}
	}
}

// A closed Conn can be retained, so packets it has returned must not stay reachable from the queue.
func TestTakePendingReleasesPackets(t *testing.T) {
	first, second := []byte("first"), []byte("second")
	backing := [][]byte{first, second}
	ch := &dataChannel{pending: backing}

	if pk, ok := ch.takePending(); !ok || string(pk) != "first" {
		t.Fatalf("takePending() = %q, %v", pk, ok)
	}
	if backing[0] != nil {
		t.Fatal("taken packet is still referenced by the queue's backing array")
	}
	if _, ok := ch.takePending(); !ok {
		t.Fatal("second takePending() found nothing")
	}
	if ch.pending != nil {
		t.Fatalf("empty queue keeps its backing array: %#v", ch.pending)
	}
	if pk, ok := ch.takePending(); ok {
		t.Fatalf("takePending() on an empty queue = %q", pk)
	}
}

// An unsegmented message arrives in the slice Pion handed over, not in a copy of it.
func TestHandleMessageDeliversWithoutCopy(t *testing.T) {
	ch := &dataChannel{message: &message{}, packets: make(chan []byte, 1), close: make(chan struct{})}
	b := []byte("\x00packet")
	if err := ch.handleMessage(b); err != nil {
		t.Fatalf("handleMessage() error = %v", err)
	}
	if pk := <-ch.packets; string(pk) != "packet" || &pk[0] != &b[1] {
		t.Fatalf("delivered %q in a copy, want %q in the received slice", pk, "packet")
	}
}

// Both data channels share one receive queue, so packets left on either must survive the closure.
func TestReceiveReturnsPendingPacketsFromBothChannels(t *testing.T) {
	ctx, cancel := context.WithCancelCause(context.Background())
	conn := &Conn{ctx: ctx}
	for r, data := range map[MessageReliability]string{MessageReliabilityReliable: "\x00reliable", MessageReliabilityUnreliable: "\x05unreliable"} {
		ch := &dataChannel{reliability: r, message: &message{}, close: make(chan struct{}), readDone: make(chan struct{})}
		conn.storeChannel(r, ch)
		ch.stop()
		if err := ch.handleMessage([]byte(data)); err != nil {
			t.Fatalf("handleMessage(%q) error = %v", data, err)
		}
		ch.endRead()
	}
	cancel(net.ErrClosed)

	got := make(map[string]bool)
	for range 2 {
		pk, err := conn.ReadPacket()
		if err != nil {
			t.Fatalf("ReadPacket() error = %v", err)
		}
		got[string(pk)] = true
	}
	if !got["reliable"] || !got["unreliable"] {
		t.Fatalf("ReadPacket() returned %v, want both packets", got)
	}
	if _, err := conn.ReadPacket(); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("ReadPacket() after the final packet error = %v, want net.ErrClosed", err)
	}
}

func TestIsTerminalICEState(t *testing.T) {
	for state, terminal := range map[webrtc.ICETransportState]bool{
		webrtc.ICETransportStateUnknown:      false,
		webrtc.ICETransportStateNew:          false,
		webrtc.ICETransportStateChecking:     false,
		webrtc.ICETransportStateConnected:    false,
		webrtc.ICETransportStateCompleted:    false,
		webrtc.ICETransportStateDisconnected: false,
		webrtc.ICETransportStateFailed:       true,
		webrtc.ICETransportStateClosed:       true,
	} {
		if got := isTerminalICEState(state); got != terminal {
			t.Errorf("isTerminalICEState(%s) = %t, want %t", state, got, terminal)
		}
	}
}

func TestParseRemoteCandidateRelatedAddress(t *testing.T) {
	const relay = "candidate:1 1 udp 1234 192.0.2.1 5000 typ relay raddr 192.0.2.2 rport "
	got, err := parseRemoteCandidate(relay + "6000 generation 0")
	if err != nil {
		t.Fatal(err)
	}
	if got.RelatedAddress != "192.0.2.2" || got.RelatedPort != 6000 {
		t.Fatalf("related address = %s:%d, want 192.0.2.2:6000", got.RelatedAddress, got.RelatedPort)
	}
	if _, err := parseRemoteCandidate(relay + "65536"); err == nil {
		t.Fatal("accepted an out-of-range related port")
	}
}

func TestDescriptionDefaultCandidate(t *testing.T) {
	relay := webrtc.ICECandidate{
		Protocol:  webrtc.ICEProtocolUDP,
		Component: uint16(webrtc.ICEComponentRTP),
		Typ:       webrtc.ICECandidateTypeRelay,
		Address:   "203.0.113.1",
		Port:      40000,
	}
	ipv6Relay := webrtc.ICECandidate{
		Protocol:  webrtc.ICEProtocolUDP,
		Component: uint16(webrtc.ICEComponentRTP),
		Typ:       webrtc.ICECandidateTypeRelay,
		Address:   "2001:db8::2",
		Port:      40004,
	}
	ipv4Reflexive := webrtc.ICECandidate{
		Protocol:  webrtc.ICEProtocolUDP,
		Component: uint16(webrtc.ICEComponentRTP),
		Typ:       webrtc.ICECandidateTypeSrflx,
		Address:   "203.0.113.2",
		Port:      40002,
	}
	ipv4Host := webrtc.ICECandidate{
		Protocol:  webrtc.ICEProtocolUDP,
		Component: uint16(webrtc.ICEComponentRTP),
		Typ:       webrtc.ICECandidateTypeHost,
		Address:   "192.0.2.1",
		Port:      40003,
	}
	ipv4Host2 := ipv4Host
	ipv4Host2.Address = "192.0.2.2"
	ipv4Host2.Port = 40005
	hostname := ipv4Host
	hostname.Address = "host.local"
	hostnameRelay := relay
	hostnameRelay.Address = "relay.local"
	tcpHost := ipv4Host
	tcpHost.Protocol = webrtc.ICEProtocolTCP
	rtcpHost := ipv4Host
	rtcpHost.Component = uint16(webrtc.ICEComponentRTCP)

	for _, test := range []struct {
		name       string
		candidates []webrtc.ICECandidate
		want       webrtc.ICECandidate
		wantOK     bool
	}{
		{
			name:       "relay only",
			candidates: []webrtc.ICECandidate{relay},
			want:       relay,
			wantOK:     true,
		},
		{
			name:       "IPv4 replaces higher-preference IPv6",
			candidates: []webrtc.ICECandidate{ipv6Relay, ipv4Host},
			want:       ipv4Host,
			wantOK:     true,
		},
		{
			name:       "IPv4 remains over higher-preference IPv6",
			candidates: []webrtc.ICECandidate{ipv4Host, ipv6Relay},
			want:       ipv4Host,
			wantOK:     true,
		},
		{
			name:       "relay wins within address family",
			candidates: []webrtc.ICECandidate{ipv4Host, ipv4Reflexive, relay},
			want:       relay,
			wantOK:     true,
		},
		{
			name:       "server reflexive replaces host within address family",
			candidates: []webrtc.ICECandidate{ipv4Host, ipv4Reflexive},
			want:       ipv4Reflexive,
			wantOK:     true,
		},
		{
			name:       "lower preference loses within address family",
			candidates: []webrtc.ICECandidate{relay, ipv4Reflexive, ipv4Host},
			want:       relay,
			wantOK:     true,
		},
		{
			name:       "equal preference keeps first candidate",
			candidates: []webrtc.ICECandidate{ipv4Host, ipv4Host2},
			want:       ipv4Host,
			wantOK:     true,
		},
		{
			name:       "hostname candidate participates in selection",
			candidates: []webrtc.ICECandidate{hostname},
			want:       hostname,
			wantOK:     true,
		},
		{
			name:       "higher-preference hostname replaces IPv4",
			candidates: []webrtc.ICECandidate{ipv4Host, hostnameRelay},
			want:       hostnameRelay,
			wantOK:     true,
		},
		{
			name:       "IPv4 replaces higher-preference hostname",
			candidates: []webrtc.ICECandidate{hostnameRelay, ipv4Host},
			want:       ipv4Host,
			wantOK:     true,
		},
		{
			name:       "TCP candidate is not eligible",
			candidates: []webrtc.ICECandidate{tcpHost},
		},
		{
			name:       "RTCP candidate is not eligible",
			candidates: []webrtc.ICECandidate{rtcpHost},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, ok := (Description{Candidates: test.candidates}).defaultCandidate()
			if ok != test.wantOK {
				t.Fatalf("defaultCandidate() selection = %t, want %t", ok, test.wantOK)
			}
			if ok && !reflect.DeepEqual(got, test.want) {
				t.Fatalf("defaultCandidate() = %+v, want %+v", got, test.want)
			}
		})
	}
}

func TestTypePreference(t *testing.T) {
	for _, test := range []struct {
		candidateType webrtc.ICECandidateType
		want          uint16
	}{
		{candidateType: webrtc.ICECandidateTypeHost, want: 1},
		{candidateType: webrtc.ICECandidateTypeSrflx, want: 2},
		{candidateType: webrtc.ICECandidateTypeRelay, want: 3},
		{candidateType: webrtc.ICECandidateTypePrflx, want: 0},
	} {
		if got := typePreference(webrtc.ICECandidate{Typ: test.candidateType}); got != test.want {
			t.Errorf("typePreference(%s) = %d, want %d", test.candidateType, got, test.want)
		}
	}
}

func TestDescriptionEncodeKeepsDummyAddressForHostnameCandidate(t *testing.T) {
	data, err := (Description{
		ICE: webrtc.ICEParameters{UsernameFragment: "ufrag", Password: "password"},
		DTLS: webrtc.DTLSParameters{Fingerprints: []webrtc.DTLSFingerprint{{
			Algorithm: "sha-256",
			Value:     "fingerprint",
		}}},
		Candidates: []webrtc.ICECandidate{
			{
				Protocol:  webrtc.ICEProtocolUDP,
				Component: uint16(webrtc.ICEComponentRTP),
				Typ:       webrtc.ICECandidateTypeHost,
				Address:   "192.0.2.1",
				Port:      40000,
			},
			{
				Protocol:  webrtc.ICEProtocolUDP,
				Component: uint16(webrtc.ICEComponentRTP),
				Typ:       webrtc.ICECandidateTypeRelay,
				Address:   "relay.local",
				Port:      40001,
			},
		},
	}).Encode()
	if err != nil {
		t.Fatalf("encode() error = %v", err)
	}

	var session sdp.SessionDescription
	if err := session.Unmarshal(data); err != nil {
		t.Fatalf("unmarshal SDP: %v", err)
	}
	media := session.MediaDescriptions[0]
	if media.MediaName.Port.Value != 9 {
		t.Fatalf("media port = %d, want 9", media.MediaName.Port.Value)
	}
	if got := media.ConnectionInformation.Address.Address; got != "0.0.0.0" {
		t.Fatalf("connection address = %q, want 0.0.0.0", got)
	}
}

// sdpDescriptionText returns SDP text with the given session-level and media-level attribute lines.
func sdpDescriptionText(session, media string) string {
	return "v=0\r\no=- 1 2 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\n" + session +
		"m=application 9 UDP/DTLS/SCTP webrtc-datachannel\r\nc=IN IP4 0.0.0.0\r\n" + media
}

// Transport attributes may sit at the session level, and a media-level value takes precedence.
func TestParseDescriptionReadsSessionLevelTransportAttributes(t *testing.T) {
	session := "a=ice-ufrag:session-ufrag\r\na=ice-pwd:session-pwd\r\na=fingerprint:sha-256 AA:BB\r\na=setup:active\r\n"
	for name, test := range map[string]struct {
		media             string
		ufrag, pwd, value string
		role              webrtc.DTLSRole
	}{
		"session level": {
			ufrag: "session-ufrag", pwd: "session-pwd", value: "AA:BB", role: webrtc.DTLSRoleClient,
		},
		"media level wins": {
			media: "a=ice-ufrag:media-ufrag\r\na=ice-pwd:media-pwd\r\na=fingerprint:sha-256 CC:DD\r\na=setup:passive\r\n",
			ufrag: "media-ufrag", pwd: "media-pwd", value: "CC:DD", role: webrtc.DTLSRoleServer,
		},
		"empty media value falls back": {
			media: "a=ice-ufrag:\r\n",
			ufrag: "session-ufrag", pwd: "session-pwd", value: "AA:BB", role: webrtc.DTLSRoleClient,
		},
	} {
		t.Run(name, func(t *testing.T) {
			parsed := &sdp.SessionDescription{}
			if err := parsed.UnmarshalString(sdpDescriptionText(session, "a=max-message-size:262144\r\n"+test.media)); err != nil {
				t.Fatalf("UnmarshalString: %v", err)
			}
			desc, err := ParseDescription(parsed)
			if err != nil {
				t.Fatalf("ParseDescription: %v", err)
			}
			if desc.ICE.UsernameFragment != test.ufrag || desc.ICE.Password != test.pwd {
				t.Fatalf("ICE parameters = %+v, want %q and %q", desc.ICE, test.ufrag, test.pwd)
			}
			if desc.DTLS.Role != test.role || desc.DTLS.Fingerprints[0].Value != test.value {
				t.Fatalf("DTLS parameters = %+v, want role %v and fingerprint %q", desc.DTLS, test.role, test.value)
			}
		})
	}
}

// A description without max-message-size uses the RFC's default, and empty credentials stay missing.
func TestParseDescriptionDefaultsAndEmptyCredentials(t *testing.T) {
	parsed := &sdp.SessionDescription{}
	if err := parsed.UnmarshalString(sdpDescriptionText("a=ice-ufrag:u\r\na=ice-pwd:p\r\na=fingerprint:sha-256 AA\r\na=setup:active\r\n", "")); err != nil {
		t.Fatalf("UnmarshalString: %v", err)
	}
	desc, err := ParseDescription(parsed)
	if err != nil {
		t.Fatalf("ParseDescription: %v", err)
	}
	if desc.SCTP.MaxMessageSize != defaultSCTPMaxMessageSize {
		t.Fatalf("MaxMessageSize = %d, want %d", desc.SCTP.MaxMessageSize, defaultSCTPMaxMessageSize)
	}

	empty := &sdp.SessionDescription{}
	if err := empty.UnmarshalString(sdpDescriptionText("a=ice-ufrag:\r\na=ice-pwd:p\r\n", "")); err != nil {
		t.Fatalf("UnmarshalString: %v", err)
	}
	if _, err := ParseDescription(empty); err == nil {
		t.Fatal("ParseDescription accepted an empty ice-ufrag")
	}
}

func TestParseDescriptionRejectsMessageSizesWithoutFragmentPayload(t *testing.T) {
	for _, max := range []string{"0", "1"} {
		t.Run(max, func(t *testing.T) {
			media := &sdp.MediaDescription{}
			media.WithValueAttribute("ice-ufrag", "ufrag")
			media.WithValueAttribute("ice-pwd", "password")
			media.WithFingerprint("sha-256", "fingerprint")
			media.WithValueAttribute("setup", "actpass")
			media.WithValueAttribute("max-message-size", max)

			_, err := ParseDescription(&sdp.SessionDescription{
				MediaDescriptions: []*sdp.MediaDescription{media},
			})
			if err == nil {
				t.Fatalf("parseDescription() error = nil, want error for max-message-size %s", max)
			}
		})
	}
}

// TestLatencyExcludesDelayedAcknowledgement checks that Latency reports the network round trip,
// not a data round trip stretched by the peer's delayed SCTP acknowledgement.
func TestLatencyExcludesDelayedAcknowledgement(t *testing.T) {
	client, server := newMemorySignalingPair("client", "server")
	t.Cleanup(client.close)
	t.Cleanup(server.close)

	// Keep the latency sample on loopback even on hosts with multiple interfaces.
	var settings webrtc.SettingEngine
	settings.SetIncludeLoopbackCandidate(true)
	settings.SetIPFilter(func(info webrtc.IPFilterInfo) bool { return info.IP.IsLoopback() })
	api := webrtc.NewAPI(webrtc.WithSettingEngine(settings))
	_, clientConn, serverConn := dialAcceptedListenerWith(t, Dialer{API: api}, client, server)

	// A receiver acknowledges every second packet at once and holds the acknowledgement of the
	// other until the next one arrives (RFC 9260 section 6.2). Paced one-way messages, like a
	// client's input sent once per tick, therefore give SCTP round-trip samples that each include
	// the send interval, however close the peers are.
	const interval = 50 * time.Millisecond
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for range 20 {
		checkConnPayload(t, clientConn, serverConn, []byte("tick"))
		<-ticker.C
	}

	// A loopback response can arrive within the same clock tick. Require a
	// measured pair and compare the same ICE sample across the Latency call.
	const limit = interval / 5
	for range 3 {
		before, ok := clientConn.ice.GetSelectedCandidatePairStats()
		if !ok || before.ResponsesReceived == 0 {
			t.Fatal("no ICE response on the selected pair")
		}
		latency := clientConn.Latency()
		after, ok := clientConn.ice.GetSelectedCandidatePairStats()
		if !ok || before.LocalCandidateID != after.LocalCandidateID || before.RemoteCandidateID != after.RemoteCandidateID ||
			before.ResponsesReceived != after.ResponsesReceived {
			continue
		}
		want := time.Duration(before.CurrentRoundTripTime*float64(time.Second)) / 2
		if latency != want || latency >= limit {
			t.Fatalf("Latency() = %v, want half the ICE RTT (%v) and below %v; SCTP SRTT is %.1fms", latency, want, limit, clientConn.sctp.Stats().SmoothedRoundTripTime*1000)
		}
		return
	}
	t.Fatal("ICE response count changed during every latency sample")
}

// Relay-only gathering signals relay candidates without the local address they were allocated from, and no
// gathering signals a MAC-derived related address or one a STUN server saw.
func TestSignaledCandidateHidesLocalAddress(t *testing.T) {
	t.Parallel()
	const mac, local, near, shifted = "2001:db8:5:6:21c:91ff:fe5e:7d11", "2001:db8:5:6:1c:91ff:fe5e:7d11", "2001:db8:5:6:21c:91ff:ee5e:7d11", "2001:db8:5:6:2ff:fe1c:915e:7d11"
	candidate := func(typ webrtc.ICECandidateType, address, related string) webrtc.ICECandidate {
		return webrtc.ICECandidate{Foundation: "1", Protocol: webrtc.ICEProtocolUDP, Address: address, Port: 50000, Typ: typ, RelatedAddress: related, RelatedPort: 41000}
	}
	const host, srflx, relay = webrtc.ICECandidateTypeHost, webrtc.ICECandidateTypeSrflx, webrtc.ICECandidateTypeRelay

	for name, test := range map[string]struct {
		relayOnly bool
		candidate webrtc.ICECandidate
		// want is the related address signaled with a port, or blank with port 0. No address is not signaled.
		want string
	}{
		"relay-only IPv4 relay": {true, candidate(relay, "203.0.113.7", "198.51.100.20"), "0.0.0.0"},
		"relay-only IPv6 relay": {true, candidate(relay, "2001:db8::7", "198.51.100.20"), "::"},
		"all-candidate relay":   {false, candidate(relay, "203.0.113.7", "198.51.100.20"), "198.51.100.20"},
		"relay-only srflx":      {true, candidate(srflx, "203.0.113.7", "198.51.100.20"), "198.51.100.20"},

		"MAC-derived srflx":               {false, candidate(srflx, mac, "::"), ""},
		"MAC-derived srflx, relay-only":   {true, candidate(srflx, mac, "::"), ""},
		"locally administered srflx":      {false, candidate(srflx, local, "::"), "::"},
		"near-miss srflx":                 {false, candidate(srflx, near, "::"), "::"},
		"shifted srflx":                   {false, candidate(srflx, shifted, "::"), "::"},
		"IPv4 srflx":                      {false, candidate(srflx, "203.0.113.7", "192.168.1.20"), "192.168.1.20"},
		"srflx from a MAC-derived socket": {false, candidate(srflx, "2001:db8::7", mac), "::"},
		"caller's MAC-derived host":       {false, candidate(host, mac, ""), ""},
		"relay on a MAC-derived server":   {false, candidate(relay, mac, "::"), "::"},
		"relay over a MAC-derived TCP":    {false, candidate(relay, "203.0.113.7", mac), "0.0.0.0"},
		"IPv6 relay over MAC-derived TCP": {false, candidate(relay, "2001:db8::7", mac), "::"},
		"relay over near-miss TCP":        {false, candidate(relay, "203.0.113.7", near), near},
	} {
		got, signaled := (&Conn{relayOnly: test.relayOnly}).signaledCandidate(test.candidate)
		if wantSignaled := test.want != "" || test.candidate.Typ == host; signaled != wantSignaled {
			t.Errorf("%s: signaled = %v, want %v", name, signaled, wantSignaled)
			continue
		}
		if !signaled {
			continue
		}
		wantPort := uint16(41000)
		if test.want != test.candidate.RelatedAddress {
			wantPort = 0
		}
		if got.Address != test.candidate.Address || got.RelatedAddress != test.want || got.RelatedPort != wantPort {
			t.Errorf("%s: signaled %s with related address %s:%d, want %s with %s:%d", name, got.Address, got.RelatedAddress, got.RelatedPort, test.candidate.Address, test.want, wantPort)
		}
		line := formatICECandidate(0, got, webrtc.ICEParameters{UsernameFragment: "u"}, true)
		if parsed, err := parseRemoteCandidate(line); err != nil || parsed.Address != got.Address || (got.Typ != host && parsed.RelatedAddress != got.RelatedAddress) {
			t.Errorf("%s: signaled candidate %q parses as %+v, %v", name, line, parsed, err)
		}
		if got.Typ != host && strings.Contains(strings.SplitN(line, " raddr ", 2)[1], mac) {
			t.Errorf("%s: signaled candidate %q names a MAC-derived related address", name, line)
		}
	}
}

// A relay-only dial through a TURN server signals its relay candidates without the local address.
func TestRelayOnlyDialHidesLocalAddress(t *testing.T) {
	turnURL := startTURNServer(t, true)
	for _, bundled := range []bool{false, true} {
		// The TURN server arrives through AwaitCredentials, as from signaling that answers Credentials at once.
		signaling := &awaitingSignaling{
			recordingSignaling: recordingSignaling{id: "1", ctx: context.Background(), signals: make(chan *Signal, 64)},
			servers:            []ICEServer{{Username: "user", Password: "pass", URLs: []string{turnURL}}},
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		done := make(chan struct{})
		go func() {
			defer close(done)
			_, _ = (Dialer{
				ICEGatherPolicy:   webrtc.ICETransportPolicyRelay,
				DisableTrickleICE: bundled,
			}).DialContext(ctx, "2", signaling)
		}()
		candidate := awaitRelayCandidate(ctx, signaling.signals)
		cancel()
		<-done
		if candidate == "" {
			t.Fatalf("bundled=%v: no relay candidate was signaled", bundled)
		}
		if !strings.Contains(candidate, "raddr 0.0.0.0 rport 0") {
			t.Fatalf("bundled=%v: relay candidate %q names a local address", bundled, candidate)
		}
	}
}

// awaitRelayCandidate returns the first relay candidate line a dial signals, trickled or in its offer.
func awaitRelayCandidate(ctx context.Context, signals <-chan *Signal) string {
	for {
		select {
		case signal := <-signals:
			for _, line := range strings.Split(signal.Data, "\n") {
				if strings.Contains(line, "typ relay") {
					return strings.TrimSpace(line)
				}
			}
		case <-ctx.Done():
			return ""
		}
	}
}

// startTURNServer starts a local TURN server that grants allocations only when allow is set, and
// returns its URL.
func startTURNServer(t *testing.T, allow bool) string {
	t.Helper()
	udp, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server, err := turn.NewServer(turn.ServerConfig{
		Realm: "test",
		AuthHandler: func(ra *turn.RequestAttributes) (string, []byte, bool) {
			return ra.Username, turn.GenerateAuthKey(ra.Username, ra.Realm, "pass"), allow
		},
		PacketConnConfigs: []turn.PacketConnConfig{{
			PacketConn:            udp,
			RelayAddressGenerator: &turn.RelayAddressGeneratorStatic{RelayAddress: net.ParseIP("127.0.0.1"), Address: "127.0.0.1"},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close() })
	return "turn:" + udp.LocalAddr().String() + "?transport=udp"
}

// TestRemoteCloseIsAPeerClose covers what a caller sees when the remote peer closes: the cause
// matches ErrClosedByPeer, not ErrTransportFailed.
func TestRemoteCloseIsAPeerClose(t *testing.T) {
	conn, serverConn := dialPair(t)
	if err := serverConn.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	ctx := conn.(*Conn).Context()
	select {
	case <-ctx.Done():
	case <-time.After(10 * time.Second):
		t.Fatal("remote closure was not observed")
	}
	cause := context.Cause(ctx)
	if !errors.Is(cause, ErrClosedByPeer) || errors.Is(cause, ErrTransportFailed) {
		t.Fatalf("close cause = %v, want ErrClosedByPeer", cause)
	}
}
