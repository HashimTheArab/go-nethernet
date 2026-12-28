module github.com/df-mc/go-nethernet

go 1.24.0

require (
	github.com/andreburgaud/crypt2go v1.8.0
	github.com/go-jose/go-jose/v4 v4.1.9
	github.com/pion/ice/v5 v5.0.0-rc.11.0.20261212222554-8f1ce9914e10
	github.com/pion/sdp/v3 v3.0.20
	github.com/pion/stun/v5 v5.0.0-rc.4
	github.com/pion/transport/v5 v5.1.7
	github.com/pion/turn/v6 v6.0.0-rc.2
	github.com/pion/webrtc/v5 v5.0.0-rc.5
	github.com/wlynxg/anet v0.0.5
	golang.org/x/crypto v0.48.0
	golang.org/x/net v0.50.0
)

require (
	github.com/google/uuid v1.6.0 // indirect
	github.com/pion/datachannel v1.6.4 // indirect
	github.com/pion/dtls/v4 v4.0.4 // indirect
	github.com/pion/interceptor v1.0.0-rc.4 // indirect
	github.com/pion/logging v0.2.4 // indirect
	github.com/pion/mdns/v2 v2.2.2 // indirect
	github.com/pion/randutil v0.1.0 // indirect
	github.com/pion/rtcp v1.2.21 // indirect
	github.com/pion/rtp v1.10.6 // indirect
	github.com/pion/sctp v1.12.3 // indirect
	github.com/pion/srtp/v3 v3.1.3 // indirect
	golang.org/x/sys v0.41.0 // indirect
	golang.org/x/time v0.14.0 // indirect
)

replace github.com/pion/sctp => github.com/lunar-bedrock/sctp v1.12.2-0.20261227004122-a5fba84d5898

replace github.com/pion/dtls/v4 => github.com/lunar-bedrock/dtls/v4 v4.0.3-0.20261227004118-37775bf2245d

replace github.com/pion/turn/v6 => github.com/lunar-bedrock/turn/v6 v6.0.0-20261213213509-5b27251cf78a

replace github.com/pion/webrtc/v5 => github.com/lunar-bedrock/webrtc/v5 v5.0.0-20261227005140-93466294744b

replace github.com/pion/ice/v5 => github.com/lunar-bedrock/ice/v5 v5.0.0-20261228084008-fac14e548b1c
