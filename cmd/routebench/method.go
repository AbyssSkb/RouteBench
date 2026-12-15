package main

import (
	"fmt"
	"io"

	"github.com/AbyssSkb/RouteBench/internal/protocol"
)

func method(w io.Writer) {
	p := protocol.Standard
	fmt.Fprintf(w, `RouteBench %s / %s — measurement contract

Connect by IPv4 address or hostname. Both ends must use the same protocol and test plan.
TLS encrypts the connection without authenticating the server unless you supply -ca.
No ICMP, proxy variables, redirects, DNS timing or composite score.
The measured path includes both hosts, the client's access link, NAT and transit.

1  TCP: %d new connections, %s spacing, 5s timeout. Failure includes timeout
   and reset. Latency and strict >250/500/1000 ms shares use successes only.
   Nearest-rank Pq = sorted[ceil(n*q)-1]. Mean absolute variation uses changes
   across consecutive successes, not across gaps. Zero failures gives a
   one-sided iid upper 95%% bound of 1-0.05^(1/n); correlated loss can be worse.
2  UDP: %d datagrams per direction and size (64,512,1200 bytes), %s spacing.
   Independent sequence spaces, not inferred one-way latency. Separate steps
   at 1/5/10/25/50/100 Mbps for %s per direction; no extrapolation above 100.
   Each step reports received payload rate and directional packet loss.
   Higher steps in that direction are skipped after loss exceeds 5%%, the sender
   falls below 95%% of target, or a send buffer error or receive drop is observed.
   Raw UDP samples record buffer requests and kernel readbacks where available.
   Linux reports doubled buffer values, not usable payload capacity.
3  Throughput: independent TLS/TCP streams, down x1, up x1, down x4, up x4, duplex.
   %s warm-up, %s measured in %s bins. Goodput excludes protocol overhead.
   TCP retransmission is the percentage of bytes retransmitted by the sender
   across warm-up, measurement and drain. JSON also reports segment ratios.
   Drain allows 10s of receive inactivity and is capped at 30s after the window.
   Verified streams survive peer failures; incomplete groups have no aggregate.
   Raw streams with verified=false are diagnostic only, not measured rates.
   TCP P95 change is loaded handshake P95 minus idle handshake P95.
   Recovery is the first probe completion after traffic drains in a run of
   three successful handshakes at or below idle P95. Otherwise it is unavailable.
   UDP timeout is the share of probes sent during the load window without a
   valid echo within %s, including late replies. It is not one-way packet loss.
   UDP RTT P95 uses on-time replies only and is unavailable if all time out.
4  HTTPS: %d cold TLS 1.3 HTTP/2 requests, then connection reuse and a burst
   of 20 resources. This is an origin benchmark, not a third-party proxy test.

JSON separates metrics, samples, diagnostics and environment. Timestamps use RFC3339.
Units: _ns nanoseconds, _ms milliseconds, _pct percent, _mbps decimal Mbit/s.
Missing metrics are unavailable, never zero. Raw samples are local, not uploaded
as reports. Endpoint, interface and hashed egress metadata can be sensitive.
'flagged' requires review; 'partial' retains available measurements and
records failed stages. 'incomplete' means the session could not finish or
be validated (e.g. quota exhaustion or a route change). A report
is not signed: provenance and the trustworthiness of peers matter.

serve requires one persistent ledger per instance. Sessions charge their start
day (UTC) by metered payload; unused credit is returned at close or timeout.
Crash protection retains up to 128 MiB extra. This is not a traffic invoice;
TLS overhead, retransmits and unsolicited traffic are not included. Use host
and provider rate limits in addition to the built-in admission checks.
`, protocol.Version, protocol.Name, p.Handshakes, p.Interval, p.UDPPackets, p.UDPTick, p.StepTime, p.Warmup, p.Window, p.Bin, protocol.UDPEchoTimeout, p.HTTPSRequests)
}
