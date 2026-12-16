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

TCP and UDP latency probes run together. HTTPS starts after both finish.
1  TCP latency: %d handshakes, %s spacing, 5s timeout. Failures include
   timeouts and resets. Latency and >250/500/1000 ms shares use successes only.
   Nearest-rank Pq = sorted[ceil(n*q)-1]. Mean absolute variation uses changes
   across consecutive successes, not across gaps. Zero failures gives a
   one-sided iid upper 95%% bound of 1-0.05^(1/n); correlated loss can be worse.
2  UDP latency: %d datagrams per direction and size (64, 512, 1200 bytes),
   %s spacing. Echoes measure round trips; independent sequences measure
   download and upload loss. Each size is attempted independently.
   Missing sizes are excluded from per-size results and prevent an overall total.
3  HTTPS: %d cold TLS 1.3 HTTP/2 requests, then connection reuse and a burst
   of 20 resources. Cold timings report P50 and P95; completion times by
   resource size report P50 and maximum. This measures the origin, not a proxy.
4  TCP throughput: independent TLS streams, down x1, up x1, down x4, up x4, duplex.
   %s warm-up, %s measured in %s bins. Goodput excludes protocol overhead.
   TCP retransmission is the percentage of bytes retransmitted by the sender
   across warm-up, measurement and drain. JSON also reports segment ratios.
   Drain allows 10s of receive inactivity and is capped at 30s after the window.
   Verified streams survive peer failures; incomplete groups have no aggregate.
   Raw streams with verified=false are diagnostic only, not measured rates.
   Each mode probes TCP handshakes every 125 ms for 5s before load, then every
   250 ms during measurement and for 5s after drain.
   P95 change = loaded P95 minus that mode's idle P95. Each P95 used for
   comparison needs at least 20 successes.
   Recovery is the first probe completion in a run of three post-drain
   handshakes at or below that idle P95. Otherwise it is unavailable.
   UDP timeout is the share of probes sent during the load window without a
   valid echo within %s, including late replies. It is not one-way packet loss.
   UDP RTT P95 uses on-time replies only and is unavailable if all time out.
5  UDP throughput: 1/5/10/25/50/100 Mbps for %s per step in each direction.
   Each step reports received payload rate and directional packet loss.
   Stop that direction at 20%% loss or more, or above 5%% loss at two consecutive
   rates. Stop immediately if the sender falls below 95%% of target, a send
   buffer is exhausted, or the receiving socket drops packets.
   A setup failure is not packet loss. One missed setup can be followed by
   the next step. Two consecutive setup failures or an unverified transfer
   stop that direction. JSON diagnostics.udp_stages records attempts and skips.
   Consecutive steps may reuse a verified UDP address for up to 15 seconds.
   Raw UDP samples record buffer requests and kernel readbacks where available.
   Linux reports doubled buffer values, not usable payload capacity.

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
`, protocol.Version, protocol.Name, p.Handshakes, p.Interval, p.UDPPackets, p.UDPTick, p.HTTPSRequests, p.Warmup, p.Window, p.Bin, protocol.UDPEchoTimeout, p.StepTime)
}
