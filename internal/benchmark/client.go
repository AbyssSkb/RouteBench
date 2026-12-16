package benchmark

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"

	"github.com/AbyssSkb/RouteBench/internal/progress"
	"github.com/AbyssSkb/RouteBench/internal/protocol"
	"github.com/AbyssSkb/RouteBench/internal/report"
)

type Client struct {
	Dialer   *net.Dialer
	Progress *progress.Progress

	Addr      string       // numeric host:port; same for TLS and UDP
	Base      string       // https://hostname:port
	TLS       *tls.Config  // cloned before modification
	HTTP      *http.Client // TLS1.3+HTTP2 pinned to addr, no redirects
	Token     string       // 32 lowercase hex digits
	Plan      protocol.Plan
	UDPStages []*report.UDPStage
}

func (c *Client) Request(ctx context.Context, path string) (*http.Request, error) {
	r, e := http.NewRequestWithContext(ctx, "GET", c.Base+path, nil)
	if e == nil {
		r.Header.Set("Authorization", "Bearer "+c.Token)
	}
	return r, e
}

func (c *Client) DialUDP(ctx context.Context, addr *net.UDPAddr) (*net.UDPConn, error) {
	conn, err := c.Dialer.DialContext(ctx, "udp4", addr.String())
	if err != nil {
		return nil, err
	}
	return conn.(*net.UDPConn), nil
}
func (c *Client) Control(ctx context.Context, path string, out any) error {
	req, err := c.Request(ctx, path)
	if err != nil {
		return err
	}
	req.Method = "POST"
	req.Header.Set("RouteBench", protocol.Name)
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 || resp.ProtoMajor != 2 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 160))
		return protocol.ResponseError(resp.StatusCode, fmt.Sprintf("%s: %s %q", path, resp.Status, body))
	}
	return json.NewDecoder(io.LimitReader(resp.Body, 65536)).Decode(out)
}
