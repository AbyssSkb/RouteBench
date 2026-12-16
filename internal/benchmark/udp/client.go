package udp

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/AbyssSkb/RouteBench/internal/benchmark"
	"github.com/AbyssSkb/RouteBench/internal/platform"
	"github.com/AbyssSkb/RouteBench/internal/protocol"
	"github.com/AbyssSkb/RouteBench/internal/report"
)

func request(ctx context.Context, c *benchmark.Client, path, proof string) (io.ReadCloser, error) {
	req, err := c.Request(ctx, "/udp/"+path)
	if err != nil {
		return nil, err
	}
	if proof != "" {
		req.Header.Set("X-UDP-Proof", proof)
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, protocol.ResponseError(resp.StatusCode, fmt.Sprintf("UDP %s: %s", path, resp.Status))
	}
	return resp.Body, nil
}

func challenge(conn *net.UDPConn, id [16]byte, trace *report.UDPStage) (string, uint32, error) {
	var hello [helloSize]byte
	copy(hello[:], id[:])
	var b [payloadSize + 1]byte
	var oob [64]byte
	for range challengeAttempts {
		if err := conn.SetDeadline(time.Now().Add(time.Second)); err != nil {
			return "", 0, err
		}
		if _, err := conn.Write(hello[:]); err != nil {
			trace.Attempts = append(trace.Attempts, "write_error")
			return "", 0, err
		}
		// Delayed packets from the previous stage must not consume a retry.
		for {
			n, m, _, _, err := conn.ReadMsgUDPAddrPort(b[:], oob[:])
			if err != nil {
				if errors.Is(err, os.ErrDeadlineExceeded) {
					trace.Attempts = append(trace.Attempts, "timeout")
					break
				}
				trace.Attempts = append(trace.Attempts, "read_error")
				return "", 0, err
			}
			if n == helloSize && [16]byte(b[:16]) == id && [16]byte(b[16:32]) != [16]byte{} {
				trace.Attempts = append(trace.Attempts, "verified")
				return hex.EncodeToString(b[16:32]), platform.UDPDropCount(oob[:m]), nil
			}
		}
	}
	return "", 0, fmt.Errorf("UDP address verification: no valid reply after %d attempts", challengeAttempts)
}

type sample struct {
	Direction      string         `json:"direction"`
	PayloadBytes   int            `json:"payload_bytes"`
	TargetMbps     int            `json:"target_mbps"`
	PlannedPackets int            `json:"planned_packets"`
	ClientBuffers  *socketBuffers `json:"client_buffers,omitempty"`
	ServerBuffers  *socketBuffers `json:"server_buffers,omitempty"`
	Failure        string         `json:"failure,omitempty"`
	*observations
}

type observations struct {
	Upload           transmission  `json:"upload"`
	Download         transmission  `json:"download"`
	UploadReceipts   []packetEvent `json:"upload_receipts,omitempty"`
	DownloadReceipts []packetEvent `json:"download_receipts,omitempty"`
	EchoReceipts     []packetEvent `json:"echo_receipts,omitempty"`
	ServerDrops      socketDrops   `json:"server_drops"`
	ClientDrops      socketDrops   `json:"client_drops"`
}

func (result *sample) receive(conn *net.UDPConn, spec stageSpec, id [16]byte, origin time.Time) error {
	var b [payloadSize + 1]byte
	var oob [64]byte
	result.DownloadReceipts = make([]packetEvent, 0, spec.n)
	for {
		n, m, _, _, err := conn.ReadMsgUDPAddrPort(b[:], oob[:])
		if err != nil {
			if e, ok := err.(net.Error); ok && e.Timeout() {
				return nil
			}
			return err
		}
		elapsed := time.Since(origin)
		if n != spec.size || [16]byte(b[:16]) != id {
			continue
		}
		event := decode(b[:], elapsed)
		if event.Seq >= spec.n {
			return fmt.Errorf("out-of-range UDP sequence")
		}
		result.ClientDrops.sample(platform.UDPDropCount(oob[:m]))
		switch b[16] {
		case downloadPacket:
			if len(result.DownloadReceipts) >= 2*spec.n {
				return fmt.Errorf("excess downlink duplicates")
			}
			result.DownloadReceipts = append(result.DownloadReceipts, event)
		case echoPacket:
			if spec.rate != 0 || event.Seq%echoEvery != 0 || len(result.EchoReceipts) >= 2*spec.echoes() {
				return fmt.Errorf("invalid echo stream")
			}
			result.EchoReceipts = append(result.EchoReceipts, event)
		}
	}
}

// A channel belongs to one sequential series, never to another run.
type channel struct {
	conn     *net.UDPConn
	proof    string
	baseline uint32
	resume   bool
}

func (ch *channel) close() {
	if ch.conn != nil {
		ch.conn.Close()
		ch.conn = nil
	}
	ch.proof = ""
}

func (ch *channel) bind(ctx context.Context, c *benchmark.Client, trace *report.UDPStage, id *[16]byte, drops *socketDrops) (string, error) {
	conn := ch.conn
	enabled := drops != nil && platform.EnableUDPDrops(conn)
	path := "open?stage=" + strconv.Itoa(trace.Index)
	if ch.resume {
		path += "&resume=1"
	}
	body, err := request(ctx, c, path, ch.proof)
	if err != nil {
		return "", err
	}
	reply, err := io.ReadAll(io.LimitReader(body, 33))
	body.Close()
	if err != nil {
		return "", err
	}
	if len(reply) != 16 && len(reply) != 32 {
		return "", errors.New("invalid UDP open response")
	}
	*id = [16]byte(reply[:16])
	var proof string
	if len(reply) == 32 {
		if ch.proof == "" {
			return "", errors.New("unexpected UDP binding reuse")
		}
		trace.Reused = true
		proof = hex.EncodeToString(reply[16:32])
	} else {
		trace.FailureAt = "address_verification"
		proof, ch.baseline, err = challenge(conn, *id, trace)
		if err != nil {
			return "", err
		}
	}
	if err = conn.SetDeadline(time.Time{}); err != nil {
		return "", err
	}
	if drops != nil {
		drops.init(enabled, ch.baseline)
	}
	return proof, nil
}

func (ch *channel) measureStage(parent context.Context, c *benchmark.Client, trace *report.UDPStage, spec stageSpec, addr *net.UDPAddr) (sample, error) {
	result := sample{Direction: spec.direction(), PayloadBytes: spec.size, TargetMbps: spec.rate, PlannedPackets: spec.n}
	ctx, cancel := context.WithTimeout(parent, spec.duration+25*time.Second)
	defer cancel()
	if ch.conn == nil {
		conn, err := c.DialUDP(ctx, addr)
		if err != nil {
			return result, err
		}
		ch.conn = conn
	}
	conn := ch.conn
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	var id [16]byte
	result.ClientBuffers = configureBuffers(conn, spec.down, spec.up)
	result.observations = &observations{}
	var counters *socketDrops
	if spec.down {
		counters = &result.ClientDrops
	}
	proof, err := ch.bind(ctx, c, trace, &id, counters)
	if err != nil {
		return result, err
	}
	trace.FailureAt = "transfer"
	origin := time.Now()
	var done chan error
	if spec.down {
		done = make(chan error, 1)
		go func() { done <- result.receive(conn, spec, id, origin) }()
	}
	err = exchange(ctx, c, conn, spec, id, proof, origin, &result.Upload)
	grace := min(time.Second, spec.duration)
	if done != nil {
		if err == nil {
			err = conn.SetReadDeadline(time.Now().Add(grace))
		}
		if err != nil {
			conn.Close()
		}
		readErr := <-done
		if err == nil {
			err = readErr
		}
	} else if err == nil {
		select {
		case <-ctx.Done():
			err = ctx.Err()
		case <-time.After(grace):
		}
	}
	if err != nil {
		return result, err
	}
	trace.FailureAt = "result"
	body, err := request(ctx, c, "result", proof)
	if err != nil {
		return result, err
	}
	defer body.Close()
	var data serverData
	if err = json.NewDecoder(io.LimitReader(body, 16<<20)).Decode(&data); err != nil {
		return result, err
	}
	if !stop() {
		return result, ctx.Err()
	}
	ch.proof, ch.resume = proof, false
	if result.ClientDrops.Observed != nil {
		ch.baseline += *result.ClientDrops.Observed
	}
	result.ServerBuffers = data.Buffers
	result.Download = data.Download
	result.UploadReceipts = data.UploadReceipts
	if spec.up {
		result.ServerDrops = data.Drops
	}
	return result, nil
}

func exchange(ctx context.Context, c *benchmark.Client, conn *net.UDPConn, spec stageSpec, id [16]byte, proof string, origin time.Time, tx *transmission) error {
	body, err := request(ctx, c, "run", proof)
	if err != nil {
		return err
	}
	defer body.Close()
	if spec.up {
		*tx, err = send(ctx, spec, id, uploadPacket, origin, func(b []byte) error { _, err := conn.Write(b); return err })
		if err != nil {
			return err
		}
	}
	marker, err := io.ReadAll(io.LimitReader(body, 3))
	if err != nil {
		return err
	}
	if string(marker) != "ok" {
		return errors.New("incomplete UDP server send")
	}
	return nil
}
