package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"math"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/AbyssSkb/RouteBench/internal/client"
	"github.com/AbyssSkb/RouteBench/internal/identity"
	"github.com/AbyssSkb/RouteBench/internal/progress"
	"github.com/AbyssSkb/RouteBench/internal/protocol"
	"github.com/AbyssSkb/RouteBench/internal/report"
	"github.com/AbyssSkb/RouteBench/internal/server"
)

const usage = `RouteBench ` + protocol.Version + ` — fixed IPv4 network benchmark (not a speed score)
  routebench serve [-listen :8443] [-state quota.json] [-cert chain.pem -key key.pem] [-run-gib 8] [-day-gib 32]
  routebench run [-ca ca.pem] [-out report.json] [-ip IPv4] [-interface NAME (macOS)] HOST[:PORT]
  routebench version | method
Use an IPv4 address or hostname. The default port is 8443 (TCP and UDP).
TLS does not verify server identity by default. Use -ca to verify the certificate and hostname.
One session can transfer several GiB. Use a dedicated endpoint without CDN, proxy or VPN.
Use -out - for JSON on stdout. Reports contain endpoint addresses and network metadata.`

var errReported = errors.New("measurement failed; see diagnostics")

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := execute(ctx, os.Args[1:]); err != nil {
		if err != errReported {
			fmt.Fprintln(os.Stderr, "routebench:", err)
		}
		os.Exit(1)
	}
}
func execute(ctx context.Context, args []string) error {
	if len(args) == 0 {
		fmt.Println(usage)
		return nil
	}
	f := flag.NewFlagSet(args[0], flag.ContinueOnError)
	switch args[0] {
	case "help", "-h", "--help":
		fmt.Println(usage)
	case "version":
		fmt.Println(protocol.Version, protocol.Name)
	case "method":
		method(os.Stdout)
	case "serve":
		addr := f.String("listen", ":"+protocol.DefaultPort, "TCP and UDP listen address")
		cert := f.String("cert", "", "TLS certificate chain")
		key := f.String("key", "", "TLS private key")
		state := f.String("state", "quota.json", "persistent quota ledger (one instance per file)")
		per := f.Int64("run-gib", 8, "per-session payload ceiling (GiB)")
		day := f.Int64("day-gib", 32, "daily reserved capacity (GiB)")
		if e := f.Parse(args[1:]); e != nil {
			return e
		}
		if f.NArg() != 0 || (*cert == "") != (*key == "") || *state == "" || *per <= 0 || *day < *per || *day > math.MaxInt64>>30 {
			return errors.New(usage)
		}
		return server.Serve(ctx, *addr, *cert, *key, server.Policy{File: *state, PerRun: *per << 30, Daily: *day << 30})
	case "run":
		ca := f.String("ca", "", "verify the server using this CA PEM")
		pin := f.String("ip", "", "pin destination IPv4 while retaining the TLS hostname")
		iface := f.String("interface", "", "bind all probes to an interface (macOS)")
		out := f.String("out", "", "new report path (default UTC timestamp)")
		if e := f.Parse(args[1:]); e != nil {
			return e
		}
		if f.NArg() != 1 {
			return errors.New(usage)
		}
		roots, e := identity.ReadRoots(*ca)
		if e != nil {
			return e
		}
		target := f.Arg(0)
		resolving := progress.Start(os.Stderr)
		resolving.Begin("Preparing connection", 0)
		c, e := client.New(ctx, target, roots, protocol.Standard, *pin, *iface)
		resolving.Close()
		if e != nil {
			return e
		}
		if *out == "" {
			*out = "routebench-" + time.Now().UTC().Format("20060102T150405.000Z") + ".json"
		}
		dst := os.Stdout
		if *out != "-" {
			dst, e = os.OpenFile(*out, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
			if e != nil {
				return e
			}
		}
		r, problem := client.Run(ctx, c, os.Stderr)
		err := r.WriteJSON(dst)
		if dst != os.Stdout {
			if closeErr := dst.Close(); closeErr != nil {
				err = errors.Join(err, closeErr)
			}
		}
		report.Render(os.Stderr, r)
		if err == nil && dst != os.Stdout {
			fmt.Fprintln(os.Stderr, "Report:", *out)
		}
		if problem != nil && err == nil {
			return errReported
		}
		return err
	default:
		return errors.New(usage)
	}
	return nil
}
