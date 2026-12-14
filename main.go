package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"math"
	"os"
	"os/signal"
	"slices"
	"syscall"
	"text/tabwriter"
	"time"
)

const usage = `RouteBench ` + version + ` — fixed IPv4 network benchmark (not a speed score)
  routebench serve [-listen :8443] [-state quota.json] [-cert chain.pem -key key.pem] [-run-gib 8] [-day-gib 32]
  routebench run [-fingerprint SHA256 | -ca ca.pem] [-out report.json] [-ip IPv4] [-interface NAME (macOS)] HOST[:PORT]
  routebench version | method
Use an IPv4 address or hostname. The default port is 8443 (TCP and UDP).
Automatic TLS stores a private key next to the ledger. Share only its public key fingerprint.
One session can transfer several GiB. Use a dedicated endpoint without CDN, proxy or VPN.
Use -out - for JSON on stdout. Reports contain endpoint addresses and network metadata.`

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := execute(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "routebench:", err)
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
		fmt.Println(version, protocol)
	case "method":
		method(os.Stdout)
	case "serve":
		addr := f.String("listen", ":"+defaultPort, "TCP and UDP listen address")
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
		return serve(ctx, *addr, *cert, *key, policy{*state, *per << 30, *day << 30})
	case "run":
		ca := f.String("ca", "", "trust only this CA PEM instead of system roots")
		fp := f.String("fingerprint", "", "trusted server public key SHA-256 (hex)")
		pin := f.String("ip", "", "pin destination IPv4 while retaining the TLS hostname")
		iface := f.String("interface", "", "bind all probes to an interface (macOS)")
		out := f.String("out", "", "new report path (default UTC timestamp)")
		if e := f.Parse(args[1:]); e != nil {
			return e
		}
		if f.NArg() != 1 {
			return errors.New(usage)
		}
		roots, e := readRoots(*ca)
		if e != nil {
			return e
		}
		target := f.Arg(0)
		resolving := startProgress(os.Stderr)
		resolving.begin("Preparing connection to "+target, 0)
		c, e := newClient(ctx, target, roots, standard, *pin, *iface, *fp)
		resolving.close()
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
		r, problem := c.run(ctx, os.Stderr)
		err := json.NewEncoder(dst).Encode(r)
		if dst != os.Stdout {
			if closeErr := dst.Close(); closeErr != nil {
				err = errors.Join(err, closeErr)
			}
			if err == nil {
				fmt.Fprintln(os.Stderr, "Report:", *out)
			}
		}
		render(os.Stderr, r)
		return errors.Join(problem, err)
	default:
		return errors.New(usage)
	}
	return nil
}

func render(w io.Writer, r report) {
	fmt.Fprintf(w, "%s [%s]\n", r.Target, r.Status)
	t := tabwriter.NewWriter(w, 0, 0, 3, ' ', 0)
	for _, section := range []string{"tcp", "udp", "bulk", "https"} {
		metrics := r.Phases[section].Metrics
		for _, name := range slices.Sorted(maps.Keys(metrics)) {
			fmt.Fprintf(t, "%s.%s\t%.6g\n", section, name, metrics[name])
		}
	}
	t.Flush()
	for _, messages := range [][]string{r.Problems, r.Client.Flags, r.Server.Flags} {
		for _, message := range messages {
			fmt.Fprintf(w, "! %q\n", message)
		}
	}
}
