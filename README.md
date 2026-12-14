# RouteBench

RouteBench measures latency, jitter, packet loss, throughput, and HTTPS response times between a client and a server. Each run prints a summary and saves a JSON report.

## On the VPS

Download the [release binary](https://github.com/AbyssSkb/RouteBench/releases/latest) for your OS and architecture, name it `routebench`, and run it in a private, persistent directory:

```sh
chmod +x routebench
./routebench serve
```

Keep `quota.json.key` private and preserve it across restarts. Replace `VPS_IP` in the printed command with your public IPv4 address, then share the command through a trusted channel.

Allow TCP and UDP on port **8443** only from intended clients. Anyone who can reach the server can start a test and consume several GiB.

## On the client

On macOS or Linux, run the command from the server operator:

```sh
curl -fsSL https://github.com/AbyssSkb/RouteBench/releases/download/v0.2.0/routebench.sh | sh -s -- VPS_IP FINGERPRINT
```

The launcher verifies the temporary binary against its embedded SHA-256 hash and removes it on exit. The fingerprint authenticates the server. Omit it only for a publicly trusted certificate or a release built with a pin for that endpoint.

Already have the binary? Use `./routebench run -fingerprint FINGERPRINT VPS_IP`. See `./routebench method` for measurement details. Redact IP addresses before sharing reports.

## Build

Go 1.25+: `go build -o routebench ./cmd/routebench`. Use matching versions on both ends. To build launchers and binaries for all platforms, run `sh scripts/build.sh HTTPS_RELEASE_URL dist`. Optionally set `ROUTEBENCH_PINS` to a comma-separated list of public `IPv4:port=SHA256` pairs.

[MIT License](LICENSE)
