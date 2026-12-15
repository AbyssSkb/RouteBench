# RouteBench

Measure latency, jitter, packet loss, throughput, and HTTPS response times between your device and a VPS. Each run prints a summary and saves a JSON report.

## Install on the VPS

Choose one of the following:

- **Download a binary** from [GitHub Releases](https://github.com/AbyssSkb/RouteBench/releases/latest) for your OS and architecture. Rename it to `routebench` and run `chmod +x routebench` on Linux or macOS.
- **Build from source** with Go 1.25 or later:

  ```sh
  git clone https://github.com/AbyssSkb/RouteBench.git
  cd RouteBench
  go build -o routebench ./cmd/routebench
  ```

## Start the server

```sh
./routebench serve
```

Allow trusted clients to reach port **8443** over both TCP and UDP. Use the same release on both ends. A single test can transfer several GiB.

## Run a test

On Linux or macOS, replace `VPS_IP` with your VPS's public IPv4 address:

```sh
curl -fsSL https://github.com/AbyssSkb/RouteBench/releases/latest/download/routebench.sh | sh -s -- VPS_IP
```

The script verifies the downloaded binary's SHA-256 hash and removes the binary after the test.

If you already have the binary on your device, run it directly:

```sh
./routebench run VPS_IP
```

By default, TLS encrypts the connection but does not verify the server's identity. To verify a CA-signed server certificate, use `./routebench run -ca ca.pem HOST`.

## Results

The terminal shows the destination IP and port, live progress, and a summary. Diagnostics appear only for warnings or errors. The JSON report keeps the original target and separates `metrics`, `samples`, `environment`, and `diagnostics`. For example, to read single-stream download speed in Mbps:

```sh
./routebench run -out - VPS_IP | jq '.metrics.throughput.download.single.mean_mbps'
```

Progress and the summary go to stderr. Missing metrics are unavailable, not zero. Partial runs keep verified streams but omit incomplete totals. Throughput excludes warm-up and drain; TCP retransmission counters include both.

See `./routebench help` for options and `./routebench method` for measurement details.

[MIT License](LICENSE)
