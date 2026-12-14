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

The server prints its public key fingerprint at startup. Allow trusted clients to reach port **8443** over both TCP and UDP. A single test can transfer several GiB.

The server stores its private key in `quota.json.key` by default. Keep it secret. Deleting it changes the fingerprint on the next start.

## Run a test

On Linux or macOS, replace `VPS_IP` and `FINGERPRINT` with the server's public IPv4 address and fingerprint:

```sh
curl -fsSL https://github.com/AbyssSkb/RouteBench/releases/latest/download/routebench.sh | sh -s -- VPS_IP FINGERPRINT
```

The script downloads a temporary binary, verifies its SHA-256 hash, and removes it after the test.

If you built or downloaded the same version on your device, run it directly:

```sh
./routebench run -fingerprint FINGERPRINT VPS_IP
```

See `./routebench help` for options and `./routebench method` for measurement details.

[MIT License](LICENSE)
