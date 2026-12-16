# RouteBench

Measure latency, jitter, packet loss, throughput, and HTTPS response times between your device and a VPS. Each run prints a summary and saves a JSON report.

## Install

**Linux and macOS** (`~/.local/bin`) · **Android with Termux** (`$PREFIX/bin`)

```sh
curl -fsSLo install.sh https://raw.githubusercontent.com/AbyssSkb/RouteBench/main/scripts/install.sh
sh install.sh
```

**Windows PowerShell** (`%LOCALAPPDATA%\RouteBench`)

```powershell
curl.exe -fsSLo install.ps1 https://raw.githubusercontent.com/AbyssSkb/RouteBench/main/scripts/install.ps1
.\install.ps1
```

### Manage an installation

Run these commands from the directory where you saved the script.

| Action | Linux, macOS, Termux | PowerShell |
|---|---|---|
| Check for updates | `sh install.sh check` | `.\install.ps1 check` |
| Update to the latest release | `sh install.sh update` | `.\install.ps1 update` |
| Switch to a specific release | `sh install.sh update vX.Y.Z` | `.\install.ps1 update vX.Y.Z` |
| Restore the previous version | `sh install.sh rollback` | `.\install.ps1 rollback` |
| Uninstall | `sh install.sh uninstall` | `.\install.ps1 uninstall` |

Restart any running server after updating or rolling back. Uninstalling leaves reports, certificates, and quota data intact.

### Manual installation

[Download a binary](https://github.com/AbyssSkb/RouteBench/releases/latest) or build from source with Go 1.25+:

```sh
git clone https://github.com/AbyssSkb/RouteBench.git
cd RouteBench
go build -o routebench ./cmd/routebench
```

## Start the server

Allow trusted clients to reach the same port over TCP and UDP (default: **8443**). If `routebench` isn't on `PATH`, use its full path.

| Task | Command |
|---|---|
| Start with defaults | `routebench serve` |
| Listen on port 18444 | `routebench serve -listen :18444` |
| Limit payload to 4 GiB per run and 16 GiB per day | `routebench serve -run-gib 4 -day-gib 16` |
| Use an existing TLS certificate | `routebench serve -cert chain.pem -key key.pem` |

## Run a test

Replace `VPS_IP` with the server's IPv4 address. A test can transfer several GiB.

**Without installing the client** (Linux, macOS, or Termux):

```sh
curl -fsSL https://github.com/AbyssSkb/RouteBench/releases/latest/download/routebench.sh | sh -s -- VPS_IP
```

For a custom port, use `VPS_IP:18444`. For an older server, replace `latest/download` with `download/vX.Y.Z`.

**With the client installed:**

| Task | Command |
|---|---|
| Test the default port | `routebench run VPS_IP` |
| Test a custom port | `routebench run VPS_IP:18444` |
| Save to a new JSON file | `routebench run -out report.json VPS_IP` |
| Write JSON to stdout | `routebench run -out - VPS_IP` |
| Bind to a network interface (macOS) | `routebench run -interface en0 VPS_IP` |
| Pin an IPv4 address while keeping the hostname | `routebench run -ip VPS_IP bench.example.com` |
| Verify the server certificate | `routebench run -ca ca.pem bench.example.com` |

TLS encrypts traffic but does not verify the server's identity unless you supply `-ca`.

## Reference

```sh
routebench version   # Software and protocol versions
routebench help      # Commands and flags
routebench method    # How measurements are calculated
```

[MIT License](LICENSE)
