#!/bin/sh
# Usage: scripts/build.sh https://downloads.example.org/routebench/v1 dist
set -eu
export LC_ALL=C
umask 022

if [ "$#" -ne 2 ] || [ -z "$2" ]; then
    echo "usage: $0 HTTPS_BASE_URL OUTPUT_DIRECTORY" >&2
    exit 2
fi

# The URL is substituted literally into sed and two single-quoted strings.
# Permit a DNS name, IPv4 or bracketed IPv6, optional port, and simple path.
base=${1%/}
case $base in
    *[[:space:]]*) base= ;;
esac
if ! printf '%s\n' "$base" | grep -Eq '^https://([a-zA-Z0-9][a-zA-Z0-9.-]*|\[[0-9a-fA-F:.]+\])(:[0-9]{1,5})?(/[a-zA-Z0-9._~+-]+)*$'; then
    echo 'expected an HTTPS base URL without credentials, query or fragment' >&2
    exit 2
fi

# Optional public IPv4:port=SPKI_SHA256 pairs, baked into the trusted binaries.
pins=${ROUTEBENCH_PINS:-}
if [ -n "$pins" ]; then
    if ! printf '%s\n' "$pins" | awk -F, '
        NR != 1 {exit 1}
        {for (i=1; i<=NF; i++) {
            if (split($i,p,"=")!=2 || length(p[2])!=64 || p[2]~/[^0-9a-fA-F]/ || seen[p[1]]++) exit 1
            if (split(p[1],a,":")!=2 || a[2]!~/^[1-9][0-9]*$/ || a[2]>65535) exit 1
            if (split(a[1],ip,/[.]/)!=4) exit 1
            for (j=1; j<=4; j++) if (ip[j]!~/^(0|[1-9][0-9]*)$/ || ip[j]>255) exit 1
        }}
    '; then
        echo 'invalid ROUTEBENCH_PINS: expected distinct IPv4:port=SHA256 pairs separated by commas' >&2
        exit 2
    fi
fi

case $2 in
    /*) out=$2 ;;
    *)  out=$PWD/$2 ;;
esac
case $0 in
    /*) script=$0 ;;
    *)  script=$PWD/$0 ;;
esac
cd "${script%/*}/.."
mkdir -p "$out"
stage=$(mktemp -d "$out/.routebench.XXXXXXXX")
trap 'rm -rf "$stage"' EXIT
trap 'exit 1' HUP INT TERM

digest() {
    if command -v sha256sum >/dev/null 2>&1; then
        sum=$(sha256sum < "$1")
    else
        sum=$(shasum -a 256 < "$1")
    fi
    hash=${sum%% *}
    case $hash in *[!0-9a-f]*) exit 1 ;; esac
    [ "${#hash}" -eq 64 ] || exit 1
    printf '%s  %s\n' "$hash" "${1##*/}" >> "$stage/SHA256SUMS"
}

# Pin the local toolchain externally for byte-identical rebuilds.
export GOENV=off GOFLAGS='' GOWORK=off GOTOOLCHAIN=local GOPROXY=off
export CGO_ENABLED=0 GOEXPERIMENT='' GOAMD64=v1 GOARM64=v8.0
module=$(go list -m)
for os in darwin linux windows; do
    for arch in amd64 arm64; do
        target=$os-$arch
        name=routebench-$target
        if [ "$os" = windows ]; then name=$name.exe; fi
        GOOS=$os GOARCH=$arch go build -mod=readonly -trimpath -buildvcs=false \
            -pgo=off -ldflags="-s -w -buildid= -X $module/internal/server.releaseBase=$base -X $module/internal/client.releasePins=$pins" \
            -o "$stage/$name" ./cmd/routebench
        digest "$stage/$name"
        printf 's|@%s@|%s|g\n' "$target" "$hash" >> "$stage/pins.sed"
    done
done
printf 's|@base@|%s|g\n' "$base" >> "$stage/pins.sed"
for name in routebench.sh routebench.ps1; do
    sed -f "$stage/pins.sed" "scripts/launcher/$name.in" > "$stage/$name"
    digest "$stage/$name"
done
sh -n "$stage/routebench.sh"
chmod 755 "$stage/routebench.sh"
mv -f "$stage"/routebench* "$stage/SHA256SUMS" "$out/"
