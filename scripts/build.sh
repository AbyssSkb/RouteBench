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

# Android uses Bionic's resolver through cgo, not Linux's resolv.conf.
ndk=${ANDROID_NDK_HOME:-${ANDROID_NDK_LATEST_HOME:-}}
case $(uname -s) in
    Darwin) host=darwin-x86_64 ;;
    Linux) host=linux-x86_64 ;;
    *) echo 'Build releases on macOS or Linux with the Android NDK.' >&2; exit 1 ;;
esac
tools=$ndk/toolchains/llvm/prebuilt/$host/bin
if [ -z "$ndk" ] || [ ! -x "$tools/aarch64-linux-android24-clang" ] || [ ! -x "$tools/x86_64-linux-android24-clang" ]; then
    echo 'Set ANDROID_NDK_HOME to an Android NDK with API 24 toolchains.' >&2
    exit 1
fi

# Pin the local toolchain externally for byte-identical rebuilds.
export GOENV=off GOFLAGS='' GOWORK=off GOTOOLCHAIN=local GOPROXY=off
export GOEXPERIMENT='' GOAMD64=v1 GOARM64=v8.0
for os in darwin linux windows android; do
    for arch in amd64 arm64; do
        target=$os-$arch
        name=routebench-$target
        if [ "$os" = windows ]; then name=$name.exe; fi
        (
            export GOOS=$os GOARCH=$arch CGO_ENABLED=0
            flags='-s -w -buildid='
            if [ "$os" = android ]; then
                case $arch in
                    arm64) triple=aarch64 ;;
                    amd64) triple=x86_64 ;;
                esac
                export CGO_ENABLED=1 CC="$tools/$triple-linux-android24-clang"
                flags="$flags -extldflags=-Wl,-z,max-page-size=16384"
            fi
            go build -mod=readonly -trimpath -buildvcs=false -pgo=off \
                -ldflags="$flags" -o "$stage/$name" ./cmd/routebench
        )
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
