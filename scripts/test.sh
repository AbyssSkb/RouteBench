#!/bin/sh
# Reject URLs that could alter the generated code. /dev/null cannot be an
# output directory, so even a regression cannot trigger a build here.
set -eu
case $0 in
    /*) script=$0 ;;
    *)  script=$PWD/$0 ;;
esac
builder=${script%/*}/build.sh
short=${script%/*}/launcher/short.sh
for base in \
    'http://example.org/dist' \
    'https://user:pass@example.org/dist' \
    'https://example.org/dist?x=1&y=2' \
    'https://example.org/dist#fragment' \
    "https://example.org/'; exit 0; #" \
    'https://example.org/x|e' \
    'https://example.org/\1' \
    'https://example.org/a
https://other.example.org/b'
do
    code=0
    sh "$builder" "$base" /dev/null 2>/dev/null || code=$?
    if [ "$code" -ne 2 ]; then
        printf 'expected an invalid URL error, got exit %d for %s\n' "$code" "$base" >&2
        exit 1
    fi
done

for target in 'bench.example.org' '-help:443' 'host:0' 'host:65536' \
    'host:80:443' 'host:443;exit' '$(id):80' 'host:443
id' 'host:abc'
do
    code=0
    sh "$short" /dev/null "$target" 2>/dev/null || code=$?
    if [ "$code" -ne 2 ]; then
        printf 'expected invalid endpoint to be rejected: %s\n' "$target" >&2
        exit 1
    fi
done

tmp=$(mktemp -d "${TMPDIR:-/tmp}/routebench-test.XXXXXXXX")
trap 'rm -rf "$tmp"' EXIT
sh "$builder" https://downloads.example.org/v1 "$tmp"
# A Linux ELF of the same architecture also runs in some Termux environments,
# but cannot use Android's system resolver. Check the actual release binaries.
ndk=${ANDROID_NDK_HOME:-${ANDROID_NDK_LATEST_HOME:-}}
for tool in "$ndk"/toolchains/llvm/prebuilt/*/bin/llvm-readelf; do
    for arch in arm64 amd64; do
        exe=$tmp/routebench-android-$arch
        "$tool" -l "$exe" | grep -q '/system/bin/linker64'
        "$tool" -Ws "$exe" | grep -q 'UND.*getaddrinfo'
    done
done
sh "$short" "$tmp" 192.0.2.1:8443 > "$tmp/single"
sh -n "$tmp/single"
printf '\n' >> "$tmp/routebench.sh"
if sh "$short" "$tmp" bench.example.org:8443 > /dev/null; then
    echo 'accepted a modified launcher' >&2
    exit 1
fi
