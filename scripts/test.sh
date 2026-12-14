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

hash=$(printf '%064d' 1)
for pins in "127.0.0.1:0=$hash" "256.0.0.1:443=$hash" "127.0.0.1:443=short" \
    "127.0.0.1:443=$hash,127.0.0.1:443=$hash" "127.0.0.1:443=$hash -X foo=bar"
do
    code=0
    ROUTEBENCH_PINS=$pins sh "$builder" https://example.org/dist /dev/null 2>/dev/null || code=$?
    [ "$code" -eq 2 ] || exit 1
done

tmp=$(mktemp -d "${TMPDIR:-/tmp}/routebench-test.XXXXXXXX")
trap 'rm -rf "$tmp"' EXIT
ROUTEBENCH_PINS="192.0.2.1:8443=$hash" sh "$builder" https://downloads.example.org/v1 "$tmp"
sh "$short" "$tmp" 192.0.2.1:8443 > "$tmp/single"
sh -n "$tmp/single"
printf '\n' >> "$tmp/routebench.sh"
if sh "$short" "$tmp" bench.example.org:8443 > /dev/null; then
    echo 'accepted a modified launcher' >&2
    exit 1
fi
