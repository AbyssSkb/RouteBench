#!/bin/sh
set -eu
case $0 in
    /*) script=$0 ;;
    *)  script=$PWD/$0 ;;
esac
builder=${script%/*}/build.sh
tmp=$(mktemp -d "${TMPDIR:-/tmp}/routebench-test.XXXXXXXX")
trap 'rm -rf "$tmp"' EXIT
sh "$builder" "$tmp"
sh -n "$tmp/install.sh"
cmp "${script%/*}/install.sh" "$tmp/install.sh"
cmp "${script%/*}/install.ps1" "$tmp/install.ps1"
if command -v sha256sum >/dev/null 2>&1; then
    (cd "$tmp" && sha256sum -c SHA256SUMS)
else
    (cd "$tmp" && shasum -a 256 -c SHA256SUMS)
fi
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
