#!/bin/sh
set -eu
umask 077

fail() { echo "install.sh: $*" >&2; exit 1; }
usage='Usage: sh install.sh [install|update] [vX.Y.Z] | check | rollback | uninstall'
action=${1:-install}
case $action in
    install|update) [ "$#" -le 2 ] || fail "$usage" ;;
    check|rollback|uninstall) [ "$#" -eq 1 ] || fail "$usage" ;;
    -h|--help) echo "$usage"; exit 0 ;;
    *) fail "$usage" ;;
esac
valid() {
    case $1 in *[!v0-9.]*) return 1 ;; esac
    printf '%s\n' "$1" | grep -Eq '^v[0-9]+\.[0-9]+\.[0-9]+$'
}
if [ "$#" -eq 2 ]; then valid "$2" || fail "$usage"; fi

bin=$HOME/.local/bin
case $(uname -s) in
    Darwin) os=darwin ;;
    Linux)
        os=linux
        if [ -n "${TERMUX_VERSION:-}" ] || [ -x /system/bin/getprop ]; then
            os=android
            bin=${PREFIX:?Run in Termux}/bin
        fi ;;
    *) fail 'Expected Linux, macOS or Termux.' ;;
esac
case $(uname -m) in
    x86_64|amd64) arch=amd64 ;;
    arm64|aarch64) arch=arm64 ;;
    *) fail 'Expected x86-64 or ARM64.' ;;
esac
asset=routebench-$os-$arch
releases=https://github.com/AbyssSkb/RouteBench/releases
fetch() { curl -qfsS --proto '=https' --proto-redir '=https' --connect-timeout 15 --max-time 180 "$@"; }
digest() {
    if command -v sha256sum >/dev/null 2>&1; then sum=$(sha256sum < "$1"); else sum=$(shasum -a 256 < "$1"); fi
    printf '%s\n' "${sum%% *}"
}

# Keep the binary and its receipts on one filesystem. Never run an unknown file.
exe=$bin/routebench
state=$bin/.routebench
if [ "$action" = install ]; then mkdir -p "$bin"; fi
[ -d "$bin" ] || fail 'Not installed.'
mkdir "$bin/.routebench.lock" 2>/dev/null || fail "Cannot lock $bin for installation."
tmp=$bin/.routebench.lock
trap 'rm -rf "$tmp"' EXIT
trap 'exit 1' HUP INT TERM
[ ! -L "$exe" ] && [ ! -L "$state" ] || fail 'Refusing to manage a symbolic link.'
current=
if [ -e "$exe" ]; then
    [ -f "$exe" ] && [ -f "$state/current" ] || fail "Unmanaged installation: $exe"
    read -r current checksum < "$state/current"
    [ "$(digest "$exe")" = "$checksum" ] || fail 'Installed binary has changed; refusing to replace or delete it.'
elif [ "$action" != install ] || [ -e "$state" ]; then
    fail 'No managed installation found.'
fi

case $action in
    uninstall)
        rm "$exe"
        rm -f "$state/current" "$state/previous" "$state/backup"
        rmdir "$state"
        echo "Removed $exe"; exit 0 ;;
    rollback)
        [ -f "$state/previous" ] && [ -f "$state/backup" ] || fail 'No previous version.'
        read -r target expected < "$state/previous"
        cp "$state/backup" "$tmp/new" ;;
    *)
        target=${2:-}
        if [ -z "$target" ]; then
            url=$(fetch -o /dev/null -w '%{redirect_url}' "$releases/latest")
            target=${url#"$releases/tag/"}
            valid "$target" || fail 'Cannot resolve the latest stable release.'
        fi
        if [ "$action" = check ]; then echo "Installed: $current  Latest: $target"; exit 0; fi
        if [ "$target" = "$current" ]; then echo "Already installed: $current"; exit 0; fi
        [ "$action" = update ] || [ -z "$current" ] || fail 'Use update to change versions.'
        base=$releases/download/$target
        fetch -L "$base/SHA256SUMS" -o "$tmp/sums"
        expected=$(awk -v file="$asset" '$2==file { print $1 }' "$tmp/sums")
        [ "${#expected}" = 64 ] || fail 'Missing or ambiguous release checksum.'
        fetch -L "$base/$asset" -o "$tmp/new" ;;
esac
[ "$(digest "$tmp/new")" = "$expected" ] || fail 'SHA-256 mismatch.'
chmod 755 "$tmp/new"
printf '%s %s\n' "$target" "$expected" > "$tmp/current"
if [ -n "$current" ]; then
    cp "$exe" "$tmp/backup"
    cp "$state/current" "$tmp/previous"
    mv -f "$tmp/backup" "$state/backup"
    mv -f "$tmp/previous" "$state/previous"
else
    mkdir "$state"
fi
mv -f "$tmp/new" "$exe"
mv -f "$tmp/current" "$state/current"
echo "RouteBench $target: $exe"
