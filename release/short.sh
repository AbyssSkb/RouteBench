#!/bin/sh
# Usage: short.sh RELEASE_DIR HOST:PORT > test
# Reuse the architecture and integrity checks in the published shell launcher.
set -eu
export LC_ALL=C
if [ "$#" -ne 2 ]; then
    echo "usage: $0 RELEASE_DIR HOST:PORT" >&2
    exit 2
fi
# Only interpolate a DNS name or IPv4 and decimal port into the launcher.
endpoint() {
    case $1 in
        *[!A-Za-z0-9.:-]*|[.-]*|*:*:*|:*|*:|*..*|*.-*|*-.*|*-:*) return 1 ;;
        *:*) ;;
        *) return 1 ;;
    esac
    port=${1##*:}
    case $port in *[!0-9]*|0*|??????*) return 1 ;; esac
    [ "$port" -le 65535 ]
}
if ! endpoint "$2"; then
    echo 'expected HOST:PORT with a port from 1 to 65535' >&2
    exit 2
fi
cd "$1"
expected=$(awk '$2 == "routebench.sh" {print $1}' SHA256SUMS)
if command -v sha256sum >/dev/null 2>&1; then
    actual=$(sha256sum < routebench.sh)
else
    actual=$(shasum -a 256 < routebench.sh)
fi
[ "${actual%% *}" = "$expected" ] || exit 1
awk '
    /^    "\$exe" "\$@"$/ {n++; print "    measure \"$exe\" \"$@\""; next}
    /^routebench "\$@"$/ {m++; next}
    {print}
    END {if (n != 1 || m != 1) exit 1}
' routebench.sh
cat <<'SH'
measure() {
    binary=$1
    shift
    case $# in
        0) ;;
        1) case $1 in version|method) "$binary" "$1"; return ;; *) exit 2 ;; esac ;;
        *) exit 2 ;;
    esac
    umask 077
SH
printf '    "$binary" run %s\n' "$2"
cat <<'SH'
}

routebench "$@"
SH
