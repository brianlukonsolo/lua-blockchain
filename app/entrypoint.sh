#!/bin/sh
set -eu

APP_USER=blockchain

# Started as root (the default): give the data volume to the app user, then run this
# script again as that user. Nothing below this block ever runs as root. Fixing the
# ownership here also upgrades volumes written by older versions that ran as root.
if [ "$(id -u)" = "0" ]; then
    mkdir -p /app/data /app/logs
    chown -R "$APP_USER:$APP_USER" /app/data /app/logs
    # keys, database and backups are for the app user only
    chmod -R go-rwx /app/data
    chmod 0700 /app/data /app/logs
    # Docker's stdout/stderr pipes belong to root, and nginx re-opens /dev/stdout by
    # path for its access log, so hand the pipes to the app user too.
    chown --dereference "$APP_USER" "/proc/$$/fd/1" "/proc/$$/fd/2" 2>/dev/null || true
    exec setpriv --reuid="$APP_USER" --regid="$APP_USER" --init-groups --no-new-privs "$0" "$@"
fi

# files the node creates (keys, database, backups) are readable by the app user only
umask 077

if [ "$#" -eq 0 ]; then
    set -- openresty -p /app/ -c /app/nginx.conf
fi

is_enabled() {
    value="$(printf '%s' "$1" | tr '[:upper:]' '[:lower:]')"
    [ "$value" = "1" ] || [ "$value" = "true" ] || [ "$value" = "yes" ] || [ "$value" = "on" ]
}

if [ "${1:-}" = "openresty" ]; then
    if is_enabled "${BLOCKCHAIN_P2P_ENABLED:-true}"; then
        luajit /app/p2p_daemon.lua &
    fi
    if is_enabled "${BLOCKCHAIN_GOSSIP_ENABLED:-true}"; then
        luajit /app/gossip_daemon.lua &
    fi
fi

exec "$@"
