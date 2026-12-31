#!/usr/bin/env bash
# Pull one trusted peer. The file is shell code and must be owned by the operator.
set -euo pipefail
umask 077
# shellcheck source=/dev/null
source "${1:?usage: snowstor-sync.sh /etc/snowstor/sync-PEER.env}"
: "${PEER:?}" "${PEER_SSH:?}" "${PEER_CONFIG:?}" "${PEER_DATA_ROOT:?}"
: "${STATE_FILE:?}" "${LOCAL_CONFIG:?}" "${INCOMING_DIR:?}"
[[ $PEER =~ ^[[:alnum:]][[:alnum:]_.-]*$ && $PEER_SSH != -* &&
   $PEER_CONFIG =~ ^/[[:alnum:]_./-]+$ && $PEER_DATA_ROOT == /* &&
   $INCOMING_DIR == /* && $INCOMING_DIR != / && $STATE_FILE == /* ]] || {
    echo "Invalid peer or paths" >&2
    exit 1
}

# Keep metadata and the per-peer lock on the same SSD as the cursor.
mkdir -p -- "$(dirname -- "$STATE_FILE")"
exec 9>"$STATE_FILE.lock"
flock -n 9 || exit 0
bundle="$STATE_FILE.jsonl"
missing="$STATE_FILE.missing"
incoming="$INCOMING_DIR/$PEER/blobs"
cursor_pattern='^[0-9a-f]{32} (0|[1-9][0-9]*)$'
flag=
if [[ -f $STATE_FILE.seq && ${FULL_SYNC:-0} != 1 ]]; then
    cursor=$(<"$STATE_FILE.seq")
    if [[ $cursor =~ $cursor_pattern ]]; then
        # The exporter checks both values in its read transaction and falls
        # back to a full snapshot before selecting any rows on mismatch.
        flag="--after-store-id ${cursor% *} --after-seq ${cursor#* }"
    else
        echo "Missing peer identity or invalid cursor, requesting full sync" >&2
    fi
fi

# Export to a remote file first. Only zstd writes to SSH, after snow has exited.
ssh_opts=(-T -o BatchMode=yes -o Compression=no -o ConnectTimeout=15
          -o ServerAliveInterval=30 -o ServerAliveCountMax=3)
# A previous apply may have committed and failed during projection. Replay
# that exact bundle, even if the peer has changed or is currently offline.
if [[ ! -e $STATE_FILE.pending || ${FULL_SYNC:-0} == 1 ]]; then
    ssh "${ssh_opts[@]}" "$PEER_SSH" "
        set -eu
        tmp=\$(mktemp /tmp/snow-export.XXXXXXXX)
        trap 'rm -f -- \"\$tmp\"' EXIT
        snow --config '$PEER_CONFIG' sync export $flag > \"\$tmp\"
        zstd -q -3 -c \"\$tmp\"" | zstd -dq > "$bundle.tmp"
    mv -f -- "$bundle.tmp" "$bundle"
fi

snow --config "$LOCAL_CONFIG" sync plan --bundle "$bundle" \
    --incoming-dir "$incoming" --out-missing "$missing"
if [[ -s $missing ]]; then
    [[ ! -L $INCOMING_DIR && ! -L $INCOMING_DIR/$PEER && ! -L $incoming ]]
    [[ ! -e $INCOMING_DIR/$PEER/.snowstor-store-id ]] || {
        echo "Refusing to use a store as the receiving directory" >&2
        exit 1
    }
    mkdir -p -- "$incoming"
    # --files-from implies --relative and --dirs. Never recurse into a shard.
    rsync --files-from="$missing" --append-verify --no-compress \
        --bwlimit="${BWLIMIT_KIB:-3500}" --timeout=120 --secluded-args \
        --no-times --no-perms --no-owner --no-group --chmod=F600,D700 \
        -e "ssh ${ssh_opts[*]}" "$PEER_SSH:$PEER_DATA_ROOT/blobs/" "$incoming/"
fi

touch "$STATE_FILE.pending"
cursor=$(snow --config "$LOCAL_CONFIG" sync apply --bundle "$bundle" \
    --incoming-dir "$incoming" --print-cursor)
[[ $cursor =~ $cursor_pattern ]] || {
    echo "Invalid cursor returned by apply" >&2
    exit 1
}
printf '%s\n' "$cursor" > "$STATE_FILE.seq.tmp"
mv -f -- "$STATE_FILE.seq.tmp" "$STATE_FILE.seq"
rm -f -- "$STATE_FILE.pending"

# Avoid waking the data pool to sweep staging on empty polls.
if [[ -s $missing ]]; then
    find "$incoming" -xdev -type f -name 'sha256-*' -mtime +7 -delete
    find "$incoming" -xdev -mindepth 1 -type d -empty -delete
fi
