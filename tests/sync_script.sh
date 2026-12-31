#!/usr/bin/env bash
# Run from the repo root after cargo build. Only the SSH transport is local.
set -euo pipefail
test -x target/debug/snow
for tool in rsync zstd flock timeout; do command -v "$tool" >/dev/null; done
dir=$(mktemp -d /tmp/snow-wan-sandbox.XXXXXXXX)
echo "test in $dir"
export PATH="$dir:$PWD/target/debug:$PATH"
# Execute the SSH commands directly on local temp directories, including rsync --server.
cat > "$dir/ssh" <<'END'
#!/usr/bin/env bash
set -eu
while [[ $1 != az1 && $1 != az2 ]]; do shift; done
shift
if [[ $1 == rsync ]]; then exec "$@"; fi
exec bash -c "$1"
END
chmod +x "$dir/ssh"
for n in 1 2; do
    mkdir -p "$dir/src$n"
    cat > "$dir/$n.toml" <<END
[paths]
data_root="$dir/data$n"
sqlite_path="$dir/$n.db"
[ingest]
poll_interval_secs = 1
[[sources]]
id="test$n"
tree="inbox"
mode="dropzone"
path="$dir/src$n"
cooldown_secs = 0
END
    snow --config "$dir/$n.toml" migrate
    snow --config "$dir/$n.toml" tree create inbox
    m=$((3-n))
    cat > "$dir/$n.env" <<END
PEER=az$m
PEER_SSH=az$m
PEER_CONFIG=$dir/$m.toml
PEER_DATA_ROOT=$dir/data$m
STATE_FILE=$dir/state/az$m
LOCAL_CONFIG=$dir/$n.toml
INCOMING_DIR=$dir/data$n/.sync-incoming
END
done
snow --config "$dir/1.toml" watch >"$dir/1.log" 2>&1 &
w1=$!
snow --config "$dir/2.toml" watch >"$dir/2.log" 2>&1 &
w2=$!
cleanup_test_stores() {
    kill -TERM "$w1" "$w2" 2>/dev/null || true
    wait
    rm -rf -- "$dir"
}
trap cleanup_test_stores EXIT
head -c 4194304 /dev/urandom > "$dir/large"
cp "$dir/large" "$dir/src2/.syncthing.large"
mv "$dir/src2/.syncthing.large" "$dir/src2/large"
echo 'other' > "$dir/src1/other"
for i in {1..80}; do
    [[ -f "$dir/data2/views/inbox/large" && -f "$dir/data1/views/inbox/other" ]] && break
    sleep 0.1
done
incoming=$dir/data1/.sync-incoming/az2/blobs
if BWLIMIT_KIB=512 timeout 2s scripts/snowstor-sync.sh "$dir/1.env"; then exit 1; fi
[[ ! -f "$dir/state/az2.seq" ]]
part=$(find "$incoming" -type f -size +0c -size -4194304c -print -quit)
[[ -n $part ]]
echo "interrupted at $(stat -c %s "$part")"
inode=$(stat -c %i "$part")
touch -d '10 days ago' "$incoming/sha256-old"
sleep 1
BWLIMIT_KIB=4096 scripts/snowstor-sync.sh "$dir/1.env"
cmp "$dir/large" "$dir/data1/views/inbox/large"
[[ ! -e $incoming/sha256-old && $(stat -c %i "$dir/data1/views/inbox/large") == "$inode" ]]
scripts/snowstor-sync.sh "$dir/2.env"
cmp "$dir/data1/views/inbox/other" "$dir/data2/views/inbox/other"
scripts/snowstor-sync.sh "$dir/1.env"
scripts/snowstor-sync.sh "$dir/1.env"
[[ $(wc -l < "$dir/state/az2.jsonl") == 2 && ! -s $dir/state/az2.missing ]]
cursor=$(cat "$dir/state/az2.seq")
expected=$(cat "$dir/data2/.snowstor-store-id")
[[ ${cursor% *} == "$expected" ]]
# A mismatched identity or regressed counter must produce a full snapshot even
# when the old cursor is at or above the current sequence.
for bad in "$(cat "$dir/data1/.snowstor-store-id") ${cursor#* }" "$expected 9999999999" "123"; do
    printf '%s\n' "$bad" > "$dir/state/az2.seq"
    scripts/snowstor-sync.sh "$dir/1.env"
    grep -q '"type":"entity"' "$dir/state/az2.jsonl"
    [[ $(cat "$dir/state/az2.seq") == "$cursor" ]]
done
echo "passed: identity change, rollback and legacy cursor"
snow --config "$dir/2.toml" tree rm-entry inbox large
scripts/snowstor-sync.sh "$dir/1.env"
[[ ! -e "$dir/data1/views/inbox/large" ]]
before=$(cat "$dir/state/az2.seq")
echo 'sent' > "$dir/src2/retry"
for i in {1..80}; do
    [[ -f "$dir/data2/views/inbox/retry" ]] && break
    sleep 0.1
done
echo 'unmanaged' > "$dir/data1/views/inbox/retry"
if scripts/snowstor-sync.sh "$dir/1.env"; then exit 1; fi
[[ $(cat "$dir/state/az2.seq") == "$before" ]]
mv "$dir/data1/views/inbox/retry" "$dir/saved"
[[ -e $dir/state/az2.pending ]]
printf '#!/usr/bin/env bash\nexit 1\n' > "$dir/ssh"
scripts/snowstor-sync.sh "$dir/1.env"
cmp "$dir/data2/views/inbox/retry" "$dir/data1/views/inbox/retry"
after=$(cat "$dir/state/az2.seq")
[[ ${after% *} == "$expected" && ${after#* } -gt ${before#* } && ! -e $dir/state/az2.pending ]]
echo "passed: cursor and view recovery"
kill -0 "$w1" "$w2"
if grep -Ei '^\[WARN\]|^error:|delete_warnings=[1-9]' "$dir/"*.log; then exit 1; fi
echo 'passed: concurrent watches, partial resume, both directions, idle poll, cleanup and deletion'
