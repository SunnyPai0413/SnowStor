# SnowStor 双节点操作手册

两端使用同一版 `snow` 和 Schema v3，各自保留独立的 SQLite、`store_id` 与拉取游标。先在内网对齐底库，再让两端经 Tailscale SSH 定时互拉。日常同步可与 `snowstor-watch` 并行。协议与冲突规则见 [SPEC](SPEC.md#8-双节点增量同步)。

## 首轮内网复制

以下示例假设源为 az2，az1 的目标数据集、挂载点和数据库均为空且未初始化。若 az1 已有数据，请保留独立仓库，迁移两端后用全量拉取合并。示例使用 Bash，按实际环境调整池名、路径、账户与服务名。先确认已有可恢复的备份、可用空间和两端时间同步。

### 1. 在 az2 拍配对快照

暂停写服务、GC、同步定时器和其他写者，事先准备好新版二进制。停写时长取决于迁移、SQLite 复制、检查和快照耗时。下列命令任何一步失败时先排查，确保运行的是兼容当前 Schema 的版本再恢复服务。

```bash
set -euo pipefail
systemctl stop snowstor-watch
snow --config /etc/snowstor/snowstor.toml migrate
cd /srv/snowstor-meta
test ! -e snow.init-snap.db
sqlite3 snow.db "VACUUM INTO 'snow.init-snap.db'"
test "$(sqlite3 snow.init-snap.db 'PRAGMA integrity_check')" = ok
zfs snapshot hdd-pool/snowstor@sync-init
systemctl start snowstor-watch
sha256sum snow.init-snap.db
```

此后 az2 可以继续入库。暂时保留复制源与快照，避免在灌库期间进行 GC。

### 2. 将快照接收到 az1

保持 az1 的写服务和同步定时器关闭。确认目标数据集不存在，目录为空，SQLite 主文件和 WAL、SHM 均不存在。用内网 SSH 别名连接 az2，远端账户需具备发送快照与读取副本的权限。接收命令不使用强制回滚选项。

```bash
set -euo pipefail
mkdir -p /srv/snowstor-meta
cd /srv/snowstor-meta
for f in snow.db snow.db-wal snow.db-shm snow.db.incoming; do test ! -e "$f"; done
ssh az2 'zfs send -c hdd-pool/snowstor@sync-init' | pv | zfs recv \
  -o mountpoint=/srv/snowstor -o primarycache=metadata \
  -o recordsize=1M -o compression=lz4 hdd-pool/snowstor
rsync -P --no-compress az2:/srv/snowstor-meta/snow.init-snap.db snow.db.incoming
remote=$(ssh az2 'sha256sum /srv/snowstor-meta/snow.init-snap.db')
local_sum=$(sha256sum snow.db.incoming)
test "${remote%% *}" = "${local_sum%% *}"
test "$(sqlite3 snow.db.incoming 'PRAGMA integrity_check')" = ok
mv -n snow.db.incoming snow.db
test ! -e snow.db.incoming
test "$(sqlite3 snow.db 'PRAGMA journal_mode=WAL')" = wal
```

### 3. 在 az1 分离仓库身份

仅对刚接收的离线副本执行。先确认两处原 ID 一致，再生成新 ID。此阶段中断时应先核对两处 ID，恢复一致后再开服务。检查目录、数据库和标识文件的属主与服务账户匹配。

```bash
set -euo pipefail
cd /srv/snowstor-meta
marker=/srv/snowstor/.snowstor-store-id
test "$(cat "$marker")" = "$(sqlite3 snow.db "SELECT value FROM store_meta WHERE key='store_id'")"
new_id=$(openssl rand -hex 16)
sqlite3 snow.db "BEGIN IMMEDIATE;
  UPDATE store_meta SET value='$new_id' WHERE key='store_id';
  DELETE FROM mirror_state;
  COMMIT;"
printf '%s\n' "$new_id" > "$marker"
snow --config /etc/snowstor/snowstor.toml materialize --dry-run
sqlite3 snow.db "SELECT COALESCE((SELECT value FROM store_meta WHERE key='sync_seq'), '0')"
```

记录最后一行的快照序号。刚从 v2 迁移且尚无新写入时为 0。两端各自将对端的 `STATE_FILE.seq` 初始化为**该快照序号**，不能取 az2 恢复服务后的当前值。下面以序号 0 为例，在各自机器上只运行对应一行，先创建 `/srv/snowstor-meta/sync-state` 目录。

```bash
printf '0\n' > /srv/snowstor-meta/sync-state/az2.seq  # az1 上
printf '0\n' > /srv/snowstor-meta/sync-state/az1.seq  # az2 上
```

`materialize --dry-run` 检查当前视图所需的 Blob 和投影差异，不重算内容哈希，也不遍历所有历史版本。若需要重建视图，运行 `snow --config /etc/snowstor/snowstor.toml materialize`。在 az1 上分别运行 `zpool scrub hdd-pool`、`zpool scrub nvme-pool`，等待完成并检查 `zpool status`。确认复制、首轮互拉和恢复验证均通过，再按备份保留策略清理 az2 的 SQLite 副本和临时 ZFS 快照。

## 配置定时拉取

1. 两端安装 Bash、snow、OpenSSH、rsync、zstd、flock、GNU coreutils 和 findutils。确保服务账户能访问仓库、写入状态目录、通过 Tailscale SSH 别名免交互连接已验证主机密钥的对端，且对端非交互 shell 能执行 `snow`、`rsync`、`zstd`。脚本会在远端 `/tmp` 暂存完整 JSONL，检查空间。只连接可信仓库，元数据含原始路径与软链目标。
2. 移除冻结树 `incoming` 的写入源配置，保留已有挂载。在两端缺少 `inbox` 时执行 `snow --config /etc/snowstor/snowstor.toml tree create inbox`。为新增文件配置独立的投递源，启动 az1 的 watch。持续存在的 Mirror 源会重新入库被删或被覆盖的路径，删除前先移走源文件。两端同时改写同一路径时也要避免两个长期 Mirror 源反复覆盖。
3. 将脚本和单元放入对应位置。服务默认使用系统账户 root，可通过 systemd override 配置具备对应权限的专用账户。NixOS 可通过系统配置引用相同脚本和单元并调整可执行文件路径。

```bash
install -Dm755 scripts/snowstor-sync.sh /usr/local/libexec/snowstor-sync.sh
install -Dm644 -t /etc/systemd/system deploy/systemd/snowstor-sync@.{service,timer}
systemctl daemon-reload
```

az1 上的 `/etc/snowstor/sync-az2.env` 如下。az2 上将文件名和对应的 `az2` 改为 `az1`。文件由 Bash 加载，仅允许管理员写入。使用专用的私有暂存目录，必须和本机 `blobs/` 位于同一个文件系统。状态文件前缀每个对端独立，放在 NVMe。

```bash
PEER=az2
PEER_SSH=az2
PEER_CONFIG=/etc/snowstor/snowstor.toml
PEER_DATA_ROOT=/srv/snowstor
LOCAL_CONFIG=/etc/snowstor/snowstor.toml
INCOMING_DIR=/srv/snowstor/.sync-incoming
STATE_FILE=/srv/snowstor-meta/sync-state/az2
BWLIMIT_KIB=3500
```

先在 az1 执行 `systemctl start snowstor-sync@az2.service`，在 az2 执行 `systemctl start snowstor-sync@az1.service`。两端各用测试文件验证新增、删除、重挂和冲突保留，检查 `journalctl -u snowstor-sync@az2.service` 或相应的 az1 日志。确认无误后分别启用 `systemctl enable --now snowstor-sync@az2.timer` 与 `systemctl enable --now snowstor-sync@az1.timer`。每轮结束约 15–17 分钟后再次拉取。

## 重试与巡检

- 远端导出退出后才压缩传输元数据。Blob 按缺失清单限速、不压缩、用 `--append-verify` 续传。中断后保留半截文件。成功接收后只清理本对端暂存目录中超过 7 天的残余 Blob 和空目录。空轮跳过 rsync 和目录清扫。仓库门禁仍需打开数据目录和读取身份文件，投影会遍历涉及的树，不能保证磁盘绝不唤醒。
- 脚本只在 apply 和投影全部成功后原子替换游标。游标缺失时自动全量拉取。可用 `FULL_SYNC=1 /usr/local/libexec/snowstor-sync.sh /etc/snowstor/sync-az2.env` 请求一次全量。更换节点身份或恢复旧备份后先核对仓库并重新全量对齐，不能复用旧游标。全量包需要足够的临时空间和内存。
- 投影失败时先保留并移走报错的未托管文件，再重跑服务。脚本在 apply 前写入 `STATE_FILE.pending` 标记，重试会优先重放原包。若对端已清理所需 Blob，核实仓库状态后用 `FULL_SYNC=1` 替换待重试包。Blob 文件名丢失可能使对应视图硬链接变成单链接文件，也按未托管文件保护。可随时运行 `snow materialize` 修复。冲突名被第三方占用时先核对路径和双方实体，备份后移开占位条目，重试前不要运行 GC。
- 安排两端定期 ZFS scrub，每月对 SQLite 运行 `sqlite3 -readonly /srv/snowstor-meta/snow.db 'PRAGMA quick_check'`。单独安排 `snow gc`，不清理墓碑。同步会传播删除，仍需保留独立备份。
