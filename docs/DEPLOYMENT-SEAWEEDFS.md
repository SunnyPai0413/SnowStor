# SeaweedFS & Sidecar Deployment Reference Template (SnowStor v0.1)

> **Reference Only**: This document contains deployment templates for SnowStor v0.1 matching `docs/README.md` Sections 2 & 4. Applying these configurations to production hosts is the operator's responsibility.

---

## 1. Media Tier Isolation (`fs.configure`)

SnowStor enforces static media separation by bucket prefix (no dynamic hot/cold tiering):

- **NVMe Mirror (`diskType = ssd`)**: Filer PostgreSQL, Volume `.idx`, `/buckets/<bucket>/meta/` (Manifests, FS Trees, `Snow Flake` + history), and future `weed-vector`.
- **SATA HDD (`diskType = hdd`, JBOD passthrough without hardware/mdadm RAID)**: `/buckets/<bucket>/blobs/` and `/buckets/<bucket>/.uploads/`.

Example `weed shell` commands (replace `snowstor` with your bucket name):

```text
weed shell <<'EOF'
lock
# Metadata tier -> NVMe Mirror volumes (tagged -disk=ssd)
fs.configure -locationPrefix=/buckets/snowstor/meta/ -disk=ssd -fsync=true -apply

# Cold blob payload tier -> SATA HDD volumes (tagged -disk=hdd)
fs.configure -locationPrefix=/buckets/snowstor/blobs/ -disk=hdd -fsync=true -apply

# Multipart/staging uploads -> SATA HDD to avoid filling NVMe Mirror
fs.configure -locationPrefix=/buckets/snowstor/.uploads/ -disk=hdd -fsync=true -apply
unlock
EOF
```

### Volume Server Flags (Example)

```bash
# NVMe Mirror volume server (metadata & index)
weed volume -dir=/mnt/nvme-mirror/seaweedfs/vol -dir.idx=/mnt/nvme-mirror/seaweedfs/idx -disk=ssd -max=0

# SATA HDD volume server (single-disk JBOD passthrough, volume .idx still on NVMe Mirror!)
weed volume -dir=/mnt/hdd-01/seaweedfs/vol,/mnt/hdd-02/seaweedfs/vol -dir.idx=/mnt/nvme-mirror/seaweedfs/hdd-idx -disk=hdd -max=0
```

---

## 2. SATA Single-Disk Redundancy Candidates (Operator Choice)

Because SATA HDDs are passed through individually without underlying RAID, disk failure tolerance is delegated to SeaweedFS. Choose one strategy before production ingestion (do not run `000` replication for irreplaceable data):

1. **Intra-node / Cross-disk Replication (Simple)**:
   - e.g. `-replication=001` (2 copies on different volume servers/disks in same rack) or `010` (different racks).
   - Lowest operational complexity; 2x raw storage overhead.
2. **Reed-Solomon Erasure Coding (EC, Space-Efficient for Cold Archive)**:
   - Run `ec.encode` periodically on full/cold volumes (`10+4` default or custom `k+m` matching disk count).
   - Best storage efficiency for cold archives; requires enough disks/nodes to distribute EC shards.
3. **Cross-Site Async Replication (AZ1 <-> AZ2)**:
   - Combine `filer.sync` or S3 bucket replication between AZ1 and AZ2 NAS nodes for site-level disaster recovery.

---

## 3. Power-Loss Safety & Backup Command Templates

### 3.1 SeaweedFS & Filer PostgreSQL (NVMe Mirror)

- Archive bucket paths enable `-fsync=true` in `fs.configure`.
- Filer PostgreSQL configuration:
  ```ini
  synchronous_commit = on
  full_page_writes = on
  ```
- Scheduled Filer metadata backup (example daily cron / systemd timer template):
  ```bash
  # Logical filer metadata backup
  weed filer.meta.backup -filer=127.0.0.1:8888 -backup.dir=/mnt/backup-target/seaweedfs-filer-meta

  # PostgreSQL dump backup (replace DB connection env/pgpass)
  pg_dump --format=custom --file="/mnt/backup-target/filer-pg-$(date +%Y%m%dT%H%M%SZ).dump" seaweedfs_filer
  ```

### 3.2 Local Sidecar SQLite (NVMe Mirror)

SnowStor opens the SQLite sidecar with `PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL;`.

Online consistent backup template (safe while SnowStor is running):

```bash
sqlite3 /var/lib/snowstor/sidecar.sqlite ".backup '/mnt/backup-target/snowstor-sidecar-$(date +%Y%m%dT%H%M%SZ).sqlite'"
```

---

## 4. Network & Firewall Advisory (v0.1 Single-User)

- SnowStor v0.1 is designed as a single-user personal system with no built-in authentication and defaults to listening on `0.0.0.0` / `::` (HTTP/1.1 + h2c TCP, HTTPS HTTP/1.1 + HTTP/2 TCP, HTTP/3 QUIC UDP).
- **Operator boundary**: Restrict exposure using host firewall rules (e.g. allow only LAN / Tailscale subnet) or override `SNOWSTOR_HTTP_BIND` / `SNOWSTOR_TLS_BIND` to `127.0.0.1:<port>` when strictly co-located on a single host.
- Example SnowStor runtime TOML config (keep outside Git repository):

```toml
[s3]
endpoint = "http://127.0.0.1:8333"
bucket = "snowstor"
region = "us-east-1"
conditional_writes = "auto"

[server]
http_bind = "[::]:8080"
tls_bind = "[::]:8443"
# tls_cert_path = "/etc/snowstor/cert.pem"
# tls_key_path = "/etc/snowstor/key.pem"

[gc]
grace_period_secs = 86400

[flake]
history_retention = 20

[sidecar]
sqlite_path = "/var/lib/snowstor/sidecar.sqlite"
```
