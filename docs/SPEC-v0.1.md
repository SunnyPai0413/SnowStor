# SnowStor v0.1 Technical Specification (Frozen Contract)

> Authoritative design principles: `docs/README.md` Section 1.
> Status: Frozen v0.1 implementation contract covering all Section 6 decisions.

---

## 1. Scope & Architecture Boundaries

- **v0.1 Required Core**: S3 storage layer (`meta/`, `blobs/`, `.uploads/`), content-addressed `Blob` / `SnowPath` / `Manifest` (`Snow Object`) / `FsTree` / `SnowFlake` + versioned history retention, on-demand `Referrers` & `Closure`, single-user unauthenticated RESTful API (HTTP/1.1, HTTP/2 h2c & TLS ALPN, HTTP/3 QUIC + `Alt-Svc`), `snow` CLI, safe Mark-and-Sweep GC (with Flake + N-version history root union & grace period), and integrity scrubbing.
- **v0.1 Reserved Sidecar Hooks**: Local SQLite sidecar (`WAL` + `synchronous=FULL`) for passive ingestion cues and reserved semantic/async state tables (`todo = live_snow_paths - processed_set`, no MQ), plus `VectorStore` trait & config placeholder for future SeaweedFS S3 Vector Buckets (`weed-vector`). Sidecar data NEVER modifies core objects, NEVER participates in Digests, and NEVER participates in GC.
- **Phase 2+ (Explicitly Deferred)**: Autonomous read-only exploration agent, `libarchive`/`bsdtar` streaming archive scanner, LLM descriptions / embeddings / vector retrieval, OCR/Whisper/VLM, Human-in-the-Loop, WebDAV / `rclone mount`.

---

## 2. S3 Physical Layout & Key Formats

All keys live under a single configured S3 bucket `<bucket>`:

| Prefix | Media Tier | Contents |
|---|---|---|
| `meta/` | NVMe Mirror | Manifests, FS Trees, `Snow Flake` (`meta/snow.flake`) and versioned Flake history (`meta/flake-history/`) |
| `blobs/` | SATA HDD | Immutable raw file byte streams (`blobs/sha256-<64-lower-hex>`) |
| `.uploads/` | SATA HDD (bucket-level `/buckets/<bucket>/.uploads`) | Temporary staging objects for non-seekable streaming uploads / multipart parts |

### 2.1 Algorithm Prefix & `SnowPath`

- **Hash algorithm**: `sha256` (lowercase 64-character hex digest).
- **Blob key**: `blobs/sha256-<hex>` (algorithm prefix separated by `-`; no byte length appended).
- **`SnowPath`**: `sha256-<hex>-<encoded_name>`
  - `<hex>` is the 64-char lowercase SHA-256 of the canonical serialized Manifest bytes.
  - `<encoded_name>` is UTF-8 percent-encoded (RFC 3986 unreserved `A-Za-z0-9._~-` kept literal; all other bytes including `/`, `:`, whitespace, non-ASCII percent-encoded with uppercase hex). Empty names are rejected.
  - `SnowPath` MUST NOT contain `/`, `..`, `:`, or NUL bytes.
- **Manifest S3 key**: `meta/objects/<snow_path>.manifest.json`
- **FS Tree S3 key**:
  - Uncompressed JSONL: `meta/trees/sha256-<hex>.jsonl`
  - Compressed JSONL: `meta/trees/sha256-<hex>.jsonl.zst`
  - Note: `<hex>` is ALWAYS the SHA-256 of the **exact persisted S3 object bytes** so read/scrub verification always checks `sha256(persisted_bytes) == key_hash_segment`.
- **Snow Flake S3 keys**:
  - Active mutable root: `meta/snow.flake`
  - Immutable versioned history copy: `meta/flake-history/v<generation:020>-sha256-<hex>.flake.json` (written BEFORE replacing `meta/snow.flake`).

---

## 3. Deterministic Serialization & Data Models

### 3.1 Canonical JSON (RFC 8785 Style)

All Manifests and Snow Flakes are serialized to canonical UTF-8 JSON:
- Object keys sorted lexicographically by UTF-8 / UTF-16 code units (ASCII field names in all schema types ensure identical ordering).
- Compact formatting (no insignificant whitespace, no trailing newline).
- Manifest POSIX timestamps (`mtime_ns`, `atime_ns`) are integer `i64` nanoseconds since the Unix epoch and sizes are integer `u64`; no floating-point numbers appear in core models. `FsTree` header timestamps, `SnowFlake` / flake history timestamps, and sidecar SQLite timestamps are RFC 3339 UTC strings.
- `schema_version` field is mandatory (`1` for v0.1).

### 3.2 `Manifest` (`Snow Object`)

```json
{
  "contents": {
    "dir/empty": {
      "kind": "dir",
      "metadata": {
        "acl": [],
        "atime_ns": null,
        "gid": 1000,
        "mode": 493,
        "mtime_ns": 1700000000000000000,
        "uid": 1000,
        "xattr": {}
      }
    },
    "dir/file.txt": {
      "blob": "sha256-<hex>",
      "kind": "file",
      "metadata": {
        "acl": [],
        "atime_ns": null,
        "gid": 1000,
        "mode": 420,
        "mtime_ns": 1700000000000000000,
        "uid": 1000,
        "xattr": {}
      },
      "size": 12
    },
    "dir/hardlink.txt": {
      "hardlink_target": "dir/file.txt",
      "kind": "hardlink",
      "metadata": {
        "acl": [],
        "atime_ns": null,
        "gid": 1000,
        "mode": 420,
        "mtime_ns": 1700000000000000000,
        "uid": 1000,
        "xattr": {}
      }
    },
    "dir/sym": {
      "kind": "symlink",
      "metadata": {
        "acl": [],
        "atime_ns": null,
        "gid": 1000,
        "mode": 511,
        "mtime_ns": 1700000000000000000,
        "uid": 1000,
        "xattr": {}
      },
      "symlink_target": "file.txt"
    }
  },
  "metadata": {
    "acl": [],
    "atime_ns": null,
    "gid": 1000,
    "mode": 493,
    "mtime_ns": 1700000000000000000,
    "uid": 1000,
    "xattr": {}
  },
  "name": "original-display-name",
  "references": {
    "sub/dep": "sha256-<child-hex>-dep"
  },
  "schema_version": 1
}
```

Rules:
- All relative paths in `contents` and `references` are normalized POSIX relative paths: MUST NOT start with `/`, MUST NOT contain `..`, `.`, empty segments (`//`), or NUL bytes.
- `xattr` maps UTF-8 attribute name -> base64-encoded raw bytes.
- `acl` stores string entries (e.g. POSIX ACL textual entries when present).
- `references` MUST form an acyclic DAG (cycle check enforced on manifest submission and during closure/referrer traversal).
- `Manifest` Digest = `sha256(canonical_json_bytes(manifest))`.
- **Export safety & non-root POSIX metadata policy**:
  - Every exported path is validated to remain strictly within the target export root (no traversal, never follow symlinks during write).
  - The output root is opened once (`O_DIRECTORY | O_NOFOLLOW`), including secure component-by-component creation that rejects pre-existing symlinks; tree export destinations are created and opened strictly relative to that verified root directory FD via `mkdirat` + `openat(..., O_DIRECTORY | O_NOFOLLOW)` and are never re-opened by pathname.
  - An empty `FsTree` export without a `--virtual-path` filter creates/verifies the output root and succeeds with `entries_exported: 0`; a virtual-path filter matching zero entries remains a validation error.
  - Root-mounted tree export: a sole `/` entry in an `FsTree` (exported with no prefix or prefix `/`) is written directly into the output root as an exact root mount. A `/` entry coexisting with any other entry (for example `/sub`) is rejected as an overlapping virtual-path collision.
  - Ordinary files are written first and verified against `blob` SHA-256 before restoring hardlinks/symlinks/directory modes.
  - `mode`, `mtime`, symlinks, hardlinks, empty dirs, and `user.*` xattrs are restored on a best-effort basis with explicit structured reporting; `uid`/`gid` (`chown`) and privileged ACLs are applied when permitted (e.g., root) and recorded as non-fatal `unprivileged_metadata_skipped` warnings when running unprivileged (never silently losing fields from Manifest).

### 3.3 `FsTree` (Flat Sorted JSONL)

- Line 1 (header JSON object, canonical keys):
  ```json
  {"compression":"none","id":"<tree_id>","name":"<tree_name>","parent_id":null,"schema_version":1,"timestamp":"2026-12-24T00:00:00Z"}
  ```
- Lines 2..N (sorted strictly in ascending lexicographical byte order of `virtual_path`, no duplicate `virtual_path`):
  ```json
  ["/photos/2026/trip","sha256-<hex>-trip"]
  ```
- Optional `zstd` compression uses deterministic fixed compression level `3` (standard zstd frame).
- Tree ID / key digest is `sha256(persisted_bytes)`.
- Snapshot ancestry: when a new `FsTree` snapshot advances an existing pinned snapshot (`snow import --tree <id>` or ancestor cascade derivation via `POST /v1/objects/{snow_path}/derive`), its header `parent_id` MUST be set to the previous immutable `TreeKey` string (`meta/trees/sha256-<hex>.jsonl[.zst]`), never the tree `id`, forming a traceable snapshot chain.
- `diff(tree_a, tree_b)` computes deterministic `added`, `removed`, and `modified` virtual path entries.

### 3.4 `SnowFlake` (`meta/snow.flake`)

```json
{
  "generation": 1,
  "history": [
    {
      "flake_key": "meta/flake-history/v00000000000000000001-sha256-<hex>.flake.json",
      "generation": 1,
      "timestamp": "2026-12-24T00:00:00Z"
    }
  ],
  "pinned_objects": {
    "sha256-<hex>-raw": {
      "pinned_at": "2026-12-24T00:00:00Z"
    }
  },
  "pinned_trees": {
    "main": {
      "generation": 1,
      "history": [
        {
          "generation": 1,
          "timestamp": "2026-12-24T00:00:00Z",
          "tree_key": "meta/trees/sha256-<hex>.jsonl"
        }
      ],
      "tree_key": "meta/trees/sha256-<hex>.jsonl"
    }
  },
  "schema_version": 1,
  "updated_at": "2026-12-24T00:00:00Z"
}
```

Rules:
- Every mutation to `Snow Flake` increments `generation` by 1, writes the immutable history snapshot to `meta/flake-history/v<gen:020>-sha256-<hex>.flake.json` FIRST, trims the `history` retention window to the most recent `flake_history_retention` (default `20`, configurable) entries, and then replaces `meta/snow.flake`.
- Concurrency protection: server-side single-writer `tokio::sync::Mutex` PLUS S3 `If-Match: <etag>` optimistic lock according to `conditional_writes` (`auto` | `require` | `off`, default `auto`).
- Rollback to any retained historical generation `G` creates a new monotonically increasing generation `current + 1` whose `pinned_trees` and `pinned_objects` are restored from history generation `G` (preserving linear history and ETag safety).
- Missing active root fail-closed: first archive admission (the first Blob/Manifest/`FsTree` write) into a brand-new completely empty archive MUST initialize an explicit canonical generation-0 `meta/snow.flake` (written with `If-None-Match: *`, treating `412 Precondition Failed` as already initialized), so a missing active Flake is detected unambiguously even if all history copies are absent. If `meta/snow.flake` is missing while any archive data or history exists (`meta/flake-history/`, `meta/objects/`, `meta/trees/`, or `blobs/`), read/query paths (`get_flake`, flake history, referrers, live-path/todo queries, sidecar tree lookup/cache), mutations, GC, and scrub MUST fail closed with `MissingActiveFlake` (HTTP 500 with error code `missing_active_flake`). Only a genuinely uninitialized, completely empty archive (no active flake and no archive data/history) is treated as an empty generation-0 archive.

---

## 4. S3 Integrity, Capability Probing & Streaming Uploads

- **Checksum header**: PUT requests attach `x-amz-checksum-sha256: <base64(sha256)>` (and `x-amz-content-sha256: <hex>`).
- **Conditional writes (`conditional_writes = auto | require | off`, default `auto`)**:
  - Immutable objects (`blobs/`, `meta/objects/`, `meta/trees/`, `meta/flake-history/`): send `If-None-Match: *`. If server returns `412 Precondition Failed`, verify existing object digest matches expected SHA-256 (dedup success) or return integrity error.
  - Mutable root (`meta/snow.flake`): send `If-Match: <prev_etag>` when updating an existing flake (or `If-None-Match: *` on initial creation).
  - In `auto` mode, on startup or first write, probe SeaweedFS S3 support for `x-amz-checksum-sha256`, `If-None-Match`, and `If-Match`, record exact probe results in structured logs & `/v1/health`, and fall back with explicit warnings if a specific header is unsupported while preserving the server-side single-writer mutex. In `require` mode, fail closed if conditional writes are unsupported.
- **Read verification**: Every read/export/scrub recomputes SHA-256 over received bytes and compares against the key's `sha256-<hex>` segment. Any mismatch returns an immediate `IntegrityError`.
- **Streaming Blob uploads**:
  - Seekable files (CLI): pass 1 computes SHA-256, pass 2 streams bytes directly to API/S3 with known `sha256-<hex>`.
  - Non-seekable streams (API `POST /v1/blobs`) and unknown-hash uploads use a bounded in-memory fast path for small payloads (`<= 8 MiB`, `DEFAULT_STAGE_CHUNK_BYTES`) with zero local spooling. Larger payloads are staged as immutable S3 `.uploads/<uuid>/part-*` objects on the SATA HDD (8 MiB parts by default; never local NVMe `/tmp`), hashed incrementally, then committed into `blobs/sha256-<hex>` via a single conditional streaming PUT, after which all staging parts are deleted.

---

## 5. Safe Mark-and-Sweep GC

- **Root set (100% S3-only; zero dependency on SQLite or vector store)**:
  - Active `meta/snow.flake` **UNION** all retained history Flake copies within the retention window (`flake_history_retention`, default `20`, configurable).
  - Every `tree_key` pinned in `pinned_trees` (both active and retained tree snapshots) and every `SnowPath` in `pinned_objects` across all root Flakes.
- **Transitive closure**:
  - Parse every reachable `FsTree` -> collect all referenced `SnowPath`s.
  - Load every reachable `Manifest` -> recursively traverse `references` (cycle-safe visited set) and collect all `contents[*].blob` keys.
- **Sweep & Grace Period**:
  - List all keys in `blobs/`, `meta/objects/`, `meta/trees/`, `meta/flake-history/`, and `.uploads/`.
  - Never delete `meta/snow.flake`, retained history Flakes, or any marked reachable key.
  - Unmarked objects whose `last_modified` is within `gc_grace_period` (default `24h`, configurable, injectable clock for E2E) are protected and counted as `skipped_grace_period`.
  - Unmarked objects older than `gc_grace_period` (including stale `.uploads/` objects and expired `flake-history/` copies outside the retention window) are deleted unless `dry_run = true`.
  - If the active `meta/snow.flake` is missing, read/query paths fail closed with `MissingActiveFlake` (HTTP 500 `missing_active_flake`) whenever archive data or history exists (see §3.4), and default GC fails closed with `MissingActiveFlake` unless `allow_empty_root: true` is explicitly supplied in the `POST /v1/gc` request to sweep an empty-root archive.

---

## 6. RESTful API (HTTP/1.1, HTTP/2, HTTP/3)

- **Network & Auth**: Single-user, unauthenticated (v0.1). Default bind: `0.0.0.0` / `::` (configurable `http_bind` for plaintext HTTP/1.1 + h2c and `tls_bind` for HTTPS HTTP/1.1 + TLS ALPN HTTP/2 + UDP HTTP/3 QUIC).
- **TLS & `Alt-Svc`**: Supports configured `tls_cert_path` / `tls_key_path`; defaults to auto-generated ephemeral self-signed certificate via `rcgen` for local/test usage. HTTPS responses emit `Alt-Svc: h3=":<tls_port>"; ma=86400`.
- **Routes**:
  - `GET /v1/health` — Server status, protocol ports, S3 capability probe results.
  - `PUT /v1/blobs/{blob_key}` — Upload blob with known `sha256-<hex>` (streaming body, verified against key hash; returns `201 Created`, or `200 OK` with `deduplicated: true` when the blob already exists).
  - `POST /v1/blobs` — Streaming upload without precomputed hash (bounded in-memory fast path `<= 8 MiB` or `.uploads/<uuid>/part-*` S3 staging for larger payloads; hashes on the fly, returns `{ blob_key, size, deduplicated }` with `201 Created` or `200 OK` on dedup).
  - `HEAD /v1/blobs/{blob_key}` — Existence check.
  - `GET /v1/blobs/{blob_key}` — Streaming download with mandatory SHA-256 verification.
  - `POST /v1/objects` — Submit Manifest (validates canonical form, DAG acyclicity, referenced blobs exist; returns `{ snow_path, digest, manifest_key }`).
  - `GET /v1/objects/{snow_path}` — Fetch & verify Manifest.
  - `GET /v1/objects/{snow_path}/closure` — On-demand transitive closure (`Vec<SnowPath>` + `Vec<BlobKey>`).
  - `GET /v1/objects/{snow_path}/referrers` — On-demand reverse references across active Flake roots.
  - `POST /v1/objects/{snow_path}/derive` — Submit a replacement manifest for an existing snow object and cascade the update through referencing ancestor manifests, affected active `FsTree` snapshots, and the active `SnowFlake` (requires `expected_generation`; returns `CascadeUpdateResult`, `409 Conflict` on stale generation). Each derived `FsTree` snapshot sets `parent_id` to the previous immutable `TreeKey` (see §3.3).
  - `POST /v1/trees` — Create immutable `FsTree` snapshot (explicit `tree_id`, optional `parent_id`, `compression: none|zstd`, entries; returns `{ tree_key, digest, entry_count }`).
  - `GET /v1/trees/{tree_key}` — Fetch & verify `FsTree` (query `tree_key` or path param). Default (or explicit `?format=json`) returns the decoded `FsTree` JSON object; `?format=raw` returns the exact verified persisted bytes (`application/octet-stream`, with `x-snowstor-digest: sha256-<hex>`) so clients can independently verify `sha256(persisted_bytes) == tree_key.digest()` and canonical JSONL/compression before decoding. Unknown `format` values return `400 Bad Request`.
  - `GET /v1/trees/diff?from=<tree_key_a>&to=<tree_key_b>` — Diff two `FsTree` snapshots.
  - `GET /v1/flake` — Fetch current `SnowFlake` + ETag.
  - `GET /v1/flake/history` — List retained historical Flake versions.
  - `POST /v1/flake/trees/{tree_id}` — Advance/pin tree snapshot (requires explicit `expected_generation` / `generation` and `tree_key`).
  - `DELETE /v1/flake/trees/{tree_id}` — Unpin a tree from active Flake (requires `expected_generation`).
  - `POST /v1/flake/pins` — Direct-pin an unclassified `SnowPath` (requires `expected_generation`).
  - `DELETE /v1/flake/pins/{snow_path}` — Unpin a direct-pinned `SnowPath` (requires `expected_generation`).
  - `POST /v1/flake/rollback` — Rollback active Flake to a retained historical `target_generation` (requires `expected_generation`).
  - `POST /v1/gc` — Trigger Mark-and-Sweep GC (`dry_run`, optional `grace_period_secs` override, `allow_empty_root`; returns full mark/sweep report).
  - `POST /v1/scrub` — On-demand integrity scrub verifying persisted bytes against key SHA-256 digests.
  - `POST /v1/sidecar/cues` / `GET /v1/sidecar/cues/{snow_path}` / `POST /v1/sidecar/committed` / `GET /v1/sidecar/todo` — Optional sidecar SQLite query/write endpoints (`POST /v1/objects` and `POST /v1/objects/{snow_path}/derive` also auto-populate `committed_objects` / active `fs_tree_cache` on a best-effort basis when the sidecar is enabled; `POST /v1/trees` deliberately does not insert unpinned trees into `fs_tree_cache`, avoiding delayed writes that could resurrect stale rows). Best-effort sidecar work after an S3 commit is bounded by a short independent timeout (`sidecar_best_effort_timeout`, default 2s), never turns an already-committed S3 write into HTTP 408 or another error, and runs on a bounded background permit queue. On timeout the task's connection-lease-bound cancellation token is cancelled and the task is aborted; the token interrupts SQLite only if this exact task currently owns the connection lease, so foreground queries are never disrupted, timed-out work cannot later wake up and perform a stale write, and the semaphore permit stays owned by the blocking SQLite thread until it exits.
  - `POST /v1/sidecar/trees/cache` — Cache an explicit `tree_key` (permitted; requires the active `meta/snow.flake` to exist so a missing active Flake fails closed) or all active pinned `FsTree` snapshots when the body is empty/`tree_key` is omitted into the sidecar `fs_tree_cache`. The all-active form reconciles against the current authoritative active Flake under the tree-cache coordinator lock and prunes stale cached trees that are not currently active.
  - `GET /v1/sidecar/trees/lookup/{snow_path}` — Reverse-lookup cached tree locations referencing `snow_path`. The handler holds the tree-cache coordinator lock across authoritative reconciliation and lookup: it fetches the current active `SnowFlake`, fetches and caches any uncached active pinned `FsTree` snapshots on demand, prunes stale cached trees not currently active, and restricts the response strictly to currently active pinned tree keys. Flake mutations (`pin_tree`, `unpin_tree`, `rollback_flake`, `derive_object_cascade`) and successful non-dry-run GC schedule best-effort cache maintenance on bounded cancellable background tasks that also acquire the coordinator lock and reconcile against the current active Flake (so a delayed older-generation task can never prune a newer pinned tree); non-dry-run GC first removes deleted `TreeKey`s and then reconciles (ignoring `MissingActiveFlake` when `allow_empty_root` swept an empty-root archive).

---

## 7. Local SQLite Sidecar Schema & `VectorStore` Trait

SQLite connection MUST enable:
```sql
PRAGMA journal_mode = WAL;
PRAGMA synchronous = FULL;
PRAGMA foreign_keys = ON;
```

Tables:
1. `passive_cues`:
   - `id INTEGER PRIMARY KEY AUTOINCREMENT`
   - `snow_path TEXT NOT NULL`
   - `source_host TEXT NOT NULL`
   - `original_abs_path TEXT NOT NULL`
   - `mtime_min_ns INTEGER`
   - `mtime_max_ns INTEGER`
   - `uploaded_at TEXT NOT NULL`
   - `total_bytes INTEGER NOT NULL`
2. `committed_objects`:
   - `snow_path TEXT PRIMARY KEY`
   - `name TEXT NOT NULL`
   - `total_bytes INTEGER NOT NULL`
   - `committed_at TEXT NOT NULL`
3. `semantic_state` (Phase 2+ reservation):
   - `snow_path TEXT PRIMARY KEY`
   - `status TEXT NOT NULL CHECK(status IN ('pending', 'low_confidence', 'confirmed', 'ignored'))`
   - `description TEXT`
   - `tags_json TEXT`
   - `confidence REAL`
   - `sample_cache_json TEXT`
   - `updated_at TEXT NOT NULL`
4. `fs_tree_cache` (on-demand cross-tree lookup cache; reverse lookups filter strictly to active pinned trees while explicit `POST /v1/sidecar/trees/cache` may cache a requested `tree_key`):
   - `tree_key TEXT NOT NULL`
   - `virtual_path TEXT NOT NULL`
   - `snow_path TEXT NOT NULL`
   - `PRIMARY KEY (tree_key, virtual_path)`
5. `cached_trees` (marker table recording which tree keys are cached, including empty trees):
   - `tree_key TEXT PRIMARY KEY`
   - `cached_at TEXT NOT NULL`

`fs_tree_cache` / `cached_trees` maintenance: reverse lookups strictly return only currently active pinned tree keys and always reconcile/prune authoritatively against the current active `SnowFlake` under the tree-cache coordinator lock. Explicit `POST /v1/sidecar/trees/cache` with a `tree_key` is permitted (and still requires the active `meta/snow.flake` to exist), while the all-active cache form reconciles and prunes stale rows. Post-mutation (`pin_tree`, `unpin_tree`, `rollback_flake`, `derive_object_cascade`) and post-GC cache pruning runs best-effort on bounded cancellable background tasks that acquire the same coordinator lock and reconcile against the current active Flake; non-dry-run GC first removes deleted `TreeKey`s from both tables and then reconciles (ignoring `MissingActiveFlake` when `allow_empty_root` was used). This cache remains strictly external and never participates in GC root computation.

Todo queue query: given the current live `SnowPath` set from S3 (`SnowFlake` closure), returns `live_set - { snow_path in semantic_state where status IN ('confirmed', 'ignored') }` (automatically excluding GC'd objects, zero MQ).

`VectorStore` trait (`snowstor-core`): reserved async interface (`upsert_embedding`, `query_similar`, `delete_embedding`) with `NoopVectorStore` default and `VectorBucketConfig` placeholder.

---

## 8. Runtime Configuration & Environment Variables

Configuration loads in precedence: CLI flags > Environment variables > TOML config file (`--config <path>`) > Defaults.

| Env Var | Config Field | Default |
|---|---|---|
| `SNOWSTOR_S3_ENDPOINT` | `s3.endpoint` | `http://127.0.0.1:8333` |
| `SNOWSTOR_S3_BUCKET` | `s3.bucket` | `snowstor` |
| `SNOWSTOR_S3_REGION` | `s3.region` | `us-east-1` |
| `SNOWSTOR_S3_ACCESS_KEY` | `s3.access_key_id` | (empty / unsigned dev) |
| `SNOWSTOR_S3_SECRET_KEY` | `s3.secret_access_key` | (empty / unsigned dev) |
| `SNOWSTOR_S3_CONDITIONAL_WRITES` | `s3.conditional_writes` | `auto` (`auto\|require\|off`) |
| `SNOWSTOR_HTTP_BIND` | `server.http_bind` | `[::]:8080` (or `0.0.0.0:8080`) |
| `SNOWSTOR_TLS_BIND` | `server.tls_bind` | `[::]:8443` (or `0.0.0.0:8443`) |
| `SNOWSTOR_TLS_CERT_PATH` | `server.tls_cert_path` | (auto self-signed) |
| `SNOWSTOR_TLS_KEY_PATH` | `server.tls_key_path` | (auto self-signed) |
| `SNOWSTOR_GC_GRACE_PERIOD_SECS` | `gc.grace_period_secs` | `86400` (24h) |
| `SNOWSTOR_FLAKE_HISTORY_RETENTION` | `flake.history_retention` | `20` |
| `SNOWSTOR_SQLITE_PATH` | `sidecar.sqlite_path` | `./snowstor-sidecar.sqlite` |

All secret fields (`secret_access_key`) are redacted (`[REDACTED]`) in `Debug` output and logs.
