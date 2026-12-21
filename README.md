# send2gcs — DASH VOD Parallel Downloader & Verified GCS Uploader

A high-throughput, Google-themed web application (FastAPI + SQLite + multi-process Python workers) that parses MPEG-DASH VOD `.mpd` manifests (based on [egunda/dash-extract](https://github.com/egunda/dash-extract)) — or accepts pre-parsed URL lists — downloads segments in parallel, uploads them to Google Cloud Storage with **CRC32C + byte-size verification**, and **immediately deletes each local staged file once verified** so local disk stays free.

Runs on **port `7879`** by default.

---

## Key Features

- **Integrated DASH VOD Parser + Bypass Mode** (`dash_parser.py`):
  - Supports `SegmentTemplate + SegmentTimeline` (including `r="-1"`), fixed-duration `SegmentTemplate`, `SegmentList`, nested `<BaseURL>` inheritance, and deduplication.
  - **Bypass MPD parsing** toggle (auto-detected for `.m4s`/`.mp4`/`TsvHttpData-1.0` lists) for pre-parsed bulk URL files up to 100 MB.
- **Zero-Error Integrity Pipeline** (`transfer_engine.py`, `worker_proc.py`):
  - `Content-Length` validation + hardware-accelerated **CRC32C** computed on the fly during download.
  - Server-side `checksum="crc32c"` enforcement on GCS upload + post-upload `size` & `crc32c` verification.
  - **Immediate local file cleanup** after GCS verification succeeds + bounded staging queue so local disk never fills up.
  - **Cross-MPD segment deduplication**: automatically groups multi-variant MPDs (e.g., `_sd`, `_hd`, `_dlb`) by parent title directory, keeps them in the same parsing wave, downloads/uploads each shared segment once (when using the same bucket and `gcs_prefix`), and fans out status/reconciliation across every referencing MPD (`deduped_files` in UI & CSV reports, `shared_manifest_urls` in missing-segment exports).
  - Deterministic task interleaving across bitrate tiers to avoid sawtooth throughput dips.
- **Multi-Process Throughput + Adaptive CPU Guard**:
  - Spawns `1–16` isolated worker processes (breaking the Python GIL across multi-core VMs) with up to `512` parallel download/upload streams.
  - `TCP_NODELAY`, `SO_KEEPALIVE`, and in-process DNS caching with multi-IP round-robin (`net_tuning.py`).
  - **Aggressiveness Presets** (`Eco`, `Balanced`, `Aggressive`, `Turbo`) + live **Auto-Throttle CPU Guard** slider.
- **Dual GCP Authentication** (`auth_manager.py`):
  1. **GCP VM Service Account (Default)** — uses the Compute Engine metadata server (auto-refreshing; recommended for long-running jobs).
  2. **gcloud Auth (ADC)** — interactive web flow (`gcloud auth application-default login --no-launch-browser`) with one-click **Copy URL**, sign-in link, and code input.
- **Persistent Job Management & Auth** (`database.py`, `app.py`):
  - Login screen required before accessing the tool (default `admin` / `password`, PBKDF2-HMAC-SHA256 + `HttpOnly` server-side sessions, **Change Password** modal that revokes other sessions).
  - Full job lifecycle: list/filter all jobs, pause, resume, stop, retry failed, **edit & re-run**, **clone**, and delete.

---

## One-Command Install (Debian / Ubuntu / gLinux / GCP VM)

```bash
curl -fsSL https://raw.githubusercontent.com/pritishacharyacmc/send2gcs-sun-fork/main/install.sh | bash
```

Or from a cloned repository:

```bash
git clone https://github.com/pritishacharyacmc/send2gcs-sun-fork.git
cd send2gcs-sun-fork
chmod +x install.sh
./install.sh
```

### Installer Options
```bash
./install.sh \
  --install-dir /opt/send2gcs \
  --port 7879 \
  --auth-user admin \
  --auth-pass 'change-me-now'
```
Additional flags: `--no-systemd`, `--no-sysctl`, `--skip-apt`, `--skip-tests`.

---

## GCP VM Recommendations & Instance Sizing

1. Attach a Service Account to the VM with `roles/storage.objectAdmin` (or `storage.objects.create` + `storage.objects.get`) on the target GCS bucket and `storage-rw` / `cloud-platform` OAuth scope.
2. Co-locate the VM in the **same GCP region** as the destination GCS bucket for lowest upload RTT.
3. Access the UI securely over IAP without exposing port `7879` publicly:
   - Using **IAP TCP forwarding** (no SSH required):
     ```bash
     gcloud compute start-iap-tunnel <VM_NAME> 7879 \
       --local-host-port=localhost:7879 \
       --zone=<ZONE> \
       --project=<PROJECT_ID>
     ```
   - Or using an **IAP SSH tunnel**:
     ```bash
     gcloud compute ssh <VM_NAME> --zone=<ZONE> --project=<PROJECT_ID> -- -L 7879:localhost:7879
     ```
   Then open `http://localhost:7879` and sign in (default `admin` / `password` — change immediately via **Change Password** in the top bar).

### Minimum & Maximum Instance Size

| Tier | Machine Type (GCP) | vCPU / RAM | Local Disk | Recommended Preset / Workers | Best For |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Minimum** | `n2-standard-4` | 4 vCPU / 16 GB | 50–100 GB `pd-ssd` or `hyperdisk-balanced` | `Eco` / `Balanced` (1–2 procs, 24–64 DL/UL streams) | Smaller batches (~1K–5K MPDs); 2-vCPU VMs are only suitable for light testing |
| **Recommended (Production)** | `n2-standard-8` or `c3-standard-8` | 8 vCPU / 32 GB | 100–200 GB `pd-ssd` or `hyperdisk-balanced` | `Aggressive` / `Turbo` (4–8 procs, 128–256 DL/UL streams) | Sustained high-throughput jobs (10K–50K MPDs) |
| **Maximum Effective (Single VM)** | `n2-standard-16` / `c3-standard-16` (up to `n2-standard-32` / `c3-standard-22`) | 16–32 vCPU / 64–128 GB | 200+ GB `pd-ssd` or `hyperdisk-balanced` | Custom up to app cap (**16 procs**, **512 DL / 512 UL streams**) | Max single-VM throughput; extra cores give headroom for FastAPI, SQLite writer, and TLS/TCP |

> **Why not scale above 16–32 vCPUs on a single VM?**
> The application enforces hard caps of `worker_processes = 16` and `512` download / `512` upload streams per VM, uses a single SQLite writer thread, and will typically hit upstream CDN/origin rate limits before saturating larger machines. Above **50,000 MPDs**, scale **horizontally** across multiple VMs using disjoint CSV batches.

---

## Cross-MPD Segment Deduplication

Multi-variant titles (for example, `_sd.mpd`, `_hd.mpd`, and `_dlb.mpd` under the same parent directory) often share common audio and lower-bitrate video segments. `send2gcs` automatically avoids redundant downloads and uploads:

1. **Title-directory grouping & wave co-location:** At job creation (`create_job()`), input MPD URLs are grouped contiguously by parent directory (`manifest_dir_key()`). Wave fetching (`get_pending_manifests_batch()`) extends wave boundaries by up to `32` consecutive rows when needed so variants of the same title stay in the same parsing wave.
2. **In-memory wave deduplication:** Before inserting tasks into SQLite, `mark_manifests_parsed_batch()` sorts wave results deterministically by `manifest_id`, inserts each unique segment URL into `tasks` **only once**, and records secondary references in `manifest_task_refs` (only for segments shared across 2+ MPDs, so disjoint jobs store zero extra rows).
3. **Accurate shared-segment reconciliation:** Each MPD row shows `Expected`, `Shared` (`deduped_files`), `Done`, `Failed`, and `Missing` counts. Status transitions (`verified`, `skipped`, `failed`) fan out to every referencing MPD without double-counting job-level totals. If a shared segment fails:
   - Every referencing MPD (e.g., both `_sd.mpd` and `_hd.mpd`) is marked `Incomplete`/`Failed`.
   - Clicking **Inspect Tasks** on any referencing MPD shows the shared failed segment.
   - `missing-segments.csv` lists all secondary referencing MPDs in the `shared_manifest_urls` column.
4. **Requirements & horizontal scaling rule:**
   - Variants of a title must target the **same destination GCS bucket and `gcs_prefix`** so they map to the same GCS object paths.
   - Run all variants of a title in the **same job** (or sequentially with **Skip Existing** enabled).
   - When splitting catalogs above 50,000 MPDs across multiple VMs, **partition CSVs by title/parent directory** so variants of the same title always land on the same VM.

---

## Strict Completion Gate & Missing-File Tracking

Jobs are protected by a strict completion invariant and full segment-to-MPD auditability:

- **Strict completion gate:** A job is marked `Completed` **only** when `verified + skipped == total_files`, `failed_files == 0`, all manifests are parsed, zero worker crashes occurred, and zero DB writer errors occurred. Otherwise, the job finishes as `Completed with Errors` with the exact discrepancy count, and UI progress stays below `100.0%` until every file is accounted for.
- **UI tracking:**
  - **Manifests tab:** Filter by `All`, `Incomplete`, `Failed`, or `Complete` to inspect per-MPD `Expected`, `Shared`, `Done`, `Failed`, and `Missing` counts. Click **Inspect Tasks** on any incomplete MPD to drill directly into its missing or failed segments (including shared segments).
  - **File Tasks tab:** Filter by `Incomplete` (any task not `verified`/`skipped`, including stuck intermediate states) or `Failed`, and search by segment URL, parent MPD, GCS path, or error text.
- **Streamed CSV exports:**
  - **Per-MPD Reconciliation:** `GET /api/jobs/{job_id}/report/manifests.csv` (supports `?only_incomplete=true`; includes `deduped_files`).
  - **Missing/Incomplete Segments:** `GET /api/jobs/{job_id}/report/missing-segments.csv` (includes `manifest_id`, `manifest_url`, `segment_url`, `gcs_object_path`, `status`, `attempts`, `last_error`, and `shared_manifest_urls`).
- **Retention guarantee:** Live pruning and **Compact DB** only delete `verified` and `skipped` rows (plus their secondary `manifest_task_refs` entries). Failed, pending, and stuck intermediate tasks are **never pruned** and stay available for inspection, export, and retry.
- **Note on manifest-level failures:** If an entire `.mpd` fails to fetch or parse (e.g., HTTP 404/500), its segments cannot be listed in `missing-segments.csv`; the failed `.mpd` URL and fetch/parse error appear under **Manifests → Failed** and in **Export MPD CSV**, and still block the job from reporting `Completed`.

---

## Avoiding Database Clogging (SQLite Maintenance)

`send2gcs` includes built-in SQLite WAL optimizations and automatic row pruning:
- **In-flight wave bounds & live pruning:** Jobs cap live in-flight rows (`MAX_IN_FLIGHT_TASKS = 250,000`) and prune completed (`verified`/`skipped`) task rows in `100,000`-row chunks every `50,000` updates once a job exceeds `100,000` total files.
- **Post-job auto-compaction:** Finished jobs with more than `10,000` files automatically prune completed task rows and run `PRAGMA incremental_vacuum` + `PRAGMA wal_checkpoint(TRUNCATE)` while preserving per-job and per-MPD summary counters.

To prevent SQLite bloat or lock contention over long-running production runs:

1. **Run `Compact DB` between large or cancelled jobs:** Click **Compact DB** in the UI job list header (or call `POST /api/maintenance/compact`) to prune completed task rows from finished/cancelled jobs, backfill legacy manifest counters, and truncate the WAL file.
2. **Export reconciliation reports and delete old finished jobs:** Download `/api/jobs/{job_id}/report/manifests.csv` or `/api/jobs/{job_id}/report/missing-segments.csv` if needed for audit, then delete old jobs from the UI (uses chunked 50,000-row deletes to avoid DB locking).
3. **Store SQLite and staging on SSDs:** Use `pd-ssd` or `hyperdisk-balanced` (never `pd-standard` HDDs, which bottleneck WAL checkpoints and high-concurrency I/O).
4. **Run one large job at a time per VM:** Avoid running multiple concurrent multi-million-segment jobs on the same instance so they do not contend on the single SQLite writer.
5. **Optional offline full `VACUUM`:** If disk usage remains high after bulk deletions (or on a DB created before incremental auto-vacuum), run:
   ```bash
   sudo systemctl stop send2gcs
   sqlite3 /opt/send2gcs/data/state.db "PRAGMA wal_checkpoint(TRUNCATE); VACUUM;"
   sudo systemctl start send2gcs
   ```

---

## Maximum MPD Size & Batch Limits (Parsed in One Go)

| Limit Dimension | Limit / Sweet Spot | Details |
| :--- | :--- | :--- |
| **Max URL list upload per job** | **100 MB** | Maximum multipart upload/paste size (`max_part_size=100 MB`) for `.csv`, `.txt`, or `.tsv` manifest lists. |
| **Max MPDs per single job** | **Up to 50,000 MPDs** (sweet spot: **10,000–25,000**) | Designed and tested for up to 50,000 MPDs in one job (e.g., ~175M segments at ~3,500 segments/MPD). Automatically streamed in adaptive waves of **64–256 MPDs** (`TARGET_WAVE_TASKS = 150,000`, `MAX_IN_FLIGHT_TASKS = 250,000`) to keep RAM and SQLite bounded. Above 50,000 MPDs, split into batches across multiple jobs or VMs. |
| **Max individual `.mpd` XML size** | **~20–50 MB** (`< 100,000` segments per MPD) | Each `.mpd` is fetched in memory (`30s` HTTP timeout) and parsed with `xml.etree.ElementTree`. Typical VOD manifests (KB to ~5–10 MB, 1K–50K segments) parse cleanly in milliseconds. For unusually massive manifests beyond ~50 MB or 100K segments, pre-extract segment URLs and use **Bypass MPD parsing** (up to 100 MB URL list per job). |

---

## Running Tests

```bash
.venv/bin/pytest -v
```
