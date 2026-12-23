"""Persistent SQLite state store for DASH VOD Transfer jobs, tasks, and metrics."""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import secrets
import sqlite3
import threading
import time
import uuid
from contextlib import contextmanager
from typing import Any, Dict, Iterable, List, Optional, Tuple


DEFAULT_SETTINGS: Dict[str, Any] = {
    "auth_mode": "vm_service_account",  # 'vm_service_account' | 'gcloud_adc'
    "bucket_name": "",
    "gcs_prefix": "",
    "aggressiveness": "aggressive",  # eco | balanced | aggressive | turbo | custom
    "worker_processes": min(4, max(1, (os.cpu_count() or 2) // 2)),
    "download_workers": 128,
    "upload_workers": 128,
    "cpu_limit_pct": 85,
    "max_retries": 5,
    "skip_existing": True,
    "verify_ssl": False,
    "staging_dir": "",
}


def manifest_dir_key(url: str) -> str:
  """Return a normalized parent-directory key for grouping variant MPDs together."""
  base = (url or "").strip().split("?", 1)[0].split("#", 1)[0]
  return base.rsplit("/", 1)[0].lower() if "/" in base else base.lower()


class StateDB:
  """Thread-safe SQLite store (WAL mode) for jobs, manifests, tasks, and metrics."""

  def __init__(self, db_path: str):
    self.db_path = db_path
    os.makedirs(os.path.dirname(os.path.abspath(db_path)), exist_ok=True)
    self._lock = threading.RLock()
    self._local = threading.local()
    self._init_schema()

  def _conn(self) -> sqlite3.Connection:
    conn = getattr(self._local, "conn", None)
    if conn is None:
      conn = sqlite3.connect(
          self.db_path, timeout=30.0, check_same_thread=False
      )
      conn.row_factory = sqlite3.Row
      conn.execute("PRAGMA journal_mode=WAL;")
      conn.execute("PRAGMA synchronous=NORMAL;")
      conn.execute("PRAGMA busy_timeout=30000;")
      conn.execute("PRAGMA foreign_keys=ON;")
      conn.execute("PRAGMA cache_size=-65536;")
      conn.execute("PRAGMA temp_store=MEMORY;")
      conn.execute("PRAGMA mmap_size=268435456;")
      conn.execute("PRAGMA wal_autocheckpoint=4000;")
      self._local.conn = conn
    return conn

  @contextmanager
  def transaction(self):
    with self._lock:
      conn = self._conn()
      try:
        yield conn
        conn.commit()
      except Exception:
        conn.rollback()
        raise

  def _init_schema(self) -> None:
    with self.transaction() as conn:
      try:
        page_cnt = conn.execute("PRAGMA page_count;").fetchone()[0]
        if page_cnt == 0:
          conn.execute("PRAGMA auto_vacuum = INCREMENTAL;")
      except Exception:
        pass
      conn.executescript(
          """
          CREATE TABLE IF NOT EXISTS settings (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
          );

          CREATE TABLE IF NOT EXISTS jobs (
            id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            status TEXT NOT NULL,
            bucket_name TEXT NOT NULL,
            gcs_prefix TEXT NOT NULL DEFAULT '',
            auth_mode TEXT NOT NULL DEFAULT 'vm_service_account',
            worker_processes INTEGER NOT NULL DEFAULT 4,
            download_workers INTEGER NOT NULL DEFAULT 128,
            upload_workers INTEGER NOT NULL DEFAULT 128,
            cpu_limit_pct INTEGER NOT NULL DEFAULT 85,
            max_retries INTEGER NOT NULL DEFAULT 5,
            skip_existing INTEGER NOT NULL DEFAULT 1,
            verify_ssl INTEGER NOT NULL DEFAULT 0,
            bypass_parsing INTEGER NOT NULL DEFAULT 0,
            total_manifests INTEGER NOT NULL DEFAULT 0,
            parsed_manifests INTEGER NOT NULL DEFAULT 0,
            failed_manifests INTEGER NOT NULL DEFAULT 0,
            total_files INTEGER NOT NULL DEFAULT 0,
            downloaded_files INTEGER NOT NULL DEFAULT 0,
            uploaded_files INTEGER NOT NULL DEFAULT 0,
            verified_files INTEGER NOT NULL DEFAULT 0,
            skipped_files INTEGER NOT NULL DEFAULT 0,
            failed_files INTEGER NOT NULL DEFAULT 0,
            deduped_files INTEGER NOT NULL DEFAULT 0,
            bytes_downloaded INTEGER NOT NULL DEFAULT 0,
            bytes_uploaded INTEGER NOT NULL DEFAULT 0,
            archived_total_files INTEGER NOT NULL DEFAULT 0,
            archived_downloaded_files INTEGER NOT NULL DEFAULT 0,
            archived_verified_files INTEGER NOT NULL DEFAULT 0,
            archived_skipped_files INTEGER NOT NULL DEFAULT 0,
            archived_bytes_downloaded INTEGER NOT NULL DEFAULT 0,
            archived_bytes_uploaded INTEGER NOT NULL DEFAULT 0,
            created_at REAL NOT NULL,
            updated_at REAL NOT NULL,
            finished_at REAL,
            error_message TEXT
          );

          CREATE TABLE IF NOT EXISTS manifests (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
            url TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending',
            segment_count INTEGER NOT NULL DEFAULT 0,
            expected_files INTEGER NOT NULL DEFAULT 0,
            verified_files INTEGER NOT NULL DEFAULT 0,
            skipped_files INTEGER NOT NULL DEFAULT 0,
            failed_files INTEGER NOT NULL DEFAULT 0,
            deduped_files INTEGER NOT NULL DEFAULT 0,
            warnings TEXT,
            error TEXT,
            updated_at REAL NOT NULL
          );
          CREATE INDEX IF NOT EXISTS idx_manifests_job ON manifests(job_id);
          CREATE INDEX IF NOT EXISTS idx_manifests_job_status ON manifests(job_id, status, id);

          CREATE TABLE IF NOT EXISTS tasks (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
            manifest_id INTEGER NOT NULL REFERENCES manifests(id) ON DELETE CASCADE,
            url TEXT NOT NULL,
            gcs_object_path TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending',
            attempts INTEGER NOT NULL DEFAULT 0,
            max_retries INTEGER NOT NULL DEFAULT 5,
            size_bytes INTEGER NOT NULL DEFAULT 0,
            crc32c_b64 TEXT,
            md5_b64 TEXT,
            local_path TEXT,
            last_error TEXT,
            updated_at REAL NOT NULL,
            UNIQUE(job_id, url)
          );
          CREATE INDEX IF NOT EXISTS idx_tasks_job_status ON tasks(job_id, status);
          CREATE INDEX IF NOT EXISTS idx_tasks_manifest ON tasks(manifest_id);

          CREATE TABLE IF NOT EXISTS manifest_task_refs (
            job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
            task_id INTEGER NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
            manifest_id INTEGER NOT NULL REFERENCES manifests(id) ON DELETE CASCADE,
            PRIMARY KEY (task_id, manifest_id)
          );
          CREATE INDEX IF NOT EXISTS idx_mtr_manifest ON manifest_task_refs(manifest_id, task_id);
          CREATE INDEX IF NOT EXISTS idx_mtr_job ON manifest_task_refs(job_id);

          CREATE TABLE IF NOT EXISTS metrics_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
            ts REAL NOT NULL,
            download_bps REAL NOT NULL,
            upload_bps REAL NOT NULL,
            verified_files INTEGER NOT NULL,
            total_files INTEGER NOT NULL
          );
          CREATE INDEX IF NOT EXISTS idx_metrics_job_ts ON metrics_history(job_id, ts);

          CREATE TABLE IF NOT EXISTS users (
            username TEXT PRIMARY KEY,
            salt TEXT NOT NULL,
            password_hash TEXT NOT NULL,
            created_at REAL NOT NULL
          );

          CREATE TABLE IF NOT EXISTS sessions (
            token_hash TEXT PRIMARY KEY,
            username TEXT NOT NULL REFERENCES users(username) ON DELETE CASCADE,
            created_at REAL NOT NULL,
            expires_at REAL NOT NULL
          );
          CREATE INDEX IF NOT EXISTS idx_sessions_expires ON sessions(expires_at);
          """
      )
      # Safe schema migration for existing DBs
      cols = {
          row["name"]
          for row in conn.execute("PRAGMA table_info(jobs)").fetchall()
      }
      if "bypass_parsing" not in cols:
        conn.execute(
            "ALTER TABLE jobs ADD COLUMN bypass_parsing INTEGER NOT NULL DEFAULT 0"
        )
      if "worker_processes" not in cols:
        conn.execute(
            "ALTER TABLE jobs ADD COLUMN worker_processes INTEGER NOT NULL DEFAULT 4"
        )
      if "cpu_limit_pct" not in cols:
        conn.execute(
            "ALTER TABLE jobs ADD COLUMN cpu_limit_pct INTEGER NOT NULL DEFAULT 85"
        )
      for col_name in (
          "archived_total_files",
          "archived_downloaded_files",
          "archived_verified_files",
          "archived_skipped_files",
          "archived_bytes_downloaded",
          "archived_bytes_uploaded",
          "deduped_files",
      ):
        if col_name not in cols:
          conn.execute(
              f"ALTER TABLE jobs ADD COLUMN {col_name} INTEGER NOT NULL DEFAULT 0"
          )

      m_cols = {
          row["name"]
          for row in conn.execute("PRAGMA table_info(manifests)").fetchall()
      }
      for m_col in (
          "expected_files",
          "verified_files",
          "skipped_files",
          "failed_files",
          "deduped_files",
      ):
        if m_col not in m_cols:
          conn.execute(
              f"ALTER TABLE manifests ADD COLUMN {m_col} INTEGER NOT NULL DEFAULT 0"
          )

      # Expression index matching list_manifests() ORDER BY so large jobs avoid
      # full-table scans & temp B-tree sorts on every UI poll.
      conn.execute(
          """
          CREATE INDEX IF NOT EXISTS idx_manifests_job_rank ON manifests(
            job_id,
            (CASE
              WHEN status = 'failed' OR failed_files > 0 THEN 0
              WHEN status != 'parsed' OR (verified_files + skipped_files) < expected_files THEN 1
              ELSE 2
            END),
            id
          )
          """
      )

    # Backfill legacy manifests that already have tasks but zeroed expected_files
    self.backfill_manifest_counts()

  def backfill_manifest_counts(self, job_id: Optional[str] = None) -> int:
    """Backfill expected/verified/skipped/failed counts on legacy manifests."""
    now = time.time()
    conn = self._conn()
    if job_id:
      need_rows = conn.execute(
          "SELECT id FROM manifests WHERE job_id=? AND status='parsed'"
          " AND expected_files=0 AND segment_count>0",
          (job_id,),
      ).fetchall()
    else:
      need_rows = conn.execute(
          "SELECT id FROM manifests WHERE status='parsed'"
          " AND expected_files=0 AND segment_count>0"
      ).fetchall()
    if not need_rows:
      return 0

    mids = [int(r["id"]) for r in need_rows]
    updated = 0
    for i in range(0, len(mids), 500):
      chunk = mids[i : i + 500]
      ph = ",".join("?" for _ in chunk)
      agg_rows = conn.execute(
          f"""
          SELECT
            manifest_id,
            COUNT(*) AS exp_cnt,
            SUM(CASE WHEN status='verified' THEN 1 ELSE 0 END) AS ver_cnt,
            SUM(CASE WHEN status='skipped' THEN 1 ELSE 0 END) AS skip_cnt,
            SUM(CASE WHEN status='failed' THEN 1 ELSE 0 END) AS fail_cnt
          FROM tasks
          WHERE manifest_id IN ({ph})
          GROUP BY manifest_id
          """,
          chunk,
      ).fetchall()
      by_mid = {int(r["manifest_id"]): r for r in agg_rows}
      updates: List[Tuple[int, int, int, int, float, int]] = []
      for mid in chunk:
        agg = by_mid.get(mid)
        if agg is not None:
          updates.append((
              int(agg["exp_cnt"] or 0),
              int(agg["ver_cnt"] or 0),
              int(agg["skip_cnt"] or 0),
              int(agg["fail_cnt"] or 0),
              now,
              mid,
          ))
      if updates:
        with self.transaction() as wconn:
          wconn.executemany(
              """
              UPDATE manifests SET
                expected_files=?, verified_files=?, skipped_files=?,
                failed_files=?, updated_at=?
              WHERE id=?
              """,
              updates,
          )
        updated += len(updates)
    return updated

  # ------------------------------------------------------------------
  # Settings
  # ------------------------------------------------------------------
  def get_settings(self) -> Dict[str, Any]:
    result = dict(DEFAULT_SETTINGS)
    conn = self._conn()
    rows = conn.execute("SELECT key, value FROM settings").fetchall()
    for r in rows:
      try:
        result[r["key"]] = json.loads(r["value"])
      except Exception:
        result[r["key"]] = r["value"]
    return result

  def update_settings(self, updates: Dict[str, Any]) -> Dict[str, Any]:
    with self.transaction() as conn:
      for k, v in updates.items():
        if k in DEFAULT_SETTINGS:
          conn.execute(
              "INSERT INTO settings(key, value) VALUES (?, ?)"
              " ON CONFLICT(key) DO UPDATE SET value=excluded.value",
              (k, json.dumps(v)),
          )
    return self.get_settings()

  # ------------------------------------------------------------------
  # Jobs
  # ------------------------------------------------------------------
  def create_job(
      self,
      name: str,
      manifest_urls: List[str],
      bucket_name: str,
      gcs_prefix: str = "",
      auth_mode: str = "vm_service_account",
      worker_processes: int = 4,
      download_workers: int = 128,
      upload_workers: int = 128,
      cpu_limit_pct: int = 85,
      max_retries: int = 5,
      skip_existing: bool = True,
      verify_ssl: bool = False,
      bypass_parsing: bool = False,
      direct_tasks: Optional[List[Tuple[str, str]]] = None,
  ) -> str:
    job_id = uuid.uuid4().hex[:12]
    now = time.time()
    eff_retries = max(1, int(max_retries))
    with self.transaction() as conn:
      conn.execute(
          """
          INSERT INTO jobs (
            id, name, status, bucket_name, gcs_prefix, auth_mode,
            worker_processes, download_workers, upload_workers, cpu_limit_pct,
            max_retries, skip_existing, verify_ssl, bypass_parsing,
            total_manifests, parsed_manifests, total_files,
            created_at, updated_at
          ) VALUES (?, ?, 'pending', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
          """,
          (
              job_id,
              name or f"Transfer {time.strftime('%Y-%m-%d %H:%M:%S')}",
              bucket_name.strip(),
              gcs_prefix.strip().strip("/"),
              auth_mode,
              max(1, int(worker_processes)),
              max(1, int(download_workers)),
              max(1, int(upload_workers)),
              max(20, min(100, int(cpu_limit_pct))),
              eff_retries,
              1 if skip_existing else 0,
              1 if verify_ssl else 0,
              1 if bypass_parsing else 0,
              1 if bypass_parsing else len(manifest_urls),
              1 if bypass_parsing else 0,
              len(direct_tasks) if (bypass_parsing and direct_tasks) else 0,
              now,
              now,
          ),
      )
      if bypass_parsing and direct_tasks:
        cur = conn.execute(
            "INSERT INTO manifests(job_id, url, status, segment_count, expected_files, updated_at)"
            " VALUES (?, ?, 'parsed', ?, ?, ?)",
            (
                job_id,
                f"Direct URL list ({len(direct_tasks)} pre-parsed URLs — MPD parsing bypassed)",
                len(direct_tasks),
                0,
                now,
            ),
        )
        manifest_id = cur.lastrowid
        before_changes = conn.total_changes
        conn.executemany(
            """
            INSERT OR IGNORE INTO tasks (
              job_id, manifest_id, url, gcs_object_path,
              status, attempts, max_retries, updated_at
            ) VALUES (?, ?, ?, ?, 'pending', 0, ?, ?)
            """,
            [
                (job_id, manifest_id, url, gcs_path, eff_retries, now)
                for url, gcs_path in direct_tasks
            ],
        )
        inserted_direct = conn.total_changes - before_changes
        deduped_direct = max(0, len(direct_tasks) - inserted_direct)
        conn.execute(
            "UPDATE manifests SET expected_files=?, deduped_files=? WHERE id=?",
            (inserted_direct, deduped_direct, manifest_id),
        )
        conn.execute(
            "UPDATE jobs SET total_files=?, deduped_files=? WHERE id=?",
            (inserted_direct, deduped_direct, job_id),
        )
      else:
        # Group variant MPDs from the same parent directory contiguously while
        # preserving first-seen directory order so wave parsing co-locates them.
        grouped_urls: Dict[str, List[str]] = {}
        for u in manifest_urls:
          grouped_urls.setdefault(manifest_dir_key(u), []).append(u)
        ordered_manifest_urls = [
            u for group in grouped_urls.values() for u in group
        ]
        conn.executemany(
            "INSERT INTO manifests(job_id, url, status, updated_at) VALUES (?, ?, 'pending', ?)",
            [(job_id, u, now) for u in ordered_manifest_urls],
        )
    return job_id

  def get_job(self, job_id: str) -> Optional[Dict[str, Any]]:
    row = self._conn().execute(
        "SELECT * FROM jobs WHERE id = ?", (job_id,)
    ).fetchone()
    return dict(row) if row else None

  def list_jobs(
      self,
      limit: int = 500,
      status: Optional[str] = None,
      search: Optional[str] = None,
  ) -> List[Dict[str, Any]]:
    where: List[str] = []
    params: List[Any] = []
    if status and status != "all":
      where.append("status = ?")
      params.append(status)
    if search:
      where.append("(name LIKE ? OR bucket_name LIKE ? OR gcs_prefix LIKE ? OR id LIKE ?)")
      pat = f"%{search}%"
      params.extend([pat, pat, pat, pat])
    where_sql = f"WHERE {' AND '.join(where)}" if where else ""
    rows = self._conn().execute(
        f"SELECT * FROM jobs {where_sql} ORDER BY created_at DESC LIMIT ?",
        [*params, limit],
    ).fetchall()
    return [dict(r) for r in rows]

  def get_job_source_urls(self, job_id: str) -> List[str]:
    """Return the original input URLs for a job (direct tasks if bypassed, else manifests)."""
    job = self.get_job(job_id)
    if not job:
      return []
    conn = self._conn()
    if job.get("bypass_parsing"):
      rows = conn.execute(
          "SELECT url FROM tasks WHERE job_id=? ORDER BY id", (job_id,)
      ).fetchall()
    else:
      rows = conn.execute(
          "SELECT url FROM manifests WHERE job_id=? ORDER BY id", (job_id,)
      ).fetchall()
    return [r["url"] for r in rows]

  def update_job_config(
      self,
      job_id: str,
      *,
      name: Optional[str] = None,
      bucket_name: Optional[str] = None,
      gcs_prefix: Optional[str] = None,
      auth_mode: Optional[str] = None,
      worker_processes: Optional[int] = None,
      download_workers: Optional[int] = None,
      upload_workers: Optional[int] = None,
      cpu_limit_pct: Optional[int] = None,
      max_retries: Optional[int] = None,
      skip_existing: Optional[bool] = None,
      verify_ssl: Optional[bool] = None,
      reset_all_tasks: bool = False,
      recompute_path_fn=None,
  ) -> Optional[Dict[str, Any]]:
    """Update a job's configuration, optionally resetting all tasks for a fresh re-run."""
    job = self.get_job(job_id)
    if not job:
      return None

    new_name = (name.strip() if name is not None else job["name"]) or job["name"]
    new_bucket = (
        bucket_name.strip().removeprefix("gs://").split("/")[0]
        if bucket_name is not None
        else job["bucket_name"]
    )
    new_prefix = (
        gcs_prefix.strip().strip("/")
        if gcs_prefix is not None
        else (job["gcs_prefix"] or "")
    )
    new_auth = auth_mode or job["auth_mode"]
    new_procs = max(
        1, min(16, int(worker_processes if worker_processes is not None else job.get("worker_processes", 4)))
    )
    new_dl = max(
        1, min(512, int(download_workers if download_workers is not None else job["download_workers"]))
    )
    new_ul = max(
        1, min(512, int(upload_workers if upload_workers is not None else job["upload_workers"]))
    )
    new_cpu = max(
        20, min(100, int(cpu_limit_pct if cpu_limit_pct is not None else job.get("cpu_limit_pct", 85)))
    )
    new_retries = max(
        1, min(20, int(max_retries if max_retries is not None else job["max_retries"]))
    )
    new_skip = 1 if (skip_existing if skip_existing is not None else bool(job["skip_existing"])) else 0
    new_ssl = 1 if (verify_ssl if verify_ssl is not None else bool(job["verify_ssl"])) else 0
    prefix_changed = new_prefix != (job["gcs_prefix"] or "")
    now = time.time()

    with self.transaction() as conn:
      conn.execute(
          """
          UPDATE jobs SET
            name=?, bucket_name=?, gcs_prefix=?, auth_mode=?,
            worker_processes=?, download_workers=?, upload_workers=?,
            cpu_limit_pct=?, max_retries=?, skip_existing=?, verify_ssl=?,
            updated_at=?
          WHERE id=?
          """,
          (
              new_name,
              new_bucket,
              new_prefix,
              new_auth,
              new_procs,
              new_dl,
              new_ul,
              new_cpu,
              new_retries,
              new_skip,
              new_ssl,
              now,
              job_id,
          ),
      )

      if prefix_changed and recompute_path_fn is not None:
        task_rows = conn.execute(
            "SELECT id, url FROM tasks WHERE job_id=?", (job_id,)
        ).fetchall()
        conn.executemany(
            "UPDATE tasks SET gcs_object_path=? WHERE id=?",
            [(recompute_path_fn(r["url"], new_prefix), r["id"]) for r in task_rows],
        )

      if reset_all_tasks:
        conn.execute("DELETE FROM manifest_task_refs WHERE job_id=?", (job_id,))
        if not job.get("bypass_parsing"):
          conn.execute("DELETE FROM tasks WHERE job_id=?", (job_id,))
          conn.execute(
              "UPDATE manifests SET status='pending', segment_count=0,"
              " expected_files=0, verified_files=0, skipped_files=0,"
              " failed_files=0, deduped_files=0, warnings=NULL, error=NULL, updated_at=?"
              " WHERE job_id=?",
              (now, job_id),
          )
        else:
          conn.execute(
              "UPDATE tasks SET status='pending', attempts=0, max_retries=?,"
              " last_error=NULL, local_path=NULL, updated_at=? WHERE job_id=?",
              (new_retries, now, job_id),
          )
          conn.execute(
              "UPDATE manifests SET verified_files=0, skipped_files=0,"
              " failed_files=0, deduped_files=0, updated_at=? WHERE job_id=?",
              (now, job_id),
          )
        conn.execute("DELETE FROM metrics_history WHERE job_id=?", (job_id,))
        conn.execute(
            "UPDATE jobs SET status='pending', finished_at=NULL,"
            " error_message=NULL, deduped_files=0,"
            " archived_total_files=0, archived_downloaded_files=0,"
            " archived_verified_files=0, archived_skipped_files=0,"
            " archived_bytes_downloaded=0, archived_bytes_uploaded=0,"
            " updated_at=? WHERE id=?",
            (now, job_id),
        )
      else:
        conn.execute(
            "UPDATE tasks SET max_retries=? WHERE job_id=?",
            (new_retries, job_id),
        )

    return self.recompute_job_counts(job_id)

  def clone_job(
      self,
      source_job_id: str,
      *,
      name: Optional[str] = None,
      bucket_name: Optional[str] = None,
      gcs_prefix: Optional[str] = None,
      auth_mode: Optional[str] = None,
      worker_processes: Optional[int] = None,
      download_workers: Optional[int] = None,
      upload_workers: Optional[int] = None,
      cpu_limit_pct: Optional[int] = None,
      max_retries: Optional[int] = None,
      skip_existing: Optional[bool] = None,
      verify_ssl: Optional[bool] = None,
      recompute_path_fn=None,
  ) -> Optional[str]:
    """Clone an existing job's URLs and settings into a brand-new job."""
    src = self.get_job(source_job_id)
    if not src:
      return None
    urls = self.get_job_source_urls(source_job_id)
    if not urls:
      return None

    new_name = (name.strip() if name else f"{src['name']} (Copy)")
    new_bucket = (
        bucket_name.strip().removeprefix("gs://").split("/")[0]
        if bucket_name is not None
        else src["bucket_name"]
    )
    new_prefix = (
        gcs_prefix.strip().strip("/")
        if gcs_prefix is not None
        else (src["gcs_prefix"] or "")
    )
    bypass = bool(src.get("bypass_parsing"))
    direct_tasks = (
        [(u, recompute_path_fn(u, new_prefix)) for u in urls]
        if (bypass and recompute_path_fn is not None)
        else None
    )
    return self.create_job(
        name=new_name,
        manifest_urls=urls,
        bucket_name=new_bucket,
        gcs_prefix=new_prefix,
        auth_mode=auth_mode or src["auth_mode"],
        worker_processes=int(
            worker_processes if worker_processes is not None else src.get("worker_processes", 4)
        ),
        download_workers=int(
            download_workers if download_workers is not None else src["download_workers"]
        ),
        upload_workers=int(
            upload_workers if upload_workers is not None else src["upload_workers"]
        ),
        cpu_limit_pct=int(
            cpu_limit_pct if cpu_limit_pct is not None else src.get("cpu_limit_pct", 85)
        ),
        max_retries=int(
            max_retries if max_retries is not None else src["max_retries"]
        ),
        skip_existing=(
            skip_existing if skip_existing is not None else bool(src["skip_existing"])
        ),
        verify_ssl=(
            verify_ssl if verify_ssl is not None else bool(src["verify_ssl"])
        ),
        bypass_parsing=bypass,
        direct_tasks=direct_tasks,
    )

  def update_job_status(
      self,
      job_id: str,
      status: str,
      error_message: Optional[str] = None,
      finished: bool = False,
  ) -> None:
    now = time.time()
    with self.transaction() as conn:
      if finished:
        conn.execute(
            "UPDATE jobs SET status=?, error_message=COALESCE(?, error_message),"
            " updated_at=?, finished_at=? WHERE id=?",
            (status, error_message, now, now, job_id),
        )
      else:
        conn.execute(
            "UPDATE jobs SET status=?, error_message=COALESCE(?, error_message),"
            " updated_at=? WHERE id=?",
            (status, error_message, now, job_id),
        )

  def update_job_workers(
      self,
      job_id: str,
      download_workers: int,
      upload_workers: int,
      worker_processes: Optional[int] = None,
      cpu_limit_pct: Optional[int] = None,
  ) -> None:
    with self.transaction() as conn:
      if worker_processes is not None and cpu_limit_pct is not None:
        conn.execute(
            "UPDATE jobs SET download_workers=?, upload_workers=?,"
            " worker_processes=?, cpu_limit_pct=?, updated_at=? WHERE id=?",
            (
                max(1, int(download_workers)),
                max(1, int(upload_workers)),
                max(1, int(worker_processes)),
                max(20, min(100, int(cpu_limit_pct))),
                time.time(),
                job_id,
            ),
        )
      else:
        conn.execute(
            "UPDATE jobs SET download_workers=?, upload_workers=?, updated_at=?"
            " WHERE id=?",
            (
                max(1, int(download_workers)),
                max(1, int(upload_workers)),
                time.time(),
                job_id,
            ),
        )

  def delete_job(self, job_id: str) -> None:
    with self.transaction() as conn:
      conn.execute("DELETE FROM manifest_task_refs WHERE job_id=?", (job_id,))
    while True:
      with self.transaction() as conn:
        cur = conn.execute(
            "DELETE FROM tasks WHERE id IN (SELECT id FROM tasks WHERE job_id=? LIMIT 50000)",
            (job_id,),
        )
        if cur.rowcount < 50000:
          break
    with self.transaction() as conn:
      conn.execute("DELETE FROM jobs WHERE id=?", (job_id,))
    try:
      with self.transaction() as conn:
        conn.execute("PRAGMA incremental_vacuum(2000);")
    except Exception:
      pass

  def recompute_job_counts(self, job_id: str) -> Dict[str, Any]:
    """Recalculate authoritative job counters from manifests & tasks tables.

    Performs the aggregate SELECTs outside the write lock (safe in WAL mode)
    so worker batch commits are not blocked on large jobs. Includes archived
    counts from previously pruned completed tasks.
    """
    now = time.time()
    conn = self._conn()
    j_arch = conn.execute(
        """
        SELECT
          archived_total_files, archived_downloaded_files,
          archived_verified_files, archived_skipped_files,
          archived_bytes_downloaded, archived_bytes_uploaded
        FROM jobs WHERE id = ?
        """,
        (job_id,),
    ).fetchone()
    arch_total = (j_arch["archived_total_files"] or 0) if j_arch else 0
    arch_dl = (j_arch["archived_downloaded_files"] or 0) if j_arch else 0
    arch_ver = (j_arch["archived_verified_files"] or 0) if j_arch else 0
    arch_skip = (j_arch["archived_skipped_files"] or 0) if j_arch else 0
    arch_bdl = (j_arch["archived_bytes_downloaded"] or 0) if j_arch else 0
    arch_bul = (j_arch["archived_bytes_uploaded"] or 0) if j_arch else 0

    m_row = conn.execute(
        """
        SELECT
          COUNT(*) AS total_manifests,
          SUM(CASE WHEN status = 'parsed' THEN 1 ELSE 0 END) AS parsed_manifests,
          SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) AS failed_manifests
        FROM manifests WHERE job_id = ?
        """,
        (job_id,),
    ).fetchone()
    t_row = conn.execute(
        """
        SELECT
          COUNT(*) AS total_files,
          SUM(CASE WHEN status IN ('downloaded', 'uploading', 'verified') THEN 1 ELSE 0 END) AS downloaded_files,
          SUM(CASE WHEN status = 'verified' THEN 1 ELSE 0 END) AS verified_files,
          SUM(CASE WHEN status = 'skipped' THEN 1 ELSE 0 END) AS skipped_files,
          SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) AS failed_files,
          COALESCE(SUM(CASE WHEN status IN ('downloaded', 'uploading', 'verified') THEN size_bytes ELSE 0 END), 0) AS bytes_downloaded,
          COALESCE(SUM(CASE WHEN status = 'verified' THEN size_bytes ELSE 0 END), 0) AS bytes_uploaded
        FROM tasks WHERE job_id = ?
        """,
        (job_id,),
    ).fetchone()

    total_manifests = m_row["total_manifests"] or 0
    parsed_manifests = m_row["parsed_manifests"] or 0
    failed_manifests = m_row["failed_manifests"] or 0
    total_files = (t_row["total_files"] or 0) + arch_total
    downloaded_files = (t_row["downloaded_files"] or 0) + arch_dl
    verified_files = (t_row["verified_files"] or 0) + arch_ver
    skipped_files = (t_row["skipped_files"] or 0) + arch_skip
    failed_files = t_row["failed_files"] or 0
    bytes_downloaded = (t_row["bytes_downloaded"] or 0) + arch_bdl
    bytes_uploaded = (t_row["bytes_uploaded"] or 0) + arch_bul

    with self.transaction() as wconn:
      wconn.execute(
          """
          UPDATE jobs SET
            total_manifests=?, parsed_manifests=?, failed_manifests=?,
            total_files=?, downloaded_files=?, uploaded_files=?,
            verified_files=?, skipped_files=?, failed_files=?,
            bytes_downloaded=?, bytes_uploaded=?, updated_at=?
          WHERE id=?
          """,
          (
              total_manifests,
              parsed_manifests,
              failed_manifests,
              total_files,
              downloaded_files,
              verified_files,
              verified_files,
              skipped_files,
              failed_files,
              bytes_downloaded,
              bytes_uploaded,
              now,
              job_id,
          ),
      )
      row = wconn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
      return dict(row) if row else {}

  def batch_update_tasks(self, updates: List[Dict[str, Any]]) -> None:
    """Commit many task status updates and incremental job counter deltas in one transaction."""
    if not updates:
      return
    now = time.time()
    _DL_STATUSES = ("downloaded", "uploading", "verified")

    with self.transaction() as conn:
      # Coalesce multiple updates to the same task_id in chronological order
      # so disjoint fast-paths (verified_rows / skipped_rows / other_updates)
      # never apply out of order.
      merged_by_id: Dict[int, Dict[str, Any]] = {}
      for u in updates:
        tid = int(u["task_id"])
        prev_u = merged_by_id.get(tid)
        if prev_u is None:
          merged_by_id[tid] = dict(u)
        else:
          prev_u.update(u)
          if u.get("clear_local_path"):
            prev_u.pop("local_path", None)
          elif u.get("local_path") is not None:
            prev_u.pop("clear_local_path", None)
          if u.get("clear_error"):
            prev_u.pop("last_error", None)
          elif u.get("last_error") is not None:
            prev_u.pop("clear_error", None)

      coalesced = list(merged_by_id.values())

      # Fetch current state for all referenced task_ids in chunks of 900
      unique_ids = list(merged_by_id.keys())
      prev_state: Dict[int, Tuple[str, int, str, int]] = {}
      for i in range(0, len(unique_ids), 900):
        chunk = unique_ids[i : i + 900]
        ph = ",".join("?" for _ in chunk)
        rows = conn.execute(
            f"SELECT id, job_id, manifest_id, status, size_bytes FROM tasks WHERE id IN ({ph})",
            chunk,
        ).fetchall()
        for r in rows:
          prev_state[int(r["id"])] = (
              r["job_id"],
              int(r["manifest_id"] or 0),
              r["status"],
              int(r["size_bytes"] or 0),
          )

      # Accumulate per-job and per-manifest deltas and split updates into fast-paths
      job_deltas: Dict[str, List[int]] = {}
      manifest_deltas: Dict[int, List[int]] = {}
      changed_task_deltas: Dict[int, Tuple[int, int, int]] = {}
      verified_rows: List[Tuple[Any, ...]] = []
      skipped_rows: List[Tuple[Any, ...]] = []
      other_updates: List[Dict[str, Any]] = []

      for u in coalesced:
        tid = int(u["task_id"])
        st_info = prev_state.get(tid)
        if st_info is not None:
          jid, mid, old_status, old_size = st_info
          new_status = u.get("status") if u.get("status") is not None else old_status
          new_size = (
              int(u["size_bytes"])
              if u.get("size_bytes") is not None
              else old_size
          )
          if new_status != old_status or new_size != old_size:
            d = job_deltas.get(jid)
            if d is None:
              # [dl_cnt, ver_cnt, skip_cnt, fail_cnt, b_dl, b_ul]
              d = [0, 0, 0, 0, 0, 0]
              job_deltas[jid] = d
            old_is_dl = old_status in _DL_STATUSES
            new_is_dl = new_status in _DL_STATUSES
            old_is_ver = old_status == "verified"
            new_is_ver = new_status == "verified"
            old_is_skip = old_status == "skipped"
            new_is_skip = new_status == "skipped"
            old_is_fail = old_status == "failed"
            new_is_fail = new_status == "failed"

            ver_delta = (1 if new_is_ver else 0) - (1 if old_is_ver else 0)
            skip_delta = (1 if new_is_skip else 0) - (1 if old_is_skip else 0)
            fail_delta = (1 if new_is_fail else 0) - (1 if old_is_fail else 0)

            d[0] += (1 if new_is_dl else 0) - (1 if old_is_dl else 0)
            d[1] += ver_delta
            d[2] += skip_delta
            d[3] += fail_delta
            d[4] += (new_size if new_is_dl else 0) - (old_size if old_is_dl else 0)
            d[5] += (new_size if new_is_ver else 0) - (old_size if old_is_ver else 0)

            if ver_delta or skip_delta or fail_delta:
              changed_task_deltas[tid] = (ver_delta, skip_delta, fail_delta)
              if mid > 0:
                md = manifest_deltas.get(mid)
                if md is None:
                  md = [0, 0, 0]
                  manifest_deltas[mid] = md
                md[0] += ver_delta
                md[1] += skip_delta
                md[2] += fail_delta

        status_val = u.get("status")
        if (
            status_val == "verified"
            and u.get("clear_local_path")
            and u.get("clear_error")
            and u.get("attempts") is not None
            and u.get("size_bytes") is not None
            and u.get("local_path") is None
            and u.get("last_error") is None
        ):
          verified_rows.append((
              int(u["attempts"]),
              int(u["size_bytes"]),
              u.get("crc32c_b64"),
              u.get("md5_b64"),
              now,
              tid,
          ))
        elif (
            status_val == "skipped"
            and u.get("clear_local_path")
            and u.get("clear_error")
            and u.get("size_bytes") is not None
            and u.get("attempts") is None
            and u.get("md5_b64") is None
            and u.get("local_path") is None
            and u.get("last_error") is None
        ):
          skipped_rows.append((
              int(u["size_bytes"]),
              u.get("crc32c_b64"),
              now,
              tid,
          ))
        else:
          other_updates.append(u)

      if verified_rows:
        conn.executemany(
            """
            UPDATE tasks SET
              status='verified',
              attempts=?,
              size_bytes=?,
              crc32c_b64=COALESCE(?, crc32c_b64),
              md5_b64=COALESCE(?, md5_b64),
              local_path=NULL,
              last_error=NULL,
              updated_at=?
            WHERE id=?
            """,
            verified_rows,
        )

      if skipped_rows:
        conn.executemany(
            """
            UPDATE tasks SET
              status='skipped',
              size_bytes=?,
              crc32c_b64=COALESCE(?, crc32c_b64),
              local_path=NULL,
              last_error=NULL,
              updated_at=?
            WHERE id=?
            """,
            skipped_rows,
        )

      for u in other_updates:
        sets = ["updated_at = ?"]
        params: List[Any] = [now]
        if u.get("status") is not None:
          sets.append("status = ?")
          params.append(u["status"])
        if u.get("attempts") is not None:
          sets.append("attempts = ?")
          params.append(u["attempts"])
        if u.get("size_bytes") is not None:
          sets.append("size_bytes = ?")
          params.append(u["size_bytes"])
        if u.get("crc32c_b64") is not None:
          sets.append("crc32c_b64 = ?")
          params.append(u["crc32c_b64"])
        if u.get("md5_b64") is not None:
          sets.append("md5_b64 = ?")
          params.append(u["md5_b64"])
        if u.get("clear_local_path"):
          sets.append("local_path = NULL")
        elif u.get("local_path") is not None:
          sets.append("local_path = ?")
          params.append(u["local_path"])
        if u.get("clear_error"):
          sets.append("last_error = NULL")
        elif u.get("last_error") is not None:
          sets.append("last_error = ?")
          params.append(str(u["last_error"])[:2000])
        params.append(u["task_id"])
        conn.execute(f"UPDATE tasks SET {', '.join(sets)} WHERE id = ?", params)

      for jid, d in job_deltas.items():
        if any(d):
          conn.execute(
              """
              UPDATE jobs SET
                downloaded_files = MAX(0, downloaded_files + ?),
                uploaded_files = MAX(0, uploaded_files + ?),
                verified_files = MAX(0, verified_files + ?),
                skipped_files = MAX(0, skipped_files + ?),
                failed_files = MAX(0, failed_files + ?),
                bytes_downloaded = MAX(0, bytes_downloaded + ?),
                bytes_uploaded = MAX(0, bytes_uploaded + ?),
                updated_at = ?
              WHERE id = ?
              """,
              (d[0], d[1], d[1], d[2], d[3], d[4], d[5], now, jid),
          )

      # Fan out status deltas to secondary manifests referencing shared tasks
      # (do NOT double-count job_deltas — jobs tracks unique files only).
      if changed_task_deltas:
        c_tids = list(changed_task_deltas.keys())
        for i in range(0, len(c_tids), 900):
          chunk = c_tids[i : i + 900]
          ph = ",".join("?" for _ in chunk)
          sec_rows = conn.execute(
              f"SELECT task_id, manifest_id FROM manifest_task_refs WHERE task_id IN ({ph})",
              chunk,
          ).fetchall()
          for sr in sec_rows:
            s_tid = int(sr["task_id"])
            s_mid = int(sr["manifest_id"])
            v_d, s_d, f_d = changed_task_deltas[s_tid]
            md = manifest_deltas.get(s_mid)
            if md is None:
              md = [0, 0, 0]
              manifest_deltas[s_mid] = md
            md[0] += v_d
            md[1] += s_d
            md[2] += f_d

      m_update_rows = [
          (md[0], md[1], md[2], now, mid)
          for mid, md in manifest_deltas.items()
          if any(md)
      ]
      if m_update_rows:
        conn.executemany(
            """
            UPDATE manifests SET
              verified_files = MAX(0, verified_files + ?),
              skipped_files = MAX(0, skipped_files + ?),
              failed_files = MAX(0, failed_files + ?),
              updated_at = ?
            WHERE id = ?
            """,
            m_update_rows,
        )

  def prune_completed_tasks(self, job_id: str, max_rows: int = 100000) -> int:
    """Archive completed task counts onto jobs and delete pruned rows from tasks."""
    now = time.time()
    with self.transaction() as conn:
      row = conn.execute(
          """
          SELECT MAX(id) AS cutoff_id FROM (
            SELECT id FROM tasks
            WHERE job_id = ? AND status IN ('verified', 'skipped')
            ORDER BY id LIMIT ?
          )
          """,
          (job_id, max_rows),
      ).fetchone()
      cutoff_id = row["cutoff_id"] if row else None
      if cutoff_id is None:
        return 0

      agg = conn.execute(
          """
          SELECT
            COUNT(*) AS cnt,
            SUM(CASE WHEN status = 'verified' THEN 1 ELSE 0 END) AS ver_cnt,
            SUM(CASE WHEN status = 'skipped' THEN 1 ELSE 0 END) AS skip_cnt,
            COALESCE(SUM(CASE WHEN status = 'verified' THEN size_bytes ELSE 0 END), 0) AS ver_bytes
          FROM tasks
          WHERE job_id = ? AND status IN ('verified', 'skipped') AND id <= ?
          """,
          (job_id, cutoff_id),
      ).fetchone()
      cnt = int((agg["cnt"] or 0) if agg else 0)
      if cnt == 0:
        return 0

      ver_cnt = int((agg["ver_cnt"] or 0) if agg else 0)
      skip_cnt = int((agg["skip_cnt"] or 0) if agg else 0)
      ver_bytes = int((agg["ver_bytes"] or 0) if agg else 0)

      conn.execute(
          """
          UPDATE jobs SET
            archived_total_files = archived_total_files + ?,
            archived_downloaded_files = archived_downloaded_files + ?,
            archived_verified_files = archived_verified_files + ?,
            archived_skipped_files = archived_skipped_files + ?,
            archived_bytes_downloaded = archived_bytes_downloaded + ?,
            archived_bytes_uploaded = archived_bytes_uploaded + ?,
            updated_at = ?
          WHERE id = ?
          """,
          (cnt, ver_cnt, ver_cnt, skip_cnt, ver_bytes, ver_bytes, now, job_id),
      )
      conn.execute(
          "DELETE FROM manifest_task_refs WHERE job_id = ? AND task_id IN ("
          "  SELECT id FROM tasks WHERE job_id = ? AND status IN ('verified', 'skipped') AND id <= ?"
          ")",
          (job_id, job_id, cutoff_id),
      )
      conn.execute(
          "DELETE FROM tasks WHERE job_id = ? AND status IN ('verified', 'skipped') AND id <= ?",
          (job_id, cutoff_id),
      )
      return cnt

  def prune_all_completed_tasks(
      self, job_id: str, batch_size: int = 100000
  ) -> int:
    """Prune all verified/skipped task rows for a finished job and reclaim pages."""
    total_pruned = 0
    while True:
      n = self.prune_completed_tasks(job_id, max_rows=batch_size)
      total_pruned += n
      if n < batch_size:
        break
    if total_pruned > 0:
      try:
        with self.transaction() as conn:
          conn.execute("PRAGMA incremental_vacuum(4000);")
          conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
      except Exception:
        pass
    return total_pruned

  def compact_completed_jobs(self) -> Dict[str, Any]:
    """Backfill legacy manifest counts, prune finished jobs' completed tasks, and reclaim space."""
    backfilled = self.backfill_manifest_counts()
    rows = self._conn().execute(
        "SELECT id FROM jobs WHERE status IN ('completed', 'completed_with_errors', 'cancelled')"
    ).fetchall()
    jobs_compacted = 0
    rows_pruned = 0
    for r in rows:
      jid = r["id"]
      pruned = self.prune_all_completed_tasks(jid)
      if pruned > 0:
        jobs_compacted += 1
        rows_pruned += pruned
    try:
      with self.transaction() as conn:
        conn.execute("PRAGMA incremental_vacuum(8000);")
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
    except Exception:
      pass
    db_size = os.path.getsize(self.db_path) if os.path.isfile(self.db_path) else 0
    return {
        "manifests_backfilled": backfilled,
        "jobs_compacted": jobs_compacted,
        "rows_pruned": rows_pruned,
        "db_size_bytes": db_size,
    }

  # ------------------------------------------------------------------
  # Manifests & Tasks
  # ------------------------------------------------------------------
  def get_pending_manifests(self, job_id: str) -> List[Dict[str, Any]]:
    rows = self._conn().execute(
        "SELECT * FROM manifests WHERE job_id=? AND status='pending' ORDER BY id",
        (job_id,),
    ).fetchall()
    return [dict(r) for r in rows]

  def get_pending_manifests_batch(
      self,
      job_id: str,
      limit: int = 128,
      after_id: int = 0,
      max_group_ext: int = 32,
  ) -> List[Dict[str, Any]]:
    conn = self._conn()
    rows = conn.execute(
        "SELECT * FROM manifests WHERE job_id=? AND status='pending' AND id > ? ORDER BY id LIMIT ?",
        (job_id, after_id, limit),
    ).fetchall()
    result = [dict(r) for r in rows]
    if len(result) == limit and max_group_ext > 0:
      tail_key = manifest_dir_key(result[-1]["url"])
      tail_id = int(result[-1]["id"])
      ext_rows = conn.execute(
          "SELECT * FROM manifests WHERE job_id=? AND status='pending' AND id > ? ORDER BY id LIMIT ?",
          (job_id, tail_id, max_group_ext),
      ).fetchall()
      for er in ext_rows:
        if manifest_dir_key(er["url"]) != tail_key:
          break
        result.append(dict(er))
    return result

  def count_pending_manifests(self, job_id: str) -> int:
    row = self._conn().execute(
        "SELECT COUNT(*) FROM manifests WHERE job_id=? AND status='pending'",
        (job_id,),
    ).fetchone()
    return int(row[0] or 0) if row else 0

  @staticmethod
  def _enrich_manifest_row(row_dict: Dict[str, Any]) -> Dict[str, Any]:
    expected = int(row_dict.get("expected_files") or 0)
    verified = int(row_dict.get("verified_files") or 0)
    skipped = int(row_dict.get("skipped_files") or 0)
    failed = int(row_dict.get("failed_files") or 0)
    done = verified + skipped
    missing = max(0, expected - done - failed)
    row_dict["done_files"] = done
    row_dict["missing_files"] = missing
    row_dict["is_complete"] = (
        row_dict.get("status") == "parsed" and failed == 0 and done >= expected
    )
    return row_dict

  @staticmethod
  def _manifest_where_clauses(
      job_id: str,
      completeness: Optional[str] = None,
      search: Optional[str] = None,
  ) -> Tuple[str, List[Any]]:
    where = ["job_id = ?"]
    params: List[Any] = [job_id]
    if completeness == "failed":
      where.append("(status = 'failed' OR failed_files > 0)")
    elif completeness == "incomplete":
      where.append(
          "(status != 'parsed' OR failed_files > 0 OR (verified_files + skipped_files) < expected_files)"
      )
    elif completeness == "complete":
      where.append(
          "(status = 'parsed' AND failed_files = 0 AND (verified_files + skipped_files) >= expected_files)"
      )
    if search:
      where.append("(url LIKE ? OR error LIKE ?)")
      pat = f"%{search}%"
      params.extend([pat, pat])
    return " AND ".join(where), params

  def list_manifests(
      self,
      job_id: str,
      limit: Optional[int] = None,
      offset: int = 0,
      completeness: Optional[str] = None,
      search: Optional[str] = None,
  ) -> List[Dict[str, Any]]:
    where_sql, params = self._manifest_where_clauses(job_id, completeness, search)
    if limit is None:
      rows = self._conn().execute(
          f"SELECT * FROM manifests WHERE {where_sql} ORDER BY id", params
      ).fetchall()
    else:
      rows = self._conn().execute(
          f"""
          SELECT * FROM manifests WHERE {where_sql}
          ORDER BY CASE
            WHEN status = 'failed' OR failed_files > 0 THEN 0
            WHEN status != 'parsed' OR (verified_files + skipped_files) < expected_files THEN 1
            ELSE 2
          END, id
          LIMIT ? OFFSET ?
          """,
          [*params, limit, offset],
      ).fetchall()
    return [self._enrich_manifest_row(dict(r)) for r in rows]

  def list_manifests_paginated(
      self,
      job_id: str,
      *,
      completeness: str = "all",
      search: Optional[str] = None,
      limit: int = 100,
      offset: int = 0,
  ) -> Tuple[List[Dict[str, Any]], int]:
    conn = self._conn()
    if completeness == "all" and not search:
      j_row = conn.execute(
          "SELECT total_manifests FROM jobs WHERE id = ?", (job_id,)
      ).fetchone()
      total = int(j_row["total_manifests"] or 0) if j_row else 0
    else:
      where_sql, params = self._manifest_where_clauses(
          job_id, completeness if completeness != "all" else None, search
      )
      total = int(
          conn.execute(
              f"SELECT COUNT(*) FROM manifests WHERE {where_sql}", params
          ).fetchone()[0]
          or 0
      )
    rows = self.list_manifests(
        job_id,
        limit=limit,
        offset=offset,
        completeness=completeness if completeness != "all" else None,
        search=search,
    )
    return rows, total

  def iter_manifest_report_rows(
      self, job_id: str, only_incomplete: bool = False
  ):
    """Yield manifest reconciliation rows using keyset pagination."""
    last_id = 0
    completeness = "incomplete" if only_incomplete else None
    where_sql, base_params = self._manifest_where_clauses(job_id, completeness)
    conn = self._conn()
    while True:
      rows = conn.execute(
          f"SELECT * FROM manifests WHERE {where_sql} AND id > ? ORDER BY id LIMIT 2000",
          [*base_params, last_id],
      ).fetchall()
      if not rows:
        break
      last_id = int(rows[-1]["id"])
      for r in rows:
        yield self._enrich_manifest_row(dict(r))

  def iter_missing_segments(self, job_id: str):
    """Yield all non-verified/non-skipped tasks joined with their parent MPD URL."""
    last_id = 0
    conn = self._conn()
    while True:
      rows = conn.execute(
          """
          SELECT
            t.id AS task_id,
            t.manifest_id,
            m.url AS manifest_url,
            t.url AS segment_url,
            t.gcs_object_path,
            t.status,
            t.attempts,
            t.last_error
          FROM tasks t
          LEFT JOIN manifests m ON t.manifest_id = m.id
          WHERE t.job_id = ? AND t.status NOT IN ('verified', 'skipped') AND t.id > ?
          ORDER BY t.id
          LIMIT 2000
          """,
          (job_id, last_id),
      ).fetchall()
      if not rows:
        break
      last_id = int(rows[-1]["task_id"])
      page_dicts = [dict(r) for r in rows]
      tids = [int(d["task_id"]) for d in page_dicts]
      shared_by_tid: Dict[int, List[str]] = {}
      for i in range(0, len(tids), 900):
        chunk = tids[i : i + 900]
        ph = ",".join("?" for _ in chunk)
        sec_rows = conn.execute(
            f"""
            SELECT r.task_id, m.url
            FROM manifest_task_refs r
            JOIN manifests m ON r.manifest_id = m.id
            WHERE r.task_id IN ({ph})
            ORDER BY r.task_id, m.id
            """,
            chunk,
        ).fetchall()
        for sr in sec_rows:
          shared_by_tid.setdefault(int(sr["task_id"]), []).append(sr["url"])
      for d in page_dicts:
        sec_urls = shared_by_tid.get(int(d["task_id"]), [])
        d["shared_manifest_urls"] = ";".join(sec_urls)
        yield d

  def mark_manifests_parsed_batch(
      self,
      job_id: str,
      results: List[Tuple[int, List[Tuple[str, str]], Optional[List[str]]]],
      max_retries: int,
  ) -> List[Tuple[int, str, str, int]]:
    """Persist a wave of parsed manifests with cross-MPD deduplication and shared refs."""
    if not results:
      return []
    now = time.time()

    # Sort by manifest_id so shared-segment ownership is deterministic across parallel fetches.
    ordered_results = sorted(results, key=lambda item: int(item[0]))

    # Deduplicate within each manifest and across the entire wave in memory so
    # shared segments across variant MPDs (_sd/_hd/_dlb) insert into tasks once.
    per_manifest_pairs: Dict[int, List[Tuple[str, str]]] = {}
    wave_primary: Dict[str, Tuple[int, str]] = {}
    batch_mids = set()
    for manifest_id, task_pairs, _warnings in ordered_results:
      batch_mids.add(manifest_id)
      seen_local = set()
      unique_pairs: List[Tuple[str, str]] = []
      for url, gcs_path in task_pairs:
        if url in seen_local:
          continue
        seen_local.add(url)
        unique_pairs.append((url, gcs_path))
        if url not in wave_primary:
          wave_primary[url] = (manifest_id, gcs_path)
      per_manifest_pairs[manifest_id] = unique_pairs

    with self.transaction() as conn:
      if wave_primary:
        conn.executemany(
            """
            INSERT OR IGNORE INTO tasks (
              job_id, manifest_id, url, gcs_object_path,
              status, attempts, max_retries, updated_at
            ) VALUES (?, ?, ?, ?, 'pending', 0, ?, ?)
            """,
            [
                (job_id, owner_mid, url, gcs_path, max_retries, now)
                for url, (owner_mid, gcs_path) in wave_primary.items()
            ],
        )

      url_to_task: Dict[str, Tuple[int, int, str, str]] = {}
      all_wave_urls = list(wave_primary.keys())
      for i in range(0, len(all_wave_urls), 900):
        chunk = all_wave_urls[i : i + 900]
        ph = ",".join("?" for _ in chunk)
        rows = conn.execute(
            f"SELECT id, url, gcs_object_path, manifest_id, status FROM tasks"
            f" WHERE job_id=? AND url IN ({ph})",
            [job_id, *chunk],
        ).fetchall()
        for r in rows:
          url_to_task[r["url"]] = (
              int(r["id"]),
              int(r["manifest_id"]),
              r["status"],
              r["gcs_object_path"],
          )

      queued: List[Tuple[int, str, str, int]] = []
      mtr_rows: List[Tuple[str, int, int]] = []
      manifest_updates: List[Tuple[Any, ...]] = []
      total_inserted = 0
      total_deduped = 0

      for manifest_id, _task_pairs, warnings in ordered_results:
        unique_pairs = per_manifest_pairs[manifest_id]
        deduped_cnt = 0
        init_ver = 0
        init_skip = 0
        init_fail = 0
        for url, _gcs_path in unique_pairs:
          t_info = url_to_task.get(url)
          if t_info is None:
            continue
          tid, owner_mid, status, gcs_path = t_info
          if owner_mid == manifest_id:
            if owner_mid in batch_mids:
              total_inserted += 1
            if status == "pending":
              queued.append((tid, url, gcs_path, manifest_id))
          else:
            deduped_cnt += 1
            if status == "verified":
              init_ver += 1
            elif status == "skipped":
              init_skip += 1
            else:
              mtr_rows.append((job_id, tid, manifest_id))
              if status == "failed":
                init_fail += 1

        total_deduped += deduped_cnt
        manifest_updates.append((
            len(unique_pairs),
            len(unique_pairs),
            deduped_cnt,
            init_ver,
            init_skip,
            init_fail,
            "\n".join(warnings) if warnings else None,
            now,
            manifest_id,
        ))

      if mtr_rows:
        conn.executemany(
            "INSERT OR IGNORE INTO manifest_task_refs(job_id, task_id, manifest_id)"
            " VALUES (?, ?, ?)",
            mtr_rows,
        )

      conn.executemany(
          """
          UPDATE manifests SET
            status='parsed',
            segment_count=?,
            expected_files=?,
            deduped_files=?,
            verified_files=verified_files + ?,
            skipped_files=skipped_files + ?,
            failed_files=failed_files + ?,
            warnings=?,
            error=NULL,
            updated_at=?
          WHERE id=?
          """,
          manifest_updates,
      )
      conn.execute(
          "UPDATE jobs SET parsed_manifests = parsed_manifests + ?,"
          " total_files = total_files + ?, deduped_files = deduped_files + ?,"
          " updated_at = ? WHERE id = ?",
          (len(results), total_inserted, total_deduped, now, job_id),
      )

      queued.sort(key=lambda item: item[0])
      return queued

  def mark_manifests_failed_batch(
      self, job_id: str, failures: List[Tuple[int, str]]
  ) -> None:
    if not failures:
      return
    now = time.time()
    with self.transaction() as conn:
      conn.executemany(
          "UPDATE manifests SET status='failed', error=?, updated_at=? WHERE id=?",
          [(err[:2000], now, mid) for mid, err in failures],
      )
      conn.execute(
          "UPDATE jobs SET failed_manifests = failed_manifests + ?, updated_at = ? WHERE id = ?",
          (len(failures), now, job_id),
      )

  def mark_manifest_parsed(
      self,
      manifest_id: int,
      job_id: str,
      tasks: Iterable[Tuple[str, str]],
      max_retries: int,
      warnings: Optional[List[str]] = None,
  ) -> int:
    now = time.time()
    seen_local = set()
    unique_list: List[Tuple[str, str]] = []
    for url, gcs_path in tasks:
      if url in seen_local:
        continue
      seen_local.add(url)
      unique_list.append((url, gcs_path))

    with self.transaction() as conn:
      before_changes = conn.total_changes
      if unique_list:
        conn.executemany(
            """
            INSERT OR IGNORE INTO tasks (
              job_id, manifest_id, url, gcs_object_path,
              status, attempts, max_retries, updated_at
            ) VALUES (?, ?, ?, ?, 'pending', 0, ?, ?)
            """,
            [
                (job_id, manifest_id, url, gcs_path, max_retries, now)
                for url, gcs_path in unique_list
            ],
        )
      inserted_files = conn.total_changes - before_changes
      deduped_cnt = 0
      init_ver = 0
      init_skip = 0
      init_fail = 0
      if inserted_files < len(unique_list):
        mtr_rows: List[Tuple[str, int, int]] = []
        all_urls = [u for u, _ in unique_list]
        for i in range(0, len(all_urls), 900):
          chunk = all_urls[i : i + 900]
          ph = ",".join("?" for _ in chunk)
          rows = conn.execute(
              f"SELECT id, manifest_id, status FROM tasks WHERE job_id=? AND url IN ({ph})",
              [job_id, *chunk],
          ).fetchall()
          for r in rows:
            owner_mid = int(r["manifest_id"])
            if owner_mid != manifest_id:
              deduped_cnt += 1
              st = r["status"]
              if st == "verified":
                init_ver += 1
              elif st == "skipped":
                init_skip += 1
              else:
                mtr_rows.append((job_id, int(r["id"]), manifest_id))
                if st == "failed":
                  init_fail += 1
        if mtr_rows:
          conn.executemany(
              "INSERT OR IGNORE INTO manifest_task_refs(job_id, task_id, manifest_id)"
              " VALUES (?, ?, ?)",
              mtr_rows,
          )

      m_row = conn.execute(
          "SELECT status FROM manifests WHERE id=?", (manifest_id,)
      ).fetchone()
      was_parsed = bool(m_row and m_row["status"] == "parsed")
      conn.execute(
          """
          UPDATE manifests SET
            status='parsed',
            segment_count=?,
            expected_files = CASE WHEN ? THEN expected_files + ? ELSE ? END,
            deduped_files = CASE WHEN ? THEN deduped_files + ? ELSE ? END,
            verified_files = verified_files + ?,
            skipped_files = skipped_files + ?,
            failed_files = failed_files + ?,
            warnings=?,
            error=NULL,
            updated_at=?
          WHERE id=?
          """,
          (
              len(unique_list),
              1 if was_parsed else 0,
              inserted_files + deduped_cnt,
              inserted_files + deduped_cnt,
              1 if was_parsed else 0,
              deduped_cnt,
              deduped_cnt,
              init_ver,
              init_skip,
              init_fail,
              "\n".join(warnings) if warnings else None,
              now,
              manifest_id,
          ),
      )
      conn.execute(
          "UPDATE jobs SET parsed_manifests = parsed_manifests + ?,"
          " total_files = total_files + ?, deduped_files = deduped_files + ?,"
          " updated_at = ? WHERE id = ?",
          (0 if was_parsed else 1, inserted_files, deduped_cnt, now, job_id),
      )
    return len(unique_list)

  def mark_manifest_failed(
      self, manifest_id: int, error: str, job_id: Optional[str] = None
  ) -> None:
    now = time.time()
    with self.transaction() as conn:
      m_row = conn.execute(
          "SELECT job_id, status FROM manifests WHERE id=?", (manifest_id,)
      ).fetchone()
      eff_job_id = job_id or (m_row["job_id"] if m_row else None)
      was_failed = bool(m_row and m_row["status"] == "failed")
      conn.execute(
          "UPDATE manifests SET status='failed', error=?, updated_at=? WHERE id=?",
          (error[:2000], now, manifest_id),
      )
      if eff_job_id and not was_failed:
        conn.execute(
            "UPDATE jobs SET failed_manifests = failed_manifests + 1, updated_at = ? WHERE id = ?",
            (now, eff_job_id),
        )

  def get_tasks_by_status(
      self, job_id: str, statuses: List[str]
  ) -> List[Dict[str, Any]]:
    placeholders = ",".join("?" for _ in statuses)
    rows = self._conn().execute(
        f"SELECT * FROM tasks WHERE job_id=? AND status IN ({placeholders}) ORDER BY id",
        [job_id, *statuses],
    ).fetchall()
    return [dict(r) for r in rows]

  def get_tasks_page_after_id(
      self,
      job_id: str,
      statuses: List[str],
      after_id: int = 0,
      limit: int = 20000,
  ) -> List[Dict[str, Any]]:
    placeholders = ",".join("?" for _ in statuses)
    rows = self._conn().execute(
        f"""
        SELECT id, manifest_id, url, gcs_object_path, status, attempts, max_retries,
               size_bytes, crc32c_b64, md5_b64, local_path
        FROM tasks
        WHERE job_id=? AND status IN ({placeholders}) AND id > ?
        ORDER BY id
        LIMIT ?
        """,
        [job_id, *statuses, after_id, limit],
    ).fetchall()
    return [dict(r) for r in rows]

  def count_active_tasks(self, job_id: str, statuses: List[str]) -> int:
    placeholders = ",".join("?" for _ in statuses)
    row = self._conn().execute(
        f"SELECT COUNT(*) FROM tasks WHERE job_id=? AND status IN ({placeholders})",
        [job_id, *statuses],
    ).fetchone()
    return int(row[0] or 0) if row else 0

  def list_tasks(
      self,
      job_id: str,
      status: Optional[str] = None,
      search: Optional[str] = None,
      manifest_id: Optional[int] = None,
      limit: int = 100,
      offset: int = 0,
  ) -> Tuple[List[Dict[str, Any]], int]:
    where = ["t.job_id = ?"]
    params: List[Any] = [job_id]
    if manifest_id is not None:
      where.append(
          "(t.manifest_id = ? OR EXISTS ("
          "  SELECT 1 FROM manifest_task_refs r"
          "  WHERE r.task_id = t.id AND r.manifest_id = ?"
          "))"
      )
      params.extend([manifest_id, manifest_id])
    if status == "incomplete":
      where.append("t.status NOT IN ('verified', 'skipped')")
    elif status and status != "all":
      where.append("t.status = ?")
      params.append(status)
    if search:
      where.append(
          "(t.url LIKE ? OR t.gcs_object_path LIKE ? OR t.last_error LIKE ? OR m.url LIKE ?)"
      )
      pat = f"%{search}%"
      params.extend([pat, pat, pat, pat])
    where_sql = " AND ".join(where)
    conn = self._conn()
    # O(1) count fast-path from jobs counters when no search or manifest filter is set
    total: Optional[int] = None
    if not search and manifest_id is None:
      j_row = conn.execute(
          """
          SELECT
            total_files, verified_files, skipped_files, failed_files,
            archived_total_files, archived_verified_files, archived_skipped_files
          FROM jobs WHERE id = ?
          """,
          (job_id,),
      ).fetchone()
      if j_row is not None:
        if status is None or status == "all":
          total = max(0, int(j_row["total_files"] or 0) - int(j_row["archived_total_files"] or 0))
        elif status == "failed":
          total = max(0, int(j_row["failed_files"] or 0))
        elif status == "incomplete":
          total = max(
              0,
              int(j_row["total_files"] or 0)
              - int(j_row["verified_files"] or 0)
              - int(j_row["skipped_files"] or 0),
          )
        elif status == "verified":
          total = max(0, int(j_row["verified_files"] or 0) - int(j_row["archived_verified_files"] or 0))
        elif status == "skipped":
          total = max(0, int(j_row["skipped_files"] or 0) - int(j_row["archived_skipped_files"] or 0))
    if total is None:
      if search:
        total = int(
            conn.execute(
                f"SELECT COUNT(*) FROM tasks t LEFT JOIN manifests m ON t.manifest_id = m.id WHERE {where_sql}",
                params,
            ).fetchone()[0]
            or 0
        )
      else:
        total = int(
            conn.execute(
                f"SELECT COUNT(*) FROM tasks t WHERE {where_sql}",
                params,
            ).fetchone()[0]
            or 0
        )
    rows = conn.execute(
        f"""
        SELECT t.*, m.url AS manifest_url
        FROM tasks t
        LEFT JOIN manifests m ON t.manifest_id = m.id
        WHERE {where_sql}
        ORDER BY t.id
        LIMIT ? OFFSET ?
        """,
        [*params, limit, offset],
    ).fetchall()
    return [dict(r) for r in rows], total

  def update_task(
      self,
      task_id: int,
      *,
      status: Optional[str] = None,
      attempts: Optional[int] = None,
      size_bytes: Optional[int] = None,
      crc32c_b64: Optional[str] = None,
      md5_b64: Optional[str] = None,
      local_path: Optional[str] = None,
      clear_local_path: bool = False,
      last_error: Optional[str] = None,
      clear_error: bool = False,
  ) -> None:
    sets = ["updated_at = ?"]
    params: List[Any] = [time.time()]
    if status is not None:
      sets.append("status = ?")
      params.append(status)
    if attempts is not None:
      sets.append("attempts = ?")
      params.append(attempts)
    if size_bytes is not None:
      sets.append("size_bytes = ?")
      params.append(size_bytes)
    if crc32c_b64 is not None:
      sets.append("crc32c_b64 = ?")
      params.append(crc32c_b64)
    if md5_b64 is not None:
      sets.append("md5_b64 = ?")
      params.append(md5_b64)
    if clear_local_path:
      sets.append("local_path = NULL")
    elif local_path is not None:
      sets.append("local_path = ?")
      params.append(local_path)
    if clear_error:
      sets.append("last_error = NULL")
    elif last_error is not None:
      sets.append("last_error = ?")
      params.append(last_error[:2000])
    params.append(task_id)
    with self.transaction() as conn:
      conn.execute(f"UPDATE tasks SET {', '.join(sets)} WHERE id = ?", params)

  def reset_failed_for_retry(self, job_id: str) -> Tuple[int, int]:
    """Reset failed manifests, failed tasks, and stuck intermediate tasks for retry."""
    now = time.time()
    with self.transaction() as conn:
      m_cur = conn.execute(
          "UPDATE manifests SET status='pending', error=NULL, updated_at=?"
          " WHERE job_id=? AND status='failed'",
          (now, job_id),
      )
      t_cur = conn.execute(
          "UPDATE tasks SET status='pending', attempts=0, last_error=NULL,"
          " local_path=NULL, updated_at=?"
          " WHERE job_id=? AND status IN ('failed', 'downloading', 'uploading')",
          (now, job_id),
      )
      conn.execute(
          "UPDATE manifests SET failed_files=0, updated_at=? WHERE job_id=? AND failed_files>0",
          (now, job_id),
      )
      rem_cnt = conn.execute(
          "SELECT COUNT(*) FROM tasks WHERE job_id=? AND status IN ('pending', 'downloaded')",
          (job_id,),
      ).fetchone()[0]
      conn.execute(
          "UPDATE jobs SET status='pending', finished_at=NULL, error_message=NULL,"
          " updated_at=? WHERE id=?",
          (now, job_id),
      )
      return m_cur.rowcount, max(t_cur.rowcount, int(rem_cnt or 0))

  def recover_interrupted_jobs(self) -> List[str]:
    """Recover jobs that were active when the process previously exited."""
    now = time.time()
    resumable_jobs: List[str] = []
    with self.transaction() as conn:
      rows = conn.execute(
          "SELECT id FROM jobs WHERE status IN ('running', 'parsing')"
      ).fetchall()
      for r in rows:
        jid = r["id"]
        resumable_jobs.append(jid)
        # Reset in-flight downloading tasks to pending
        conn.execute(
            "UPDATE tasks SET status='pending', local_path=NULL, updated_at=?"
            " WHERE job_id=? AND status='downloading'",
            (now, jid),
        )
        # Reset in-flight uploading tasks to downloaded if file exists, else pending
        up_rows = conn.execute(
            "SELECT id, local_path FROM tasks WHERE job_id=? AND status='uploading'",
            (jid,),
        ).fetchall()
        for ur in up_rows:
          lp = ur["local_path"]
          if lp and os.path.isfile(lp):
            conn.execute(
                "UPDATE tasks SET status='downloaded', updated_at=? WHERE id=?",
                (now, ur["id"]),
            )
          else:
            conn.execute(
                "UPDATE tasks SET status='pending', local_path=NULL, updated_at=? WHERE id=?",
                (now, ur["id"]),
            )
        conn.execute(
            "UPDATE jobs SET status='paused', updated_at=? WHERE id=?",
            (now, jid),
        )
    return resumable_jobs

  # ------------------------------------------------------------------
  # Persistent Metrics History
  # ------------------------------------------------------------------
  def record_metric(
      self,
      job_id: str,
      download_bps: float,
      upload_bps: float,
      verified_files: int,
      total_files: int,
  ) -> None:
    try:
      with self.transaction() as conn:
        conn.execute(
            """
            INSERT INTO metrics_history(job_id, ts, download_bps, upload_bps, verified_files, total_files)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (job_id, time.time(), download_bps, upload_bps, verified_files, total_files),
        )
    except sqlite3.IntegrityError:
      # Job was deleted concurrently while worker thread was shutting down
      pass

  def get_metrics_history(
      self, job_id: str, limit: int = 240
  ) -> List[Dict[str, Any]]:
    rows = self._conn().execute(
        """
        SELECT ts, download_bps, upload_bps, verified_files, total_files
        FROM metrics_history
        WHERE job_id = ?
        ORDER BY ts DESC
        LIMIT ?
        """,
        (job_id, limit),
    ).fetchall()
    return [dict(r) for r in reversed(rows)]

  def get_global_summary(self) -> Dict[str, Any]:
    row = self._conn().execute(
        """
        SELECT
          COUNT(*) AS total_jobs,
          COALESCE(SUM(total_manifests), 0) AS total_manifests,
          COALESCE(SUM(total_files), 0) AS total_files,
          COALESCE(SUM(verified_files), 0) AS verified_files,
          COALESCE(SUM(skipped_files), 0) AS skipped_files,
          COALESCE(SUM(failed_files), 0) AS failed_files,
          COALESCE(SUM(bytes_downloaded), 0) AS bytes_downloaded,
          COALESCE(SUM(bytes_uploaded), 0) AS bytes_uploaded
        FROM jobs
        """
    ).fetchone()
    return dict(row) if row else {}

  # ------------------------------------------------------------------
  # Users & Sessions (PBKDF2-HMAC-SHA256 + SHA-256 session tokens)
  # ------------------------------------------------------------------
  @staticmethod
  def _hash_password(password: str, salt: str) -> str:
    dk = hashlib.pbkdf2_hmac(
        "sha256", password.encode("utf-8"), salt.encode("utf-8"), 200_000
    )
    return dk.hex()

  @staticmethod
  def _hash_token(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()

  def ensure_default_user(
      self, username: str = "admin", password: str = "password"
  ) -> None:
    """Create the default user if no users exist yet."""
    with self.transaction() as conn:
      cnt = conn.execute("SELECT COUNT(*) FROM users").fetchone()[0]
      if cnt == 0:
        salt = secrets.token_hex(16)
        pw_hash = self._hash_password(password, salt)
        conn.execute(
            "INSERT INTO users(username, salt, password_hash, created_at)"
            " VALUES (?, ?, ?, ?)",
            (username, salt, pw_hash, time.time()),
        )

  def verify_user(self, username: str, password: str) -> bool:
    if not username or not password:
      return False
    row = self._conn().execute(
        "SELECT salt, password_hash FROM users WHERE username = ?",
        (username,),
    ).fetchone()
    if not row:
      # Run a dummy PBKDF2 to keep timing constant on unknown usernames
      self._hash_password(password, "00" * 16)
      return False
    candidate = self._hash_password(password, row["salt"])
    return hmac.compare_digest(candidate, row["password_hash"])

  def create_session(self, username: str, ttl_sec: int = 7 * 86400) -> str:
    token = secrets.token_urlsafe(32)
    token_hash = self._hash_token(token)
    now = time.time()
    with self.transaction() as conn:
      conn.execute("DELETE FROM sessions WHERE expires_at < ?", (now,))
      conn.execute(
          "INSERT INTO sessions(token_hash, username, created_at, expires_at)"
          " VALUES (?, ?, ?, ?)",
          (token_hash, username, now, now + ttl_sec),
      )
    return token

  def get_session_user(self, token: Optional[str]) -> Optional[str]:
    if not token or len(token) < 16:
      return None
    token_hash = self._hash_token(token)
    now = time.time()
    row = self._conn().execute(
        "SELECT username, expires_at FROM sessions WHERE token_hash = ?",
        (token_hash,),
    ).fetchone()
    if not row:
      return None
    if row["expires_at"] < now:
      self.delete_session(token)
      return None
    return str(row["username"])

  def delete_session(self, token: Optional[str]) -> None:
    if not token:
      return
    token_hash = self._hash_token(token)
    with self.transaction() as conn:
      conn.execute("DELETE FROM sessions WHERE token_hash = ?", (token_hash,))

  def change_password(
      self,
      username: str,
      current_password: str,
      new_password: str,
      keep_token: Optional[str] = None,
  ) -> bool:
    """Verify current password, update PBKDF2 hash, and revoke other sessions."""
    if not self.verify_user(username, current_password):
      return False
    salt = secrets.token_hex(16)
    pw_hash = self._hash_password(new_password, salt)
    keep_hash = self._hash_token(keep_token) if keep_token else None
    with self.transaction() as conn:
      conn.execute(
          "UPDATE users SET salt = ?, password_hash = ? WHERE username = ?",
          (salt, pw_hash, username),
      )
      if keep_hash:
        conn.execute(
            "DELETE FROM sessions WHERE username = ? AND token_hash != ?",
            (username, keep_hash),
        )
      else:
        conn.execute("DELETE FROM sessions WHERE username = ?", (username,))
    return True
