"""High-throughput parallel DASH VOD downloader, GCS uploader, verifier, and cleaner."""

from __future__ import annotations

import base64
import collections
import concurrent.futures
import hashlib
import logging
import math
import mimetypes
import multiprocessing
import os
import queue
import random
import shutil
import sqlite3
import threading
import time
from typing import Any, Callable, Deque, Dict, List, Optional, Tuple

import google_crc32c
import requests

from auth_manager import AuthManager
from dash_parser import (
    fetch_and_parse_mpd,
    url_to_gcs_object_path,
    urls_to_gcs_object_paths,
)
from database import StateDB
from net_tuning import OptimizedHTTPAdapter, install_dns_cache
from worker_proc import run_worker_shard

install_dns_cache(ttl_sec=60.0)

logger = logging.getLogger("dash_transfer")

CHUNK_SIZE = 512 * 1024  # 512 KiB streaming read chunks

NON_RETRYABLE_HTTP_STATUSES = frozenset({400, 401, 403, 404, 405, 410, 414, 451})


def _non_retryable_http_status(exc: Exception) -> Optional[int]:
  if isinstance(exc, requests.HTTPError) and exc.response is not None:
    code = int(getattr(exc.response, "status_code", 0) or 0)
    if code in NON_RETRYABLE_HTTP_STATUSES:
      return code
  return None

CONTENT_TYPE_MAP = {
    ".mpd": "application/dash+xml",
    ".m4s": "video/iso.segment",
    ".mp4": "video/mp4",
    ".m4a": "audio/mp4",
    ".m4v": "video/mp4",
    ".cmfv": "video/mp4",
    ".cmfa": "audio/mp4",
    ".cmft": "application/mp4",
    ".vtt": "text/vtt",
    ".ttml": "application/ttml+xml",
    ".xml": "application/xml",
}


class SpeedMeter:
  """Thread-safe sliding-window throughput meter (bytes/sec)."""

  def __init__(self, window_sec: float = 5.0):
    self.window_sec = window_sec
    self._lock = threading.Lock()
    self._samples: Deque[Tuple[float, int]] = collections.deque()
    self._total = 0

  def add(self, nbytes: int) -> None:
    if nbytes <= 0:
      return
    now = time.monotonic()
    with self._lock:
      self._samples.append((now, nbytes))
      self._total += nbytes
      self._prune_locked(now)

  def _prune_locked(self, now: float) -> None:
    cutoff = now - self.window_sec
    while self._samples and self._samples[0][0] < cutoff:
      self._samples.popleft()

  def bytes_per_sec(self) -> float:
    now = time.monotonic()
    with self._lock:
      self._prune_locked(now)
      if not self._samples:
        return 0.0
      total = sum(b for _, b in self._samples)
      span = max(1.0, min(self.window_sec, now - self._samples[0][0] + 0.25))
      return total / span


def guess_content_type(url_or_path: str) -> str:
  path_no_qs = url_or_path.split("?", 1)[0].lower()
  _, ext = os.path.splitext(path_no_qs)
  if ext in CONTENT_TYPE_MAP:
    return CONTENT_TYPE_MAP[ext]
  guessed, _ = mimetypes.guess_type(path_no_qs)
  return guessed or "application/octet-stream"


def compute_file_checksums(path: str) -> Tuple[int, str, str]:
  """Return (size_bytes, crc32c_b64, md5_b64) for a local file."""
  crc = google_crc32c.Checksum()
  md5 = hashlib.md5()
  total = 0
  with open(path, "rb") as f:
    while True:
      chunk = f.read(CHUNK_SIZE)
      if not chunk:
        break
      total += len(chunk)
      crc.update(chunk)
      md5.update(chunk)
  crc_b64 = base64.b64encode(crc.digest()).decode("ascii")
  md5_b64 = base64.b64encode(md5.digest()).decode("ascii")
  return total, crc_b64, md5_b64


class HostCPUMonitor:
  """Zero-dependency Linux /proc/stat host CPU utilization monitor."""

  def __init__(self) -> None:
    self.cpu_count = os.cpu_count() or 1
    self._lock = threading.Lock()
    self._prev_total = 0
    self._prev_idle = 0
    self._cpu_pct = 0.0
    self._last_sample = 0.0
    self._read_proc_stat()

  def _read_proc_stat(self) -> Tuple[int, int]:
    try:
      with open("/proc/stat", "r", encoding="utf-8") as f:
        line = f.readline()
      parts = [int(x) for x in line.split()[1:]]
      idle = parts[3] + (parts[4] if len(parts) > 4 else 0)
      total = sum(parts)
      return total, idle
    except Exception:
      return 0, 0

  def sample(self) -> float:
    now = time.monotonic()
    with self._lock:
      if now - self._last_sample < 0.8:
        return self._cpu_pct
      total, idle = self._read_proc_stat()
      if self._prev_total > 0 and total > self._prev_total:
        dt = total - self._prev_total
        di = idle - self._prev_idle
        self._cpu_pct = max(0.0, min(100.0, (1.0 - (di / dt)) * 100.0))
      self._prev_total = total
      self._prev_idle = idle
      self._last_sample = now
      return self._cpu_pct


class _ActiveJobRuntime:
  def __init__(self, job_id: str, cpu_limit_pct: int = 85):
    self.job_id = job_id
    self.stop_event = threading.Event()
    self.mp_stop_event: Any = None
    self.stop_reason: str = "paused"  # paused | cancelled
    self.dl_meter = SpeedMeter(window_sec=5.0)
    self.ul_meter = SpeedMeter(window_sec=5.0)
    self.thread: Optional[threading.Thread] = None
    self.active_downloads = 0
    self.active_uploads = 0
    self.staged_files = 0
    self.worker_processes = 1
    self.cpu_limit_pct = cpu_limit_pct
    self.throttle_delay_sec = 0.0
    self.lock = threading.Lock()


class TransferEngine:
  """Coordinates parallel manifest parsing, downloading, GCS uploading, verification, and cleanup."""

  MANIFEST_WAVE_MIN = 64
  MANIFEST_WAVE_MAX = 256
  TARGET_WAVE_TASKS = 150_000
  MAX_IN_FLIGHT_TASKS = 250_000
  PRUNE_THRESHOLD_TOTAL_FILES = 100_000
  PRUNE_BATCH_SIZE = 100_000
  PRUNE_TRIGGER_UPDATES = 50_000
  POST_JOB_PRUNE_THRESHOLD = 10_000
  TASK_IPC_BATCH_SIZE = 64

  def __init__(
      self,
      db: StateDB,
      auth: AuthManager,
      default_staging_dir: str,
      storage_client_factory: Optional[Callable[[str, int], Any]] = None,
  ):
    self.db = db
    self.auth = auth
    self.default_staging_dir = default_staging_dir
    self._custom_factory = storage_client_factory is not None
    self._storage_client_factory = (
        storage_client_factory or self.auth.build_storage_client
    )
    os.makedirs(self.default_staging_dir, exist_ok=True)
    self._lock = threading.RLock()
    self._runtimes: Dict[str, _ActiveJobRuntime] = {}
    self.cpu_monitor = HostCPUMonitor()

  def get_staging_dir(self) -> str:
    settings = self.db.get_settings()
    custom = (settings.get("staging_dir") or "").strip()
    path = custom if custom else self.default_staging_dir
    os.makedirs(path, exist_ok=True)
    return path

  def get_disk_stats(self) -> Dict[str, Any]:
    staging = self.get_staging_dir()
    usage = shutil.disk_usage(staging)
    staged_bytes = 0
    staged_count = 0
    for root, _, files in os.walk(staging):
      for fname in files:
        fpath = os.path.join(root, fname)
        try:
          staged_bytes += os.path.getsize(fpath)
          staged_count += 1
        except OSError:
          pass
    return {
        "staging_dir": staging,
        "disk_total_bytes": usage.total,
        "disk_used_bytes": usage.used,
        "disk_free_bytes": usage.free,
        "staged_bytes": staged_bytes,
        "staged_files": staged_count,
    }

  def get_system_stats(self) -> Dict[str, Any]:
    cpu_pct = round(self.cpu_monitor.sample(), 1)
    max_throttle = 0.0
    active_procs = 0
    with self._lock:
      for rt in self._runtimes.values():
        if rt.thread and rt.thread.is_alive():
          max_throttle = max(max_throttle, rt.throttle_delay_sec)
          active_procs += rt.worker_processes
    return {
        "cpu_percent": cpu_pct,
        "cpu_count": self.cpu_monitor.cpu_count,
        "throttling": max_throttle > 0.005,
        "throttle_delay_ms": round(max_throttle * 1000.0),
        "active_worker_processes": active_procs,
    }

  def update_live_cpu_limit(self, cpu_limit_pct: int) -> None:
    clamped = max(20, min(100, int(cpu_limit_pct)))
    with self._lock:
      for rt in self._runtimes.values():
        rt.cpu_limit_pct = clamped

  def get_live_stats(self, job_id: Optional[str] = None) -> Dict[str, Any]:
    with self._lock:
      if job_id:
        rt = self._runtimes.get(job_id)
        if not rt:
          return {
              "running": False,
              "download_bps": 0.0,
              "upload_bps": 0.0,
              "active_downloads": 0,
              "active_uploads": 0,
              "staged_files": 0,
              "worker_processes": 0,
              "throttle_delay_ms": 0,
          }
        return {
            "running": rt.thread is not None and rt.thread.is_alive(),
            "download_bps": rt.dl_meter.bytes_per_sec(),
            "upload_bps": rt.ul_meter.bytes_per_sec(),
            "active_downloads": rt.active_downloads,
            "active_uploads": rt.active_uploads,
            "staged_files": rt.staged_files,
            "worker_processes": rt.worker_processes,
            "throttle_delay_ms": round(rt.throttle_delay_sec * 1000.0),
        }
      # Aggregate across all active jobs
      dl_bps = 0.0
      ul_bps = 0.0
      active_jobs = []
      for jid, rt in list(self._runtimes.items()):
        if rt.thread and rt.thread.is_alive():
          active_jobs.append(jid)
          dl_bps += rt.dl_meter.bytes_per_sec()
          ul_bps += rt.ul_meter.bytes_per_sec()
      return {
          "active_jobs": active_jobs,
          "download_bps": dl_bps,
          "upload_bps": ul_bps,
      }

  # ------------------------------------------------------------------
  # Job lifecycle controls
  # ------------------------------------------------------------------
  def start_job(self, job_id: str) -> bool:
    stopping_thread: Optional[threading.Thread] = None
    with self._lock:
      existing = self._runtimes.get(job_id)
      if existing and existing.thread and existing.thread.is_alive():
        if not existing.stop_event.is_set():
          return False
        stopping_thread = existing.thread

    if stopping_thread is not None:
      stopping_thread.join(timeout=30.0)

    with self._lock:
      existing = self._runtimes.get(job_id)
      if existing and existing.thread and existing.thread.is_alive():
        return False
      rt = _ActiveJobRuntime(job_id)
      t = threading.Thread(
          target=self._run_job, args=(rt,), name=f"job-{job_id}", daemon=True
      )
      rt.thread = t
      self._runtimes[job_id] = rt
      t.start()
      return True

  def pause_job(self, job_id: str) -> bool:
    with self._lock:
      rt = self._runtimes.get(job_id)
      if rt and rt.thread and rt.thread.is_alive():
        rt.stop_reason = "paused"
        rt.stop_event.set()
        if rt.mp_stop_event is not None:
          rt.mp_stop_event.set()
        return True
    job = self.db.get_job(job_id)
    if job and job["status"] in ("pending", "running", "parsing"):
      self.db.update_job_status(job_id, "paused")
      return True
    return False

  def cancel_job(self, job_id: str) -> bool:
    with self._lock:
      rt = self._runtimes.get(job_id)
      if rt and rt.thread and rt.thread.is_alive():
        rt.stop_reason = "cancelled"
        rt.stop_event.set()
        if rt.mp_stop_event is not None:
          rt.mp_stop_event.set()
        return True
    job = self.db.get_job(job_id)
    if job:
      self.db.update_job_status(job_id, "cancelled", finished=True)
      self._cleanup_job_staging(job_id)
      return True
    return False

  def retry_failed(self, job_id: str) -> Tuple[int, int]:
    m_cnt, t_cnt = self.db.reset_failed_for_retry(job_id)
    self.db.recompute_job_counts(job_id)
    self.start_job(job_id)
    return m_cnt, t_cnt

  def shutdown(self) -> None:
    with self._lock:
      for rt in self._runtimes.values():
        rt.stop_reason = "paused"
        rt.stop_event.set()
        if rt.mp_stop_event is not None:
          rt.mp_stop_event.set()

  def _cleanup_job_staging(self, job_id: str) -> None:
    job_dir = os.path.join(self.get_staging_dir(), job_id)
    if os.path.isdir(job_dir):
      shutil.rmtree(job_dir, ignore_errors=True)

  # ------------------------------------------------------------------
  # Main job execution pipeline
  # ------------------------------------------------------------------
  def _run_job(self, rt: _ActiveJobRuntime) -> None:
    job_id = rt.job_id
    job = self.db.get_job(job_id)
    if not job:
      return

    worker_procs = max(1, min(16, int(job.get("worker_processes") or 1)))
    dl_workers = max(1, int(job["download_workers"]))
    ul_workers = max(1, int(job["upload_workers"]))
    rt.cpu_limit_pct = max(20, min(100, int(job.get("cpu_limit_pct") or 85)))
    max_retries = max(1, int(job["max_retries"]))
    skip_existing = bool(job["skip_existing"])
    verify_ssl = bool(job["verify_ssl"])
    bucket_name = (
        job["bucket_name"].strip().removeprefix("gs://").split("/")[0]
    )
    gcs_prefix = job["gcs_prefix"] or ""
    auth_mode = job["auth_mode"]

    # Build GCS client upfront so auth failures fail fast before downloading
    try:
      gcs_client = self._storage_client_factory(auth_mode, max(64, ul_workers + 32))
      bucket = gcs_client.bucket(bucket_name)
    except Exception as exc:
      logger.exception("Job %s failed to initialize GCS client", job_id)
      self.db.update_job_status(
          job_id, "failed", error_message=f"GCS auth error: {exc}", finished=True
      )
      return

    # Shared HTTP session with TCP_NODELAY, TCP_KEEPALIVE, and enlarged pool
    http_session = requests.Session()
    http_adapter = OptimizedHTTPAdapter(
        pool_connections=max(64, dl_workers + 32),
        pool_maxsize=max(64, dl_workers + 32),
    )
    http_session.mount("http://", http_adapter)
    http_session.mount("https://", http_adapter)
    http_session.headers.update({
        "User-Agent": "DASH-VOD-GCS-Transfer/1.0",
        "Accept-Encoding": "identity",
    })

    job_staging_dir = os.path.join(self.get_staging_dir(), job_id)
    os.makedirs(job_staging_dir, exist_ok=True)

    # Batched SQLite writer: collapses hundreds of per-file commits/sec into
    # bulk transactions and triggers atomic wave pruning for huge jobs.
    db_update_queue: queue.Queue[Optional[List[Dict[str, Any]]]] = queue.Queue()
    db_writer_errors: List[str] = []
    in_flight_cond = threading.Condition()
    in_flight_state = {"count": 0}

    def _add_in_flight(n: int) -> None:
      if n <= 0:
        return
      with in_flight_cond:
        in_flight_state["count"] += n

    def _wait_in_flight_below(limit: int) -> None:
      with in_flight_cond:
        while in_flight_state["count"] > limit and not rt.stop_event.is_set():
          in_flight_cond.wait(timeout=0.25)

    def _enqueue_db_batch(updates: List[Dict[str, Any]]) -> None:
      if updates:
        db_update_queue.put(updates)

    def _enqueue_db_update(update: Dict[str, Any]) -> None:
      db_update_queue.put([update])

    def _commit_with_retry(items: List[Dict[str, Any]]) -> bool:
      max_db_attempts = 8
      for attempt in range(max_db_attempts):
        try:
          self.db.batch_update_tasks(items)
          return True
        except sqlite3.OperationalError as exc:
          if attempt < max_db_attempts - 1:
            delay = min(5.0, 0.1 * (2 ** attempt))
            logger.warning(
                "Job %s: SQLite locked/busy during batch_update_tasks (%s); retrying in %.2fs",
                job_id,
                exc,
                delay,
            )
            time.sleep(delay)
          else:
            logger.exception("Job %s: batch_update_tasks exhausted retries", job_id)
            db_writer_errors.append(f"SQLite OperationalError: {exc}")
            return False
        except Exception as exc:
          logger.exception("Job %s: unexpected error in _db_writer_loop", job_id)
          db_writer_errors.append(f"DB writer error: {exc}")
          return False
      return False

    def _db_writer_loop() -> None:
      batch: List[Dict[str, Any]] = []
      last_flush = time.monotonic()
      completed_since_prune = 0

      def _flush_batch() -> None:
        nonlocal completed_since_prune, last_flush
        if not batch:
          return
        terminal_done = 0
        prunable_done = 0
        for u in batch:
          st = u.get("status")
          if st in ("verified", "failed"):
            terminal_done += 1
          if st in ("verified", "skipped"):
            prunable_done += 1
        ok = _commit_with_retry(batch)
        batch.clear()
        last_flush = time.monotonic()
        if terminal_done:
          with in_flight_cond:
            in_flight_state["count"] = max(0, in_flight_state["count"] - terminal_done)
            in_flight_cond.notify_all()
        if ok:
          completed_since_prune += prunable_done
          if completed_since_prune >= self.PRUNE_TRIGGER_UPDATES:
            completed_since_prune = 0
            cur_job = self.db.get_job(job_id) or {}
            if int(cur_job.get("total_files") or 0) >= self.PRUNE_THRESHOLD_TOTAL_FILES:
              try:
                self.db.prune_completed_tasks(
                    job_id, max_rows=self.PRUNE_BATCH_SIZE
                )
              except Exception as exc:
                logger.warning("Job %s: wave prune failed: %s", job_id, exc)

      while True:
        try:
          items = db_update_queue.get(timeout=0.2)
          if items is None:
            _flush_batch()
            return
          batch.extend(items)
        except queue.Empty:
          pass
        now = time.monotonic()
        if batch and (len(batch) >= 500 or (now - last_flush) >= 0.4):
          _flush_batch()

    db_writer_thread = threading.Thread(
        target=_db_writer_loop, name=f"db-batch-{job_id}", daemon=True
    )
    db_writer_thread.start()

    # Background metrics sampler thread (O(1) read of incremental job row)
    metrics_stop = threading.Event()

    def _metrics_loop() -> None:
      while not metrics_stop.wait(2.0):
        try:
          counts = self.db.get_job(job_id) or {}
          self.db.record_metric(
              job_id,
              rt.dl_meter.bytes_per_sec(),
              rt.ul_meter.bytes_per_sec(),
              int(counts.get("verified_files", 0))
              + int(counts.get("skipped_files", 0)),
              int(counts.get("total_files", 0)),
          )
        except Exception:
          pass

    metrics_thread = threading.Thread(target=_metrics_loop, daemon=True)
    metrics_thread.start()

    # Persistent worker pool lazily started on first non-empty task batch
    active_pool: Optional[Any] = None
    parse_http_session: Optional[requests.Session] = None

    def _ensure_worker_pool(initial_task_count: int, total_pending_manifests: int) -> Any:
      nonlocal active_pool
      if active_pool is not None:
        return active_pool
      use_multiprocess = (
          worker_procs > 1
          and not self._custom_factory
          and (
              total_pending_manifests > 1
              or initial_task_count >= worker_procs * 2
          )
      )
      if use_multiprocess:
        active_pool = _MultiProcessStreamingPool(
            rt=rt,
            cpu_monitor=self.cpu_monitor,
            job_id=job_id,
            bucket_name=bucket_name,
            auth_mode=auth_mode,
            job_staging_dir=job_staging_dir,
            worker_procs=worker_procs,
            dl_workers=dl_workers,
            ul_workers=ul_workers,
            max_retries=max_retries,
            verify_ssl=verify_ssl,
            ipc_batch_size=self.TASK_IPC_BATCH_SIZE,
            enqueue_db_batch=_enqueue_db_batch,
        )
      else:
        active_pool = _SingleProcessStreamingPool(
            engine=self,
            rt=rt,
            job_id=job_id,
            bucket=bucket,
            http_session=http_session,
            job_staging_dir=job_staging_dir,
            dl_workers=dl_workers,
            ul_workers=ul_workers,
            max_retries=max_retries,
            verify_ssl=verify_ssl,
            enqueue_db=_enqueue_db_update,
        )
      return active_pool

    try:
      # --------------------------------------------------------------
      # Step A: Drain any already-downloaded tasks from a prior pause/crash
      # --------------------------------------------------------------
      after_dl_id = 0
      missing_reset_batch: List[Dict[str, Any]] = []
      valid_staged_tasks: List[Dict[str, Any]] = []
      while not rt.stop_event.is_set():
        dl_page = self.db.get_tasks_page_after_id(
            job_id, ["downloaded"], after_id=after_dl_id, limit=5000
        )
        if not dl_page:
          break
        after_dl_id = int(dl_page[-1]["id"])
        for t in dl_page:
          lp = t.get("local_path")
          if lp and os.path.isfile(lp):
            valid_staged_tasks.append(t)
          else:
            missing_reset_batch.append({
                "task_id": t["id"],
                "status": "pending",
                "clear_local_path": True,
            })

      if missing_reset_batch:
        for i in range(0, len(missing_reset_batch), 2000):
          self.db.batch_update_tasks(missing_reset_batch[i : i + 2000])

      if valid_staged_tasks and not rt.stop_event.is_set():
        self.db.update_job_status(job_id, "running")
        with concurrent.futures.ThreadPoolExecutor(
            max_workers=min(ul_workers, len(valid_staged_tasks)),
            thread_name_prefix=f"resume-ul-{job_id}",
        ) as resume_ul_pool:
          futs = [
              resume_ul_pool.submit(
                  self._upload_verify_and_cleanup,
                  rt,
                  t,
                  bucket,
                  max_retries,
                  _enqueue_db_update,
              )
              for t in valid_staged_tasks
          ]
          for f in concurrent.futures.as_completed(futs):
            try:
              f.result()
            except Exception as exc:
              logger.warning("Resume upload error: %s", exc)

      # --------------------------------------------------------------
      # Step B: Stream pre-existing pending tasks (bypass_parsing or resume)
      # --------------------------------------------------------------
      pending_manifests_count = self.db.count_pending_manifests(job_id)
      after_pending_id = 0
      while not rt.stop_event.is_set():
        page = self.db.get_tasks_page_after_id(
            job_id, ["pending"], after_id=after_pending_id, limit=50000
        )
        if not page:
          break
        after_pending_id = int(page[-1]["id"])
        if active_pool is None:
          self.db.update_job_status(job_id, "running")
        page_tuples = [
            (
                int(t["id"]),
                t["url"],
                t["gcs_object_path"],
                int(t.get("manifest_id") or 0),
            )
            for t in page
        ]
        remaining = self._filter_existing_wave(
            gcs_client=gcs_client,
            bucket_name=bucket_name,
            gcs_prefix=gcs_prefix,
            skip_existing=skip_existing,
            tasks=page_tuples,
            rt=rt,
            enqueue_db_batch=_enqueue_db_batch,
        )
        if remaining and not rt.stop_event.is_set():
          if len(remaining) > 1:
            random.Random(f"{job_id}-p-{after_pending_id}").shuffle(remaining)
          _wait_in_flight_below(self.MAX_IN_FLIGHT_TASKS)
          if rt.stop_event.is_set():
            break
          pool = _ensure_worker_pool(len(remaining), pending_manifests_count)
          _add_in_flight(len(remaining))
          pool.submit_tasks(remaining)

      # --------------------------------------------------------------
      # Step C: Pipelined Manifest Wave Parsing -> Per-Prefix Skip -> Streaming Transfer
      # --------------------------------------------------------------
      if pending_manifests_count > 0 and not rt.stop_event.is_set():
        if active_pool is None:
          self.db.update_job_status(job_id, "parsing")
        parse_workers = min(
            64, max(16, dl_workers // 2), max(1, pending_manifests_count)
        )
        parse_http_session = requests.Session()
        parse_adapter = OptimizedHTTPAdapter(
            pool_connections=max(64, parse_workers + 16),
            pool_maxsize=max(64, parse_workers + 16),
        )
        parse_http_session.mount("http://", parse_adapter)
        parse_http_session.mount("https://", parse_adapter)
        parse_http_session.headers.update({
            "User-Agent": "DASH-VOD-GCS-Transfer/1.0",
            "Accept-Encoding": "identity",
        })

        last_manifest_id = 0
        wave_size = self.MANIFEST_WAVE_MIN
        wave_idx = 0
        running_status_set = active_pool is not None

        with concurrent.futures.ThreadPoolExecutor(
            max_workers=parse_workers, thread_name_prefix="mpd-parse"
        ) as parse_pool:

          def _submit_wave(
              batch: List[Dict[str, Any]],
          ) -> Dict[concurrent.futures.Future, Dict[str, Any]]:
            return {
                parse_pool.submit(
                    fetch_and_parse_mpd,
                    m["url"],
                    parse_http_session,
                    verify_ssl,
                    30,
                ): m
                for m in batch
            }

          cur_batch = self.db.get_pending_manifests_batch(
              job_id, limit=wave_size, after_id=last_manifest_id
          )
          cur_futs = _submit_wave(cur_batch) if cur_batch else None
          if cur_batch:
            last_manifest_id = int(cur_batch[-1]["id"])

          while cur_futs is not None and not rt.stop_event.is_set():
            parsed_results: List[
                Tuple[int, List[Tuple[str, str]], Optional[List[str]]]
            ] = []
            failed_results: List[Tuple[int, str]] = []
            raw_seg_count = 0

            for fut in concurrent.futures.as_completed(cur_futs):
              if rt.stop_event.is_set():
                for pending_fut in cur_futs:
                  pending_fut.cancel()
                break
              m = cur_futs[fut]
              try:
                res = fut.result()
                if res.error:
                  failed_results.append((int(m["id"]), res.error))
                else:
                  task_pairs = urls_to_gcs_object_paths(res.urls, gcs_prefix)
                  raw_seg_count += len(task_pairs)
                  parsed_results.append(
                      (int(m["id"]), task_pairs, res.warnings)
                  )
              except Exception as exc:
                failed_results.append((int(m["id"]), str(exc)))

            if rt.stop_event.is_set():
              break

            # Adaptive next wave size based on segments/MPD observed in this wave
            avg_segs = max(1.0, raw_seg_count / max(1, len(cur_batch)))
            wave_size = max(
                16,
                min(
                    self.MANIFEST_WAVE_MAX,
                    int(self.TARGET_WAVE_TASKS / avg_segs),
                ),
            )

            # Prefetch Wave K+1 HTTP fetches while Wave K commits & transfers
            next_batch = self.db.get_pending_manifests_batch(
                job_id, limit=wave_size, after_id=last_manifest_id
            )
            if next_batch:
              last_manifest_id = int(next_batch[-1]["id"])
              next_futs = _submit_wave(next_batch)
            else:
              next_futs = None

            # Backpressure before writing next wave's tasks into SQLite
            _wait_in_flight_below(self.MAX_IN_FLIGHT_TASKS)
            if rt.stop_event.is_set():
              if next_futs:
                for pf in next_futs:
                  pf.cancel()
              break

            if failed_results:
              self.db.mark_manifests_failed_batch(job_id, failed_results)
            wave_tasks = (
                self.db.mark_manifests_parsed_batch(
                    job_id, parsed_results, max_retries
                )
                if parsed_results
                else []
            )

            if wave_tasks:
              remaining = self._filter_existing_wave(
                  gcs_client=gcs_client,
                  bucket_name=bucket_name,
                  gcs_prefix=gcs_prefix,
                  skip_existing=skip_existing,
                  tasks=wave_tasks,
                  rt=rt,
                  enqueue_db_batch=_enqueue_db_batch,
              )
              if remaining and not rt.stop_event.is_set():
                if not running_status_set:
                  self.db.update_job_status(job_id, "running")
                  running_status_set = True
                if len(remaining) > 1:
                  random.Random(f"{job_id}-w-{wave_idx}").shuffle(remaining)
                pool = _ensure_worker_pool(
                    len(remaining), pending_manifests_count
                )
                _add_in_flight(len(remaining))
                pool.submit_tasks(remaining)

            cur_batch = next_batch
            cur_futs = next_futs
            wave_idx += 1

      # --------------------------------------------------------------
      # Step D: Drain persistent worker pool & flush DB updates
      # --------------------------------------------------------------
      crashed_workers = 0
      if active_pool is not None:
        active_pool.close()
        crashed_workers = int(getattr(active_pool, "crashed_workers", 0))
        active_pool = None

      # Flush all pending batched SQLite updates before finalizing job counts
      db_update_queue.put(None)
      while db_writer_thread.is_alive():
        db_writer_thread.join(timeout=5.0)
        if db_writer_thread.is_alive():
          logger.info(
              "Job %s: draining remaining %d DB update batch(es) before finalization",
              job_id,
              db_update_queue.qsize(),
          )

      # Finalize job status with one authoritative count recomputation
      counts = self.db.recompute_job_counts(job_id)
      total_files = int(counts.get("total_files", 0))
      verified_files = int(counts.get("verified_files", 0))
      skipped_files = int(counts.get("skipped_files", 0))
      failed_files = int(counts.get("failed_files", 0))
      total_manifests = int(counts.get("total_manifests", 0))
      parsed_manifests = int(counts.get("parsed_manifests", 0))
      failed_manifests = int(counts.get("failed_manifests", 0))
      done_files = verified_files + skipped_files
      incomplete_files = max(0, total_files - done_files - failed_files)
      unparsed_manifests = max(0, total_manifests - parsed_manifests - failed_manifests)

      self.db.record_metric(
          job_id,
          rt.dl_meter.bytes_per_sec(),
          rt.ul_meter.bytes_per_sec(),
          done_files,
          total_files,
      )

      if rt.stop_event.is_set():
        self._finalize_stopped(rt)
      else:
        is_fully_complete = (
            failed_files == 0
            and failed_manifests == 0
            and incomplete_files == 0
            and unparsed_manifests == 0
            and crashed_workers == 0
            and not db_writer_errors
        )
        if is_fully_complete:
          self.db.update_job_status(job_id, "completed", finished=True)
          self._cleanup_job_staging(job_id)
        else:
          err_parts: List[str] = []
          if failed_files:
            err_parts.append(f"{failed_files} failed file(s)")
          if incomplete_files:
            err_parts.append(f"{incomplete_files} incomplete/missing file(s)")
          if failed_manifests:
            err_parts.append(f"{failed_manifests} failed manifest(s)")
          if unparsed_manifests:
            err_parts.append(f"{unparsed_manifests} unparsed manifest(s)")
          if crashed_workers:
            err_parts.append(f"{crashed_workers} worker process crash(es)")
          if db_writer_errors:
            err_parts.append(f"DB writer error: {db_writer_errors[0]}")
          self.db.update_job_status(
              job_id,
              "completed_with_errors",
              error_message="; ".join(err_parts) or "Job finished incomplete.",
              finished=True,
          )
          # Clean up any leftover empty staging directory
          if os.path.isdir(job_staging_dir) and not os.listdir(job_staging_dir):
            shutil.rmtree(job_staging_dir, ignore_errors=True)

        # Compact completed task rows for large jobs so subsequent jobs stay fast
        if total_files > self.POST_JOB_PRUNE_THRESHOLD:
          try:
            self.db.prune_all_completed_tasks(job_id)
          except Exception as exc:
            logger.warning("Job %s: post-job prune failed: %s", job_id, exc)
    finally:
      if active_pool is not None:
        try:
          active_pool.close()
        except Exception:
          pass
      if db_writer_thread.is_alive():
        db_update_queue.put(None)
        while db_writer_thread.is_alive():
          db_writer_thread.join(timeout=5.0)
      metrics_stop.set()
      metrics_thread.join(timeout=3)
      if parse_http_session is not None:
        parse_http_session.close()
      http_session.close()

  def _filter_existing_wave(
      self,
      *,
      gcs_client: Any,
      bucket_name: str,
      gcs_prefix: str,
      skip_existing: bool,
      tasks: List[Tuple[int, str, str, int]],
      rt: _ActiveJobRuntime,
      enqueue_db_batch: Callable[[List[Dict[str, Any]]], None],
  ) -> List[Tuple[int, str, str, int]]:
    """Filter already-present GCS objects using tight per-manifest directory prefixes."""
    if not skip_existing or not tasks or not hasattr(gcs_client, "list_blobs"):
      return tasks

    # Group paths by manifest_id so each manifest produces a tight directory prefix
    by_manifest: Dict[int, List[str]] = {}
    ungrouped_paths: List[str] = []
    for _, _, gcs_path, mid in tasks:
      if mid > 0:
        by_manifest.setdefault(mid, []).append(gcs_path)
      else:
        ungrouped_paths.append(gcs_path)

    raw_prefixes: set = set()
    for paths in by_manifest.values():
      common = os.path.commonprefix(paths)
      if "/" in common:
        pfx = common[: common.rfind("/") + 1]
      else:
        pfx = ""
      if pfx:
        raw_prefixes.add(pfx)
      else:
        for p in paths:
          raw_prefixes.add(p.rsplit("/", 1)[0] + "/" if "/" in p else "")

    for p in ungrouped_paths:
      raw_prefixes.add(p.rsplit("/", 1)[0] + "/" if "/" in p else "")

    # Deduplicate overlapping prefixes (remove children covered by an ancestor prefix)
    sorted_prefixes = sorted(raw_prefixes)
    deduped_prefixes: List[str] = []
    for pfx in sorted_prefixes:
      if pfx == "":
        deduped_prefixes = [""]
        break
      if not deduped_prefixes or not pfx.startswith(deduped_prefixes[-1]):
        deduped_prefixes.append(pfx)

    existing_objects: Dict[str, Tuple[int, Optional[str]]] = {}
    max_cap = 500_000
    try:
      if (
          deduped_prefixes
          and "" not in deduped_prefixes
          and len(deduped_prefixes) <= max(256, len(tasks) // 4)
      ):
        list_lock = threading.Lock()

        def _list_one(pfx: str) -> None:
          if rt.stop_event.is_set():
            return
          blobs_iter = gcs_client.list_blobs(
              bucket_name,
              prefix=pfx,
              fields="items(name,size,crc32c),nextPageToken",
          )
          local_hits: List[Tuple[str, int, Optional[str]]] = []
          for b in blobs_iter:
            if rt.stop_event.is_set():
              break
            if b.name and (b.size or 0) > 0:
              local_hits.append((b.name, int(b.size or 0), b.crc32c))
          if local_hits:
            with list_lock:
              for name, sz, crc in local_hits:
                if len(existing_objects) >= max_cap:
                  break
                existing_objects[name] = (sz, crc)

        with concurrent.futures.ThreadPoolExecutor(
            max_workers=min(32, len(deduped_prefixes)),
            thread_name_prefix=f"gcs-list-{rt.job_id}",
        ) as list_pool:
          futs = [list_pool.submit(_list_one, pfx) for pfx in deduped_prefixes]
          for f in concurrent.futures.as_completed(futs):
            f.result()
      else:
        clean_prefix = gcs_prefix.strip().strip("/")
        list_prefix = f"{clean_prefix}/" if clean_prefix else None
        blobs_iter = gcs_client.list_blobs(
            bucket_name,
            prefix=list_prefix,
            fields="items(name,size,crc32c),nextPageToken",
        )
        for b in blobs_iter:
          if rt.stop_event.is_set():
            break
          if b.name and (b.size or 0) > 0:
            existing_objects[b.name] = (int(b.size or 0), b.crc32c)
            if len(existing_objects) >= max_cap:
              logger.warning(
                  "Job %s: bounded skip-existing index reached %d entries",
                  rt.job_id,
                  max_cap,
              )
              break
    except Exception as exc:
      logger.warning(
          "Job %s: wave GCS listing failed (%s); continuing without skip-existing",
          rt.job_id,
          exc,
      )
      return tasks

    if not existing_objects:
      return tasks

    remaining: List[Tuple[int, str, str, int]] = []
    skip_batch: List[Dict[str, Any]] = []
    for item in tasks:
      tid, _, gcs_path, _ = item
      hit = existing_objects.get(gcs_path)
      if hit is not None:
        skip_batch.append({
            "task_id": tid,
            "status": "skipped",
            "size_bytes": hit[0],
            "crc32c_b64": hit[1],
            "clear_error": True,
            "clear_local_path": True,
        })
        if len(skip_batch) >= 2000:
          enqueue_db_batch(skip_batch)
          skip_batch = []
      else:
        remaining.append(item)

    if skip_batch:
      enqueue_db_batch(skip_batch)
    return remaining

  def _finalize_stopped(self, rt: _ActiveJobRuntime) -> None:
    job_id = rt.job_id
    if rt.stop_reason == "cancelled":
      self.db.update_job_status(job_id, "cancelled", finished=True)
      self._cleanup_job_staging(job_id)
    else:
      self.db.update_job_status(job_id, "paused")

  # ------------------------------------------------------------------
  # Individual file download (with Content-Length check + CRC32C + retry)
  # ------------------------------------------------------------------
  def _download_task(
      self,
      rt: _ActiveJobRuntime,
      task: Dict[str, Any],
      session: requests.Session,
      job_staging_dir: str,
      max_retries: int,
      verify_ssl: bool,
      enqueue_db: Callable[[Dict[str, Any]], None],
  ) -> Optional[Dict[str, Any]]:
    task_id = task["id"]
    url = task["url"]

    final_path = os.path.join(job_staging_dir, f"{task_id}.staged")
    part_path = f"{final_path}.part"
    last_err = ""
    attempts_used = 0

    for attempt in range(1, max_retries + 1):
      if rt.stop_event.is_set():
        self._safe_remove(part_path)
        return None
      attempts_used = attempt

      try:
        with session.get(
            url, stream=True, verify=verify_ssl, timeout=(15, 60)
        ) as resp:
          resp.raise_for_status()
          expected_len_hdr = resp.headers.get("Content-Length")
          expected_len = (
              int(expected_len_hdr)
              if expected_len_hdr and expected_len_hdr.isdigit()
              else None
          )

          crc = google_crc32c.Checksum()
          written = 0

          with open(part_path, "wb") as f:
            for chunk in resp.iter_content(chunk_size=CHUNK_SIZE):
              if rt.stop_event.is_set():
                raise InterruptedError("Job stopped during download")
              if not chunk:
                continue
              f.write(chunk)
              n = len(chunk)
              written += n
              crc.update(chunk)
              rt.dl_meter.add(n)

          if expected_len is not None and written != expected_len:
            raise IOError(
                f"Incomplete download: expected {expected_len} bytes, got {written}"
            )
          if written == 0:
            raise IOError("Downloaded 0 bytes from origin")

        os.replace(part_path, final_path)
        crc_b64 = base64.b64encode(crc.digest()).decode("ascii")
        updated = dict(task)
        updated["size_bytes"] = written
        updated["crc32c_b64"] = crc_b64
        updated["md5_b64"] = None
        updated["local_path"] = final_path
        return updated

      except InterruptedError:
        self._safe_remove(part_path)
        return None
      except Exception as exc:
        self._safe_remove(part_path)
        perm_code = _non_retryable_http_status(exc)
        if perm_code is not None:
          last_err = (
              f"Download attempt {attempt}/{max_retries} failed"
              f" (permanent HTTP {perm_code}, not retried): {exc}"
          )
          logger.warning("Task %s (%s): %s", task_id, url, last_err)
          break
        last_err = f"Download attempt {attempt}/{max_retries} failed: {exc}"
        logger.warning("Task %s (%s): %s", task_id, url, last_err)
        if attempt < max_retries:
          backoff = min(20.0, (2 ** (attempt - 1)) * 0.5 + random.uniform(0, 0.4))
          if rt.stop_event.wait(backoff):
            return None

    enqueue_db({
        "task_id": task_id,
        "status": "failed",
        "attempts": attempts_used or max_retries,
        "last_error": last_err,
        "clear_local_path": True,
    })
    return None

  # ------------------------------------------------------------------
  # Individual file upload -> CRC32C & size verification -> local delete
  # ------------------------------------------------------------------
  def _upload_verify_and_cleanup(
      self,
      rt: _ActiveJobRuntime,
      task: Dict[str, Any],
      bucket: Any,
      max_retries: int,
      enqueue_db: Callable[[Dict[str, Any]], None],
  ) -> None:
    task_id = task["id"]
    local_path = task.get("local_path")
    gcs_path = task["gcs_object_path"]
    expected_size = int(task.get("size_bytes") or 0)
    expected_crc = task.get("crc32c_b64")
    md5_b64 = task.get("md5_b64")

    if not local_path or not os.path.isfile(local_path):
      enqueue_db({
          "task_id": task_id,
          "status": "failed",
          "last_error": "Staged local file missing before upload",
          "clear_local_path": True,
      })
      return

    # Recompute checksums if resuming a previously staged file without them
    if not expected_crc or expected_size <= 0:
      expected_size, expected_crc, md5_b64 = compute_file_checksums(local_path)

    content_type = guess_content_type(task["url"])
    last_err = ""

    for attempt in range(1, max_retries + 1):
      if rt.stop_event.is_set():
        # Persist staged path so resume uploads without re-downloading
        enqueue_db({
            "task_id": task_id,
            "status": "downloaded",
            "size_bytes": expected_size,
            "crc32c_b64": expected_crc,
            "md5_b64": md5_b64,
            "local_path": local_path,
        })
        return

      try:
        blob = bucket.blob(gcs_path)
        blob.upload_from_filename(
            local_path,
            content_type=content_type,
            checksum="crc32c",
            timeout=300,
        )

        # Verify uploaded object size & CRC32C directly against GCS metadata
        if blob.size is None or blob.crc32c is None:
          blob.reload()
        remote_size = int(blob.size or 0)
        remote_crc = blob.crc32c
        if remote_size != expected_size:
          raise IOError(
              f"GCS size mismatch for {gcs_path}: local={expected_size},"
              f" remote={remote_size}"
          )
        if expected_crc and remote_crc and remote_crc != expected_crc:
          raise IOError(
              f"GCS CRC32C mismatch for {gcs_path}: local={expected_crc},"
              f" remote={remote_crc}"
          )

        # Upload & verification succeeded! Record speed and delete local file immediately.
        rt.ul_meter.add(expected_size)
        self._safe_remove(local_path)
        enqueue_db({
            "task_id": task_id,
            "status": "verified",
            "attempts": attempt,
            "size_bytes": expected_size,
            "crc32c_b64": expected_crc,
            "md5_b64": md5_b64,
            "clear_local_path": True,
            "clear_error": True,
        })
        return

      except Exception as exc:
        last_err = f"Upload attempt {attempt}/{max_retries} failed: {exc}"
        logger.warning("Task %s (%s): %s", task_id, gcs_path, last_err)
        if attempt < max_retries:
          backoff = min(20.0, (2 ** (attempt - 1)) * 0.5 + random.uniform(0, 0.4))
          if rt.stop_event.wait(backoff):
            enqueue_db({
                "task_id": task_id,
                "status": "downloaded",
                "size_bytes": expected_size,
                "crc32c_b64": expected_crc,
                "md5_b64": md5_b64,
                "local_path": local_path,
            })
            return

    # Exhausted retries: remove staged file so disk never fills up; retry will re-download cleanly
    self._safe_remove(local_path)
    enqueue_db({
        "task_id": task_id,
        "status": "failed",
        "attempts": max_retries,
        "last_error": last_err,
        "clear_local_path": True,
    })

  @staticmethod
  def _safe_remove(path: Optional[str]) -> None:
    if path:
      try:
        os.remove(path)
      except OSError:
        pass


class _SingleProcessStreamingPool:
  """Persistent single-process download/upload thread pools accepting streamed waves."""

  def __init__(
      self,
      *,
      engine: TransferEngine,
      rt: _ActiveJobRuntime,
      job_id: str,
      bucket: Any,
      http_session: requests.Session,
      job_staging_dir: str,
      dl_workers: int,
      ul_workers: int,
      max_retries: int,
      verify_ssl: bool,
      enqueue_db: Callable[[Dict[str, Any]], None],
  ) -> None:
    self._engine = engine
    self._rt = rt
    self._closed = False
    rt.worker_processes = 1

    self._dl_queue: queue.Queue[Optional[Dict[str, Any]]] = queue.Queue(
        maxsize=max(dl_workers * 4, 256)
    )
    self._upload_queue: queue.Queue[Optional[Dict[str, Any]]] = queue.Queue(
        maxsize=max(ul_workers * 4, 128)
    )

    def _enqueue_for_upload(item: Dict[str, Any]) -> None:
      while not rt.stop_event.is_set():
        try:
          self._upload_queue.put(item, timeout=0.5)
          with rt.lock:
            rt.staged_files += 1
          return
        except queue.Full:
          continue

    def _upload_worker() -> None:
      while True:
        try:
          task = self._upload_queue.get(timeout=0.5)
        except queue.Empty:
          if rt.stop_event.is_set():
            return
          continue
        if task is None:
          self._upload_queue.task_done()
          return
        try:
          with rt.lock:
            rt.staged_files = max(0, rt.staged_files - 1)
            rt.active_uploads += 1
          engine._upload_verify_and_cleanup(
              rt, task, bucket, max_retries, enqueue_db
          )
        finally:
          with rt.lock:
            rt.active_uploads = max(0, rt.active_uploads - 1)
          self._upload_queue.task_done()

    def _download_worker() -> None:
      while True:
        try:
          task = self._dl_queue.get(timeout=0.5)
        except queue.Empty:
          if rt.stop_event.is_set():
            return
          continue
        if task is None:
          self._dl_queue.task_done()
          return
        try:
          if not rt.stop_event.is_set():
            with rt.lock:
              rt.active_downloads += 1
            try:
              staged_task = engine._download_task(
                  rt,
                  task,
                  http_session,
                  job_staging_dir,
                  max_retries,
                  verify_ssl,
                  enqueue_db,
              )
              if staged_task is not None and not rt.stop_event.is_set():
                _enqueue_for_upload(staged_task)
            finally:
              with rt.lock:
                rt.active_downloads = max(0, rt.active_downloads - 1)
        finally:
          self._dl_queue.task_done()

    self._upload_threads: List[threading.Thread] = []
    for i in range(ul_workers):
      ut = threading.Thread(
          target=_upload_worker, name=f"gcs-ul-{job_id}-{i}", daemon=True
      )
      ut.start()
      self._upload_threads.append(ut)

    self._dl_threads: List[threading.Thread] = []
    for i in range(dl_workers):
      dt = threading.Thread(
          target=_download_worker, name=f"dl-{job_id}-{i}", daemon=True
      )
      dt.start()
      self._dl_threads.append(dt)

  def submit_tasks(self, tasks: List[Tuple[int, str, str, int]]) -> None:
    for tid, url, gcs_path, _ in tasks:
      if self._rt.stop_event.is_set():
        return
      item = {"id": tid, "url": url, "gcs_object_path": gcs_path}
      while not self._rt.stop_event.is_set():
        try:
          self._dl_queue.put(item, timeout=0.5)
          break
        except queue.Full:
          continue

  def close(self) -> None:
    if self._closed:
      return
    self._closed = True
    if self._rt.stop_event.is_set():
      while True:
        try:
          self._dl_queue.get_nowait()
          self._dl_queue.task_done()
        except queue.Empty:
          break
    for _ in self._dl_threads:
      while True:
        try:
          self._dl_queue.put(None, timeout=0.5)
          break
        except queue.Full:
          if not any(dt.is_alive() for dt in self._dl_threads):
            break
    for dt in self._dl_threads:
      dt.join()
    for _ in self._upload_threads:
      while True:
        try:
          self._upload_queue.put(None, timeout=0.5)
          break
        except queue.Full:
          if not any(ut.is_alive() for ut in self._upload_threads):
            break
    for ut in self._upload_threads:
      ut.join()
    with self._rt.lock:
      self._rt.active_downloads = 0
      self._rt.active_uploads = 0
      self._rt.staged_files = 0


class _MultiProcessStreamingPool:
  """Persistent multi-process worker pool fed via bounded batched IPC queues."""

  def __init__(
      self,
      *,
      rt: _ActiveJobRuntime,
      cpu_monitor: HostCPUMonitor,
      job_id: str,
      bucket_name: str,
      auth_mode: str,
      job_staging_dir: str,
      worker_procs: int,
      dl_workers: int,
      ul_workers: int,
      max_retries: int,
      verify_ssl: bool,
      ipc_batch_size: int,
      enqueue_db_batch: Callable[[List[Dict[str, Any]]], None],
  ) -> None:
    self._rt = rt
    self._ipc_batch_size = max(1, ipc_batch_size)
    self._closed = False
    self.crashed_workers = 0

    ctx = multiprocessing.get_context("spawn")
    self._mp_stop = ctx.Event()
    self._throttle_val = ctx.Value("d", 0.0)
    self._mp_task_queue = ctx.Queue(maxsize=max(worker_procs * 16, 64))
    self._event_q = ctx.Queue(maxsize=4000)

    rt.mp_stop_event = self._mp_stop
    rt.worker_processes = worker_procs
    if rt.stop_event.is_set():
      self._mp_stop.set()

    dl_per_proc = max(1, math.ceil(dl_workers / worker_procs))
    ul_per_proc = max(1, math.ceil(ul_workers / worker_procs))

    self._procs: List[Any] = []
    for i in range(worker_procs):
      p = ctx.Process(
          target=run_worker_shard,
          args=(
              i,
              job_id,
              bucket_name,
              auth_mode,
              job_staging_dir,
              self._mp_task_queue,
              dl_per_proc,
              ul_per_proc,
              max_retries,
              verify_ssl,
              self._mp_stop,
              self._throttle_val,
              self._event_q,
          ),
          daemon=True,
      )
      p.start()
      self._procs.append(p)

    def _coord_loop() -> None:
      per_worker_active: Dict[int, Tuple[int, int, int]] = {}
      finished_workers = 0
      expected_workers = len(self._procs)
      last_cpu_check = time.monotonic()

      try:
        while finished_workers < expected_workers:
          if rt.stop_event.is_set() and not self._mp_stop.is_set():
            self._mp_stop.set()

          now = time.monotonic()
          if now - last_cpu_check >= 1.0:
            last_cpu_check = now
            cpu_pct = cpu_monitor.sample()
            limit = rt.cpu_limit_pct
            cur_delay = float(self._throttle_val.value)
            if limit < 100 and cpu_pct > limit:
              new_delay = min(0.8, cur_delay + 0.04)
            elif cpu_pct < max(10, limit - 8):
              new_delay = max(0.0, cur_delay - 0.04)
            else:
              new_delay = cur_delay
            self._throttle_val.value = new_delay
            rt.throttle_delay_sec = new_delay

          try:
            evt = self._event_q.get(timeout=0.2)
          except queue.Empty:
            if not any(p.is_alive() for p in self._procs) and self._event_q.empty():
              break
            continue

          kind = evt[0]
          if kind == "task_updates_batch":
            enqueue_db_batch(evt[1])
          elif kind == "task_update":
            enqueue_db_batch([evt[1]])
          elif kind == "stats":
            _, widx, dl_b, ul_b, a_dl, a_ul, stg = evt
            if dl_b:
              rt.dl_meter.add(dl_b)
            if ul_b:
              rt.ul_meter.add(ul_b)
            per_worker_active[widx] = (a_dl, a_ul, stg)
            with rt.lock:
              rt.active_downloads = sum(v[0] for v in per_worker_active.values())
              rt.active_uploads = sum(v[1] for v in per_worker_active.values())
              rt.staged_files = sum(v[2] for v in per_worker_active.values())
          elif kind == "worker_done":
            finished_workers += 1
          elif kind == "worker_error":
            logger.error("Worker %s error: %s", evt[1], evt[2])
            finished_workers += 1
      finally:
        while True:
          try:
            evt = self._event_q.get_nowait()
            if evt[0] == "task_updates_batch":
              enqueue_db_batch(evt[1])
            elif evt[0] == "task_update":
              enqueue_db_batch([evt[1]])
          except queue.Empty:
            break

    self._coord_thread = threading.Thread(
        target=_coord_loop, name=f"mp-coord-{job_id}", daemon=True
    )
    self._coord_thread.start()

  def submit_tasks(self, tasks: List[Tuple[int, str, str, int]]) -> None:
    step = self._ipc_batch_size
    for i in range(0, len(tasks), step):
      if self._rt.stop_event.is_set():
        return
      batch = [(tid, url, gcs_path) for tid, url, gcs_path, _ in tasks[i : i + step]]
      while not self._rt.stop_event.is_set():
        try:
          self._mp_task_queue.put(batch, timeout=0.5)
          break
        except queue.Full:
          if not any(p.is_alive() for p in self._procs):
            return
          continue

  def close(self) -> None:
    if self._closed:
      return
    self._closed = True
    if self._rt.stop_event.is_set():
      self._mp_stop.set()
    else:
      for _ in self._procs:
        while not self._rt.stop_event.is_set():
          try:
            self._mp_task_queue.put(None, timeout=0.5)
            break
          except queue.Full:
            if not any(p.is_alive() for p in self._procs):
              break
      if self._rt.stop_event.is_set():
        self._mp_stop.set()

    for p in self._procs:
      if self._rt.stop_event.is_set():
        p.join(timeout=15)
        if p.is_alive():
          p.terminate()
          p.join(timeout=5)
      else:
        p.join()
      if p.exitcode not in (0, None) and not self._rt.stop_event.is_set():
        self.crashed_workers += 1
        logger.error("Worker process %s exited unexpectedly with code %s", p.pid, p.exitcode)

    self._coord_thread.join()
    try:
      self._mp_task_queue.close()
      self._mp_task_queue.cancel_join_thread()
      self._event_q.close()
      self._event_q.cancel_join_thread()
    except Exception:
      pass
    self._rt.mp_stop_event = None
    self._rt.throttle_delay_sec = 0.0
    with self._rt.lock:
      self._rt.active_downloads = 0
      self._rt.active_uploads = 0
      self._rt.staged_files = 0
