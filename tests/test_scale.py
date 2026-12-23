"""Scale, streaming-wave, SQLite O(N), and multi-process IPC tests for send2gcs."""

from __future__ import annotations

import base64
import csv
import http.server
import io
import multiprocessing
import os
import queue
import socketserver
import sqlite3
import threading
import time
from types import SimpleNamespace
from typing import Any, Dict, List, Optional

import google_crc32c
from fastapi.testclient import TestClient

from app import create_app
from dash_parser import (
    expand,
    parse_input_url_list,
    parse_mpd_xml,
    url_to_gcs_object_path,
    urls_to_gcs_object_paths,
)
from database import StateDB
from tests.test_app import FakeBucket, FakeGCSClient
from transfer_engine import TransferEngine
import worker_proc


class ListableFakeBucket(FakeBucket):
  """FakeBucket supporting prefix-filtered blob listing."""

  def __init__(self, name: str):
    super().__init__(name)
    self.list_calls: List[Optional[str]] = []


class ListableFakeGCSClient(FakeGCSClient):
  """FakeGCSClient implementing list_blobs(bucket, prefix=..., fields=...)."""

  def bucket(self, name: str) -> ListableFakeBucket:
    if name not in self.buckets:
      self.buckets[name] = ListableFakeBucket(name)
    return self.buckets[name]  # type: ignore[return-value]

  def list_blobs(self, bucket_name: str, prefix: Optional[str] = None, fields: Optional[str] = None):
    b = self.bucket(bucket_name)
    with b._lock:
      b.list_calls.append(prefix)
      items = list(b.objects.items())
    out = []
    for name, obj in items:
      if prefix and not name.startswith(prefix):
        continue
      out.append(SimpleNamespace(name=name, size=obj["size"], crc32c=obj["crc32c"]))
    return iter(out)


def _spawned_worker_entry(
    worker_idx: int,
    job_id: str,
    bucket_name: str,
    auth_mode: str,
    staging_dir: str,
    task_q: Any,
    dl_threads: int,
    ul_threads: int,
    max_retries: int,
    verify_ssl: bool,
    stop_ev: Any,
    throttle_v: Any,
    evt_q: Any,
) -> None:
  """Top-level spawn target wrapping run_worker_shard with an in-process FakeGCSClient."""
  import auth_manager

  fake_gcs = FakeGCSClient()
  auth_manager.AuthManager.build_storage_client = (  # type: ignore[method-assign]
      lambda self, mode, pool_maxsize=64: fake_gcs
  )
  worker_proc.run_worker_shard(
      worker_idx,
      job_id,
      bucket_name,
      auth_mode,
      staging_dir,
      task_q,
      dl_threads,
      ul_threads,
      max_retries,
      verify_ssl,
      stop_ev,
      throttle_v,
      evt_q,
  )


# ------------------------------------------------------------------
# 1. Fast Parser Equivalence & Throughput Benchmark
# ------------------------------------------------------------------
def test_fast_parser_equivalence_and_speed():
  mpd_timeline = b"""<?xml version="1.0" encoding="utf-8"?>
  <MPD xmlns="urn:mpeg:dash:schema:mpd:2011" type="static" mediaPresentationDuration="PT20S">
    <Period>
      <AdaptationSet mimeType="video/mp4">
        <SegmentTemplate timescale="1000"
                         initialization="video/init-$$-$RepresentationID$.mp4"
                         media="video/seg-$RepresentationID$-$Bandwidth$-$Number%05d$-$Time%06d$.m4s"
                         startNumber="1">
          <SegmentTimeline>
            <S t="0" d="2000" r="4"/>
            <S d="2000" r="-1"/>
          </SegmentTimeline>
        </SegmentTemplate>
        <Representation id="v1" bandwidth="2500000"/>
      </AdaptationSet>
    </Period>
  </MPD>"""
  urls, warnings = parse_mpd_xml("https://cdn.example.com/vod/m1/manifest.mpd", mpd_timeline)
  assert not warnings
  assert urls[0] == "https://cdn.example.com/vod/m1/manifest.mpd"
  assert urls[1] == "https://cdn.example.com/vod/m1/video/init-$-v1.mp4"
  assert urls[2] == "https://cdn.example.com/vod/m1/video/seg-v1-2500000-00001-000000.m4s"
  assert urls[-1] == "https://cdn.example.com/vod/m1/video/seg-v1-2500000-00010-018000.m4s"
  assert len(urls) == 12

  # Compare expand() vs compiled template output
  assert expand("seg-$Number%05d$-$Time%06d$.m4s", "v1", "100", 7, 12000) == "seg-00007-012000.m4s"

  # Compare urls_to_gcs_object_paths against url_to_gcs_object_path across edge cases
  edge_urls = [
      "https://cdn.example.com/vod/ep1/video/chunk-00001.m4s",
      "https://cdn.example.com/vod/ep1/video/chunk%20space.m4s?token=abc",
      "https://cdn.example.com/vod/../clean/seg.m4s",
      "https://cdn.example.com/",
      "https://cdn.example.com/trailing/",
      "http://origin.test/a/b/c.mpd#frag",
  ]
  fast_pairs = urls_to_gcs_object_paths(edge_urls, " /episodes2/ ")
  expected_pairs = [(u, url_to_gcs_object_path(u, " /episodes2/ ")) for u in edge_urls]
  assert fast_pairs == expected_pairs

  # Throughput test: 500 MPDs x 3,500 segments = 1.75M segment URLs
  large_mpd = b"""<?xml version="1.0" encoding="utf-8"?>
  <MPD xmlns="urn:mpeg:dash:schema:mpd:2011" type="static" mediaPresentationDuration="PT3500S">
    <Period>
      <AdaptationSet>
        <SegmentTemplate timescale="1000" duration="1000"
                         initialization="init.mp4" media="v/seg-$Number%05d$.m4s" startNumber="1"/>
        <Representation id="1" bandwidth="1000000"/>
      </AdaptationSet>
    </Period>
  </MPD>"""
  t0 = time.perf_counter()
  total_urls = 0
  for i in range(500):
    u_list, _ = parse_mpd_xml(f"https://cdn.example.com/vod/ep{i}/manifest.mpd", large_mpd)
    pairs = urls_to_gcs_object_paths(u_list, "episodes2")
    total_urls += len(pairs)
  elapsed = time.perf_counter() - t0
  assert total_urls == 500 * 3502
  assert elapsed < 15.0, f"Parser too slow: {elapsed:.2f}s for {total_urls} URLs"


# ------------------------------------------------------------------
# 2. CSV Input Parsing
# ------------------------------------------------------------------
def test_csv_input_url_list_parsing():
  csv_text = "\n".join([
      "TsvHttpData-1.0",
      "url,size,md5",
      '"https://cdn.example.com/vod/1/manifest.mpd",1234,abc==',
      "https://cdn.example.com/vod/2/manifest.mpd,5678,def==",
      "https://cdn.example.com/vod/3/seg-1.m4s,999",
      "https://cdn.example.com/vod/4/manifest.mpd\t111\tghi==",
      '"https://cdn.example.com/vod/2/manifest.mpd",5678',  # duplicate
      "# comment line",
  ])
  urls = parse_input_url_list(csv_text)
  assert urls == [
      "https://cdn.example.com/vod/1/manifest.mpd",
      "https://cdn.example.com/vod/2/manifest.mpd",
      "https://cdn.example.com/vod/3/seg-1.m4s",
      "https://cdn.example.com/vod/4/manifest.mpd",
  ]


# ------------------------------------------------------------------
# 3. O(N) SQLite Scaling, Incremental Counters & Atomic Wave Pruning
# ------------------------------------------------------------------
def test_sqlite_incremental_counters_and_pruning(tmp_path):
  db = StateDB(str(tmp_path / "scale.db"))
  manifest_urls = [f"https://cdn.example.com/ep{i}/manifest.mpd" for i in range(2000)]
  jid = db.create_job("scale-db-test", manifest_urls, "my-bucket", gcs_prefix="vod")
  manifests = db.get_pending_manifests(jid)
  assert len(manifests) == 2000

  # Insert 2000 manifests x 15 segments = 30,000 tasks in waves of 200
  wave_times: List[float] = []
  all_task_ids: List[int] = []
  for idx in range(0, 2000, 200):
    batch_m = manifests[idx : idx + 200]
    results = []
    for m in batch_m:
      segs = [
          (f"{m['url']}/seg-{k}.m4s", f"vod/ep{m['id']}/seg-{k}.m4s")
          for k in range(15)
      ]
      results.append((m["id"], segs, []))
    t0 = time.perf_counter()
    queued = db.mark_manifests_parsed_batch(jid, results, max_retries=3)
    wave_times.append(time.perf_counter() - t0)
    all_task_ids.extend(tid for tid, _, _, _ in queued)

  assert len(all_task_ids) == 30000
  # Check no super-linear explosion across waves
  assert wave_times[-1] < max(0.5, wave_times[0] * 4.0), f"Wave insert degraded: {wave_times}"

  job = db.get_job(jid)
  assert job["parsed_manifests"] == 2000
  assert job["total_files"] == 30000

  # Transition tasks (including same task transitioning twice in one batch)
  updates: List[Dict[str, Any]] = []
  # Tasks 0..11999: downloaded -> verified (same batch double transition!)
  for tid in all_task_ids[:12000]:
    updates.append({"task_id": tid, "status": "downloaded", "size_bytes": 1000})
    updates.append({
        "task_id": tid,
        "status": "verified",
        "attempts": 1,
        "size_bytes": 1000,
        "crc32c_b64": "AAAA",
        "clear_local_path": True,
        "clear_error": True,
    })
  # Tasks 12000..19999: skipped
  for tid in all_task_ids[12000:20000]:
    updates.append({
        "task_id": tid,
        "status": "skipped",
        "size_bytes": 500,
        "crc32c_b64": "BBBB",
        "clear_local_path": True,
        "clear_error": True,
    })
  # Tasks 20000..20049: failed
  for tid in all_task_ids[20000:20050]:
    updates.append({
        "task_id": tid,
        "status": "failed",
        "attempts": 3,
        "last_error": "HTTP 500",
        "clear_local_path": True,
    })

  db.batch_update_tasks(updates)
  inc_job = db.get_job(jid)
  assert inc_job["verified_files"] == 12000
  assert inc_job["skipped_files"] == 8000
  assert inc_job["failed_files"] == 50
  assert inc_job["downloaded_files"] == 12000
  assert inc_job["bytes_downloaded"] == 12000 * 1000
  assert inc_job["bytes_uploaded"] == 12000 * 1000

  # Prune 15,000 completed tasks and verify exact consistency
  pruned = db.prune_completed_tasks(jid, max_rows=15000)
  assert pruned == 15000

  recomputed = db.recompute_job_counts(jid)
  for field in (
      "total_manifests",
      "parsed_manifests",
      "total_files",
      "downloaded_files",
      "uploaded_files",
      "verified_files",
      "skipped_files",
      "failed_files",
      "bytes_downloaded",
      "bytes_uploaded",
  ):
    assert recomputed[field] == inc_job[field], f"Mismatch on {field}: {recomputed[field]} != {inc_job[field]}"

  # Failed tasks must still be queryable after pruning
  failed_rows, failed_total = db.list_tasks(jid, status="failed")
  assert failed_total == 50
  assert len(failed_rows) == 50


# ------------------------------------------------------------------
# 4. Multi-Wave E2E Streaming + Per-Prefix Skip + Pause/Resume + Pagination
# ------------------------------------------------------------------
def test_multi_wave_e2e_skip_existing_pause_resume_and_pagination(tmp_path):
  files: Dict[str, bytes] = {}
  mpd_urls_data: List[str] = []
  for ep in range(80):
    mpd_path = f"/vod/ep{ep:03d}/manifest.mpd"
    mpd_body = f"""<?xml version="1.0" encoding="utf-8"?>
    <MPD xmlns="urn:mpeg:dash:schema:mpd:2011" type="static" mediaPresentationDuration="PT4S">
      <Period>
        <AdaptationSet>
          <SegmentTemplate timescale="1000" duration="2000"
                           initialization="init.mp4" media="seg-$Number$.m4s" startNumber="1"/>
          <Representation id="1" bandwidth="500000"/>
        </AdaptationSet>
      </Period>
    </MPD>""".encode("utf-8")
    files[mpd_path] = mpd_body
    files[f"/vod/ep{ep:03d}/init.mp4"] = f"INIT_{ep}".encode() + os.urandom(64)
    files[f"/vod/ep{ep:03d}/seg-1.m4s"] = f"S1_{ep}".encode() + os.urandom(128)
    files[f"/vod/ep{ep:03d}/seg-2.m4s"] = f"S2_{ep}".encode() + os.urandom(128)

  class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
      data = files.get(self.path)
      if data is None:
        self.send_response(404)
        self.end_headers()
        return
      self.send_response(200)
      self.send_header("Content-Length", str(len(data)))
      self.end_headers()
      self.wfile.write(data)

    def log_message(self, format, *args):
      pass

  class ThreadedTCPServer(socketserver.ThreadingMixIn, socketserver.TCPServer):
    allow_reuse_address = True

  server = ThreadedTCPServer(("127.0.0.1", 0), Handler)
  port = server.server_address[1]
  srv_thread = threading.Thread(target=server.serve_forever, daemon=True)
  srv_thread.start()

  mpd_urls_data = [
      f"http://127.0.0.1:{port}/vod/ep{ep:03d}/manifest.mpd" for ep in range(80)
  ]

  fake_gcs = ListableFakeGCSClient()
  staging_dir = str(tmp_path / "staging")
  app = create_app(
      db_path=str(tmp_path / "state.db"),
      staging_dir=staging_dir,
      storage_client_factory=lambda _mode, _pool: fake_gcs,
  )

  orig_min = TransferEngine.MANIFEST_WAVE_MIN
  orig_max = TransferEngine.MANIFEST_WAVE_MAX
  TransferEngine.MANIFEST_WAVE_MIN = 16
  TransferEngine.MANIFEST_WAVE_MAX = 16
  try:
    with TestClient(app) as client:
      assert client.post(
          "/api/login", json={"username": "admin", "password": "password"}
      ).status_code == 200

      # Run 1: 80 MPDs across 5 waves of 16, test pause -> resume mid-flight
      r1 = client.post(
          "/api/jobs",
          data={
              "bucket_name": "vod-bucket",
              "gcs_prefix": "shows",
              "name": "Wave Test 1",
              "urls_text": "\n".join(mpd_urls_data),
              "download_workers": "8",
              "upload_workers": "8",
              "skip_existing": "false",
          },
      )
      assert r1.status_code == 200
      jid1 = r1.json()["job_id"]

      # Pause briefly and resume to exercise wave resume path
      time.sleep(0.15)
      assert client.post(f"/api/jobs/{jid1}/pause").status_code == 200
      time.sleep(0.2)
      assert client.post(f"/api/jobs/{jid1}/resume").status_code == 200

      deadline = time.time() + 30.0
      final1 = None
      while time.time() < deadline:
        detail = client.get(f"/api/jobs/{jid1}?manifest_limit=20&manifest_offset=0").json()
        final1 = detail["job"]
        if final1["status"] in ("completed", "completed_with_errors", "failed"):
          assert len(detail["manifests"]) == 20
          assert detail["manifests_total"] == 80
          break
        time.sleep(0.15)

      assert final1 is not None and final1["status"] == "completed", final1
      assert final1["total_manifests"] == 80
      assert final1["parsed_manifests"] == 80
      assert final1["total_files"] == 320
      assert final1["verified_files"] == 320
      assert len(fake_gcs.buckets["vod-bucket"].objects) == 320

      # Run 2: skip_existing=True -> verify per-prefix list_blobs skips all 320 files
      r2 = client.post(
          "/api/jobs",
          data={
              "bucket_name": "vod-bucket",
              "gcs_prefix": "shows",
              "name": "Wave Skip Test",
              "urls_text": "\n".join(mpd_urls_data),
              "download_workers": "8",
              "upload_workers": "8",
              "skip_existing": "true",
          },
      )
      assert r2.status_code == 200
      jid2 = r2.json()["job_id"]
      deadline = time.time() + 20.0
      final2 = None
      while time.time() < deadline:
        final2 = client.get(f"/api/jobs/{jid2}").json()["job"]
        if final2["status"] in ("completed", "completed_with_errors", "failed"):
          break
        time.sleep(0.15)

      assert final2 is not None and final2["status"] == "completed", final2
      assert final2["skipped_files"] == 320
      assert final2["verified_files"] == 0
      # Verify tight per-manifest prefixes were queried (shows/vod/epXXX/), not full bucket
      list_calls = fake_gcs.buckets["vod-bucket"].list_calls
      assert len(list_calls) == 80
      assert all(p is not None and p.startswith("shows/vod/ep") for p in list_calls)
  finally:
    TransferEngine.MANIFEST_WAVE_MIN = orig_min
    TransferEngine.MANIFEST_WAVE_MAX = orig_max
    server.shutdown()
    server.server_close()


# ------------------------------------------------------------------
# 5. Multi-Process Spawned Worker Streaming IPC Test
# ------------------------------------------------------------------
def test_multiprocess_worker_streaming_ipc(tmp_path):
  files = {f"/seg-{i}.m4s": f"DATA_{i}_".encode() + os.urandom(256) for i in range(12)}

  class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
      data = files.get(self.path)
      if data is None:
        self.send_response(404)
        self.end_headers()
        return
      self.send_response(200)
      self.send_header("Content-Length", str(len(data)))
      self.end_headers()
      self.wfile.write(data)

    def log_message(self, format, *args):
      pass

  class ThreadedTCPServer(socketserver.ThreadingMixIn, socketserver.TCPServer):
    allow_reuse_address = True

  server = ThreadedTCPServer(("127.0.0.1", 0), Handler)
  port = server.server_address[1]
  srv_thread = threading.Thread(target=server.serve_forever, daemon=True)
  srv_thread.start()

  ctx = multiprocessing.get_context("spawn")
  stop_ev = ctx.Event()
  throttle_v = ctx.Value("d", 0.0)
  task_q = ctx.Queue(maxsize=16)
  evt_q = ctx.Queue(maxsize=256)

  procs = [
      ctx.Process(
          target=_spawned_worker_entry,
          args=(
              widx,
              "mp-job",
              "mp-bucket",
              "vm_service_account",
              str(tmp_path),
              task_q,
              2,
              2,
              2,
              False,
              stop_ev,
              throttle_v,
              evt_q,
          ),
          daemon=True,
      )
      for widx in range(2)
  ]
  try:
    for p in procs:
      p.start()

    batch = [
        (i + 1, f"http://127.0.0.1:{port}/seg-{i}.m4s", f"vod/seg-{i}.m4s")
        for i in range(12)
    ]
    task_q.put(batch[:6])
    task_q.put(batch[6:])
    task_q.put(None)
    task_q.put(None)

    verified_ids = set()
    workers_done = 0
    deadline = time.time() + 20.0
    while workers_done < 2 and time.time() < deadline:
      try:
        evt = evt_q.get(timeout=0.2)
      except queue.Empty:
        continue
      if evt[0] == "task_updates_batch":
        for u in evt[1]:
          if u.get("status") == "verified":
            verified_ids.add(u["task_id"])
      elif evt[0] == "worker_done":
        workers_done += 1

    assert workers_done == 2
    assert verified_ids == set(range(1, 13))
    for p in procs:
      p.join(timeout=5)
      assert p.exitcode == 0
  finally:
    stop_ev.set()
    for p in procs:
      if p.is_alive():
        p.terminate()
    server.shutdown()
    server.server_close()


# ------------------------------------------------------------------
# Helper HTTP server for per-MPD / completion / compaction tests
# ------------------------------------------------------------------
def _start_fixture_server(files: Dict[str, bytes]):
  class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
      data = files.get(self.path)
      if data is None:
        self.send_response(404)
        self.end_headers()
        return
      self.send_response(200)
      self.send_header("Content-Length", str(len(data)))
      self.end_headers()
      self.wfile.write(data)

    def log_message(self, format, *args):
      pass

  class ThreadedTCPServer(socketserver.ThreadingMixIn, socketserver.TCPServer):
    allow_reuse_address = True

  server = ThreadedTCPServer(("127.0.0.1", 0), Handler)
  port = server.server_address[1]
  t = threading.Thread(target=server.serve_forever, daemon=True)
  t.start()
  return server, port


# ------------------------------------------------------------------
# 6. Strict Completion Gate & Retry Incomplete Tasks
# ------------------------------------------------------------------
def test_strict_completion_gate_and_retry_incomplete(tmp_path):
  files = {f"/direct/seg-{i}.m4s": f"SEG_{i}_".encode() + os.urandom(64) for i in range(4)}
  server, port = _start_fixture_server(files)
  fake_gcs = ListableFakeGCSClient()
  app = create_app(
      db_path=str(tmp_path / "strict.db"),
      staging_dir=str(tmp_path / "staging"),
      storage_client_factory=lambda _mode, _pool: fake_gcs,
  )

  orig_dl = TransferEngine._download_task

  def _drop_seg_3(self, rt, task, *args, **kwargs):
    if task["url"].endswith("seg-3.m4s"):
      return None  # Leave task in 'pending' with 0 failed_files
    return orig_dl(self, rt, task, *args, **kwargs)

  TransferEngine._download_task = _drop_seg_3  # type: ignore[method-assign]
  try:
    with TestClient(app) as client:
      assert client.post(
          "/api/login", json={"username": "admin", "password": "password"}
      ).status_code == 200
      urls = "\n".join(f"http://127.0.0.1:{port}/direct/seg-{i}.m4s" for i in range(4))
      r = client.post(
          "/api/jobs",
          data={
              "bucket_name": "strict-bkt",
              "gcs_prefix": "p",
              "urls_text": urls,
              "bypass_parsing": "true",
              "download_workers": "2",
              "upload_workers": "2",
              "skip_existing": "false",
          },
      )
      assert r.status_code == 200
      jid = r.json()["job_id"]

      deadline = time.time() + 15.0
      job1 = None
      while time.time() < deadline:
        job1 = client.get(f"/api/jobs/{jid}").json()["job"]
        if job1["status"] in ("completed", "completed_with_errors", "failed"):
          break
        time.sleep(0.1)

      assert job1 is not None
      assert job1["status"] == "completed_with_errors", job1
      assert job1["verified_files"] == 3
      assert job1["failed_files"] == 0
      assert "incomplete/missing" in (job1.get("error_message") or "")

      # Restore downloader and retry incomplete tasks
      TransferEngine._download_task = orig_dl  # type: ignore[method-assign]
      retry_resp = client.post(f"/api/jobs/{jid}/retry-failed")
      assert retry_resp.status_code == 200
      assert retry_resp.json()["retried_tasks"] >= 1

      deadline = time.time() + 15.0
      job2 = None
      while time.time() < deadline:
        job2 = client.get(f"/api/jobs/{jid}").json()["job"]
        if job2["status"] in ("completed", "completed_with_errors", "failed"):
          break
        time.sleep(0.1)

      assert job2 is not None and job2["status"] == "completed", job2
      assert job2["verified_files"] == 4
      assert job2["total_files"] == 4
  finally:
    TransferEngine._download_task = orig_dl  # type: ignore[method-assign]
    server.shutdown()
    server.server_close()


# ------------------------------------------------------------------
# 7. DB Writer Retries Transient SQLite OperationalError
# ------------------------------------------------------------------
def test_db_writer_retries_transient_sqlite_lock(tmp_path):
  files = {f"/retry/seg-{i}.m4s": f"DATA_{i}_".encode() + os.urandom(64) for i in range(4)}
  server, port = _start_fixture_server(files)
  fake_gcs = ListableFakeGCSClient()
  app = create_app(
      db_path=str(tmp_path / "retry_db.db"),
      staging_dir=str(tmp_path / "staging"),
      storage_client_factory=lambda _mode, _pool: fake_gcs,
  )

  orig_batch = StateDB.batch_update_tasks
  call_state = {"calls": 0}

  def _flaky_once(self, updates):
    call_state["calls"] += 1
    if call_state["calls"] == 1:
      raise sqlite3.OperationalError("database is locked")
    return orig_batch(self, updates)

  StateDB.batch_update_tasks = _flaky_once  # type: ignore[method-assign]
  try:
    with TestClient(app) as client:
      assert client.post(
          "/api/login", json={"username": "admin", "password": "password"}
      ).status_code == 200
      urls = "\n".join(f"http://127.0.0.1:{port}/retry/seg-{i}.m4s" for i in range(4))
      r = client.post(
          "/api/jobs",
          data={
              "bucket_name": "retry-bkt",
              "urls_text": urls,
              "bypass_parsing": "true",
              "download_workers": "2",
              "upload_workers": "2",
              "skip_existing": "false",
          },
      )
      assert r.status_code == 200
      jid = r.json()["job_id"]
      deadline = time.time() + 15.0
      final_job = None
      while time.time() < deadline:
        final_job = client.get(f"/api/jobs/{jid}").json()["job"]
        if final_job["status"] in ("completed", "completed_with_errors", "failed"):
          break
        time.sleep(0.1)

      assert call_state["calls"] >= 2
      assert final_job is not None and final_job["status"] == "completed", final_job
      assert final_job["verified_files"] == 4
  finally:
    StateDB.batch_update_tasks = orig_batch  # type: ignore[method-assign]
    server.shutdown()
    server.server_close()


# ------------------------------------------------------------------
# 8. Per-MPD Reconciliation, Traceability & CSV Exports
# ------------------------------------------------------------------
def test_per_mpd_traceability_and_csv_reports(tmp_path):
  mpd_tpl = """<?xml version="1.0" encoding="utf-8"?>
  <MPD xmlns="urn:mpeg:dash:schema:mpd:2011" type="static" mediaPresentationDuration="PT4S">
    <Period>
      <AdaptationSet>
        <SegmentTemplate timescale="1000" duration="2000"
                         initialization="init.mp4" media="seg-$Number$.m4s" startNumber="1"/>
        <Representation id="1" bandwidth="500000"/>
      </AdaptationSet>
    </Period>
  </MPD>""".encode("utf-8")

  files = {
      "/good/manifest.mpd": mpd_tpl,
      "/good/init.mp4": b"GOOD_INIT_" + os.urandom(32),
      "/good/seg-1.m4s": b"GOOD_S1_" + os.urandom(32),
      "/good/seg-2.m4s": b"GOOD_S2_" + os.urandom(32),
      "/bad/manifest.mpd": mpd_tpl,
      "/bad/init.mp4": b"BAD_INIT_" + os.urandom(32),
      "/bad/seg-1.m4s": b"BAD_S1_" + os.urandom(32),
      # /bad/seg-2.m4s intentionally omitted -> 404
  }
  server, port = _start_fixture_server(files)
  fake_gcs = ListableFakeGCSClient()
  app = create_app(
      db_path=str(tmp_path / "trace.db"),
      staging_dir=str(tmp_path / "staging"),
      storage_client_factory=lambda _mode, _pool: fake_gcs,
  )

  try:
    with TestClient(app) as client:
      assert client.post(
          "/api/login", json={"username": "admin", "password": "password"}
      ).status_code == 200
      good_url = f"http://127.0.0.1:{port}/good/manifest.mpd"
      bad_url = f"http://127.0.0.1:{port}/bad/manifest.mpd"
      r = client.post(
          "/api/jobs",
          data={
              "bucket_name": "trace-bkt",
              "gcs_prefix": "shows",
              "urls_text": f"{good_url}\n{bad_url}",
              "download_workers": "4",
              "upload_workers": "4",
              "max_retries": "1",
              "skip_existing": "false",
          },
      )
      assert r.status_code == 200
      jid = r.json()["job_id"]
      deadline = time.time() + 15.0
      final_job = None
      while time.time() < deadline:
        final_job = client.get(f"/api/jobs/{jid}").json()["job"]
        if final_job["status"] in ("completed", "completed_with_errors", "failed"):
          break
        time.sleep(0.1)

      assert final_job is not None and final_job["status"] == "completed_with_errors"
      assert final_job["verified_files"] == 7
      assert final_job["failed_files"] == 1

      inc_res = client.get(f"/api/jobs/{jid}/manifests?completeness=incomplete").json()
      assert inc_res["total"] == 1
      bad_m = inc_res["manifests"][0]
      assert bad_m["url"] == bad_url
      assert bad_m["expected_files"] == 4
      assert bad_m["verified_files"] == 3
      assert bad_m["failed_files"] == 1
      assert bad_m["missing_files"] == 0
      assert bad_m["is_complete"] is False

      comp_res = client.get(f"/api/jobs/{jid}/manifests?completeness=complete").json()
      assert comp_res["total"] == 1
      assert comp_res["manifests"][0]["url"] == good_url
      assert comp_res["manifests"][0]["is_complete"] is True

      tasks_res = client.get(
          f"/api/jobs/{jid}/tasks?manifest_id={bad_m['id']}&status=incomplete"
      ).json()
      assert tasks_res["total"] == 1
      assert tasks_res["tasks"][0]["url"].endswith("/bad/seg-2.m4s")
      assert tasks_res["tasks"][0]["manifest_url"] == bad_url

      m_csv = client.get(f"/api/jobs/{jid}/report/manifests.csv")
      assert m_csv.status_code == 200
      m_rows = list(csv.DictReader(io.StringIO(m_csv.text)))
      assert len(m_rows) == 2
      by_url = {row["manifest_url"]: row for row in m_rows}
      assert by_url[good_url]["complete"] == "true"
      assert by_url[bad_url]["complete"] == "false"
      assert by_url[bad_url]["failed_files"] == "1"

      s_csv = client.get(f"/api/jobs/{jid}/report/missing-segments.csv")
      assert s_csv.status_code == 200
      s_rows = list(csv.DictReader(io.StringIO(s_csv.text)))
      assert len(s_rows) == 1
      assert s_rows[0]["manifest_url"] == bad_url
      assert s_rows[0]["segment_url"].endswith("/bad/seg-2.m4s")
      assert s_rows[0]["status"] == "failed"
  finally:
    server.shutdown()
    server.server_close()


# ------------------------------------------------------------------
# 9. Post-Job Auto-Compaction & Maintenance Compact Endpoint
# ------------------------------------------------------------------
def test_post_job_compaction_and_maintenance_endpoint(tmp_path):
  mpd_tpl = """<?xml version="1.0" encoding="utf-8"?>
  <MPD xmlns="urn:mpeg:dash:schema:mpd:2011" type="static" mediaPresentationDuration="PT4S">
    <Period>
      <AdaptationSet>
        <SegmentTemplate timescale="1000" duration="2000"
                         initialization="init.mp4" media="seg-$Number$.m4s" startNumber="1"/>
        <Representation id="1" bandwidth="500000"/>
      </AdaptationSet>
    </Period>
  </MPD>""".encode("utf-8")

  files = {
      "/good/manifest.mpd": mpd_tpl,
      "/good/init.mp4": b"GOOD_INIT_" + os.urandom(32),
      "/good/seg-1.m4s": b"GOOD_S1_" + os.urandom(32),
      "/good/seg-2.m4s": b"GOOD_S2_" + os.urandom(32),
      "/bad/manifest.mpd": mpd_tpl,
      "/bad/init.mp4": b"BAD_INIT_" + os.urandom(32),
      "/bad/seg-1.m4s": b"BAD_S1_" + os.urandom(32),
  }
  server, port = _start_fixture_server(files)
  fake_gcs = ListableFakeGCSClient()
  db_path = str(tmp_path / "compact.db")
  app = create_app(
      db_path=db_path,
      staging_dir=str(tmp_path / "staging"),
      storage_client_factory=lambda _mode, _pool: fake_gcs,
  )

  orig_threshold = TransferEngine.POST_JOB_PRUNE_THRESHOLD
  TransferEngine.POST_JOB_PRUNE_THRESHOLD = 4
  try:
    with TestClient(app) as client:
      assert client.post(
          "/api/login", json={"username": "admin", "password": "password"}
      ).status_code == 200
      good_url = f"http://127.0.0.1:{port}/good/manifest.mpd"
      bad_url = f"http://127.0.0.1:{port}/bad/manifest.mpd"
      r = client.post(
          "/api/jobs",
          data={
              "bucket_name": "cmp-bkt",
              "urls_text": f"{good_url}\n{bad_url}",
              "download_workers": "4",
              "upload_workers": "4",
              "max_retries": "1",
              "skip_existing": "false",
          },
      )
      assert r.status_code == 200
      jid = r.json()["job_id"]
      deadline = time.time() + 15.0
      final_job = None
      while time.time() < deadline:
        final_job = client.get(f"/api/jobs/{jid}").json()["job"]
        if final_job["status"] in ("completed", "completed_with_errors", "failed"):
          break
        time.sleep(0.1)

      assert final_job is not None and final_job["status"] == "completed_with_errors"
      assert final_job["verified_files"] == 7
      assert final_job["failed_files"] == 1
      assert final_job["total_files"] == 8

      # Auto-compaction pruned all 7 verified rows while preserving the 1 failed row
      db = StateDB(db_path)
      all_tasks, task_total = db.list_tasks(jid)
      assert task_total == 1
      assert all_tasks[0]["status"] == "failed"

      # Per-MPD counts stay exact even after tasks pruning
      manifests = db.list_manifests(jid)
      assert len(manifests) == 2
      by_url = {m["url"]: m for m in manifests}
      assert by_url[good_url]["verified_files"] == 4
      assert by_url[good_url]["is_complete"] is True
      assert by_url[bad_url]["verified_files"] == 3
      assert by_url[bad_url]["failed_files"] == 1

      # Legacy completed job with zeroed expected_files -> compact endpoint backfills & prunes
      legacy_jid = db.create_job("legacy", ["https://legacy.test/m.mpd"], "cmp-bkt")
      m = db.get_pending_manifests(legacy_jid)[0]
      db.mark_manifest_parsed(
          m["id"],
          legacy_jid,
          [("https://legacy.test/1.m4s", "1.m4s"), ("https://legacy.test/2.m4s", "2.m4s")],
          3,
      )
      t_rows = db.get_tasks_by_status(legacy_jid, ["pending"])
      db.batch_update_tasks([
          {"task_id": t["id"], "status": "verified", "attempts": 1, "size_bytes": 100, "clear_local_path": True, "clear_error": True}
          for t in t_rows
      ])
      with db.transaction() as conn:
        conn.execute("UPDATE manifests SET expected_files=0 WHERE id=?", (m["id"],))
      db.update_job_status(legacy_jid, "completed", finished=True)

      cmp_resp = client.post("/api/maintenance/compact")
      assert cmp_resp.status_code == 200
      cmp_data = cmp_resp.json()
      assert cmp_data["manifests_backfilled"] >= 1
      assert cmp_data["rows_pruned"] >= 2
      assert db.get_job(legacy_jid)["verified_files"] == 2
      assert db.list_manifests(legacy_jid)[0]["expected_files"] == 2
      assert db.list_tasks(legacy_jid)[1] == 0
  finally:
    TransferEngine.POST_JOB_PRUNE_THRESHOLD = orig_threshold
    server.shutdown()
    server.server_close()


# ------------------------------------------------------------------
# 10. Cross-MPD Deduplication, Title Wave Co-Location & Single Download
# ------------------------------------------------------------------
def _make_variant_mpd(rep_ids: list) -> bytes:
  reps = "\n".join(
      f'<Representation id="{rid}" bandwidth="{500000 * int(rid)}"/>'
      for rid in rep_ids
  )
  return f"""<?xml version="1.0" encoding="utf-8"?>
  <MPD xmlns="urn:mpeg:dash:schema:mpd:2011" type="static" mediaPresentationDuration="PT4S">
    <Period>
      <AdaptationSet>
        <SegmentTemplate timescale="1000" duration="2000"
                         initialization="v$RepresentationID$/init.mp4"
                         media="v$RepresentationID$/seg-$Number$.m4s"
                         startNumber="1"/>
        {reps}
      </AdaptationSet>
    </Period>
  </MPD>""".encode("utf-8")


def _start_counting_fixture_server(files: Dict[str, bytes]):
  counts: Dict[str, int] = {}
  lock = threading.Lock()

  class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
      with lock:
        counts[self.path] = counts.get(self.path, 0) + 1
      data = files.get(self.path)
      if data is None:
        self.send_response(404)
        self.end_headers()
        return
      self.send_response(200)
      self.send_header("Content-Length", str(len(data)))
      self.end_headers()
      self.wfile.write(data)

    def log_message(self, format, *args):
      pass

  class ThreadedTCPServer(socketserver.ThreadingMixIn, socketserver.TCPServer):
    allow_reuse_address = True

  server = ThreadedTCPServer(("127.0.0.1", 0), Handler)
  port = server.server_address[1]
  t = threading.Thread(target=server.serve_forever, daemon=True)
  t.start()
  return server, port, counts, lock


def test_cross_mpd_dedup_wave_colocation_and_single_download(tmp_path):
  # 20 titles x 3 variants (_sd: rep 1; _hd: reps 1,2; _dlb: reps 1,2,3)
  # SD has 4 files (mpd + 3 segs), HD has 7 files (mpd + 6 segs, 3 shared w/ SD),
  # DLB has 10 files (mpd + 9 segs, 6 shared w/ SD+HD).
  # Per title: 12 unique URLs total (3 mpds + 9 segs), 9 redundant references.
  sd_xml = _make_variant_mpd(["1"])
  hd_xml = _make_variant_mpd(["1", "2"])
  dlb_xml = _make_variant_mpd(["1", "2", "3"])

  files: Dict[str, bytes] = {}
  sd_urls = []
  hd_urls = []
  dlb_urls = []
  segment_paths = []
  for i in range(20):
    base = f"/title{i:02d}"
    files[f"{base}/t_sd.mpd"] = sd_xml
    files[f"{base}/t_hd.mpd"] = hd_xml
    files[f"{base}/t_dlb.mpd"] = dlb_xml
    for rid in ("1", "2", "3"):
      for fname in ("init.mp4", "seg-1.m4s", "seg-2.m4s"):
        p = f"{base}/v{rid}/{fname}"
        files[p] = f"{base}_{rid}_{fname}_".encode() + os.urandom(32)
        segment_paths.append(p)
    sd_urls.append(f"{base}/t_sd.mpd")
    hd_urls.append(f"{base}/t_hd.mpd")
    dlb_urls.append(f"{base}/t_dlb.mpd")

  server, port, req_counts, req_lock = _start_counting_fixture_server(files)
  fake_gcs = ListableFakeGCSClient()
  app = create_app(
      db_path=str(tmp_path / "dedup.db"),
      staging_dir=str(tmp_path / "staging"),
      storage_client_factory=lambda _mode, _pool: fake_gcs,
  )

  orig_min = TransferEngine.MANIFEST_WAVE_MIN
  orig_max = TransferEngine.MANIFEST_WAVE_MAX
  TransferEngine.MANIFEST_WAVE_MIN = 4
  TransferEngine.MANIFEST_WAVE_MAX = 4
  try:
    with TestClient(app) as client:
      assert client.post(
          "/api/login", json={"username": "admin", "password": "password"}
      ).status_code == 200

      # Worst-case ordering: all SD first, then all HD, then all DLB
      ordered_urls = [f"http://127.0.0.1:{port}{p}" for p in (sd_urls + hd_urls + dlb_urls)]
      r = client.post(
          "/api/jobs",
          data={
              "bucket_name": "dedup-bkt",
              "gcs_prefix": "catalog",
              "name": "Cross-MPD Dedup",
              "urls_text": "\n".join(ordered_urls),
              "download_workers": "6",
              "upload_workers": "6",
              "skip_existing": "false",
          },
      )
      assert r.status_code == 200
      jid = r.json()["job_id"]

      deadline = time.time() + 30.0
      final_job = None
      while time.time() < deadline:
        final_job = client.get(f"/api/jobs/{jid}").json()["job"]
        if final_job["status"] in ("completed", "completed_with_errors", "failed"):
          break
        time.sleep(0.1)

      assert final_job is not None and final_job["status"] == "completed", final_job
      assert final_job["total_manifests"] == 60
      assert final_job["parsed_manifests"] == 60
      # 20 titles * 12 unique files = 240 unique files, 20 * (3 + 6) = 180 deduped refs
      assert final_job["total_files"] == 240
      assert final_job["verified_files"] == 240
      assert final_job["deduped_files"] == 180
      assert len(fake_gcs.buckets["dedup-bkt"].objects) == 240

      # Every single segment file was downloaded EXACTLY ONCE (no duplicate downloads!)
      with req_lock:
        for sp in segment_paths:
          assert req_counts.get(sp, 0) == 1, f"{sp} fetched {req_counts.get(sp, 0)} times"

      # Every MPD reports complete with exact expected & shared counts
      m_res = client.get(f"/api/jobs/{jid}/manifests?limit=100").json()
      assert m_res["total"] == 60
      for m in m_res["manifests"]:
        assert m["is_complete"] is True, m
        assert m["verified_files"] == m["expected_files"]
        assert m["failed_files"] == 0
        if m["url"].endswith("t_sd.mpd"):
          assert m["expected_files"] == 4
          assert m["deduped_files"] == 0
        elif m["url"].endswith("t_hd.mpd"):
          assert m["expected_files"] == 7
          assert m["deduped_files"] == 3
        elif m["url"].endswith("t_dlb.mpd"):
          assert m["expected_files"] == 10
          assert m["deduped_files"] == 6
  finally:
    TransferEngine.MANIFEST_WAVE_MIN = orig_min
    TransferEngine.MANIFEST_WAVE_MAX = orig_max
    server.shutdown()
    server.server_close()


# ------------------------------------------------------------------
# 11. Shared-Segment Failure Reconciliation, Reports, Retry & Prune
# ------------------------------------------------------------------
def test_cross_mpd_shared_segment_failure_reconciliation_and_retry(tmp_path):
  sd_xml = _make_variant_mpd(["1"])
  hd_xml = _make_variant_mpd(["1", "2"])

  missing_path = "/ep1/v1/seg-2.m4s"
  missing_bytes = b"RESTORED_SHARED_SEG_" + os.urandom(32)
  files: Dict[str, bytes] = {
      "/ep1/t_sd.mpd": sd_xml,
      "/ep1/t_hd.mpd": hd_xml,
      "/ep1/v1/init.mp4": b"V1_INIT_" + os.urandom(32),
      "/ep1/v1/seg-1.m4s": b"V1_S1_" + os.urandom(32),
      # /ep1/v1/seg-2.m4s intentionally omitted on Run 1 (shared by SD & HD)
      "/ep1/v2/init.mp4": b"V2_INIT_" + os.urandom(32),
      "/ep1/v2/seg-1.m4s": b"V2_S1_" + os.urandom(32),
      "/ep1/v2/seg-2.m4s": b"V2_S2_" + os.urandom(32),
  }
  server, port, _counts, _lock = _start_counting_fixture_server(files)
  fake_gcs = ListableFakeGCSClient()
  db_path = str(tmp_path / "shared_fail.db")
  app = create_app(
      db_path=db_path,
      staging_dir=str(tmp_path / "staging"),
      storage_client_factory=lambda _mode, _pool: fake_gcs,
  )

  orig_threshold = TransferEngine.POST_JOB_PRUNE_THRESHOLD
  TransferEngine.POST_JOB_PRUNE_THRESHOLD = 4
  try:
    with TestClient(app) as client:
      assert client.post(
          "/api/login", json={"username": "admin", "password": "password"}
      ).status_code == 200
      sd_url = f"http://127.0.0.1:{port}/ep1/t_sd.mpd"
      hd_url = f"http://127.0.0.1:{port}/ep1/t_hd.mpd"
      r = client.post(
          "/api/jobs",
          data={
              "bucket_name": "shared-bkt",
              "gcs_prefix": "shows",
              "urls_text": f"{sd_url}\n{hd_url}",
              "download_workers": "4",
              "upload_workers": "4",
              "max_retries": "1",
              "skip_existing": "false",
          },
      )
      assert r.status_code == 200
      jid = r.json()["job_id"]

      deadline = time.time() + 15.0
      job1 = None
      while time.time() < deadline:
        job1 = client.get(f"/api/jobs/{jid}").json()["job"]
        if job1["status"] in ("completed", "completed_with_errors", "failed"):
          break
        time.sleep(0.1)

      assert job1 is not None and job1["status"] == "completed_with_errors", job1
      # 8 unique files total (2 mpds + 3 v1 + 3 v2), 3 shared deduped, 7 verified, 1 failed
      assert job1["total_files"] == 8
      assert job1["verified_files"] == 7
      assert job1["failed_files"] == 1
      assert job1["deduped_files"] == 3

      # BOTH SD and HD must show failed_files=1 and appear under completeness=incomplete
      inc = client.get(f"/api/jobs/{jid}/manifests?completeness=incomplete").json()
      assert inc["total"] == 2
      by_url = {m["url"]: m for m in inc["manifests"]}
      assert by_url[sd_url]["failed_files"] == 1
      assert by_url[sd_url]["is_complete"] is False
      assert by_url[hd_url]["failed_files"] == 1
      assert by_url[hd_url]["deduped_files"] == 3
      assert by_url[hd_url]["is_complete"] is False

      # Drilling into HD's incomplete tasks must return the shared failed segment
      hd_id = by_url[hd_url]["id"]
      hd_inc_tasks = client.get(
          f"/api/jobs/{jid}/tasks?manifest_id={hd_id}&status=incomplete"
      ).json()
      assert hd_inc_tasks["total"] == 1
      assert hd_inc_tasks["tasks"][0]["url"].endswith(missing_path)

      # CSV reports must reflect deduped_files and shared_manifest_urls
      m_csv = list(csv.DictReader(io.StringIO(
          client.get(f"/api/jobs/{jid}/report/manifests.csv").text
      )))
      m_csv_by_url = {row["manifest_url"]: row for row in m_csv}
      assert m_csv_by_url[sd_url]["complete"] == "false"
      assert m_csv_by_url[hd_url]["complete"] == "false"
      assert m_csv_by_url[hd_url]["deduped_files"] == "3"

      s_csv = list(csv.DictReader(io.StringIO(
          client.get(f"/api/jobs/{jid}/report/missing-segments.csv").text
      )))
      assert len(s_csv) == 1
      assert s_csv[0]["segment_url"].endswith(missing_path)
      assert hd_url in s_csv[0]["shared_manifest_urls"]

      # Auto-compaction pruned verified rows, preserving the 1 failed task & its ref
      db = StateDB(db_path)
      with db.transaction() as conn:
        mtr_cnt_before = conn.execute(
            "SELECT COUNT(*) FROM manifest_task_refs WHERE job_id=?", (jid,)
        ).fetchone()[0]
      assert mtr_cnt_before == 1

      # Restore missing shared segment and retry
      files[missing_path] = missing_bytes
      assert client.post(f"/api/jobs/{jid}/retry-failed").status_code == 200

      deadline = time.time() + 15.0
      job2 = None
      while time.time() < deadline:
        job2 = client.get(f"/api/jobs/{jid}").json()["job"]
        if job2["status"] in ("completed", "completed_with_errors", "failed"):
          break
        time.sleep(0.1)

      assert job2 is not None and job2["status"] == "completed", job2
      assert job2["verified_files"] == 8
      assert job2["failed_files"] == 0

      manifests2 = {m["url"]: m for m in db.list_manifests(jid)}
      assert manifests2[sd_url]["is_complete"] is True
      assert manifests2[sd_url]["verified_files"] == 4
      assert manifests2[hd_url]["is_complete"] is True
      assert manifests2[hd_url]["verified_files"] == 7

      # Post-job compaction cleaned up BOTH tasks and manifest_task_refs
      with db.transaction() as conn:
        t_left = conn.execute(
            "SELECT COUNT(*) FROM tasks WHERE job_id=?", (jid,)
        ).fetchone()[0]
        mtr_left = conn.execute(
            "SELECT COUNT(*) FROM manifest_task_refs WHERE job_id=?", (jid,)
        ).fetchone()[0]
      assert t_left == 0
      assert mtr_left == 0
  finally:
    TransferEngine.POST_JOB_PRUNE_THRESHOLD = orig_threshold
    server.shutdown()
    server.server_close()


# ------------------------------------------------------------------
# 12. Per-Job Data Transfer Stats & Jobs Summary CSV Report
# ------------------------------------------------------------------
def test_per_job_transfer_stats_and_jobs_csv_report(tmp_path):
  j1_files = {
      "/j1/a.m4s": b"A" * 1200,
      "/j1/b.m4s": b"B" * 800,
  }
  j2_files = {
      "/j2/c.m4s": b"C" * 3500,
  }
  b1_expected = sum(len(v) for v in j1_files.values())
  b2_expected = sum(len(v) for v in j2_files.values())

  server, port = _start_fixture_server({**j1_files, **j2_files})
  fake_gcs = ListableFakeGCSClient()
  app = create_app(
      db_path=str(tmp_path / "per_job_stats.db"),
      staging_dir=str(tmp_path / "staging"),
      storage_client_factory=lambda _mode, _pool: fake_gcs,
  )

  try:
    with TestClient(app) as client:
      # Must require authentication
      assert client.get("/api/jobs/report.csv").status_code == 401
      assert client.post(
          "/api/login", json={"username": "admin", "password": "password"}
      ).status_code == 200

      r1 = client.post(
          "/api/jobs",
          data={
              "bucket_name": "stats-bkt",
              "gcs_prefix": "p1",
              "name": "Job One",
              "urls_text": "\n".join(f"http://127.0.0.1:{port}{p}" for p in j1_files),
              "bypass_parsing": "true",
              "download_workers": "2",
              "upload_workers": "2",
              "skip_existing": "false",
          },
      )
      assert r1.status_code == 200
      jid1 = r1.json()["job_id"]

      r2 = client.post(
          "/api/jobs",
          data={
              "bucket_name": "stats-bkt",
              "gcs_prefix": "p2",
              "name": "Job Two",
              "urls_text": "\n".join(f"http://127.0.0.1:{port}{p}" for p in j2_files),
              "bypass_parsing": "true",
              "download_workers": "2",
              "upload_workers": "2",
              "skip_existing": "false",
          },
      )
      assert r2.status_code == 200
      jid2 = r2.json()["job_id"]

      deadline = time.time() + 15.0
      done_jobs = {}
      while time.time() < deadline and len(done_jobs) < 2:
        for jid in (jid1, jid2):
          if jid in done_jobs:
            continue
          j = client.get(f"/api/jobs/{jid}").json()["job"]
          if j["status"] in ("completed", "completed_with_errors", "failed"):
            done_jobs[jid] = j
        if len(done_jobs) < 2:
          time.sleep(0.1)

      assert len(done_jobs) == 2
      assert done_jobs[jid1]["status"] == "completed"
      assert done_jobs[jid1]["bytes_downloaded"] == b1_expected
      assert done_jobs[jid1]["bytes_uploaded"] == b1_expected
      assert done_jobs[jid1]["verified_files"] == 2

      assert done_jobs[jid2]["status"] == "completed"
      assert done_jobs[jid2]["bytes_downloaded"] == b2_expected
      assert done_jobs[jid2]["bytes_uploaded"] == b2_expected
      assert done_jobs[jid2]["verified_files"] == 1

      csv_resp = client.get("/api/jobs/report.csv")
      assert csv_resp.status_code == 200
      assert "text/csv" in csv_resp.headers.get("content-type", "")
      rows = {
          row["job_id"]: row
          for row in csv.DictReader(io.StringIO(csv_resp.text))
      }
      assert jid1 in rows and jid2 in rows
      assert int(rows[jid1]["bytes_downloaded"]) == b1_expected
      assert int(rows[jid1]["bytes_uploaded"]) == b1_expected
      assert int(rows[jid1]["verified_files"]) == 2
      assert float(rows[jid1]["duration_sec"]) >= 0.0
      assert float(rows[jid1]["avg_upload_mbps"]) >= 0.0

      assert int(rows[jid2]["bytes_downloaded"]) == b2_expected
      assert int(rows[jid2]["bytes_uploaded"]) == b2_expected
      assert int(rows[jid2]["verified_files"]) == 1
      assert float(rows[jid2]["duration_sec"]) >= 0.0
      assert float(rows[jid2]["avg_upload_mbps"]) >= 0.0
  finally:
    server.shutdown()
    server.server_close()


# ------------------------------------------------------------------
# 13. Fail-Fast HTTP 4xx, Transient 503 Retry & SQLite Index/Count Checks
# ------------------------------------------------------------------
def test_fail_fast_on_http_404_and_retry_transient_503(tmp_path):
  counts: Dict[str, int] = {}
  lock = threading.Lock()
  good_data = b"GOOD_PAYLOAD_" + os.urandom(64)
  flaky_data = b"FLAKY_RECOVERED_" + os.urandom(64)

  class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
      with lock:
        n = counts.get(self.path, 0) + 1
        counts[self.path] = n
      if self.path == "/missing-404.m4s":
        self.send_response(404)
        self.end_headers()
        return
      if self.path == "/flaky-503.m4s" and n == 1:
        self.send_response(503)
        self.end_headers()
        return
      data = good_data if self.path == "/good.m4s" else flaky_data
      self.send_response(200)
      self.send_header("Content-Length", str(len(data)))
      self.end_headers()
      self.wfile.write(data)

    def log_message(self, format, *args):
      pass

  class ThreadedTCPServer(socketserver.ThreadingMixIn, socketserver.TCPServer):
    allow_reuse_address = True

  server = ThreadedTCPServer(("127.0.0.1", 0), Handler)
  port = server.server_address[1]
  t = threading.Thread(target=server.serve_forever, daemon=True)
  t.start()

  fake_gcs = ListableFakeGCSClient()
  db_path = str(tmp_path / "failfast.db")
  app = create_app(
      db_path=db_path,
      staging_dir=str(tmp_path / "staging"),
      storage_client_factory=lambda _mode, _pool: fake_gcs,
  )

  try:
    with TestClient(app) as client:
      assert client.post(
          "/api/login", json={"username": "admin", "password": "password"}
      ).status_code == 200

      urls = [
          f"http://127.0.0.1:{port}/missing-404.m4s",
          f"http://127.0.0.1:{port}/flaky-503.m4s",
          f"http://127.0.0.1:{port}/good.m4s",
      ]
      t0 = time.monotonic()
      r = client.post(
          "/api/jobs",
          data={
              "bucket_name": "ff-bkt",
              "urls_text": "\n".join(urls),
              "bypass_parsing": "true",
              "download_workers": "3",
              "upload_workers": "3",
              "max_retries": "5",
              "skip_existing": "false",
          },
      )
      assert r.status_code == 200
      jid = r.json()["job_id"]

      deadline = time.time() + 15.0
      final_job = None
      while time.time() < deadline:
        final_job = client.get(f"/api/jobs/{jid}").json()["job"]
        if final_job["status"] in ("completed", "completed_with_errors", "failed"):
          break
        time.sleep(0.1)
      elapsed = time.monotonic() - t0

      assert final_job is not None and final_job["status"] == "completed_with_errors"
      assert final_job["verified_files"] == 2
      assert final_job["failed_files"] == 1
      # Should finish fast without burning 8+ seconds sleeping on 404 retries
      assert elapsed < 5.0, f"Expected fast 404 failure, took {elapsed:.2f}s"

      with lock:
        assert counts["/missing-404.m4s"] == 1, counts
        assert counts["/flaky-503.m4s"] == 2, counts
        assert counts["/good.m4s"] == 1, counts

      db = StateDB(db_path)
      failed_rows, failed_total = db.list_tasks(jid, status="failed")
      assert failed_total == 1
      assert failed_rows[0]["attempts"] == 1
      assert "permanent HTTP 404" in (failed_rows[0]["last_error"] or "")

      inc_rows, inc_total = db.list_tasks(jid, status="incomplete")
      assert inc_total == 1 and len(inc_rows) == 1

      all_rows, all_total = db.list_tasks(jid, status="all")
      assert all_total == 3 and len(all_rows) == 3

      # Verify list_manifests ORDER BY uses the expression index without temp B-tree sort
      plan_rows = db._conn().execute(
          """
          EXPLAIN QUERY PLAN
          SELECT * FROM manifests WHERE job_id = ?
          ORDER BY CASE
            WHEN status = 'failed' OR failed_files > 0 THEN 0
            WHEN status != 'parsed' OR (verified_files + skipped_files) < expected_files THEN 1
            ELSE 2
          END, id
          LIMIT 50 OFFSET 0
          """,
          (jid,),
      ).fetchall()
      plan_text = " | ".join(str(r[3]) for r in plan_rows)
      assert "idx_manifests_job_rank" in plan_text, plan_text
      assert "USE TEMP B-TREE FOR ORDER BY" not in plan_text, plan_text
  finally:
    server.shutdown()
    server.server_close()
