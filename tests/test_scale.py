"""Scale, streaming-wave, SQLite O(N), and multi-process IPC tests for send2gcs."""

from __future__ import annotations

import base64
import http.server
import multiprocessing
import os
import queue
import socketserver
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
