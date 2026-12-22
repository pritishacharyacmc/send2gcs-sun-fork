// DASH VOD Transfer — Frontend Controller
(() => {
  const PRESETS = {
    eco: { worker_processes: 1, download_workers: 24, upload_workers: 24, cpu_limit_pct: 60 },
    balanced: { worker_processes: 2, download_workers: 64, upload_workers: 64, cpu_limit_pct: 75 },
    aggressive: { worker_processes: 4, download_workers: 128, upload_workers: 128, cpu_limit_pct: 85 },
    turbo: { worker_processes: 8, download_workers: 256, upload_workers: 256, cpu_limit_pct: 95 },
  };

  const state = {
    selectedJobId: null,
    jobsCache: [],
    jobStatusFilter: "all",
    jobSearch: "",
    editingJobId: null,
    editingMode: "edit", // 'edit' | 'clone'
    aggressiveness: "aggressive",
    taskStatusFilter: "all",
    taskSearch: "",
    taskManifestId: null,
    taskManifestUrl: "",
    taskOffset: 0,
    taskLimit: 50,
    manifestCompleteness: "all",
    manifestSearch: "",
    manifestOffset: 0,
    manifestLimit: 50,
    selectedFile: null,
    settingsLoaded: false,
    pollTimer: null,
    gcloudPollTimer: null,
  };

  const $ = (id) => document.getElementById(id);

  // ------------------------------------------------------------------
  // Formatting helpers
  // ------------------------------------------------------------------
  function fmtBytes(bytes) {
    const b = Number(bytes || 0);
    if (b < 1024) return `${b} B`;
    const units = ["KB", "MB", "GB", "TB"];
    let val = b / 1024;
    let idx = 0;
    while (val >= 1024 && idx < units.length - 1) {
      val /= 1024;
      idx++;
    }
    return `${val.toFixed(val >= 100 ? 1 : 2)} ${units[idx]}`;
  }

  function fmtSpeed(bps) {
    const mbps = Number(bps || 0) / (1024 * 1024);
    if (mbps >= 100) return `${mbps.toFixed(1)} MB/s`;
    return `${mbps.toFixed(2)} MB/s`;
  }

  function fmtPct(done, total) {
    const d = Number(done || 0);
    const t = Number(total || 0);
    if (t <= 0) return "0.0";
    if (d >= t) return "100.0";
    return Math.min(99.9, (d / t) * 100).toFixed(1);
  }

  function fmtDuration(sec) {
    const s = Math.max(0, Math.floor(Number(sec || 0)));
    if (s < 60) return `${s}s`;
    if (s < 3600) {
      const m = Math.floor(s / 60);
      return `${m}m ${s % 60}s`;
    }
    const h = Math.floor(s / 3600);
    const m = Math.floor((s % 3600) / 60);
    return `${h}h ${m}m`;
  }

  function statusBadge(status) {
    const map = {
      completed: ["badge-green", "Completed"],
      verified: ["badge-green", "Verified"],
      skipped: ["badge-neutral", "Skipped"],
      running: ["badge-blue", "Running"],
      parsing: ["badge-blue", "Parsing MPDs"],
      downloading: ["badge-blue", "Downloading"],
      uploading: ["badge-blue", "Uploading"],
      downloaded: ["badge-blue", "Staged"],
      pending: ["badge-neutral", "Pending"],
      paused: ["badge-yellow", "Paused"],
      completed_with_errors: ["badge-yellow", "Done w/ Errors"],
      failed: ["badge-red", "Failed"],
      cancelled: ["badge-neutral", "Cancelled"],
      parsed: ["badge-green", "Parsed"],
    };
    const [cls, label] = map[status] || ["badge-neutral", status];
    return `<span class="badge ${cls}">${label}</span>`;
  }

  function escapeHtml(str) {
    return String(str ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  function countValidUrls(text) {
    const seen = new Set();
    for (const raw of (text || "").split(/\r?\n/)) {
      const line = raw.trim();
      if (!line || line.startsWith("#")) continue;
      if (line.toLowerCase().includes("tsvhttpdata-1.0")) continue;
      const tok = line.split(/\s+/)[0].replace(/^["']|["']$/g, "");
      if (tok.startsWith("http://") || tok.startsWith("https://")) {
        seen.add(tok);
      }
    }
    return seen.size;
  }

  function getSelectedAuthMode() {
    const checked = document.querySelector('input[name="authMode"]:checked');
    return checked ? checked.value : "vm_service_account";
  }

  // ------------------------------------------------------------------
  // API helpers
  // ------------------------------------------------------------------
  async function apiJson(url, opts = {}, retries = 0) {
    const resp = await fetch(url, opts);
    if (resp.status === 401) {
      window.location.replace("/login");
      throw new Error("Authentication required");
    }
    if ((resp.status === 502 || resp.status === 503) && retries > 0) {
      await new Promise((r) => setTimeout(r, 400));
      return apiJson(url, opts, retries - 1);
    }
    const data = await resp.json().catch(() => ({}));
    if (!resp.ok) {
      throw new Error(data.detail || data.error || `HTTP ${resp.status}`);
    }
    return data;
  }

  function buildJobActionButtons(j) {
    const btns = [];
    if (["running", "parsing"].includes(j.status)) {
      btns.push(`<button type="button" class="btn btn-outlined btn-xs" data-job-id="${j.id}" data-action="pause">Pause</button>`);
      btns.push(`<button type="button" class="btn btn-danger btn-xs" data-job-id="${j.id}" data-action="stop">Stop</button>`);
    } else if (["paused", "pending"].includes(j.status)) {
      btns.push(`<button type="button" class="btn btn-primary btn-xs" data-job-id="${j.id}" data-action="resume">Resume</button>`);
      btns.push(`<button type="button" class="btn btn-danger btn-xs" data-job-id="${j.id}" data-action="stop">Stop</button>`);
    } else if (j.status === "cancelled") {
      btns.push(`<button type="button" class="btn btn-tonal btn-xs" data-job-id="${j.id}" data-action="resume">Resume</button>`);
    }
    const done = (j.verified_files || 0) + (j.skipped_files || 0);
    const hasIncomplete = (j.total_files || 0) > 0 && done < (j.total_files || 0) && !["running", "parsing", "pending"].includes(j.status);
    if ((j.failed_files || 0) > 0 || (j.failed_manifests || 0) > 0 || j.status === "failed" || j.status === "completed_with_errors" || hasIncomplete) {
      btns.push(`<button type="button" class="btn btn-tonal btn-xs" data-job-id="${j.id}" data-action="retry">Retry Incomplete</button>`);
    }
    btns.push(`<button type="button" class="btn btn-outlined btn-xs" data-job-id="${j.id}" data-action="edit">Edit / Re-run</button>`);
    btns.push(`<button type="button" class="btn btn-outlined btn-xs" data-job-id="${j.id}" data-action="clone">Clone</button>`);
    btns.push(`<button type="button" class="btn btn-text btn-xs" data-job-id="${j.id}" data-action="delete">Delete</button>`);
    return btns.join("");
  }

  function openJobEditModal(jobId, mode) {
    const job = state.jobsCache.find((x) => x.id === jobId);
    if (!job) return;
    state.editingJobId = jobId;
    state.editingMode = mode;
    $("jobEditError").classList.add("hidden");
    $("jobEditModalTitle").textContent =
      mode === "clone" ? `Clone Job: ${job.name}` : `Edit & Re-run Job: ${job.name}`;
    $("editJobName").value = mode === "clone" ? `${job.name} (Copy)` : job.name;
    $("editJobBucket").value = job.bucket_name || "";
    $("editJobPrefix").value = job.gcs_prefix || "";
    $("editJobAuthMode").value = job.auth_mode || "vm_service_account";
    $("editJobProcs").value = job.worker_processes || 4;
    $("editJobDl").value = job.download_workers || 128;
    $("editJobUl").value = job.upload_workers || 128;
    $("editJobCpu").value = job.cpu_limit_pct || 85;
    $("editJobRetries").value = job.max_retries || 5;
    $("editJobSkipExisting").checked = Boolean(job.skip_existing);
    $("editJobVerifySsl").checked = Boolean(job.verify_ssl);

    $("confirmCloneJobBtn").classList.toggle("hidden", mode !== "clone");
    $("confirmSaveResumeBtn").classList.toggle("hidden", mode === "clone");
    $("confirmRerunFreshBtn").classList.toggle("hidden", mode === "clone");
    $("jobEditModal").classList.remove("hidden");
  }

  async function runJobAction(jobId, action) {
    if (!jobId) return;
    if (action === "edit" || action === "clone") {
      openJobEditModal(jobId, action);
      return;
    }
    if (action === "delete") {
      if (!confirm("Delete this transfer job and its persisted history?")) return;
      await apiJson(`/api/jobs/${jobId}`, { method: "DELETE" });
      if (state.selectedJobId === jobId) state.selectedJobId = null;
    } else if (action === "retry") {
      await apiJson(`/api/jobs/${jobId}/retry-failed`, { method: "POST" });
    } else if (action === "resume") {
      const qs = new URLSearchParams({
        worker_processes: $("workerProcsInput").value || "4",
        download_workers: $("dlWorkersInput").value || "128",
        upload_workers: $("ulWorkersInput").value || "128",
        cpu_limit_pct: $("cpuLimitRange").value || "85",
      });
      await apiJson(`/api/jobs/${jobId}/resume?${qs}`, { method: "POST" });
    } else {
      await apiJson(`/api/jobs/${jobId}/${action}`, { method: "POST" });
    }
    poll();
  }

  // ------------------------------------------------------------------
  // Render Overview & Jobs
  // ------------------------------------------------------------------
  function setActivePresetUI(presetName) {
    state.aggressiveness = presetName || "custom";
    document.querySelectorAll(".preset-btn").forEach((b) => {
      b.classList.toggle("active", b.dataset.preset === state.aggressiveness);
    });
  }

  function renderOverview(data) {
    const { user, settings, auth, disk, system, summary, live, jobs } = data;
    if (user && $("currentUserLabel")) {
      $("currentUserLabel").textContent = user;
    }

    // Populate settings inputs once on initial load
    if (!state.settingsLoaded) {
      state.settingsLoaded = true;
      const radio = document.querySelector(`input[name="authMode"][value="${settings.auth_mode}"]`);
      if (radio) radio.checked = true;
      $("bucketInput").value = settings.bucket_name || "";
      $("prefixInput").value = settings.gcs_prefix || "";
      $("workerProcsInput").value = settings.worker_processes || 4;
      $("dlWorkersInput").value = settings.download_workers || 128;
      $("ulWorkersInput").value = settings.upload_workers || 128;
      $("cpuLimitRange").value = settings.cpu_limit_pct || 85;
      $("cpuLimitLabel").textContent = `${settings.cpu_limit_pct || 85}%`;
      setActivePresetUI(settings.aggressiveness || "aggressive");
      $("retriesInput").value = settings.max_retries || 5;
      $("skipExistingInput").checked = Boolean(settings.skip_existing);
      $("verifySslInput").checked = Boolean(settings.verify_ssl);
    }

    // Top bar chips (CPU + Disk + Auth)
    if (system) {
      const cpu = Number(system.cpu_percent || 0);
      const cpuChip = $("cpuChip");
      const cpuDot = $("cpuChipDot");
      const thr = system.throttling ? ` • Guard ${system.throttle_delay_ms}ms` : "";
      $("cpuChipText").textContent = `CPU: ${cpu.toFixed(0)}% (${system.cpu_count}c)${thr}`;
      if (cpu >= 85 || system.throttling) {
        cpuChip.className = "status-chip chip-warn";
        cpuDot.className = "dot dot-yellow";
      } else {
        cpuChip.className = "status-chip chip-neutral";
        cpuDot.className = "dot dot-green";
      }
    }
    $("diskChipText").textContent = `Local Free: ${fmtBytes(disk.disk_free_bytes)} (${disk.staged_files} staged)`;
    const authChip = $("authChipBtn");
    const authDot = $("authChipDot");
    authChip.className = "status-chip " + (auth.authenticated ? "chip-ok" : "chip-warn");
    authDot.className = "dot " + (auth.authenticated ? "dot-green" : "dot-yellow");
    $("authChipText").textContent = auth.authenticated
      ? `${auth.active_mode === "vm_service_account" ? "VM SA" : "gcloud"}: ${auth.active_account || "Ready"}`
      : `Auth required (${auth.active_mode === "vm_service_account" ? "VM SA" : "gcloud"})`;

    $("vmSaDetail").textContent = auth.vm_service_account.detail;
    $("gcloudDetail").textContent = auth.gcloud_adc.detail;

    // Update gcloud badge & button dynamically based on auth status
    const gcloudBadge = $("gcloudAuthBadge");
    const gcloudBtn = $("openGcloudModalBtn");
    if (auth.gcloud_adc.available) {
      gcloudBadge.className = "badge badge-green";
      gcloudBadge.textContent = "✓ Authenticated";
      gcloudBtn.className = "btn btn-outlined btn-xs";
      gcloudBtn.textContent = "Re-authenticate";
    } else {
      gcloudBadge.className = "badge badge-yellow";
      gcloudBadge.textContent = "Not signed in";
      gcloudBtn.className = "btn btn-tonal btn-xs";
      gcloudBtn.textContent = "Authenticate";
    }

    // KPI Cards
    const totalFiles = Number(summary.total_files || 0);
    const doneFiles = Number(summary.verified_files || 0) + Number(summary.skipped_files || 0);
    const pct = fmtPct(doneFiles, totalFiles);

    $("kpiManifests").textContent = Number(summary.total_manifests || 0).toLocaleString();
    $("kpiManifestsSub").textContent = `${totalFiles.toLocaleString()} total files discovered`;
    $("kpiDownloadSpeed").textContent = fmtSpeed(live.download_bps);
    $("kpiDownloadTotal").textContent = `${fmtBytes(summary.bytes_downloaded)} downloaded`;
    $("kpiUploadSpeed").textContent = fmtSpeed(live.upload_bps);
    $("kpiUploadTotal").textContent = `${fmtBytes(summary.bytes_uploaded)} verified in GCS`;
    $("kpiCompletion").textContent = `${pct}%`;
    $("kpiCompletionSub").textContent = `${doneFiles.toLocaleString()} / ${totalFiles.toLocaleString()} files done`;
    $("kpiFailed").textContent = Number(summary.failed_files || 0).toLocaleString();
    $("kpiFailed").className = "kpi-value " + (summary.failed_files > 0 ? "text-red" : "");
    $("kpiStagedSub").textContent = `${disk.staged_files} files (${fmtBytes(disk.staged_bytes)}) in staging`;

    // Jobs list (with client-side status + search filter over all persisted jobs)
    state.jobsCache = jobs;
    const q = state.jobSearch.toLowerCase();
    const filteredJobs = jobs.filter((j) => {
      if (state.jobStatusFilter !== "all") {
        if (state.jobStatusFilter === "failed") {
          if (j.status !== "failed" && j.status !== "completed_with_errors") return false;
        } else if (state.jobStatusFilter === "running") {
          if (j.status !== "running" && j.status !== "parsing") return false;
        } else if (j.status !== state.jobStatusFilter) {
          return false;
        }
      }
      if (q) {
        const hay = `${j.name} ${j.id} ${j.bucket_name} ${j.gcs_prefix}`.toLowerCase();
        if (!hay.includes(q)) return false;
      }
      return true;
    });

    $("jobCountBadge").textContent =
      filteredJobs.length === jobs.length
        ? `${jobs.length} job${jobs.length === 1 ? "" : "s"}`
        : `${filteredJobs.length} of ${jobs.length} jobs`;

    const listEl = $("jobsList");
    if (!jobs.length) {
      listEl.innerHTML = `<div class="empty-state">No transfer jobs yet. Paste or upload DASH MPD URLs on the left to start.</div>`;
    } else if (!filteredJobs.length) {
      listEl.innerHTML = `<div class="empty-state">No jobs match the current filter.</div>`;
    } else {
      if (!state.selectedJobId || !jobs.some((j) => j.id === state.selectedJobId)) {
        state.selectedJobId = filteredJobs[0].id;
      }
      listEl.innerHTML = filteredJobs
        .map((j) => {
          const total = j.total_files || 0;
          const done = (j.verified_files || 0) + (j.skipped_files || 0);
          const pctDone = total > 0 ? Math.min(100, (done / total) * 100) : 0;
          const pctFail = total > 0 ? Math.min(100 - pctDone, ((j.failed_files || 0) / total) * 100) : 0;
          const isSel = j.id === state.selectedJobId;
          const liveStr = j.live && j.live.running
            ? `DL ${fmtSpeed(j.live.download_bps)} &bull; UL ${fmtSpeed(j.live.upload_bps)}`
            : `gs://${escapeHtml(j.bucket_name)}${j.gcs_prefix ? "/" + escapeHtml(j.gcs_prefix) : ""}`;
          const bUl = Number(j.bytes_uploaded || 0);
          const bDl = Number(j.bytes_downloaded || 0);
          const volStr = bUl > 0
            ? `${fmtBytes(bUl)} verified`
            : (bDl > 0 ? `${fmtBytes(bDl)} DL` : "0 B");
          return `
            <div class="job-item ${isSel ? "selected" : ""}" data-job-id="${j.id}">
              <div class="job-item-top">
                <span class="job-item-name">${escapeHtml(j.name)}</span>
                ${statusBadge(j.status)}
              </div>
              <div class="job-item-meta">
                <span>${j.parsed_manifests}/${j.total_manifests} MPDs</span>
                <span>${done}/${total} files</span>
                <span>${volStr}</span>
                <span>${liveStr}</span>
              </div>
              <div class="progress-track">
                <div class="progress-fill fill-green" style="width:${pctDone.toFixed(1)}%"></div>
                <div class="progress-fill fill-red" style="width:${pctFail.toFixed(1)}%"></div>
              </div>
              <div class="job-item-actions">
                ${buildJobActionButtons(j)}
              </div>
            </div>
          `;
        })
        .join("");
    }
  }

  // ------------------------------------------------------------------
  // Render Job Detail & Throughput Chart
  // ------------------------------------------------------------------
  async function refreshSelectedJob() {
    if (!state.selectedJobId) {
      $("detailEmpty").classList.remove("hidden");
      $("detailContent").classList.add("hidden");
      return;
    }
    try {
      const data = await apiJson(`/api/jobs/${state.selectedJobId}?manifest_limit=1`);
      renderJobDetail(data);
      await Promise.all([refreshJobManifests(), refreshJobTasks()]);
    } catch {
      // Job may have been deleted
    }
  }

  function renderJobDetail(data) {
    const { job, live, metrics } = data;
    $("detailEmpty").classList.add("hidden");
    $("detailContent").classList.remove("hidden");

    $("detailJobTitle").textContent = job.name;
    const modeStr = job.bypass_parsing ? "Direct (bypass parsing)" : "MPD Parser";
    const procs = job.worker_processes || 1;
    const cpuCap = job.cpu_limit_pct || 85;
    const errPart = job.error_message ? ` • ${job.error_message}` : "";
    $("detailJobMeta").textContent =
      `ID: ${job.id} • gs://${job.bucket_name}${job.gcs_prefix ? "/" + job.gcs_prefix : ""} • ${modeStr} • ${procs} proc(s), ${job.download_workers} DL / ${job.upload_workers} UL • CPU cap ${cpuCap}%${errPart}`;

    // Action buttons
    $("detailActions").innerHTML = buildJobActionButtons(job);

    // Per-job transfer summary strip
    const bDl = Number(job.bytes_downloaded || 0);
    const bUl = Number(job.bytes_uploaded || 0);
    const dlCnt = Number(job.downloaded_files || 0);
    const verCnt = Number(job.verified_files || 0);
    const skipCnt = Number(job.skipped_files || 0);
    const dedupCnt = Number(job.deduped_files || 0);
    const createdAt = Number(job.created_at || 0);
    const endAt = job.finished_at
      ? Number(job.finished_at)
      : (live && live.running ? Date.now() / 1000 : Number(job.updated_at || createdAt));
    const durSec = createdAt > 0 ? Math.max(0, endAt - createdAt) : 0;
    const avgBps = durSec > 0 && bUl > 0 ? bUl / durSec : 0;

    $("detailBytesDl").textContent = fmtBytes(bDl);
    $("detailDlFilesSub").textContent = `${dlCnt.toLocaleString()} downloaded`;
    $("detailBytesUl").textContent = fmtBytes(bUl);
    $("detailUlFilesSub").textContent = `${verCnt.toLocaleString()} verified in GCS`;
    $("detailDuration").textContent = fmtDuration(durSec);
    $("detailAvgSpeedSub").textContent = avgBps > 0 ? `Avg ${fmtSpeed(avgBps)}` : "Avg —";
    $("detailSkippedDedup").textContent = (skipCnt + dedupCnt).toLocaleString();
    $("detailSkippedDedupSub").textContent = `${skipCnt.toLocaleString()} skipped • ${dedupCnt.toLocaleString()} shared`;

    // Progress bars
    const total = job.total_files || 0;
    const verified = (job.verified_files || 0) + (job.skipped_files || 0);
    const failed = job.failed_files || 0;
    const staged = Math.max(0, (job.downloaded_files || 0) - (job.verified_files || 0));
    const pending = Math.max(0, total - verified - failed - staged);

    const pVer = total ? (verified / total) * 100 : 0;
    const pStg = total ? (staged / total) * 100 : 0;
    const pFail = total ? (failed / total) * 100 : 0;

    $("barVerified").style.width = `${pVer.toFixed(2)}%`;
    $("barDownloaded").style.width = `${pStg.toFixed(2)}%`;
    $("barFailed").style.width = `${pFail.toFixed(2)}%`;

    $("cntVerified").textContent = verified.toLocaleString();
    $("cntStaged").textContent = staged.toLocaleString();
    $("cntFailed").textContent = failed.toLocaleString();
    $("cntPending").textContent = pending.toLocaleString();

    const pct = fmtPct(verified, total);
    const deduped = Number(job.deduped_files || 0);
    const dedupNote = deduped > 0 ? ` • ${deduped.toLocaleString()} shared deduped` : "";
    $("detailProgressText").textContent = `${verified.toLocaleString()} / ${total.toLocaleString()} files verified (${pct}%)${dedupNote}`;
    $("detailSpeedText").textContent = `DL ${fmtSpeed(live.download_bps)} • UL ${fmtSpeed(live.upload_bps)} • ${live.active_downloads} DL / ${live.active_uploads} UL active`;

    const manifestsTotal = Number(data.manifests_total ?? job.total_manifests ?? 0);
    $("tabManifestCount").textContent = manifestsTotal.toLocaleString();
    $("tabTaskCount").textContent = total.toLocaleString();

    drawSpeedChart(metrics);
  }

  async function refreshJobManifests() {
    if (!state.selectedJobId) return;
    const params = new URLSearchParams({
      completeness: state.manifestCompleteness,
      search: state.manifestSearch,
      limit: String(state.manifestLimit),
      offset: String(state.manifestOffset),
    });
    const res = await apiJson(`/api/jobs/${state.selectedJobId}/manifests?${params}`);
    const tbody = $("manifestsTbody");
    if (!res.manifests.length) {
      tbody.innerHTML = `<tr><td colspan="8" class="empty-state">No manifests match the current filter.</td></tr>`;
    } else {
      tbody.innerHTML = res.manifests
        .map((m) => {
          const exp = Number(m.expected_files || 0);
          const shared = Number(m.deduped_files || 0);
          const done = Number(m.done_files ?? ((m.verified_files || 0) + (m.skipped_files || 0)));
          const fail = Number(m.failed_files || 0);
          const miss = Number(m.missing_files ?? Math.max(0, exp - done - fail));
          const detailText = m.error || m.warnings || (m.is_complete ? "Complete" : (m.status === "parsed" ? `${miss} incomplete` : m.status));
          return `
            <tr>
              <td class="mono-cell">${escapeHtml(m.url)}</td>
              <td>${statusBadge(m.status)}</td>
              <td>${exp.toLocaleString()}</td>
              <td>${shared.toLocaleString()}</td>
              <td>${done.toLocaleString()}</td>
              <td class="${fail > 0 ? "err-cell" : ""}">${fail.toLocaleString()}</td>
              <td class="${miss > 0 ? "err-cell" : ""}">${miss.toLocaleString()}</td>
              <td class="${m.error ? "err-cell" : ""}">
                <div>${escapeHtml(detailText)}</div>
                <button type="button" class="btn btn-outlined btn-xs" data-inspect-manifest="${m.id}" data-manifest-url="${escapeHtml(m.url)}" data-has-missing="${(miss > 0 || fail > 0) ? "1" : "0"}">Inspect Tasks</button>
              </td>
            </tr>
          `;
        })
        .join("");
    }
    const start = res.total === 0 ? 0 : res.offset + 1;
    const end = Math.min(res.total, res.offset + res.manifests.length);
    $("manifestsPageInfo").textContent = `Showing ${start}–${end} of ${res.total.toLocaleString()}`;
    $("manifestsPrevBtn").disabled = res.offset === 0;
    $("manifestsNextBtn").disabled = end >= res.total;
  }

  async function refreshJobTasks() {
    if (!state.selectedJobId) return;
    const banner = $("activeManifestFilter");
    if (state.taskManifestId) {
      banner.classList.remove("hidden");
      $("activeManifestLabel").textContent = `Filtered to MPD #${state.taskManifestId}: ${state.taskManifestUrl}`;
    } else {
      banner.classList.add("hidden");
    }
    const params = new URLSearchParams({
      status: state.taskStatusFilter,
      search: state.taskSearch,
      limit: String(state.taskLimit),
      offset: String(state.taskOffset),
    });
    if (state.taskManifestId) {
      params.set("manifest_id", String(state.taskManifestId));
    }
    const res = await apiJson(`/api/jobs/${state.selectedJobId}/tasks?${params}`);
    const tbody = $("tasksTbody");
    if (!res.tasks.length) {
      tbody.innerHTML = `<tr><td colspan="7" class="empty-state">No tasks match the current filter.</td></tr>`;
    } else {
      tbody.innerHTML = res.tasks
        .map(
          (t) => `
        <tr>
          <td>${statusBadge(t.status)}</td>
          <td class="mono-cell" title="${escapeHtml(t.url)}">${escapeHtml(t.gcs_object_path)}</td>
          <td class="mono-cell">${escapeHtml(t.manifest_url || (t.manifest_id ? `#${t.manifest_id}` : "--"))}</td>
          <td>${t.size_bytes ? fmtBytes(t.size_bytes) : "--"}</td>
          <td class="mono-cell">${escapeHtml(t.crc32c_b64 || "--")}</td>
          <td>${t.attempts}/${t.max_retries}</td>
          <td class="err-cell">${escapeHtml(t.last_error || "")}</td>
        </tr>
      `
        )
        .join("");
    }
    const start = res.total === 0 ? 0 : res.offset + 1;
    const end = Math.min(res.total, res.offset + res.tasks.length);
    $("tasksPageInfo").textContent = `Showing ${start}–${end} of ${res.total.toLocaleString()}`;
    $("tasksPrevBtn").disabled = res.offset === 0;
    $("tasksNextBtn").disabled = end >= res.total;
  }

  function drawSpeedChart(metrics) {
    const canvas = $("speedChart");
    const ctx = canvas.getContext("2d");
    const dpr = window.devicePixelRatio || 1;
    const w = canvas.clientWidth || 600;
    const h = 130;
    canvas.width = w * dpr;
    canvas.height = h * dpr;
    ctx.scale(dpr, dpr);

    ctx.clearRect(0, 0, w, h);

    const padL = 44, padR = 12, padT = 10, padB = 20;
    const plotW = w - padL - padR;
    const plotH = h - padT - padB;

    const points = metrics && metrics.length ? metrics : [{ download_bps: 0, upload_bps: 0 }];
    const dlVals = points.map((p) => p.download_bps / (1024 * 1024));
    const ulVals = points.map((p) => p.upload_bps / (1024 * 1024));
    const maxVal = Math.max(1, ...dlVals, ...ulVals) * 1.15;

    // Horizontal grid lines
    ctx.strokeStyle = "#e8eaed";
    ctx.fillStyle = "#5f6368";
    ctx.font = "11px Roboto, sans-serif";
    ctx.lineWidth = 1;
    for (let i = 0; i <= 3; i++) {
      const y = padT + (plotH * i) / 3;
      ctx.beginPath();
      ctx.moveTo(padL, y);
      ctx.lineTo(w - padR, y);
      ctx.stroke();
      const label = (maxVal * (1 - i / 3)).toFixed(1);
      ctx.fillText(label, 4, y + 4);
    }

    function plotLine(vals, color, fill) {
      if (vals.length < 2) return;
      ctx.beginPath();
      vals.forEach((v, i) => {
        const x = padL + (i / (vals.length - 1)) * plotW;
        const y = padT + plotH - (v / maxVal) * plotH;
        if (i === 0) ctx.moveTo(x, y);
        else ctx.lineTo(x, y);
      });
      ctx.strokeStyle = color;
      ctx.lineWidth = 2;
      ctx.stroke();

      ctx.lineTo(padL + plotW, padT + plotH);
      ctx.lineTo(padL, padT + plotH);
      ctx.closePath();
      ctx.fillStyle = fill;
      ctx.fill();
    }

    plotLine(dlVals, "#1a73e8", "rgba(26, 115, 232, 0.10)");
    plotLine(ulVals, "#1e8e3e", "rgba(30, 142, 62, 0.10)");
  }

  // ------------------------------------------------------------------
  // Polling loop
  // ------------------------------------------------------------------
  async function poll() {
    try {
      const ov = await apiJson("/api/overview");
      renderOverview(ov);
      if (state.selectedJobId) {
        await refreshSelectedJob();
      }
    } catch (err) {
      console.error("Poll failed:", err);
    }
  }

  // ------------------------------------------------------------------
  // Event Wiring
  // ------------------------------------------------------------------
  function bindEvents() {
    // Auth radio change saves mode immediately
    document.querySelectorAll('input[name="authMode"]').forEach((r) => {
      r.addEventListener("change", async () => {
        await apiJson("/api/settings", {
          method: "PUT",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ auth_mode: getSelectedAuthMode() }),
        });
        poll();
      });
    });

    $("authChipBtn").addEventListener("click", () => {
      $("authSection").scrollIntoView({ behavior: "smooth" });
    });

    $("logoutBtn").addEventListener("click", async () => {
      await fetch("/api/logout", { method: "POST" });
      window.location.replace("/login");
    });

    // Change Password modal wiring
    function closeChangePwModal() {
      $("changePwModal").classList.add("hidden");
      $("changePwForm").reset();
      $("changePwError").classList.add("hidden");
      $("changePwSuccess").classList.add("hidden");
    }
    $("changePwBtn").addEventListener("click", () => {
      $("changePwForm").reset();
      $("changePwError").classList.add("hidden");
      $("changePwSuccess").classList.add("hidden");
      $("changePwModal").classList.remove("hidden");
      $("curPwInput").focus();
    });
    $("closeChangePwModalBtn").addEventListener("click", closeChangePwModal);
    $("cancelChangePwBtn").addEventListener("click", closeChangePwModal);

    $("changePwForm").addEventListener("submit", async (e) => {
      e.preventDefault();
      const errBox = $("changePwError");
      const okBox = $("changePwSuccess");
      errBox.classList.add("hidden");
      okBox.classList.add("hidden");

      const curPw = $("curPwInput").value;
      const newPw = $("newPwInput").value;
      const confPw = $("confirmPwInput").value;
      if (newPw.length < 6) {
        errBox.textContent = "New password must be at least 6 characters long.";
        errBox.classList.remove("hidden");
        return;
      }
      if (newPw !== confPw) {
        errBox.textContent = "New password and confirmation do not match.";
        errBox.classList.remove("hidden");
        return;
      }

      const btn = $("submitChangePwBtn");
      btn.disabled = true;
      btn.textContent = "Updating...";
      try {
        const resp = await fetch("/api/change-password", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ current_password: curPw, new_password: newPw }),
        });
        const data = await resp.json().catch(() => ({}));
        if (!resp.ok) {
          throw new Error(data.detail || `HTTP ${resp.status}`);
        }
        okBox.textContent = data.message || "Password updated successfully.";
        okBox.classList.remove("hidden");
        $("changePwForm").reset();
      } catch (err) {
        errBox.textContent = err.message;
        errBox.classList.remove("hidden");
      } finally {
        btn.disabled = false;
        btn.textContent = "Update Password";
      }
    });

    // Aggressiveness preset buttons
    $("aggressivenessPresets").addEventListener("click", async (e) => {
      const btn = e.target.closest(".preset-btn");
      if (!btn) return;
      const key = btn.dataset.preset;
      const cfg = PRESETS[key];
      if (!cfg) return;
      $("workerProcsInput").value = cfg.worker_processes;
      $("dlWorkersInput").value = cfg.download_workers;
      $("ulWorkersInput").value = cfg.upload_workers;
      $("cpuLimitRange").value = cfg.cpu_limit_pct;
      $("cpuLimitLabel").textContent = `${cfg.cpu_limit_pct}%`;
      setActivePresetUI(key);
      await apiJson("/api/settings", {
        method: "PUT",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ aggressiveness: key, ...cfg }),
      });
    });

    // Mark custom when manual worker values are edited
    ["workerProcsInput", "dlWorkersInput", "ulWorkersInput"].forEach((id) => {
      $(id).addEventListener("change", () => setActivePresetUI("custom"));
    });

    // Live CPU guard slider (updates running jobs immediately)
    $("cpuLimitRange").addEventListener("input", () => {
      $("cpuLimitLabel").textContent = `${$("cpuLimitRange").value}%`;
    });
    $("cpuLimitRange").addEventListener("change", async () => {
      const pct = Number($("cpuLimitRange").value || 85);
      await apiJson("/api/settings", {
        method: "PUT",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ cpu_limit_pct: pct }),
      });
    });

    // Save defaults
    $("saveSettingsBtn").addEventListener("click", async () => {
      const fb = $("bucketTestResult");
      fb.className = "inline-feedback";
      fb.textContent = "Saving...";
      try {
        await apiJson("/api/settings", {
          method: "PUT",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            auth_mode: getSelectedAuthMode(),
            bucket_name: $("bucketInput").value.trim(),
            gcs_prefix: $("prefixInput").value.trim(),
            aggressiveness: state.aggressiveness,
            worker_processes: Number($("workerProcsInput").value || 4),
            download_workers: Number($("dlWorkersInput").value || 128),
            upload_workers: Number($("ulWorkersInput").value || 128),
            cpu_limit_pct: Number($("cpuLimitRange").value || 85),
            max_retries: Number($("retriesInput").value || 5),
            skip_existing: $("skipExistingInput").checked,
            verify_ssl: $("verifySslInput").checked,
          }),
        });
        fb.className = "inline-feedback ok";
        fb.textContent = "Defaults saved.";
        poll();
      } catch (err) {
        fb.className = "inline-feedback err";
        fb.textContent = err.message;
      }
    });

    // Test bucket access
    $("testBucketBtn").addEventListener("click", async () => {
      const fb = $("bucketTestResult");
      const bucket = $("bucketInput").value.trim();
      if (!bucket) {
        fb.className = "inline-feedback err";
        fb.textContent = "Enter a bucket name first.";
        return;
      }
      fb.className = "inline-feedback";
      fb.textContent = "Testing bucket IAM permissions...";
      try {
        const res = await apiJson(
          "/api/auth/test-bucket",
          {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ auth_mode: getSelectedAuthMode(), bucket_name: bucket }),
          },
          2
        );
        if (res.ok) {
          fb.className = "inline-feedback ok";
          fb.textContent = res.message;
        } else {
          fb.className = "inline-feedback err";
          fb.textContent = res.error || res.message || "Access check failed";
        }
      } catch (err) {
        fb.className = "inline-feedback err";
        fb.textContent = err.message;
      }
    });

    // Input tabs (Paste vs Upload File)
    document.querySelectorAll(".tab-btn").forEach((btn) => {
      btn.addEventListener("click", () => {
        document.querySelectorAll(".tab-btn").forEach((b) => b.classList.remove("active"));
        document.querySelectorAll(".tab-panel").forEach((p) => p.classList.remove("active"));
        btn.classList.add("active");
        $(btn.dataset.tab).classList.add("active");
      });
    });

    function checkPreParsedHint(text) {
      const hint = $("bypassHint");
      const hasSegments = /\.(m4s|mp4|m4a|m4v|cmfv|cmfa|ts)(\?|$|\s)/i.test(text) || /TsvHttpData-1\.0/i.test(text);
      if (hasSegments) {
        if (!$("bypassParsingInput").checked) {
          $("bypassParsingInput").checked = true;
        }
        hint.textContent = "Detected pre-parsed segment URLs (.m4s/.mp4) — auto-enabled Bypass MPD parsing.";
        hint.classList.remove("hidden");
      } else {
        hint.classList.add("hidden");
      }
    }

    // Live URL counter
    $("urlsTextarea").addEventListener("input", () => {
      const txt = $("urlsTextarea").value;
      const n = countValidUrls(txt);
      $("urlCountBadge").textContent = `${n} URL${n === 1 ? "" : "s"} detected`;
      checkPreParsedHint(txt);
    });

    // Drag-and-drop file upload
    const dz = $("dropZone");
    const fi = $("fileInput");
    dz.addEventListener("click", () => fi.click());
    dz.addEventListener("dragover", (e) => {
      e.preventDefault();
      dz.classList.add("dragover");
    });
    dz.addEventListener("dragleave", () => dz.classList.remove("dragover"));
    dz.addEventListener("drop", (e) => {
      e.preventDefault();
      dz.classList.remove("dragover");
      if (e.dataTransfer.files.length) handleFileSelected(e.dataTransfer.files[0]);
    });
    fi.addEventListener("change", () => {
      if (fi.files.length) handleFileSelected(fi.files[0]);
    });

    function handleFileSelected(file) {
      state.selectedFile = file;
      const reader = new FileReader();
      reader.onload = () => {
        const text = String(reader.result || "");
        const cnt = countValidUrls(text);
        const badge = $("selectedFileBadge");
        badge.textContent = `${file.name} (${cnt} URLs)`;
        badge.classList.remove("hidden");
        checkPreParsedHint(text);
      };
      reader.readAsText(file);
    }

    // Start Transfer Job
    $("startJobBtn").addEventListener("click", async () => {
      const errBox = $("submitError");
      errBox.classList.add("hidden");
      const bucket = $("bucketInput").value.trim();
      if (!bucket) {
        errBox.textContent = "Please enter a destination GCS bucket name.";
        errBox.classList.remove("hidden");
        return;
      }

      const fd = new FormData();
      fd.append("bucket_name", bucket);
      fd.append("gcs_prefix", $("prefixInput").value.trim());
      fd.append("name", $("jobNameInput").value.trim());
      fd.append("urls_text", $("urlsTextarea").value);
      fd.append("auth_mode", getSelectedAuthMode());
      fd.append("aggressiveness", state.aggressiveness);
      fd.append("worker_processes", $("workerProcsInput").value || "4");
      fd.append("download_workers", $("dlWorkersInput").value || "128");
      fd.append("upload_workers", $("ulWorkersInput").value || "128");
      fd.append("cpu_limit_pct", $("cpuLimitRange").value || "85");
      fd.append("max_retries", $("retriesInput").value || "5");
      fd.append("skip_existing", $("skipExistingInput").checked ? "true" : "false");
      fd.append("verify_ssl", $("verifySslInput").checked ? "true" : "false");
      fd.append("bypass_parsing", $("bypassParsingInput").checked ? "true" : "false");
      if (state.selectedFile) {
        fd.append("file", state.selectedFile);
      }

      const btn = $("startJobBtn");
      btn.disabled = true;
      btn.textContent = "Starting Transfer...";
      try {
        const res = await apiJson("/api/jobs", { method: "POST", body: fd });
        state.selectedJobId = res.job_id;
        state.taskOffset = 0;
        $("urlsTextarea").value = "";
        $("urlCountBadge").textContent = "0 URLs detected";
        $("jobNameInput").value = "";
        state.selectedFile = null;
        $("fileInput").value = "";
        $("selectedFileBadge").classList.add("hidden");
        await poll();
      } catch (err) {
        errBox.textContent = err.message;
        errBox.classList.remove("hidden");
      } finally {
        btn.disabled = false;
        btn.textContent = "Start Parallel Transfer";
      }
    });

    // Jobs list filters
    $("jobFilterPills").addEventListener("click", (e) => {
      const pill = e.target.closest(".pill");
      if (!pill) return;
      $("jobFilterPills").querySelectorAll(".pill").forEach((p) => p.classList.remove("active"));
      pill.classList.add("active");
      state.jobStatusFilter = pill.dataset.jstatus;
      poll();
    });
    $("jobSearchInput").addEventListener("input", () => {
      state.jobSearch = $("jobSearchInput").value.trim();
      poll();
    });

    // Edit / Clone / Re-run Job Modal wiring
    function closeJobEditModal() {
      $("jobEditModal").classList.add("hidden");
      state.editingJobId = null;
    }
    $("closeJobEditModalBtn").addEventListener("click", closeJobEditModal);
    $("cancelJobEditBtn").addEventListener("click", closeJobEditModal);

    function collectJobEditPayload(extra = {}) {
      return {
        name: $("editJobName").value.trim(),
        bucket_name: $("editJobBucket").value.trim(),
        gcs_prefix: $("editJobPrefix").value.trim(),
        auth_mode: $("editJobAuthMode").value,
        worker_processes: Number($("editJobProcs").value || 4),
        download_workers: Number($("editJobDl").value || 128),
        upload_workers: Number($("editJobUl").value || 128),
        cpu_limit_pct: Number($("editJobCpu").value || 85),
        max_retries: Number($("editJobRetries").value || 5),
        skip_existing: $("editJobSkipExisting").checked,
        verify_ssl: $("editJobVerifySsl").checked,
        ...extra,
      };
    }

    async function submitJobEdit(endpoint, method, payload) {
      const errBox = $("jobEditError");
      errBox.classList.add("hidden");
      if (!payload.bucket_name) {
        errBox.textContent = "Destination GCS bucket is required.";
        errBox.classList.remove("hidden");
        return;
      }
      try {
        const res = await apiJson(endpoint, {
          method,
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(payload),
        });
        if (res.job_id) state.selectedJobId = res.job_id;
        closeJobEditModal();
        poll();
      } catch (err) {
        errBox.textContent = err.message;
        errBox.classList.remove("hidden");
      }
    }

    $("confirmCloneJobBtn").addEventListener("click", () => {
      if (!state.editingJobId) return;
      submitJobEdit(
        `/api/jobs/${state.editingJobId}/clone`,
        "POST",
        collectJobEditPayload({ auto_start: true })
      );
    });
    $("confirmSaveResumeBtn").addEventListener("click", () => {
      if (!state.editingJobId) return;
      submitJobEdit(
        `/api/jobs/${state.editingJobId}`,
        "PUT",
        collectJobEditPayload({ auto_start: true, reset_all_tasks: false })
      );
    });
    $("confirmRerunFreshBtn").addEventListener("click", () => {
      if (!state.editingJobId) return;
      submitJobEdit(
        `/api/jobs/${state.editingJobId}/rerun`,
        "POST",
        collectJobEditPayload({ auto_start: true, reset_all_tasks: true })
      );
    });

    // Job selection & inline job card actions (Pause / Resume / Stop / Retry / Delete)
    $("jobsList").addEventListener("click", async (e) => {
      const btn = e.target.closest("button[data-action]");
      if (btn) {
        e.stopPropagation();
        await runJobAction(btn.dataset.jobId, btn.dataset.action);
        return;
      }
      const card = e.target.closest(".job-item");
      if (!card) return;
      state.selectedJobId = card.dataset.jobId;
      state.taskManifestId = null;
      state.taskManifestUrl = "";
      state.taskOffset = 0;
      state.manifestOffset = 0;
      poll();
    });

    $("exportJobsCsvBtn").addEventListener("click", () => {
      window.location.href = "/api/jobs/report.csv";
    });

    $("compactDbBtn").addEventListener("click", async () => {
      const btn = $("compactDbBtn");
      btn.disabled = true;
      btn.textContent = "Compacting...";
      try {
        const res = await apiJson("/api/maintenance/compact", { method: "POST" });
        btn.textContent = `Pruned ${Number(res.rows_pruned || 0).toLocaleString()} rows`;
        setTimeout(() => { btn.textContent = "Compact DB"; }, 3000);
        poll();
      } catch {
        btn.textContent = "Compact DB";
      } finally {
        btn.disabled = false;
      }
    });

    // Manifest filters, pagination, CSV export & drill-down
    $("manifestFilterPills").addEventListener("click", (e) => {
      const pill = e.target.closest(".pill");
      if (!pill) return;
      $("manifestFilterPills").querySelectorAll(".pill").forEach((p) => p.classList.remove("active"));
      pill.classList.add("active");
      state.manifestCompleteness = pill.dataset.completeness;
      state.manifestOffset = 0;
      refreshJobManifests();
    });

    let mSearchDebounce;
    $("manifestSearchInput").addEventListener("input", () => {
      clearTimeout(mSearchDebounce);
      mSearchDebounce = setTimeout(() => {
        state.manifestSearch = $("manifestSearchInput").value.trim();
        state.manifestOffset = 0;
        refreshJobManifests();
      }, 250);
    });

    $("manifestsPrevBtn").addEventListener("click", () => {
      state.manifestOffset = Math.max(0, state.manifestOffset - state.manifestLimit);
      refreshJobManifests();
    });
    $("manifestsNextBtn").addEventListener("click", () => {
      state.manifestOffset += state.manifestLimit;
      refreshJobManifests();
    });

    $("exportManifestsCsvBtn").addEventListener("click", () => {
      if (!state.selectedJobId) return;
      const onlyInc = state.manifestCompleteness === "incomplete" ? "true" : "false";
      window.location.href = `/api/jobs/${state.selectedJobId}/report/manifests.csv?only_incomplete=${onlyInc}`;
    });
    $("exportMissingCsvBtn").addEventListener("click", () => {
      if (!state.selectedJobId) return;
      window.location.href = `/api/jobs/${state.selectedJobId}/report/missing-segments.csv`;
    });

    $("manifestsTbody").addEventListener("click", (e) => {
      const btn = e.target.closest("button[data-inspect-manifest]");
      if (!btn) return;
      state.taskManifestId = Number(btn.dataset.inspectManifest);
      state.taskManifestUrl = btn.dataset.manifestUrl || "";
      state.taskStatusFilter = btn.dataset.hasMissing === "1" ? "incomplete" : "all";
      state.taskOffset = 0;
      $("taskFilterPills").querySelectorAll(".pill").forEach((p) => {
        p.classList.toggle("active", p.dataset.status === state.taskStatusFilter);
      });
      document.querySelectorAll(".sub-tab-btn").forEach((b) => {
        b.classList.toggle("active", b.dataset.subtab === "tasksPane");
      });
      document.querySelectorAll(".sub-pane").forEach((p) => {
        p.classList.toggle("active", p.id === "tasksPane");
      });
      refreshJobTasks();
    });

    $("clearManifestFilterBtn").addEventListener("click", () => {
      state.taskManifestId = null;
      state.taskManifestUrl = "";
      state.taskOffset = 0;
      refreshJobTasks();
    });

    // Job detail actions
    $("detailActions").addEventListener("click", async (e) => {
      const btn = e.target.closest("button[data-action]");
      if (!btn || !state.selectedJobId) return;
      await runJobAction(btn.dataset.jobId || state.selectedJobId, btn.dataset.action);
    });

    // Sub-tabs (Manifests vs Tasks)
    document.querySelectorAll(".sub-tab-btn").forEach((btn) => {
      btn.addEventListener("click", () => {
        document.querySelectorAll(".sub-tab-btn").forEach((b) => b.classList.remove("active"));
        document.querySelectorAll(".sub-pane").forEach((p) => p.classList.remove("active"));
        btn.classList.add("active");
        $(btn.dataset.subtab).classList.add("active");
      });
    });

    // Task status filters
    $("taskFilterPills").addEventListener("click", (e) => {
      const pill = e.target.closest(".pill");
      if (!pill) return;
      $("taskFilterPills").querySelectorAll(".pill").forEach((p) => p.classList.remove("active"));
      pill.classList.add("active");
      state.taskStatusFilter = pill.dataset.status;
      state.taskOffset = 0;
      refreshJobTasks();
    });

    let searchDebounce;
    $("taskSearchInput").addEventListener("input", () => {
      clearTimeout(searchDebounce);
      searchDebounce = setTimeout(() => {
        state.taskSearch = $("taskSearchInput").value.trim();
        state.taskOffset = 0;
        refreshJobTasks();
      }, 250);
    });

    $("tasksPrevBtn").addEventListener("click", () => {
      state.taskOffset = Math.max(0, state.taskOffset - state.taskLimit);
      refreshJobTasks();
    });
    $("tasksNextBtn").addEventListener("click", () => {
      state.taskOffset += state.taskLimit;
      refreshJobTasks();
    });

    // gcloud Auth Modal
    const modal = $("gcloudModal");
    function resetGcloudModalUI() {
      $("gcloudSuccessBox").classList.add("hidden");
      $("gcloudUrlBox").classList.add("hidden");
      $("gcloudCodeBox").classList.add("hidden");
      $("gcloudLogPre").classList.add("hidden");
      $("gcloudLogPre").textContent = "";
      $("gcloudUrlInput").value = "";
      $("gcloudCodeInput").value = "";
      $("gcloudStatusMsg").className = "inline-feedback";
      $("gcloudStatusMsg").textContent = "";
    }

    $("openGcloudModalBtn").addEventListener("click", (e) => {
      e.preventDefault();
      e.stopPropagation();
      const radio = document.querySelector('input[name="authMode"][value="gcloud_adc"]');
      if (radio) radio.checked = true;
      resetGcloudModalUI();
      modal.classList.remove("hidden");
    });

    function closeGcloudModal() {
      modal.classList.add("hidden");
      if (state.gcloudPollTimer) {
        clearInterval(state.gcloudPollTimer);
        state.gcloudPollTimer = null;
      }
      poll();
    }
    $("closeGcloudModalBtn").addEventListener("click", closeGcloudModal);
    $("gcloudContinueBtn").addEventListener("click", closeGcloudModal);

    // Copy URL button with HTTP-safe fallback
    $("copyGcloudUrlBtn").addEventListener("click", async () => {
      const url = $("gcloudUrlInput").value;
      if (!url) return;
      const btn = $("copyGcloudUrlBtn");
      try {
        if (navigator.clipboard && window.isSecureContext) {
          await navigator.clipboard.writeText(url);
        } else {
          const ta = document.createElement("textarea");
          ta.value = url;
          ta.style.position = "fixed";
          ta.style.opacity = "0";
          document.body.appendChild(ta);
          ta.focus();
          ta.select();
          document.execCommand("copy");
          document.body.removeChild(ta);
        }
        btn.textContent = "Copied!";
        setTimeout(() => { btn.textContent = "Copy URL"; }, 2000);
      } catch {
        $("gcloudUrlInput").select();
        btn.textContent = "Press Ctrl+C";
        setTimeout(() => { btn.textContent = "Copy URL"; }, 2500);
      }
    });

    $("startGcloudFlowBtn").addEventListener("click", async () => {
      resetGcloudModalUI();
      const msg = $("gcloudStatusMsg");
      msg.className = "inline-feedback";
      msg.textContent = "Starting gcloud auth flow...";
      try {
        const res = await apiJson("/api/auth/gcloud/start", { method: "POST" });
        updateGcloudModalUI(res);
        if (state.gcloudPollTimer) clearInterval(state.gcloudPollTimer);
        state.gcloudPollTimer = setInterval(async () => {
          const st = await apiJson("/api/auth/status?mode=gcloud_adc");
          updateGcloudModalUI(st.gcloud_login_session, st);
          if (!st.gcloud_login_session.active) {
            clearInterval(state.gcloudPollTimer);
            state.gcloudPollTimer = null;
            if (st.gcloud_login_session.status === "success") {
              await apiJson("/api/settings", {
                method: "PUT",
                headers: { "Content-Type": "application/json" },
                body: JSON.stringify({ auth_mode: "gcloud_adc" }),
              });
            }
            poll();
          }
        }, 1200);
      } catch (err) {
        msg.className = "inline-feedback err";
        msg.textContent = err.message;
      }
    });

    $("submitGcloudCodeBtn").addEventListener("click", async () => {
      const code = $("gcloudCodeInput").value.trim();
      const msg = $("gcloudStatusMsg");
      const btn = $("submitGcloudCodeBtn");
      if (!code) {
        msg.className = "inline-feedback err";
        msg.textContent = "Paste the verification code from Google first.";
        return;
      }
      btn.disabled = true;
      btn.textContent = "Verifying...";
      msg.className = "inline-feedback";
      msg.textContent = "Verifying code with gcloud...";
      try {
        const res = await apiJson("/api/auth/gcloud/code", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ code }),
        });
        if (res.gcloud_login_session) {
          updateGcloudModalUI(res.gcloud_login_session, res);
        }
        if (res.authenticated && res.gcloud_login_session?.status === "success") {
          await apiJson("/api/settings", {
            method: "PUT",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ auth_mode: "gcloud_adc" }),
          });
          $("gcloudCodeInput").value = "";
          poll();
        }
      } catch (err) {
        msg.className = "inline-feedback err";
        msg.textContent = err.message;
      } finally {
        btn.disabled = false;
        btn.textContent = "Verify Code";
      }
    });

    $("cancelGcloudFlowBtn").addEventListener("click", async () => {
      await apiJson("/api/auth/gcloud/cancel", { method: "POST" });
      resetGcloudModalUI();
      $("gcloudStatusMsg").textContent = "Flow cancelled.";
    });
  }

  function updateGcloudModalUI(sess, fullStatus = null) {
    if (!sess) return;
    if (sess.output_tail) {
      $("gcloudLogPre").textContent = sess.output_tail;
      $("gcloudLogPre").classList.remove("hidden");
    }
    const msg = $("gcloudStatusMsg");
    if (sess.status === "success") {
      $("gcloudUrlBox").classList.add("hidden");
      $("gcloudCodeBox").classList.add("hidden");
      const acct = fullStatus?.active_account || "gcloud ADC";
      const proj = fullStatus?.active_project ? ` • Project: ${fullStatus.active_project}` : "";
      $("gcloudSuccessDetail").textContent = `Signed in as ${acct}${proj}`;
      $("gcloudSuccessBox").classList.remove("hidden");
      msg.className = "inline-feedback ok";
      msg.textContent = "Credentials saved. Click 'Done & Continue' to proceed.";
      return;
    }

    if (sess.auth_url) {
      $("gcloudAuthLink").href = sess.auth_url;
      $("gcloudUrlInput").value = sess.auth_url;
      $("gcloudUrlBox").classList.remove("hidden");
      $("gcloudCodeBox").classList.remove("hidden");
    }
    if (sess.status === "error") {
      msg.className = "inline-feedback err";
      msg.textContent = sess.error || "gcloud authentication failed.";
    } else if (sess.status === "waiting_for_code") {
      msg.className = "inline-feedback";
      msg.textContent = sess.auth_url
        ? "Open or copy the Google Sign-In link, then paste the verification code below."
        : "Waiting for gcloud to generate the sign-in URL...";
    }
  }

  // Boot
  bindEvents();
  poll();
  state.pollTimer = setInterval(poll, 2000);
})();
