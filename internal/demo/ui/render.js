// Desaturated identity colors reserved strictly for tracing workers across cards, radix tree, and feed.
const WORKER_PALETTE = [
  '#38bdf8', '#a78bfa', '#2dd4bf', '#fb923c',
  '#f472b6', '#a3e635', '#facc15', '#818cf8'
];
const colorMap = new Map();

function workerColor(id) {
  if (!colorMap.has(id)) {
    colorMap.set(id, WORKER_PALETTE[colorMap.size % WORKER_PALETTE.length]);
  }
  return colorMap.get(id);
}

function escapeHTML(str) {
  return String(str).replace(/[&<>"']/g, c => ({
    '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'
  }[c]));
}

function formatBytes(b) {
  if (b >= 1024 * 1024) return (b / (1024 * 1024)).toFixed(1) + ' MB';
  if (b >= 1024) return (b / 1024).toFixed(1) + ' KB';
  return b + ' B';
}

function ttftColor(ms) {
  if (ms < 60) return 'var(--good)';
  if (ms < 250) return 'var(--warn)';
  return 'var(--bad)';
}

function countWorkerPrefixes(root) {
  const counts = new Map();
  if (!root) return counts;
  const stack = [root];
  while (stack.length > 0) {
    const node = stack.pop();
    if (node.is_endpoint && node.workers) {
      for (const wID of node.workers) {
        counts.set(wID, (counts.get(wID) || 0) + 1);
      }
    }
    if (node.children) {
      for (const ch of node.children) stack.push(ch);
    }
  }
  return counts;
}

function renderKPIs(data) {
  const workers = data.workers || [];
  const healthyCount = workers.filter(w => w.healthy && w.circuit_state !== 'open').length;
  const openCount = workers.filter(w => w.circuit_state === 'open').length;

  const healthEl = document.getElementById('kpiHealth');
  healthEl.textContent = `${healthyCount} / ${workers.length}`;
  healthEl.style.color = healthyCount === workers.length && workers.length > 0
    ? 'var(--text)'
    : (healthyCount === 0 ? 'var(--bad)' : 'var(--warn)');
  document.getElementById('kpiHealthSub').textContent = openCount > 0
    ? `${openCount} circuit breaker open`
    : 'All circuits closed';

  const activeStrat = data.routing.strategy;
  document.getElementById('kpiStratName').textContent = activeStrat;
  const sc = (data.scorecard || []).find(s => s.strategy === activeStrat);
  const ttftEl = document.getElementById('kpiTTFT');
  if (sc && sc.requests > 0 && sc.avg_ttft_ms > 0) {
    ttftEl.textContent = `${Math.round(sc.avg_ttft_ms)} ms`;
    ttftEl.style.color = ttftColor(sc.avg_ttft_ms);
    document.getElementById('kpiMatchSub').textContent = `${Math.round(sc.avg_match_ratio * 100)}% avg prefix match · ${sc.requests} reqs`;
  } else {
    ttftEl.textContent = '—';
    ttftEl.style.color = 'var(--text)';
    document.getElementById('kpiMatchSub').textContent = 'Send a preset to measure';
  }

  let totalHit = 0;
  let totalPrompt = 0;
  for (const w of workers) {
    totalHit += w.cache_hit_bytes || 0;
    totalPrompt += w.total_prompt_bytes || 0;
  }
  const hitEl = document.getElementById('kpiCacheHit');
  if (totalPrompt > 0) {
    const pct = Math.round((totalHit / totalPrompt) * 100);
    hitEl.textContent = `${pct}%`;
    hitEl.style.color = pct >= 60 ? 'var(--good)' : 'var(--text)';
  } else {
    hitEl.textContent = '—';
    hitEl.style.color = 'var(--text)';
  }
  document.getElementById('kpiCacheBytes').textContent = `${formatBytes(totalHit)} reused / ${formatBytes(totalPrompt)} total`;

  const totalRetries = (data.scorecard || []).reduce((acc, s) => acc + (s.retries || 0), 0);
  document.getElementById('kpiAdmission').textContent = `${data.admission.inflight} / ${data.admission.max_concurrent}`;
  document.getElementById('kpiAdmissionSub').textContent =
    `Queue ${data.admission.queue_depth} · Retries ${totalRetries} · Drift ${data.admission.drift_events || 0} (${data.admission.drift_pruned || 0} pruned)`;
}

function renderWorkers(workers, prefixCounts) {
  document.getElementById('workerCount').textContent = workers.length;
  document.getElementById('removeLastBtn').disabled = workers.length === 0;

  let totalInflight = 0;
  let totalCached = 0;
  for (const w of workers) {
    totalInflight += w.inflight || 0;
    totalCached += (prefixCounts && prefixCounts.get(w.id)) || 0;
  }
  document.getElementById('clusterCapacityMeta').textContent =
    `${totalInflight} inflight · ${totalCached} cached endpoints across cluster`;

  const grid = document.getElementById('workersGrid');
  if (workers.length === 0) {
    grid.innerHTML = '<div class="panel-desc">No workers running. Click "+ Add Worker" to spin one up.</div>';
    return;
  }

  grid.innerHTML = workers.map(w => {
    const col = workerColor(w.id);
    const degraded = !w.healthy || w.circuit_state === 'open' || w.fail_rate > 0;
    const healthClass = w.healthy ? 'status-ok' : 'status-bad';
    const cbClass = w.circuit_state === 'closed' ? '' : (w.circuit_state === 'half_open' ? 'status-warn' : 'status-bad');
    const inflightPct = Math.min(100, (w.inflight / 6) * 100);
    const hitPct = Math.round(w.cache_hit_pct || 0);
    const cachedCount = (prefixCounts && prefixCounts.get(w.id)) || 0;

    return `
      <div class="worker-card ${degraded ? 'degraded' : ''}">
        <div class="worker-head">
          <div>
            <div class="worker-name">
              <span class="dot" style="background:${col}"></span>
              <span>${escapeHTML(w.id)}</span>
            </div>
            <div class="worker-addr mono">${escapeHTML(w.url.replace('http://', ''))}</div>
          </div>
          <div class="status-line">
            <span class="${healthClass}">${w.healthy ? 'Healthy' : 'Unhealthy'}</span>
            <span style="color:var(--muted)">·</span>
            <span class="${cbClass}" style="${cbClass ? '' : 'color:var(--muted)'}">CB ${escapeHTML(w.circuit_state)}</span>
          </div>
        </div>

        <div class="worker-meters">
          <div>
            <div class="meter-row">
              <span>Inflight</span>
              <strong class="mono tabular">${w.inflight}</strong>
            </div>
            <div class="meter-track">
              <div class="meter-fill" style="width:${inflightPct}%;background:${col}"></div>
            </div>
          </div>

          <div>
            <div class="meter-row">
              <span>KV Cache Hit <span style="color:var(--muted)">(${w.requests} reqs)</span></span>
              <strong class="mono tabular">${hitPct}%</strong>
            </div>
            <div class="meter-track">
              <div class="meter-fill" style="width:${hitPct}%;background:${hitPct >= 50 ? 'var(--good)' : '#52525b'}"></div>
            </div>
          </div>
        </div>

        <div class="worker-foot">
          <span class="mono tabular">${cachedCount} cached ${cachedCount === 1 ? 'prefix' : 'prefixes'}</span>
          <div class="worker-actions">
            <button class="btn ghost xs ${w.unhealthy ? 'state-warn' : ''}" onclick="toggleHealth('${w.id}')">
              ${w.unhealthy ? 'Recover' : 'Fail'}
            </button>
            <button class="btn ghost xs ${w.fail_rate > 0 ? 'state-bad' : ''}" onclick="toggleFailRate('${w.id}')">
              ${w.fail_rate > 0 ? 'Stop 500s' : '500s'}
            </button>
            <button class="btn ghost xs" onclick="wipeWorkerCache('${w.id}')" title="Silently clear this worker's KV cache without notifying the router">
              Wipe
            </button>
            <button class="btn ghost xs" onclick="removeWorker('${w.id}')">Remove</button>
          </div>
        </div>
      </div>`;
  }).join('');
}

function renderScorecard(scorecard, activeStrat) {
  const tbody = document.getElementById('scorecardBody');
  tbody.innerHTML = scorecard.map(s => {
    const active = s.strategy === activeStrat;
    const ttftVal = s.requests > 0 && s.avg_ttft_ms > 0 ? Math.round(s.avg_ttft_ms) : null;
    const color = ttftVal === null ? 'var(--muted)' : ttftColor(ttftVal);
    const match = s.requests > 0 ? `${Math.round(s.avg_match_ratio * 100)}%` : '—';
    return `
      <tr class="${active ? 'active-row' : ''}">
        <td>
          <span style="color:${active ? 'var(--good)' : 'transparent'};margin-right:6px;font-size:9px">●</span>
          <strong>${escapeHTML(s.strategy)}</strong>
        </td>
        <td class="mono tabular num">${s.requests}</td>
        <td class="mono tabular num" style="color:${color};font-weight:600">${ttftVal !== null ? ttftVal + ' ms' : '—'}</td>
        <td class="mono tabular num">${match}</td>
        <td class="mono tabular num" style="color:${s.retries > 0 ? 'var(--warn)' : 'var(--text-2)'}">${s.retries}</td>
      </tr>`;
  }).join('');
}

const EVENTS_COLLAPSED_LIMIT = 6;

function renderEvents(events, expanded) {
  const tbody = document.getElementById('eventsBody');
  const footer = document.getElementById('eventsFooter');
  const wrap = document.getElementById('eventsWrap');
  const list = events || [];

  if (list.length === 0) {
    tbody.innerHTML = '<tr><td colspan="6" style="color:var(--muted);padding:16px 8px">No requests yet.</td></tr>';
    if (footer) footer.classList.add('hidden');
    if (wrap) wrap.classList.remove('expanded');
    return;
  }

  const visible = expanded ? list : list.slice(0, EVENTS_COLLAPSED_LIMIT);
  if (wrap) wrap.classList.toggle('expanded', expanded && list.length > EVENTS_COLLAPSED_LIMIT);

  if (footer) {
    if (list.length > EVENTS_COLLAPSED_LIMIT) {
      footer.classList.remove('hidden');
      document.getElementById('eventsCountLabel').textContent =
        `Showing ${visible.length} of ${list.length} recent requests`;
      document.getElementById('eventsToggleBtn').textContent =
        expanded ? `Collapse to ${EVENTS_COLLAPSED_LIMIT} ▴` : `Show all ${list.length} ▾`;
    } else {
      footer.classList.add('hidden');
    }
  }

  tbody.innerHTML = visible.map(ev => {
    const col = ev.worker_id && ev.worker_id !== 'none' ? workerColor(ev.worker_id) : '#52525b';
    const shortWorker = (ev.worker_id || 'none').replace('worker-', 'w');
    const ttft = ev.ttft_ms || 0;
    const barW = Math.max(3, Math.min(34, (ttft / 550) * 34));
    const barCol = ttftColor(ttft);
    const matchPct = Math.round((ev.prefix_match_ratio || 0) * 100);

    let statusHTML = `<span class="mono tag-muted">${ev.status_code}</span>`;
    if (ev.shed) statusHTML = `<span class="mono tag-warn">503</span>`;
    else if (ev.status_code >= 500) statusHTML = `<span class="mono tag-bad">${ev.status_code}</span>`;
    else if (ev.drift_mode) statusHTML = `<span class="mono tag-warn">drift −${ev.drift_pruned || 0}</span>`;
    else if (ev.retries > 0) statusHTML = `<span class="mono tag-warn">${ev.status_code} ×${ev.retries}</span>`;

    return `
      <tr>
        <td class="snippet" title="${escapeHTML(ev.prompt_snippet || '')}">${escapeHTML(ev.prompt_snippet || '—')}</td>
        <td class="mono tag-muted" title="${escapeHTML(ev.strategy)}">${escapeHTML(ev.strategy)}</td>
        <td title="${escapeHTML(ev.worker_id)}">
          <span class="dot" style="background:${col};vertical-align:middle;margin-right:4px"></span>
          <span class="mono">${escapeHTML(shortWorker)}</span>
        </td>
        <td class="mono tabular num" style="color:${matchPct >= 60 ? 'var(--good)' : 'var(--text-2)'}">${matchPct}%</td>
        <td>
          <div class="ttft-cell">
            <div class="ttft-bar" style="width:${barW}px;background:${barCol}"></div>
            <span class="mono tabular">${ttft > 0 ? Math.round(ttft) + 'ms' : '—'}</span>
          </div>
        </td>
        <td>${statusHTML}</td>
      </tr>`;
  }).join('');
}
