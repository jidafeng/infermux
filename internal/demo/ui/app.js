function makeSystemPrompt(label, intro) {
  const filler = ` [${label} policy block: preserve KV cache locality across multi-turn conversations.] `;
  let s = `${label}: ${intro} `;
  while (s.length < 4096) s += filler;
  return s.slice(0, 4096);
}

const PREFIXES = {
  A: {
    seq: 1,
    sys: makeSystemPrompt('Prefix A', 'You are a concise legal contract reviewer specializing in SaaS agreements.')
  },
  B: {
    seq: 1,
    sys: makeSystemPrompt('Prefix B', 'You are a Go systems engineer reviewing concurrency and HTTP streaming code.')
  },
  C: {
    seq: 1,
    sys: makeSystemPrompt('Prefix C', 'You are a PostgreSQL query planner explaining index scans and join costs.')
  },
  D: {
    seq: 1,
    sys: makeSystemPrompt('Prefix D', 'You are a cloud security analyst triaging IAM policies and audit trail alerts.')
  }
};

let coldSeq = 1;
let knobsDirty = false;
let currentStrategy = 'prefix-aware';
let lastWorkerList = [];
let lastPrefixCounts = new Map();
let lastEventsList = [];
let eventsExpanded = false;

['alphaIn', 'betaIn', 'skewIn'].forEach(id => {
  document.getElementById(id).addEventListener('input', () => { knobsDirty = true; });
});

document.querySelectorAll('#strategySeg button').forEach(btn => {
  btn.addEventListener('click', () => updateRouting({ strategy: btn.dataset.strategy }));
});

document.getElementById('driftSel').addEventListener('change', e => {
  updateRouting({ cache_drift_sync: e.target.value });
});

document.getElementById('applyKnobsBtn').addEventListener('click', () => {
  knobsDirty = false;
  updateRouting({
    alpha_prefix_weight: parseFloat(document.getElementById('alphaIn').value),
    beta_load_weight: parseFloat(document.getElementById('betaIn').value),
    max_load_skew: parseInt(document.getElementById('skewIn').value, 10),
    cache_drift_sync: document.getElementById('driftSel').value
  });
});

function toggleTuningBar() {
  document.getElementById('tuningBar').classList.toggle('hidden');
}

function toggleEventsExpanded() {
  eventsExpanded = !eventsExpanded;
  renderEvents(lastEventsList, eventsExpanded);
}

function showClusterNotice(message) {
  const el = document.getElementById('clusterNotice');
  el.innerHTML =
    `<span>${escapeHTML(message)}</span>` +
    `<button class="btn ghost xs" onclick="clearClusterNotice()" aria-label="Dismiss">✕</button>`;
  el.classList.remove('hidden');
}

function clearClusterNotice() {
  document.getElementById('clusterNotice').classList.add('hidden');
}

function syncPrefixCounters() {
  document.getElementById('cntA').textContent = '#' + PREFIXES.A.seq;
  document.getElementById('cntB').textContent = '#' + PREFIXES.B.seq;
  document.getElementById('cntC').textContent = '#' + PREFIXES.C.seq;
  document.getElementById('cntD').textContent = '#' + PREFIXES.D.seq;
  document.getElementById('cntCold').textContent = '#' + coldSeq;
}

async function postJSON(url, payload) {
  const res = await fetch(url, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: payload ? JSON.stringify(payload) : '{}'
  });
  return res.json();
}

async function updateRouting(patch) {
  await postJSON('/api/demo/routing', patch);
  await pollState();
}

async function addWorker() {
  const added = await postJSON('/api/demo/workers/add');
  if (added && added.id) {
    const nextCount = lastWorkerList.length + 1;
    showClusterNotice(
      `Added ${added.id} (${nextCount} workers active) — click a fresh prefix, Cold Unique, or Hot-Spot Flood ×16 to see load spill onto it.`
    );
  }
  await pollState();
}

async function removeWorker(id) {
  const evicted = lastPrefixCounts.get(id) || 0;
  await postJSON('/api/demo/workers/remove', { id });
  const suffix = evicted > 0
    ? `evicted ${evicted} cached ${evicted === 1 ? 'entry' : 'entries'} from the radix tree — surviving workers will re-warm its prefixes on next click.`
    : 'removed from the pool.';
  showClusterNotice(`Removed ${id} — ${suffix}`);
  await pollState();
}

async function removeLastWorker() {
  if (lastWorkerList.length === 0) return;
  const last = lastWorkerList[lastWorkerList.length - 1];
  await removeWorker(last.id);
}

async function toggleHealth(id) {
  await postJSON('/api/demo/workers/health', { id });
  await pollState();
}

async function toggleFailRate(id) {
  await postJSON('/api/demo/workers/fail-rate', { id });
  await pollState();
}

async function wipeWorkerCache(id) {
  await postJSON('/api/demo/workers/wipe-cache', { id });
  showClusterNotice(
    `Silently wiped ${id}'s KV cache (radix tree still thinks it's warm) — send a matching prefix to watch closed-loop drift sync prune stale entries.`
  );
  await pollState();
}

async function clearPrefixTree() {
  await postJSON('/api/demo/prefix/clear');
  await pollState();
}

async function resetStats() {
  eventsExpanded = false;
  await postJSON('/api/demo/stats/reset');
  await pollState();
}

async function resetAll() {
  const btn = document.getElementById('resetAllBtn');
  btn.disabled = true;
  btn.textContent = 'Resetting…';
  try {
    await postJSON('/api/demo/reset');
    PREFIXES.A.seq = 1;
    PREFIXES.B.seq = 1;
    PREFIXES.C.seq = 1;
    PREFIXES.D.seq = 1;
    coldSeq = 1;
    eventsExpanded = false;
    syncPrefixCounters();
    clearClusterNotice();
    document.getElementById('streamTokens').textContent = 'Select any preset above to stream tokens from a worker.';
    document.getElementById('streamMeta').textContent = '';
    document.getElementById('workloadStatus').textContent =
      'Clean slate — worker caches, radix tree, stats, chaos flags, and preset counters reset.';
    await pollState();
  } finally {
    btn.disabled = false;
    btn.textContent = 'Reset All';
  }
}

async function sendStreamingPrompt(prompt, showLivePreview) {
  const tokensEl = document.getElementById('streamTokens');
  const metaEl = document.getElementById('streamMeta');
  const started = performance.now();
  let ttft = null;

  if (showLivePreview) {
    tokensEl.textContent = 'Streaming…';
    metaEl.textContent = '';
  }

  try {
    const res = await fetch('/v1/completions', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ model: 'mock-llm', prompt, max_tokens: 12, stream: true })
    });

    const worker = res.headers.get('X-Infermux-Worker') || 'none';
    const strat = res.headers.get('X-Infermux-Strategy') || currentStrategy;
    const ratio = res.headers.get('X-Infermux-Prefix-Match-Ratio') || '0.00';

    if (!res.ok) {
      if (showLivePreview) {
        tokensEl.textContent = `HTTP ${res.status} error`;
        metaEl.textContent = strat;
      }
      return;
    }

    const reader = res.body.getReader();
    const decoder = new TextDecoder();
    let buf = '';
    let out = '';

    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      if (ttft === null) ttft = Math.round(performance.now() - started);
      buf += decoder.decode(value, { stream: true });
      const lines = buf.split('\n');
      buf = lines.pop();
      for (const line of lines) {
        if (!line.startsWith('data: ')) continue;
        const data = line.slice(6).trim();
        if (data === '[DONE]') continue;
        try {
          const parsed = JSON.parse(data);
          const txt = parsed.choices?.[0]?.text || '';
          out += txt;
          if (showLivePreview) {
            tokensEl.textContent = out;
            const matchPct = Math.round(parseFloat(ratio) * 100);
            metaEl.innerHTML =
              `<span class="dot" style="background:${workerColor(worker)}"></span>` +
              `<span>${escapeHTML(worker)}</span>` +
              `<span>· ${matchPct}% match</span>` +
              `<span style="color:${ttftColor(ttft)};font-weight:600">· ${ttft}ms TTFT</span>`;
          }
        } catch (_) {}
      }
    }
  } catch (err) {
    if (showLivePreview) {
      tokensEl.textContent = `Request failed: ${err.message}`;
    }
  }
}

async function sendPrefix(key) {
  const p = PREFIXES[key];
  const n = p.seq++;
  syncPrefixCounters();
  const prompt = `${p.sys} User Question #${n}: summarize clause ${n} briefly.`;
  await sendStreamingPrompt(prompt, true);
  await pollState();
}

async function sendCold() {
  const n = coldSeq++;
  syncPrefixCounters();
  const seed = `ColdPrompt-${n}-${Math.random().toString(36).slice(2, 10)}: `;
  let prompt = seed;
  while (prompt.length < 4096) prompt += `unique-${n}-${prompt.length} `;
  await sendStreamingPrompt(prompt.slice(0, 4096), true);
  await pollState();
}

async function sendBurst() {
  const status = document.getElementById('workloadStatus');
  status.textContent = 'Running 20 concurrent requests (10× Prefix A, 6× Prefix B, 4× Prefix C)…';
  const keys = ['A','A','A','A','A','A','A','A','A','A','B','B','B','B','B','B','C','C','C','C'];
  const tasks = keys.map(k => {
    const p = PREFIXES[k];
    const n = p.seq++;
    const prompt = `${p.sys} Burst Question #${n}: analyze section ${n}.`;
    return sendStreamingPrompt(prompt, false);
  });
  syncPrefixCounters();
  await Promise.all(tasks);
  status.textContent = 'Skewed burst complete — compare Avg TTFT and cache hits in Strategy Comparison.';
  await pollState();
}

async function sendHotSpot() {
  const status = document.getElementById('workloadStatus');
  const workers = lastWorkerList.length || 1;
  status.textContent = `Flooding 16 concurrent Prefix A requests across ${workers} worker${workers === 1 ? '' : 's'}…`;
  const tasks = Array.from({ length: 16 }, () => {
    const p = PREFIXES.A;
    const n = p.seq++;
    const prompt = `${p.sys} Hot-Spot Question #${n}: evaluate clause ${n} under peak load.`;
    return sendStreamingPrompt(prompt, false);
  });
  syncPrefixCounters();
  await Promise.all(tasks);
  status.textContent =
    `Hot-spot flood complete across ${workers} worker${workers === 1 ? '' : 's'} — try adding or removing workers and running again to compare load spillover.`;
  await pollState();
}

async function pollState() {
  try {
    const res = await fetch('/api/demo/state');
    if (!res.ok) return;
    const data = await res.json();

    currentStrategy = data.routing.strategy;
    lastWorkerList = data.workers || [];
    lastPrefixCounts = countWorkerPrefixes(data.radix ? data.radix.root : null);
    lastEventsList = data.events || [];

    document.querySelectorAll('#strategySeg button').forEach(btn => {
      btn.classList.toggle('active', btn.dataset.strategy === currentStrategy);
    });
    document.getElementById('knobsBox').classList.toggle('dimmed', currentStrategy !== 'prefix-aware');

    const a = data.routing.alpha_prefix_weight.toFixed(1);
    const b = data.routing.beta_load_weight.toFixed(1);
    const drift = data.routing.cache_drift_sync || 'auto';
    document.getElementById('tuningSummary').textContent = `α${a} β${b} · skew ${data.routing.max_load_skew} · ${drift}`;

    if (!knobsDirty) {
      document.getElementById('alphaIn').value = data.routing.alpha_prefix_weight.toFixed(2);
      document.getElementById('betaIn').value = data.routing.beta_load_weight.toFixed(2);
      document.getElementById('skewIn').value = data.routing.max_load_skew;
      if (data.routing.cache_drift_sync) {
        document.getElementById('driftSel').value = data.routing.cache_drift_sync;
      }
    }

    renderKPIs(data);
    renderWorkers(lastWorkerList, lastPrefixCounts);
    renderRadixTree(data.radix || {}, workerColor, escapeHTML);
    renderScorecard(data.scorecard || [], currentStrategy);
    renderEvents(lastEventsList, eventsExpanded);
  } catch (_) {}
}

pollState();
setInterval(pollState, 450);
