// Horizontal left-to-right SVG layout & interactive inspector for the compressed radix tree.
let selectedRadixNodeID = null;
let lastRadixNodeMap = new Map();
let lastRadixMeta = { entries: 0, max_entries: 10000, node_count: 1 };
let radixWorkerColorFn = () => '#38bdf8';
let radixEscapeFn = s => String(s);

function selectRadixNode(id) {
  selectedRadixNodeID = id;
  updateRadixInspector();
  document.querySelectorAll('#radixWrap .radix-node').forEach(el => {
    el.classList.toggle('selected', el.dataset.nodeId === id);
  });
}

function closeRadixInspector() {
  selectedRadixNodeID = null;
  const panel = document.getElementById('radixInspector');
  if (panel) panel.classList.add('hidden');
  document.querySelectorAll('#radixWrap .radix-node.selected').forEach(el => {
    el.classList.remove('selected');
  });
}

function updateRadixInspector() {
  const panel = document.getElementById('radixInspector');
  if (!panel) return;
  if (!selectedRadixNodeID || !lastRadixNodeMap.has(selectedRadixNodeID)) {
    panel.classList.add('hidden');
    return;
  }

  const info = lastRadixNodeMap.get(selectedRadixNodeID);
  const n = info.node;
  const titleEl = document.getElementById('inspTitle');
  const metaEl = document.getElementById('inspMeta');
  const workersEl = document.getElementById('inspWorkers');
  const contentEl = document.getElementById('inspContent');

  if (info.level === 0) {
    titleEl.textContent = 'ROOT';
    metaEl.textContent = `${lastRadixMeta.entries} / ${lastRadixMeta.max_entries} entries · ${lastRadixMeta.node_count} nodes · ${(n.children || []).length} top-level branches`;
    workersEl.innerHTML = '';
    contentEl.textContent = 'Root entry point of the compressed radix tree. Click any child node to inspect its compressed edge bytes and cached workers.';
  } else {
    const kind = n.is_endpoint ? 'Cached Prompt Endpoint' : 'Split Shared Prefix';
    const startDepth = n.depth - n.edge_chunks;
    const bytes = n.byte_len || n.edge_chunks * 32;
    titleEl.textContent = kind;
    metaEl.textContent = `${n.edge_chunks} chunks (${bytes} B) · chunk depth ${startDepth} → ${n.depth}`;

    const workers = n.workers || [];
    if (workers.length > 0) {
      workersEl.innerHTML = '<span>Cached on:</span>' + workers.map(wID =>
        `<span class="mono"><span class="dot" style="background:${radixWorkerColorFn(wID)};vertical-align:middle;margin-right:4px"></span>${radixEscapeFn(wID)}</span>`
      ).join('');
    } else {
      workersEl.innerHTML = '<span>No active workers on this node</span>';
    }

    contentEl.textContent = n.content || n.preview || `(${n.edge_chunks} compressed chunks)`;
  }

  panel.classList.remove('hidden');
}

function renderRadixTree(radix, workerColor, escapeHTML) {
  radixWorkerColorFn = workerColor;
  radixEscapeFn = escapeHTML;
  lastRadixMeta = {
    entries: radix.entries || 0,
    max_entries: radix.max_entries || 10000,
    node_count: radix.node_count || 1
  };

  document.getElementById('radixEntries').textContent = lastRadixMeta.entries;
  document.getElementById('radixMax').textContent = lastRadixMeta.max_entries;
  document.getElementById('radixNodes').textContent = lastRadixMeta.node_count;

  const wrap = document.getElementById('radixWrap');
  const root = radix.root;
  if (!root || !root.children || root.children.length === 0) {
    lastRadixNodeMap = new Map();
    closeRadixInspector();
    wrap.innerHTML = '<div class="radix-empty">Empty tree. Click Prefix A twice to see an edge split on the shared 4 KB prefix.</div>';
    return;
  }

  const rootW = 62;
  const edgeGap = 76;
  const nodeW = 176;
  const rowHeight = 60;
  const nodeH = 44;
  const padX = 14;
  const padY = 14;

  let nextRow = 0;
  let maxDepthLevel = 0;
  const nodes = [];
  const links = [];
  const nextMap = new Map();

  function xForLevel(level) {
    if (level === 0) return padX;
    return padX + rootW + edgeGap + (level - 1) * (nodeW + edgeGap);
  }

  function layout(node, level) {
    if (level > maxDepthLevel) maxDepthLevel = level;
    const kids = node.children || [];
    let yCenter;
    if (kids.length === 0) {
      yCenter = padY + nextRow * rowHeight + nodeH / 2;
      nextRow++;
    } else {
      const childYs = kids.map(ch => layout(ch, level + 1));
      yCenter = (childYs[0] + childYs[childYs.length - 1]) / 2;
    }
    const x = xForLevel(level);
    const laid = { node, x, y: yCenter - nodeH / 2, yCenter, level };
    nodes.push(laid);
    nextMap.set(node.id, laid);

    for (const ch of kids) {
      const childLaid = nextMap.get(ch.id);
      if (childLaid) {
        links.push({ from: laid, to: childLaid, chunks: ch.edge_chunks });
      }
    }
    return yCenter;
  }

  layout(root, 0);
  lastRadixNodeMap = nextMap;

  const contentRight = maxDepthLevel === 0
    ? padX + rootW
    : xForLevel(maxDepthLevel) + nodeW;
  const width = Math.max(540, contentRight + padX);
  const height = Math.max(280, padY * 2 + Math.max(1, nextRow) * rowHeight);

  let svg = `<svg viewBox="0 0 ${width} ${height}" style="width:100%;height:auto;max-width:${width}px;display:block" xmlns="http://www.w3.org/2000/svg">`;

  for (const l of links) {
    const x1 = l.from.x + (l.from.level === 0 ? rootW : nodeW);
    const y1 = l.from.yCenter;
    const x2 = l.to.x;
    const y2 = l.to.yCenter;
    const mx = (x1 + x2) / 2;
    svg += `<path d="M ${x1} ${y1} C ${mx} ${y1}, ${mx} ${y2}, ${x2} ${y2}" fill="none" stroke="rgba(255,255,255,0.14)" stroke-width="1.4" />`;
    svg += `<rect x="${mx - 23}" y="${(y1 + y2) / 2 - 9}" width="46" height="17" rx="5" fill="#111113" stroke="rgba(255,255,255,0.12)" />`;
    svg += `<text x="${mx}" y="${(y1 + y2) / 2 + 3}" text-anchor="middle" fill="#a1a1aa" font-size="10" font-family="ui-monospace, monospace">${l.chunks} ch</text>`;
  }

  for (const item of nodes) {
    const n = item.node;
    const selClass = n.id === selectedRadixNodeID ? ' selected' : '';
    if (item.level === 0) {
      svg += `<g class="radix-node${selClass}" data-node-id="${escapeHTML(n.id)}" onclick="selectRadixNode('${escapeHTML(n.id)}')">`;
      svg += `<rect class="node-box" x="${item.x}" y="${item.y + 6}" width="${rootW}" height="32" rx="7" fill="#16161a" stroke="rgba(255,255,255,0.2)" stroke-width="1.2" />`;
      svg += `<text x="${item.x + rootW / 2}" y="${item.y + 26}" text-anchor="middle" fill="#f4f4f5" font-weight="600" font-size="11" font-family="ui-monospace, monospace">ROOT</text>`;
      svg += `</g>`;
      continue;
    }

    const stroke = n.is_endpoint ? 'rgba(255,255,255,0.18)' : 'rgba(255,255,255,0.14)';
    const dash = n.is_endpoint ? '' : 'stroke-dasharray="4 3"';
    const label = escapeHTML((n.preview || `+${n.edge_chunks} chunks`).slice(0, 24));
    svg += `<g class="radix-node${selClass}" data-node-id="${escapeHTML(n.id)}" onclick="selectRadixNode('${escapeHTML(n.id)}')">`;
    svg += `<rect class="node-box" x="${item.x}" y="${item.y}" width="${nodeW}" height="${nodeH}" rx="7" fill="#16161a" stroke="${stroke}" ${dash} stroke-width="1.2" />`;
    svg += `<text x="${item.x + 10}" y="${item.y + 17}" fill="#f4f4f5" font-size="11" font-family="ui-monospace, monospace">${label}</text>`;

    const workers = n.workers || [];
    let wx = item.x + 10;
    for (const wID of workers.slice(0, 4)) {
      const col = workerColor(wID);
      const shortID = wID.replace('worker-', 'w');
      svg += `<rect x="${wx}" y="${item.y + 24}" width="30" height="14" rx="4" fill="${col}" fill-opacity="0.14" stroke="${col}" stroke-opacity="0.55" />`;
      svg += `<text x="${wx + 15}" y="${item.y + 34}" text-anchor="middle" fill="#f4f4f5" font-size="9.5" font-weight="600" font-family="ui-monospace, monospace">${escapeHTML(shortID)}</text>`;
      wx += 34;
    }
    if (workers.length > 4) {
      svg += `<text x="${wx + 3}" y="${item.y + 34}" fill="#71717a" font-size="10">+${workers.length - 4}</text>`;
    }
    svg += `</g>`;
  }

  svg += '</svg>';
  wrap.innerHTML = svg;
  updateRadixInspector();
}
