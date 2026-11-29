// Copyright (c) 2026 Sudesh
// SPDX-License-Identifier: MIT

import {
  apiFetch, wsUrl, esc, formatBytes, formatNum, formatMs, formatTime,
  highlightJson, toHexDump, downloadFile,
} from './api.js';

export async function renderTopics(ctx) {
  if (ctx.selectedTopic) {
    return renderTopicDetail(ctx, ctx.selectedTopic);
  }
  const { container, clusterId, openModal, closeModal, toast, readOnly, openTopic } = ctx;
  let includeInternal = false;

  async function loadList() {
    container.innerHTML = '<div class="loading-box"><div class="spinner"></div><span>Loading topics...</span></div>';
    const topics = await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/topics?include_internal=${includeInternal}`);

    container.innerHTML = `
      <div class="toolbar">
        <div class="toolbar-group">
          <input id="topicSearch" class="input input-sm" style="width:280px" placeholder="Search topics..." />
          <label class="checkbox-row">
            <input type="checkbox" id="chkInternal" ${includeInternal ? 'checked' : ''} /> Show internal topics
          </label>
        </div>
        <div class="toolbar-group">
          <span class="muted">${topics.length} topic(s)</span>
          <button id="btnCreateTopic" class="btn btn-sm" ${readOnly ? 'disabled' : ''}>+ Create Topic</button>
        </div>
      </div>

      <div class="card">
        <div class="card-body no-pad table-wrap">
          <table>
            <thead>
              <tr>
                <th>Topic Name</th>
                <th>Partitions</th>
                <th>RF</th>
                <th>Health</th>
                <th>Cleanup Policy</th>
                <th>Retention</th>
                <th>Messages</th>
                <th></th>
              </tr>
            </thead>
            <tbody id="topicRows"></tbody>
          </table>
        </div>
      </div>
    `;

    const tbody = container.querySelector('#topicRows');
    const draw = (q = '') => {
      const fl = q.toLowerCase();
      const filtered = topics.filter((t) => !fl || t.name.toLowerCase().includes(fl));
      tbody.innerHTML = filtered.map((t) => {
        const healthy = t.under_replicated_partitions === 0 && t.offline_partitions === 0;
        return `
          <tr class="clickable" data-topic="${esc(t.name)}">
            <td class="mono">
              <strong>${esc(t.name)}</strong>
              ${t.is_internal ? '<span class="pill pill-neutral" style="margin-left:6px">internal</span>' : ''}
            </td>
            <td class="num">${t.partition_count}</td>
            <td class="num">${t.replication_factor}</td>
            <td>${healthy ? '<span class="pill pill-ok">Healthy</span>' : `<span class="pill pill-err">URP:${t.under_replicated_partitions} Off:${t.offline_partitions}</span>`}</td>
            <td><span class="pill pill-neutral">${esc(t.cleanup_policy || 'delete')}</span></td>
            <td class="mono muted">${t.retention_ms ? esc(formatMs(t.retention_ms)) : '—'}</td>
            <td class="num">${t.total_messages !== null ? formatNum(t.total_messages) : '—'}</td>
            <td style="text-align:right">
              <button class="btn btn-secondary btn-xs btn-open-t" data-topic="${esc(t.name)}">Explore</button>
              ${!readOnly && !t.is_internal ? `<button class="btn btn-secondary btn-xs btn-clear-t" data-topic="${esc(t.name)}" title="Clear / Purge messages without deleting topic">Clear</button>` : ''}
              ${!readOnly && !t.is_internal ? `<button class="btn btn-danger btn-xs btn-del-t" data-topic="${esc(t.name)}">Delete</button>` : ''}
            </td>
          </tr>
        `;
      }).join('') || '<tr><td colspan="8" class="muted" style="text-align:center;padding:28px">No topics found</td></tr>';

      tbody.querySelectorAll('tr.clickable').forEach((tr) => {
        tr.onclick = (e) => {
          if (e.target.closest('.btn-del-t') || e.target.closest('.btn-clear-t')) return;
          openTopic(tr.dataset.topic);
        };
      });
      tbody.querySelectorAll('.btn-clear-t').forEach((btn) => {
        btn.onclick = (e) => {
          e.stopPropagation();
          openClearMessagesModal({
            clusterId,
            topicName: btn.dataset.topic,
            partitions: null,
            openModal,
            closeModal,
            toast,
            onDone: () => loadList(),
          });
        };
      });
      tbody.querySelectorAll('.btn-del-t').forEach((btn) => {
        btn.onclick = async (e) => {
          e.stopPropagation();
          const name = btn.dataset.topic;
          if (!confirm(`Permanently delete topic "${name}" and all its data?`)) return;
          try {
            await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/topics/${encodeURIComponent(name)}`, { method: 'DELETE' });
            toast(`Deleted topic "${name}"`, 'ok');
            loadList();
          } catch (err) {
            toast(err.message, 'err');
          }
        };
      });
    };

    draw();
    container.querySelector('#topicSearch').oninput = (e) => draw(e.target.value);
    container.querySelector('#chkInternal').onchange = (e) => {
      includeInternal = e.target.checked;
      loadList();
    };
    container.querySelector('#btnCreateTopic').onclick = () => {
      openModal({
        title: 'Create Kafka Topic',
        body: `
          <div class="form-group">
            <label class="form-label">Topic Name *</label>
            <input id="ctName" class="input mono" placeholder="e.g. orders.shipped.v1" />
          </div>
          <div class="form-grid">
            <div class="form-group">
              <label class="form-label">Partitions</label>
              <input id="ctParts" type="number" class="input" value="6" min="1" max="1000" />
            </div>
            <div class="form-group">
              <label class="form-label">Replication Factor</label>
              <input id="ctRf" type="number" class="input" value="1" min="1" max="10" />
            </div>
            <div class="form-group">
              <label class="form-label">Cleanup Policy</label>
              <select id="ctPolicy" class="select">
                <option value="delete">delete (Time/Size Retention)</option>
                <option value="compact">compact (Log Compaction)</option>
                <option value="compact,delete">compact,delete</option>
              </select>
            </div>
            <div class="form-group">
              <label class="form-label">Retention (ms)</label>
              <input id="ctRetention" class="input mono" value="604800000" placeholder="604800000 = 7d, -1 = forever" />
            </div>
            <div class="form-group">
              <label class="form-label">Compression</label>
              <select id="ctComp" class="select">
                <option value="producer">producer (default)</option>
                <option value="snappy">snappy</option>
                <option value="gzip">gzip</option>
                <option value="lz4">lz4</option>
                <option value="zstd">zstd</option>
                <option value="uncompressed">uncompressed</option>
              </select>
            </div>
            <div class="form-group">
              <label class="form-label">Min In-Sync Replicas</label>
              <input id="ctMinIsr" type="number" class="input" value="1" min="1" />
            </div>
          </div>
        `,
        footer: `
          <button class="btn btn-secondary" id="ctCancel">Cancel</button>
          <button class="btn" id="ctSubmit">Create Topic</button>
        `,
        onMount: (dlg) => {
          dlg.querySelector('#ctCancel').onclick = closeModal;
          dlg.querySelector('#ctSubmit').onclick = async () => {
            const name = dlg.querySelector('#ctName').value.trim();
            if (!name) return toast('Topic name is required', 'warn');
            const body = {
              name,
              num_partitions: Number(dlg.querySelector('#ctParts').value) || 1,
              replication_factor: Number(dlg.querySelector('#ctRf').value) || 1,
              configs: {
                'cleanup.policy': dlg.querySelector('#ctPolicy').value,
                'retention.ms': dlg.querySelector('#ctRetention').value.trim() || '604800000',
                'compression.type': dlg.querySelector('#ctComp').value,
                'min.insync.replicas': dlg.querySelector('#ctMinIsr').value.trim() || '1',
              },
            };
            try {
              await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/topics`, { method: 'POST', body });
              closeModal();
              toast(`Created topic "${name}"`, 'ok');
              loadList();
            } catch (err) {
              toast(err.message, 'err');
            }
          };
        },
      });
    };
  }

  await loadList();
}

// ---------------------------------------------------------------------------
// Topic Detail (Messages + Live Tail, Partitions, Configs, Consumers)
// ---------------------------------------------------------------------------

async function renderTopicDetail(ctx, topicName) {
  const { container, clusterId, openTopic, openModal, closeModal, toast, readOnly, registerCleanup } = ctx;
  let detail = await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/topics/${encodeURIComponent(topicName)}`);
  let activeTab = 'messages';
  let activeWs = null;
  let messagesCache = [];

  const stopWs = () => {
    if (activeWs) {
      try { activeWs.close(); } catch {}
      activeWs = null;
    }
  };
  registerCleanup(stopWs);

  container.innerHTML = `
    <div class="breadcrumb">
      <a id="bcBack">← All Topics</a>
      <span class="muted">/</span>
      <strong class="mono">${esc(topicName)}</strong>
      <span class="pill pill-neutral">${detail.partition_count} partitions</span>
      <span class="pill pill-neutral">RF ${detail.replication_factor}</span>
      <span class="pill pill-accent num">${formatNum(detail.total_messages)} msgs</span>
      ${ctx.profile?.pii_masking?.enabled ? '<span class="pill pill-warn">⛨ PII Masking Active</span>' : ''}
    </div>

    <div class="tabs" id="topicTabs">
      <button class="tab-btn active" data-tab="messages">Messages &amp; Live Tail</button>
      <button class="tab-btn" data-tab="partitions">Partitions (${detail.partition_count})</button>
      <button class="tab-btn" data-tab="configs">Configuration (${detail.configs.length})</button>
      <button class="tab-btn" data-tab="consumers">Consumer Groups</button>
    </div>
    <div id="topicTabBody"></div>
  `;

  container.querySelector('#bcBack').onclick = () => {
    stopWs();
    openTopic(null);
  };

  const tabBody = container.querySelector('#topicTabBody');

  async function renderTab() {
    stopWs();
    container.querySelectorAll('#topicTabs .tab-btn').forEach((b) => {
      b.classList.toggle('active', b.dataset.tab === activeTab);
    });

    if (activeTab === 'messages') {
      renderMessagesTab();
    } else if (activeTab === 'partitions') {
      renderPartitionsTab();
    } else if (activeTab === 'configs') {
      renderConfigsTab();
    } else if (activeTab === 'consumers') {
      await renderTopicConsumersTab();
    }
  }

  function renderMessagesTab() {
    tabBody.innerHTML = `
      <div class="toolbar">
        <div class="toolbar-group">
          <select id="mSeek" class="select select-sm">
            <option value="latest">Latest</option>
            <option value="earliest">Earliest</option>
            <option value="offset">From Offset</option>
            <option value="timestamp">From Timestamp (ms)</option>
          </select>
          <input id="mSeekVal" class="input input-sm mono hidden" style="width:150px" placeholder="Offset / Epoch ms" />
          <select id="mPart" class="select select-sm">
            <option value="">All Partitions</option>
            ${detail.partitions.map((p) => `<option value="${p.partition_id}">P${p.partition_id} (${formatNum(p.message_count)})</option>`).join('')}
          </select>
          <input id="mFilter" class="input input-sm" style="width:200px" placeholder="Filter key / value / header..." />
          <select id="mLimit" class="select select-sm">
            <option value="25">25</option>
            <option value="50" selected>50</option>
            <option value="150">150</option>
            <option value="300">300</option>
          </select>
          <button id="btnFetchMsgs" class="btn btn-sm">Fetch</button>
          <button id="btnLiveTail" class="btn btn-success btn-sm">● Live Tail</button>
        </div>
        <div class="toolbar-group">
          <button id="btnExportJson" class="btn btn-secondary btn-sm">Export JSON</button>
          <button id="btnExportCsv" class="btn btn-secondary btn-sm">Export CSV</button>
          <button id="btnClearMsgs" class="btn btn-danger btn-sm" ${readOnly ? 'disabled' : ''}>Clear Messages</button>
          <button id="btnProduce" class="btn btn-sm" ${readOnly ? 'disabled' : ''}>+ Produce Message</button>
        </div>
      </div>

      <div id="liveBanner" class="info-banner hidden" style="display:flex; justify-content:space-between; align-items:center">
        <span><span class="live-pulse"></span> <strong>Live Tail active</strong> — streaming new records in real time via WebSocket.</span>
        <button id="btnClearLive" class="btn btn-secondary btn-xs">Clear Buffer</button>
      </div>

      <div class="card">
        <div class="card-body no-pad table-wrap">
          <table>
            <thead>
              <tr>
                <th style="width:60px">Part</th>
                <th style="width:90px">Offset</th>
                <th style="width:175px">Timestamp (UTC)</th>
                <th style="width:160px">Key</th>
                <th>Payload Preview</th>
                <th style="width:90px">Format</th>
                <th style="width:75px">Size</th>
              </tr>
            </thead>
            <tbody id="msgRows">
              <tr><td colspan="7" class="muted" style="text-align:center;padding:28px">Loading messages...</td></tr>
            </tbody>
          </table>
        </div>
      </div>
    `;

    const seekEl = tabBody.querySelector('#mSeek');
    const seekValEl = tabBody.querySelector('#mSeekVal');
    seekEl.onchange = () => {
      const needVal = seekEl.value === 'offset' || seekEl.value === 'timestamp';
      seekValEl.classList.toggle('hidden', !needVal);
      seekValEl.placeholder = seekEl.value === 'offset' ? 'Offset e.g. 1000' : 'Unix epoch ms';
    };

    const drawMessages = () => {
      const tbody = tabBody.querySelector('#msgRows');
      if (!messagesCache.length) {
        tbody.innerHTML = '<tr><td colspan="7" class="muted" style="text-align:center;padding:28px">No messages match your query</td></tr>';
        return;
      }
      tbody.innerHTML = messagesCache.map((m, idx) => `
        <tr class="clickable msg-row" data-idx="${idx}">
          <td class="num"><span class="pill pill-neutral">P${m.partition}</span></td>
          <td class="mono num">${m.offset}</td>
          <td class="mono muted" style="font-size:11.5px">${esc(formatTime(m.timestamp_ms))}</td>
          <td class="mono" style="max-width:160px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap">${m.key !== null ? esc(m.key) : '<span class="muted">null</span>'}</td>
          <td><div class="msg-row-preview">${m.value !== null ? esc(m.value) : '<span class="pill pill-warn">tombstone</span>'}</div></td>
          <td>
            <span class="pill ${m.value_format === 'json' ? 'pill-ok' : m.value_format === 'schema_wire' ? 'pill-accent' : 'pill-neutral'}">
              ${m.schema_id ? `SR#${m.schema_id}` : esc(m.value_format)}
            </span>
          </td>
          <td class="num muted">${formatBytes(m.size_bytes)}</td>
        </tr>
      `).join('');

      tbody.querySelectorAll('.msg-row').forEach((tr) => {
        tr.onclick = () => inspectMessage(messagesCache[Number(tr.dataset.idx)]);
      });
    };

    const inspectMessage = (m) => {
      let mode = m.value_format === 'json' || m.value_format === 'schema_wire' ? 'pretty' : 'raw';
      openModal({
        title: `Record ${m.topic}[P${m.partition}] @ Offset ${m.offset}`,
        wide: true,
        body: `
          <div style="display:flex; gap:10px; flex-wrap:wrap; margin-bottom:12px">
            <span class="pill pill-neutral mono">Partition: ${m.partition}</span>
            <span class="pill pill-neutral mono">Offset: ${m.offset}</span>
            <span class="pill pill-neutral mono">${esc(formatTime(m.timestamp_ms))}</span>
            <span class="pill pill-accent mono">${formatBytes(m.size_bytes)}</span>
            ${m.schema_id ? `<button class="btn btn-secondary btn-xs" id="btnLookupSchema">Inspect Schema #${m.schema_id}</button>` : ''}
          </div>
          <div class="form-group">
            <label class="form-label">Key</label>
            <pre class="code-block" style="max-height:90px">${m.key !== null ? esc(m.key) : 'null'}</pre>
          </div>
          <div class="form-group">
            <div style="display:flex; justify-content:space-between; align-items:center; margin-bottom:4px">
              <label class="form-label" style="margin:0">Value Payload</label>
              <div class="toolbar-group">
                <button class="btn btn-secondary btn-xs fmt-btn" data-fmt="pretty">JSON Pretty</button>
                <button class="btn btn-secondary btn-xs fmt-btn" data-fmt="raw">Raw Text</button>
                <button class="btn btn-secondary btn-xs fmt-btn" data-fmt="hex">Hex Dump</button>
                <button class="btn btn-secondary btn-xs fmt-btn" data-fmt="b64">Base64</button>
              </div>
            </div>
            <pre id="msgValView" class="code-block"></pre>
          </div>
          <div class="form-group">
            <label class="form-label">Headers (${m.headers.length})</label>
            ${m.headers.length ? `
              <table>
                <thead><tr><th>Header Key</th><th>Value</th></tr></thead>
                <tbody>${m.headers.map((h) => `<tr><td class="mono">${esc(h.key)}</td><td class="mono">${esc(h.value ?? 'null')}</td></tr>`).join('')}</tbody>
              </table>
            ` : '<span class="muted">No headers</span>'}
          </div>
          <div id="schemaPreviewArea"></div>
        `,
        footer: `<button class="btn btn-secondary" id="mClose">Close</button>`,
        onMount: (dlg) => {
          const valView = dlg.querySelector('#msgValView');
          const renderVal = () => {
            if (mode === 'pretty') valView.innerHTML = highlightJson(m.value);
            else if (mode === 'raw') valView.textContent = m.value ?? 'null';
            else if (mode === 'hex') valView.textContent = toHexDump(m.value_base64);
            else valView.textContent = m.value_base64 ?? '(empty)';
          };
          renderVal();
          dlg.querySelectorAll('.fmt-btn').forEach((b) => {
            b.onclick = () => { mode = b.dataset.fmt; renderVal(); };
          });
          const srBtn = dlg.querySelector('#btnLookupSchema');
          if (srBtn) {
            srBtn.onclick = async () => {
              const area = dlg.querySelector('#schemaPreviewArea');
              area.innerHTML = '<span class="muted">Fetching schema from Schema Registry...</span>';
              try {
                const s = await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/schemas/ids/${m.schema_id}`);
                area.innerHTML = `<label class="form-label" style="margin-top:8px">Schema Registry ID #${m.schema_id}</label><pre class="code-block">${highlightJson(s.schema || s)}</pre>`;
              } catch (err) {
                area.innerHTML = `<div class="error-banner">${esc(err.message)}</div>`;
              }
            };
          }
          dlg.querySelector('#mClose').onclick = closeModal;
        },
      });
    };

    const doFetch = async () => {
      stopWs();
      tabBody.querySelector('#liveBanner').classList.add('hidden');
      tabBody.querySelector('#btnLiveTail').textContent = '● Live Tail';

      const params = new URLSearchParams();
      params.set('seek', seekEl.value);
      params.set('limit', tabBody.querySelector('#mLimit').value);
      const part = tabBody.querySelector('#mPart').value;
      if (part !== '') params.set('partition', part);
      const flt = tabBody.querySelector('#mFilter').value.trim();
      if (flt) params.set('filter', flt);
      if (seekEl.value === 'offset' && seekValEl.value.trim()) params.set('offset', seekValEl.value.trim());
      if (seekEl.value === 'timestamp' && seekValEl.value.trim()) params.set('timestamp_ms', seekValEl.value.trim());

      try {
        messagesCache = await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/topics/${encodeURIComponent(topicName)}/messages?${params}`);
        drawMessages();
      } catch (e) {
        toast(e.message, 'err');
      }
    };

    tabBody.querySelector('#btnFetchMsgs').onclick = doFetch;
    tabBody.querySelector('#mFilter').onkeydown = (e) => { if (e.key === 'Enter') doFetch(); };

    tabBody.querySelector('#btnLiveTail').onclick = () => {
      if (activeWs) {
        stopWs();
        tabBody.querySelector('#liveBanner').classList.add('hidden');
        tabBody.querySelector('#btnLiveTail').textContent = '● Live Tail';
        return;
      }
      const params = new URLSearchParams();
      const part = tabBody.querySelector('#mPart').value;
      if (part !== '') params.set('partition', part);
      const flt = tabBody.querySelector('#mFilter').value.trim();
      if (flt) params.set('filter', flt);

      const url = wsUrl(`/clusters/${encodeURIComponent(clusterId)}/topics/${encodeURIComponent(topicName)}/tail?${params}`);
      activeWs = new WebSocket(url);
      tabBody.querySelector('#liveBanner').classList.remove('hidden');
      tabBody.querySelector('#btnLiveTail').textContent = '■ Stop Tail';

      activeWs.onmessage = (ev) => {
        try {
          const pkt = JSON.parse(ev.data);
          if (pkt.type === 'message' && pkt.data) {
            messagesCache.unshift(pkt.data);
            if (messagesCache.length > 250) messagesCache.pop();
            drawMessages();
          }
        } catch {}
      };
      activeWs.onerror = () => toast('Live Tail WebSocket disconnected', 'warn');
    };

    tabBody.querySelector('#btnClearLive').onclick = () => {
      messagesCache = [];
      drawMessages();
    };

    tabBody.querySelector('#btnExportJson').onclick = () => {
      downloadFile(`${topicName}-messages.json`, JSON.stringify(messagesCache, null, 2));
      toast(`Exported ${messagesCache.length} message(s) as JSON`, 'ok');
    };

    tabBody.querySelector('#btnExportCsv').onclick = () => {
      const header = 'partition,offset,timestamp_ms,key,value\n';
      const rows = messagesCache.map((m) => [
        m.partition, m.offset, m.timestamp_ms,
        JSON.stringify(m.key ?? ''), JSON.stringify(m.value ?? ''),
      ].join(',')).join('\n');
      downloadFile(`${topicName}-messages.csv`, header + rows, 'text/csv');
      toast(`Exported ${messagesCache.length} message(s) as CSV`, 'ok');
    };

    tabBody.querySelector('#btnClearMsgs').onclick = () => {
      openClearMessagesModal({
        clusterId,
        topicName,
        partitions: detail.partitions,
        openModal,
        closeModal,
        toast,
        onDone: async () => {
          detail = await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/topics/${encodeURIComponent(topicName)}`);
          doFetch();
        },
      });
    };

    tabBody.querySelector('#btnProduce').onclick = () => {
      openModal({
        title: `Produce Message to "${topicName}"`,
        wide: true,
        body: `
          <div class="form-grid">
            <div class="form-group">
              <label class="form-label">Key (optional — Murmur2 hashed if partition is Auto)</label>
              <input id="pKey" class="input mono" placeholder="e.g. order-10042" />
            </div>
            <div class="form-group">
              <label class="form-label">Target Partition</label>
              <select id="pPart" class="select">
                <option value="">Auto (Murmur2 Key Hash / Random)</option>
                ${detail.partitions.map((p) => `<option value="${p.partition_id}">Partition ${p.partition_id} (Leader #${p.leader})</option>`).join('')}
              </select>
            </div>
            <div class="form-group">
              <label class="form-label">Compression</label>
              <select id="pComp" class="select">
                <option value="none">None</option>
                <option value="snappy">Snappy</option>
                <option value="gzip">Gzip</option>
              </select>
            </div>
            <div class="form-group">
              <label class="form-label">Repeat Count (1–500) / Optional Schema ID</label>
              <div style="display:flex; gap:8px">
                <input id="pRepeat" type="number" class="input" value="1" min="1" max="500" title="Repeat count" />
                <input id="pSchemaId" type="number" class="input" placeholder="Schema ID (opt)" title="Confluent Wire Format Schema ID" />
              </div>
            </div>
          </div>
          <div class="form-group">
            <label class="form-label">Message Value (JSON or plain text; leave empty for Tombstone)</label>
            <textarea id="pVal" class="textarea" style="min-height:150px">{\n  "event": "test",\n  "source": "kafkaloom",\n  "ts": ${Date.now()}\n}</textarea>
          </div>
          <div class="form-group">
            <label class="form-label">Headers (one per line: key=value)</label>
            <textarea id="pHeaders" class="textarea" style="min-height:64px" placeholder="x-trace-id=abc123\nx-env=dev"></textarea>
          </div>
        `,
        footer: `
          <button class="btn btn-secondary" id="pCancel">Cancel</button>
          <button class="btn" id="pSend">Produce Record(s)</button>
        `,
        onMount: (dlg) => {
          dlg.querySelector('#pCancel').onclick = closeModal;
          dlg.querySelector('#pSend').onclick = async () => {
            const headers = dlg.querySelector('#pHeaders').value.split('\n')
              .map((l) => l.trim()).filter(Boolean)
              .map((l) => {
                const idx = l.indexOf('=');
                return idx === -1 ? { key: l, value: '' } : { key: l.slice(0, idx).trim(), value: l.slice(idx + 1).trim() };
              });
            const pVal = dlg.querySelector('#pVal').value;
            const partVal = dlg.querySelector('#pPart').value;
            const sidVal = dlg.querySelector('#pSchemaId').value.trim();
            const body = {
              partition: partVal === '' ? null : Number(partVal),
              key: dlg.querySelector('#pKey').value || null,
              value: pVal === '' ? null : pVal,
              headers,
              compression: dlg.querySelector('#pComp').value,
              schema_id: sidVal ? Number(sidVal) : null,
              repeat: Number(dlg.querySelector('#pRepeat').value) || 1,
            };
            try {
              const res = await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/topics/${encodeURIComponent(topicName)}/messages`, {
                method: 'POST',
                body,
              });
              closeModal();
              toast(`Produced ${res.produced_count} record(s) to P${res.partition} @ offset ${res.base_offset}`, 'ok');
              doFetch();
            } catch (e) {
              toast(e.message, 'err');
            }
          };
        },
      });
    };

    doFetch();
  }

  function renderPartitionsTab() {
    tabBody.innerHTML = `
      <div class="toolbar">
        <div class="toolbar-group"><span class="muted">Partition leadership, replica ISR sync state, and offset bounds.</span></div>
        <div class="toolbar-group">
          <button id="btnAddParts" class="btn btn-secondary btn-sm" ${readOnly ? 'disabled' : ''}>+ Increase Partitions</button>
          <button id="btnPurgeTopic" class="btn btn-danger btn-sm" ${readOnly ? 'disabled' : ''}>Purge All Records</button>
        </div>
      </div>
      <div class="card">
        <div class="card-body no-pad table-wrap">
          <table>
            <thead>
              <tr>
                <th>Partition</th>
                <th>Leader</th>
                <th>Replicas</th>
                <th>ISR</th>
                <th>Earliest Offset</th>
                <th>Latest Offset</th>
                <th>Messages</th>
                <th>Status</th>
              </tr>
            </thead>
            <tbody>
              ${detail.partitions.map((p) => {
                const ok = p.leader >= 0 && p.isr.length === p.replicas.length;
                return `
                  <tr>
                    <td class="mono"><strong>P${p.partition_id}</strong></td>
                    <td class="mono">Broker #${p.leader}</td>
                    <td class="mono">[${p.replicas.join(', ')}]</td>
                    <td class="mono">[${p.isr.join(', ')}]</td>
                    <td class="mono num">${formatNum(p.earliest_offset)}</td>
                    <td class="mono num">${formatNum(p.latest_offset)}</td>
                    <td class="mono num"><strong>${formatNum(p.message_count)}</strong></td>
                    <td>${ok ? '<span class="pill pill-ok">In-Sync</span>' : '<span class="pill pill-err">Under-Replicated</span>'}</td>
                  </tr>
                `;
              }).join('')}
            </tbody>
          </table>
        </div>
      </div>
    `;

    tabBody.querySelector('#btnAddParts').onclick = async () => {
      const next = prompt(`Enter new total partition count (current: ${detail.partition_count}):`, String(detail.partition_count + 2));
      if (!next) return;
      try {
        await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/topics/${encodeURIComponent(topicName)}/partitions`, {
          method: 'POST',
          body: { new_total_count: Number(next) },
        });
        toast(`Expanded "${topicName}" to ${next} partitions`, 'ok');
        detail = await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/topics/${encodeURIComponent(topicName)}`);
        renderPartitionsTab();
      } catch (e) {
        toast(e.message, 'err');
      }
    };

    tabBody.querySelector('#btnPurgeTopic').onclick = () => {
      openClearMessagesModal({
        clusterId,
        topicName,
        partitions: detail.partitions,
        openModal,
        closeModal,
        toast,
        onDone: async () => {
          detail = await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/topics/${encodeURIComponent(topicName)}`);
          renderPartitionsTab();
        },
      });
    };
  }

  function renderConfigsTab() {
    tabBody.innerHTML = `
      <div class="toolbar">
        <input id="tCfgFilter" class="input input-sm" style="width:260px" placeholder="Filter topic configs..." />
        <button id="btnAddTCfg" class="btn btn-sm" ${readOnly ? 'disabled' : ''}>+ Alter Config</button>
      </div>
      <div class="card">
        <div class="card-body no-pad table-wrap">
          <table>
            <thead><tr><th>Config Key</th><th>Value</th><th>Source</th><th>Action</th></tr></thead>
            <tbody id="tCfgRows"></tbody>
          </table>
        </div>
      </div>
    `;
    const tbody = tabBody.querySelector('#tCfgRows');
    const openEdit = (k, v) => {
      openModal({
        title: `Alter Topic Config: ${topicName}`,
        body: `
          <div class="form-group">
            <label class="form-label">Config Name</label>
            <input id="mTCfgK" class="input mono" value="${esc(k)}" placeholder="retention.ms" />
          </div>
          <div class="form-group">
            <label class="form-label">Value (blank = reset to cluster default)</label>
            <input id="mTCfgV" class="input mono" value="${esc(v)}" />
          </div>
        `,
        footer: `<button class="btn btn-secondary" id="mCancel">Cancel</button><button class="btn" id="mSave">Apply</button>`,
        onMount: (dlg) => {
          dlg.querySelector('#mCancel').onclick = closeModal;
          dlg.querySelector('#mSave').onclick = async () => {
            const key = dlg.querySelector('#mTCfgK').value.trim();
            const val = dlg.querySelector('#mTCfgV').value;
            if (!key) return toast('Config key required', 'warn');
            try {
              await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/topics/${encodeURIComponent(topicName)}/configs`, {
                method: 'PUT',
                body: { configs: { [key]: val === '' ? null : val } },
              });
              closeModal();
              toast(`Updated ${key}`, 'ok');
              detail = await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/topics/${encodeURIComponent(topicName)}`);
              renderConfigsTab();
            } catch (e) {
              toast(e.message, 'err');
            }
          };
        },
      });
    };

    const draw = (flt = '') => {
      const q = flt.toLowerCase();
      const rows = detail.configs.filter((c) => !q || c.name.toLowerCase().includes(q) || (c.value || '').toLowerCase().includes(q));
      tbody.innerHTML = rows.map((c) => `
        <tr>
          <td>
            <div class="mono">${esc(c.name)}</div>
            ${c.documentation ? `<div class="muted" style="font-size:11px;max-width:440px">${esc(c.documentation)}</div>` : ''}
          </td>
          <td class="mono">${c.value !== null ? esc(c.value) : '<span class="muted">null</span>'}</td>
          <td><span class="pill ${c.is_default ? 'pill-neutral' : 'pill-accent'}">${esc(c.source)}</span></td>
          <td>${(!c.read_only && !readOnly) ? `<button class="btn btn-secondary btn-xs btn-ed" data-k="${esc(c.name)}" data-v="${esc(c.value ?? '')}">Edit</button>` : '<span class="muted">Read-only</span>'}</td>
        </tr>
      `).join('');
      tbody.querySelectorAll('.btn-ed').forEach((b) => { b.onclick = () => openEdit(b.dataset.k, b.dataset.v); });
    };
    draw();
    tabBody.querySelector('#tCfgFilter').oninput = (e) => draw(e.target.value);
    tabBody.querySelector('#btnAddTCfg').onclick = () => openEdit('', '');
  }

  async function renderTopicConsumersTab() {
    tabBody.innerHTML = '<div class="loading-box"><div class="spinner"></div><span>Checking consumer groups...</span></div>';
    const groups = await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/consumer-groups`);
    const relevant = groups.filter((g) => (g.topics || []).includes(topicName));
    tabBody.innerHTML = `
      <div class="card">
        <div class="card-header"><h3 class="card-title">Consumer Groups Subscribed to ${esc(topicName)}</h3></div>
        <div class="card-body no-pad table-wrap">
          <table>
            <thead><tr><th>Group ID</th><th>State</th><th>Members</th><th>Total Lag</th><th></th></tr></thead>
            <tbody>
              ${relevant.map((g) => `
                <tr>
                  <td class="mono"><strong>${esc(g.group_id)}</strong></td>
                  <td><span class="pill ${g.state === 'Stable' ? 'pill-ok' : 'pill-warn'}">${esc(g.state)}</span></td>
                  <td class="num">${g.member_count}</td>
                  <td class="num">${formatNum(g.total_lag)}</td>
                  <td><button class="btn btn-secondary btn-xs btn-go-grp" data-g="${esc(g.group_id)}">Inspect Group</button></td>
                </tr>
              `).join('') || '<tr><td colspan="5" class="muted" style="text-align:center;padding:24px">No consumer groups currently tracking this topic</td></tr>'}
            </tbody>
          </table>
        </div>
      </div>
    `;
    tabBody.querySelectorAll('.btn-go-grp').forEach((b) => {
      b.onclick = () => ctx.openGroup(b.dataset.g);
    });
  }

  container.querySelectorAll('#topicTabs .tab-btn').forEach((btn) => {
    btn.onclick = () => {
      activeTab = btn.dataset.tab;
      renderTab();
    };
  });

  await renderTab();
}

function openClearMessagesModal({ clusterId, topicName, partitions, openModal, closeModal, toast, onDone }) {
  const partOptions = partitions
    ? `<option value="">All Partitions (${partitions.length})</option>` +
      partitions.map((p) => `<option value="${p.partition_id}">Partition ${p.partition_id} (offsets ${p.earliest_offset}..${p.latest_offset}, ${formatNum(p.message_count)} msgs)</option>`).join('')
    : '<option value="">All Partitions</option>';

  openModal({
    title: `Clear Messages in "${topicName}"`,
    body: `
      <div class="error-banner" style="margin-bottom:12px">
        <strong>Permanent Action:</strong> Clearing advances the partition low watermark via Kafka <code>DeleteRecords</code> while keeping the topic, partitions, configs, and ACLs intact.
        <div class="muted" style="margin-top:4px;font-size:12px">Note: Kafka requires <code>cleanup.policy</code> to include <code>delete</code> (compacted-only topics cannot be cleared via DeleteRecords).</div>
      </div>

      <div class="form-group">
        <label class="form-label">Clear Scope</label>
        <select id="clrMode" class="select">
          <option value="all">Clear All Messages (up to latest offset)</option>
          <option value="before_offset">Clear Messages Before Specific Offset</option>
          <option value="before_timestamp">Clear Messages Older Than Date / Time</option>
        </select>
      </div>

      <div class="form-group">
        <label class="form-label">Target Partition(s)</label>
        ${partitions
          ? `<select id="clrPartSel" class="select">${partOptions}</select>`
          : `<input id="clrPartInput" class="input mono" placeholder="Leave blank for ALL partitions, or comma-separated e.g. 0,1,2" />`}
      </div>

      <div id="clrOffsetGroup" class="form-group hidden">
        <label class="form-label">Delete Records Before Offset (exclusive)</label>
        <input id="clrOffset" type="number" class="input mono" min="0" placeholder="e.g. 1050" />
      </div>

      <div id="clrTsGroup" class="form-group hidden">
        <label class="form-label">Delete Records Older Than (Local Date &amp; Time)</label>
        <input id="clrTs" type="datetime-local" class="input" />
      </div>

      <div class="form-group">
        <label class="form-label">Type topic name <code class="mono">${esc(topicName)}</code> to confirm *</label>
        <input id="clrConfirm" class="input mono" placeholder="${esc(topicName)}" autocomplete="off" />
      </div>
    `,
    footer: `
      <button class="btn btn-secondary" id="clrCancel">Cancel</button>
      <button class="btn btn-danger" id="clrRun" disabled>Clear Messages</button>
    `,
    onMount: (dlg) => {
      const modeEl = dlg.querySelector('#clrMode');
      const offGrp = dlg.querySelector('#clrOffsetGroup');
      const tsGrp = dlg.querySelector('#clrTsGroup');
      const confEl = dlg.querySelector('#clrConfirm');
      const runBtn = dlg.querySelector('#clrRun');

      const syncMode = () => {
        offGrp.classList.toggle('hidden', modeEl.value !== 'before_offset');
        tsGrp.classList.toggle('hidden', modeEl.value !== 'before_timestamp');
      };
      modeEl.onchange = syncMode;
      syncMode();

      confEl.oninput = () => {
        runBtn.disabled = confEl.value.trim() !== topicName;
      };

      dlg.querySelector('#clrCancel').onclick = closeModal;
      runBtn.onclick = async () => {
        const mode = modeEl.value;
        let selectedPartitions = [];
        if (partitions) {
          const v = dlg.querySelector('#clrPartSel').value;
          if (v !== '') selectedPartitions = [Number(v)];
        } else {
          const raw = dlg.querySelector('#clrPartInput').value.trim();
          if (raw) {
            selectedPartitions = raw.split(',').map((x) => Number(x.trim())).filter((n) => !isNaN(n));
          }
        }

        const body = {
          mode,
          partitions: selectedPartitions,
          before_offset: null,
          before_timestamp_ms: null,
        };

        if (mode === 'before_offset') {
          const rawOff = dlg.querySelector('#clrOffset').value.trim();
          if (rawOff === '') return toast('Please specify a target offset', 'warn');
          body.before_offset = Number(rawOff);
        } else if (mode === 'before_timestamp') {
          const dt = dlg.querySelector('#clrTs').value;
          if (!dt) return toast('Please pick a cutoff date/time', 'warn');
          body.before_timestamp_ms = new Date(dt).getTime();
        }

        runBtn.disabled = true;
        runBtn.textContent = 'Clearing...';
        try {
          const res = await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/topics/${encodeURIComponent(topicName)}/purge`, {
            method: 'POST',
            body,
          });
          closeModal();
          toast(
            `Cleared ~${formatNum(res.estimated_deleted_records)} message(s) across ${res.cleared_partitions.length} partition(s) in "${topicName}"`,
            'ok'
          );
          if (onDone) await onDone(res);
        } catch (err) {
          toast(err.message, 'err');
          runBtn.disabled = false;
          runBtn.textContent = 'Clear Messages';
        }
      };
    },
  });
}
