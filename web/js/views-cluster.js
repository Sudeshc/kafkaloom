// Copyright (c) 2026 Sudesh
// SPDX-License-Identifier: MIT

import { apiFetch, esc, formatBytes, formatNum, providerLabel, downloadFile } from './api.js';

// ---------------------------------------------------------------------------
// 1. Cluster Overview Dashboard
// ---------------------------------------------------------------------------

export async function renderOverview(ctx) {
  const { container, clusterId, navigate, toast } = ctx;
  const ov = await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/overview`);

  const healthOk = ov.under_replicated_partitions === 0 && ov.offline_partitions === 0;
  const maxReplicas = Math.max(1, ...ov.brokers.map((b) => b.replica_partitions));

  container.innerHTML = `
    <div class="kpi-grid">
      <div class="kpi-card">
        <div class="kpi-label">Cluster Health</div>
        <div class="kpi-val ${healthOk ? 'ok' : 'err'}">${healthOk ? 'Healthy' : 'Degraded'}</div>
        <div class="kpi-sub">ISR ${ov.in_sync_replicas_pct}% · ${esc(ov.cluster_mode)}</div>
      </div>
      <div class="kpi-card">
        <div class="kpi-label">Brokers</div>
        <div class="kpi-val">${ov.broker_count}</div>
        <div class="kpi-sub">Controller: #${ov.controller_id} · ${ov.api_versions_count} APIs</div>
      </div>
      <div class="kpi-card">
        <div class="kpi-label">Topics / Partitions</div>
        <div class="kpi-val">${formatNum(ov.topic_count)} <span class="muted" style="font-size:15px">/ ${formatNum(ov.partition_count)}</span></div>
        <div class="kpi-sub">+ ${ov.internal_topic_count} internal topic(s)</div>
      </div>
      <div class="kpi-card">
        <div class="kpi-label">Consumer Groups</div>
        <div class="kpi-val">${formatNum(ov.consumer_group_count)}</div>
        <div class="kpi-sub">Tracked coordinators</div>
      </div>
      <div class="kpi-card">
        <div class="kpi-label">Under-Replicated / Offline</div>
        <div class="kpi-val ${ov.under_replicated_partitions + ov.offline_partitions === 0 ? 'ok' : 'err'}">
          ${ov.under_replicated_partitions} / ${ov.offline_partitions}
        </div>
        <div class="kpi-sub">Partition replica health</div>
      </div>
      <div class="kpi-card">
        <div class="kpi-label">Disk Usage</div>
        <div class="kpi-val">${ov.total_disk_bytes !== null ? formatBytes(ov.total_disk_bytes) : 'N/A'}</div>
        <div class="kpi-sub">${ov.schema_registry_configured ? 'Schema Registry ✓' : 'No Schema Registry'} · ${ov.kafka_connect_count} Connect</div>
      </div>
    </div>

    <div class="grid-2">
      <div class="card">
        <div class="card-header">
          <h3 class="card-title">Cluster Metadata &amp; Quick Actions</h3>
          <span class="pill pill-accent mono">${esc(ov.cluster_id)}</span>
        </div>
        <div class="card-body">
          <div style="display:flex; flex-wrap:wrap; gap:8px; margin-bottom:14px;">
            <button class="btn btn-sm" id="qaTopics">Explore Topics</button>
            <button class="btn btn-secondary btn-sm" id="qaGroups">Consumer Lag</button>
            <button class="btn btn-secondary btn-sm" id="qaBrokers">Broker Maintenance</button>
            <button class="btn btn-secondary btn-sm" id="qaSchemas">Schema Registry</button>
            <button class="btn btn-secondary btn-sm" id="qaConnect">Kafka Connect</button>
            <button class="btn btn-secondary btn-sm" id="qaElect" ${ov.read_only ? 'disabled' : ''}>⚡ Preferred Leader Election</button>
          </div>
          <table>
            <tbody>
              <tr><td class="muted">Provider</td><td><strong>${esc(providerLabel(ov.provider))}</strong></td></tr>
              <tr><td class="muted">Architecture</td><td>${esc(ov.cluster_mode)}</td></tr>
              <tr><td class="muted">Controller Broker</td><td class="mono">Broker #${ov.controller_id}</td></tr>
              <tr><td class="muted">Negotiated Kafka APIs</td><td class="mono">${ov.api_versions_count} protocol RPCs</td></tr>
              <tr><td class="muted">Access Mode</td><td>${ov.read_only ? '<span class="pill pill-warn">Read-Only</span>' : '<span class="pill pill-ok">Read / Write</span>'}</td></tr>
            </tbody>
          </table>
        </div>
      </div>

      <div class="card">
        <div class="card-header">
          <h3 class="card-title">Broker Partition Distribution</h3>
          <span class="muted">${ov.brokers.length} active node(s)</span>
        </div>
        <div class="card-body no-pad table-wrap">
          <table>
            <thead>
              <tr>
                <th>Broker</th>
                <th>Endpoint</th>
                <th>Rack</th>
                <th>Leaders / Replicas</th>
                <th>Load</th>
              </tr>
            </thead>
            <tbody>
              ${ov.brokers.map((b) => {
                const pct = Math.round((b.replica_partitions / maxReplicas) * 100);
                return `
                  <tr>
                    <td class="mono">
                      #${b.node_id}
                      ${b.is_controller ? '<span class="pill pill-accent" style="margin-left:4px">CTRL</span>' : ''}
                    </td>
                    <td class="mono">${esc(b.host)}:${b.port}</td>
                    <td>${b.rack ? `<span class="pill pill-neutral">${esc(b.rack)}</span>` : '<span class="muted">—</span>'}</td>
                    <td class="num">${b.leader_partitions} / ${b.replica_partitions}</td>
                    <td style="min-width:110px">
                      <div class="bar-track"><div class="bar-fill" style="width:${pct}%"></div></div>
                    </td>
                  </tr>
                `;
              }).join('')}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  `;

  container.querySelector('#qaTopics').onclick = () => navigate('topics');
  container.querySelector('#qaGroups').onclick = () => navigate('groups');
  container.querySelector('#qaBrokers').onclick = () => navigate('brokers');
  container.querySelector('#qaSchemas').onclick = () => navigate('schemas');
  container.querySelector('#qaConnect').onclick = () => navigate('connect');
  container.querySelector('#qaElect').onclick = async () => {
    try {
      const res = await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/elect-leaders`, {
        method: 'POST',
        body: { election_type: 'preferred', partitions: [] },
      });
      toast(`Preferred leader election triggered (${res.length} partition result(s))`, 'ok');
    } catch (e) {
      toast(e.message, 'err');
    }
  };
}

// ---------------------------------------------------------------------------
// 2. Brokers & Cluster Maintenance
// ---------------------------------------------------------------------------

export async function renderBrokers(ctx) {
  const { container, clusterId, toast, openModal, closeModal, readOnly } = ctx;
  const ov = await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/overview`);
  let activeTab = 'nodes';
  let selectedBrokerId = ov.brokers[0]?.node_id ?? 0;

  container.innerHTML = `
    <div class="tabs" id="brokerTabs">
      <button class="tab-btn active" data-tab="nodes">Brokers (${ov.brokers.length})</button>
      <button class="tab-btn" data-tab="configs">Dynamic Broker Configs</button>
      <button class="tab-btn" data-tab="logdirs">Log Directories &amp; Disk</button>
      <button class="tab-btn" data-tab="maintenance">Reassignments &amp; Leader Election</button>
    </div>
    <div id="brokerTabContent"></div>
  `;

  const tabBody = container.querySelector('#brokerTabContent');

  async function renderTab() {
    container.querySelectorAll('#brokerTabs .tab-btn').forEach((b) => {
      b.classList.toggle('active', b.dataset.tab === activeTab);
    });
    tabBody.innerHTML = '<div class="loading-box"><div class="spinner"></div><span>Loading...</span></div>';

    if (activeTab === 'nodes') {
      tabBody.innerHTML = `
        <div class="card">
          <div class="card-header">
            <h3 class="card-title">Cluster Brokers</h3>
            <span class="muted">Click "Inspect Configs" to view or alter dynamic broker parameters</span>
          </div>
          <div class="card-body no-pad table-wrap">
            <table>
              <thead>
                <tr>
                  <th>Node ID</th>
                  <th>Host &amp; Port</th>
                  <th>Role</th>
                  <th>Rack</th>
                  <th>Leader Partitions</th>
                  <th>Total Replicas</th>
                  <th>In-Sync</th>
                  <th>Disk Used</th>
                  <th></th>
                </tr>
              </thead>
              <tbody>
                ${ov.brokers.map((b) => `
                  <tr>
                    <td class="mono"><strong>#${b.node_id}</strong></td>
                    <td class="mono">${esc(b.host)}:${b.port}</td>
                    <td>${b.is_controller ? '<span class="pill pill-accent">Controller</span>' : '<span class="pill pill-neutral">Broker</span>'}</td>
                    <td>${b.rack ? esc(b.rack) : '<span class="muted">—</span>'}</td>
                    <td class="num">${formatNum(b.leader_partitions)}</td>
                    <td class="num">${formatNum(b.replica_partitions)}</td>
                    <td class="num">${formatNum(b.in_sync_partitions)}</td>
                    <td class="num">${b.disk_bytes !== null ? formatBytes(b.disk_bytes) : '—'}</td>
                    <td><button class="btn btn-secondary btn-xs btn-cfg" data-id="${b.node_id}">Configs</button></td>
                  </tr>
                `).join('')}
              </tbody>
            </table>
          </div>
        </div>
      `;
      tabBody.querySelectorAll('.btn-cfg').forEach((btn) => {
        btn.onclick = () => {
          selectedBrokerId = Number(btn.dataset.id);
          activeTab = 'configs';
          renderTab();
        };
      });
    } else if (activeTab === 'configs') {
      const configs = await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/brokers/${selectedBrokerId}/configs`);
      tabBody.innerHTML = `
        <div class="toolbar">
          <div class="toolbar-group">
            <label class="form-label" style="margin:0">Broker:</label>
            <select id="selBrokerCfg" class="select select-sm">
              ${ov.brokers.map((b) => `<option value="${b.node_id}" ${b.node_id === selectedBrokerId ? 'selected' : ''}>Broker #${b.node_id} (${esc(b.host)})</option>`).join('')}
            </select>
            <input id="cfgFilter" class="input input-sm" style="width:240px" placeholder="Filter config key..." />
          </div>
          <button id="btnAddBrokerCfg" class="btn btn-sm" ${readOnly ? 'disabled' : ''}>+ Set Dynamic Config</button>
        </div>
        <div class="card">
          <div class="card-body no-pad table-wrap">
            <table>
              <thead>
                <tr><th>Config Key</th><th>Value</th><th>Source</th><th>Action</th></tr>
              </thead>
              <tbody id="brokerCfgRows"></tbody>
            </table>
          </div>
        </div>
      `;
      const tbody = tabBody.querySelector('#brokerCfgRows');
      const drawRows = (flt = '') => {
        const q = flt.toLowerCase();
        const filtered = configs.filter((c) => !q || c.name.toLowerCase().includes(q) || (c.value || '').toLowerCase().includes(q));
        tbody.innerHTML = filtered.map((c) => `
          <tr>
            <td>
              <div class="mono">${esc(c.name)}</div>
              ${c.documentation ? `<div class="muted" style="font-size:11px;max-width:440px">${esc(c.documentation)}</div>` : ''}
            </td>
            <td class="mono">${c.value !== null ? esc(c.value) : '<span class="muted">null</span>'}</td>
            <td><span class="pill ${c.is_default ? 'pill-neutral' : 'pill-accent'}">${esc(c.source)}</span></td>
            <td>
              ${(!c.read_only && !readOnly) ? `<button class="btn btn-secondary btn-xs btn-edit-bcfg" data-k="${esc(c.name)}" data-v="${esc(c.value ?? '')}">Edit</button>` : '<span class="muted">Read-only</span>'}
            </td>
          </tr>
        `).join('') || '<tr><td colspan="4" class="muted" style="text-align:center;padding:24px">No matching configs</td></tr>';

        tbody.querySelectorAll('.btn-edit-bcfg').forEach((btn) => {
          btn.onclick = () => openBrokerConfigModal(btn.dataset.k, btn.dataset.v);
        });
      };
      drawRows();
      tabBody.querySelector('#cfgFilter').oninput = (e) => drawRows(e.target.value);
      tabBody.querySelector('#selBrokerCfg').onchange = (e) => {
        selectedBrokerId = Number(e.target.value);
        renderTab();
      };
      tabBody.querySelector('#btnAddBrokerCfg').onclick = () => openBrokerConfigModal('', '');

      function openBrokerConfigModal(key, val) {
        openModal({
          title: `Alter Broker #${selectedBrokerId} Config`,
          body: `
            <div class="form-group">
              <label class="form-label">Config Name</label>
              <input id="mBcfgKey" class="input mono" value="${esc(key)}" placeholder="e.g. log.retention.hours" />
            </div>
            <div class="form-group">
              <label class="form-label">New Value (leave empty to reset to default)</label>
              <input id="mBcfgVal" class="input mono" value="${esc(val)}" placeholder="e.g. 168" />
            </div>
          `,
          footer: `
            <button class="btn btn-secondary" id="mCancel">Cancel</button>
            <button class="btn" id="mSave">Apply Config</button>
          `,
          onMount: (dlg) => {
            dlg.querySelector('#mCancel').onclick = closeModal;
            dlg.querySelector('#mSave').onclick = async () => {
              const k = dlg.querySelector('#mBcfgKey').value.trim();
              const v = dlg.querySelector('#mBcfgVal').value;
              if (!k) return toast('Config key is required', 'warn');
              try {
                await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/brokers/${selectedBrokerId}/configs`, {
                  method: 'PUT',
                  body: { configs: { [k]: v === '' ? null : v } },
                });
                closeModal();
                toast(`Updated ${k} on Broker #${selectedBrokerId}`, 'ok');
                renderTab();
              } catch (e) {
                toast(e.message, 'err');
              }
            };
          },
        });
      }
    } else if (activeTab === 'logdirs') {
      const dirs = await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/log-dirs`);
      if (!dirs.length) {
        tabBody.innerHTML = '<div class="empty-box">Broker did not return log directory telemetry (may be restricted on managed cloud clusters).</div>';
        return;
      }
      tabBody.innerHTML = dirs.map((d) => `
        <div class="card">
          <div class="card-header">
            <h3 class="card-title">Broker #${d.broker_id} · <span class="mono">${esc(d.path)}</span></h3>
            <span class="pill pill-accent">${formatBytes(d.total_bytes)} (${d.topics.length} replicas)</span>
          </div>
          <div class="card-body no-pad table-wrap">
            <table>
              <thead><tr><th>Topic</th><th>Partition</th><th>Size</th><th>Offset Lag</th><th>Future</th></tr></thead>
              <tbody>
                ${d.topics.slice(0, 60).map((t) => `
                  <tr>
                    <td class="mono">${esc(t.topic)}</td>
                    <td class="num">${t.partition}</td>
                    <td class="num">${formatBytes(t.size_bytes)}</td>
                    <td class="num">${formatNum(t.offset_lag)}</td>
                    <td>${t.is_future ? '<span class="pill pill-warn">Future</span>' : '<span class="muted">No</span>'}</td>
                  </tr>
                `).join('')}
              </tbody>
            </table>
          </div>
        </div>
      `).join('');
    } else if (activeTab === 'maintenance') {
      const reassignments = await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/reassignments`).catch(() => []);
      tabBody.innerHTML = `
        <div class="grid-2">
          <div class="card">
            <div class="card-header">
              <h3 class="card-title">Leader Election</h3>
            </div>
            <div class="card-body">
              <p class="muted" style="margin-top:0">Trigger preferred replica leader election to rebalance leadership across brokers, or unclean election for offline recovery.</p>
              <div class="form-group">
                <label class="form-label">Election Type</label>
                <select id="elType" class="select">
                  <option value="preferred">Preferred Leader Election (Safe Rebalance)</option>
                  <option value="unclean">Unclean Leader Election (Emergency Recovery)</option>
                </select>
              </div>
              <div class="form-group">
                <label class="form-label">Optional Topic (blank = entire cluster)</label>
                <input id="elTopic" class="input mono" placeholder="orders.events" />
              </div>
              <button id="btnRunElection" class="btn" ${readOnly ? 'disabled' : ''}>Run Leader Election</button>
            </div>
          </div>

          <div class="card">
            <div class="card-header">
              <h3 class="card-title">Partition Replica Reassignment</h3>
            </div>
            <div class="card-body">
              <p class="muted" style="margin-top:0">Move partition replicas to target broker IDs (comma-separated, e.g. <span class="mono">1,2,3</span>). Leave replicas blank to cancel an ongoing reassignment.</p>
              <div class="form-grid">
                <div class="form-group">
                  <label class="form-label">Topic Name</label>
                  <input id="raTopic" class="input mono" placeholder="orders.events" />
                </div>
                <div class="form-group">
                  <label class="form-label">Partition ID</label>
                  <input id="raPart" class="input num" type="number" value="0" min="0" />
                </div>
              </div>
              <div class="form-group">
                <label class="form-label">Target Broker Replica IDs</label>
                <input id="raReplicas" class="input mono" placeholder="1,2,3 (blank = cancel)" />
              </div>
              <button id="btnRunReassign" class="btn" ${readOnly ? 'disabled' : ''}>Execute Reassignment</button>
            </div>
          </div>
        </div>

        <div class="card">
          <div class="card-header">
            <h3 class="card-title">Ongoing Partition Reassignments (${reassignments.length})</h3>
          </div>
          <div class="card-body no-pad table-wrap">
            <table>
              <thead><tr><th>Topic</th><th>Partition</th><th>Current Replicas</th><th>Adding</th><th>Removing</th></tr></thead>
              <tbody>
                ${reassignments.map((r) => `
                  <tr>
                    <td class="mono">${esc(r.topic)}</td>
                    <td class="num">${r.partition}</td>
                    <td class="mono">[${r.replicas.join(', ')}]</td>
                    <td class="mono">[${r.adding_replicas.join(', ')}]</td>
                    <td class="mono">[${r.removing_replicas.join(', ')}]</td>
                  </tr>
                `).join('') || '<tr><td colspan="5" class="muted" style="text-align:center;padding:24px">No ongoing partition reassignments</td></tr>'}
              </tbody>
            </table>
          </div>
        </div>
      `;

      tabBody.querySelector('#btnRunElection').onclick = async () => {
        const election_type = tabBody.querySelector('#elType').value;
        const topic = tabBody.querySelector('#elTopic').value.trim();
        try {
          const partitions = topic ? [{ topic, partition: 0 }] : [];
          const res = await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/elect-leaders`, {
            method: 'POST',
            body: { election_type, partitions },
          });
          toast(`Leader election complete (${res.length} partition(s) processed)`, 'ok');
        } catch (e) {
          toast(e.message, 'err');
        }
      };

      tabBody.querySelector('#btnRunReassign').onclick = async () => {
        const topic = tabBody.querySelector('#raTopic').value.trim();
        const partition = Number(tabBody.querySelector('#raPart').value);
        const repStr = tabBody.querySelector('#raReplicas').value.trim();
        if (!topic) return toast('Topic name is required', 'warn');
        const replicas = repStr ? repStr.split(',').map((x) => Number(x.trim())).filter((n) => !isNaN(n)) : null;
        try {
          await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/reassignments`, {
            method: 'POST',
            body: { assignments: [{ topic, partition, replicas }] },
          });
          toast(`Reassignment submitted for ${topic}[${partition}]`, 'ok');
          renderTab();
        } catch (e) {
          toast(e.message, 'err');
        }
      };
    }
  }

  container.querySelectorAll('#brokerTabs .tab-btn').forEach((btn) => {
    btn.onclick = () => {
      activeTab = btn.dataset.tab;
      renderTab();
    };
  });

  await renderTab();
}

// ---------------------------------------------------------------------------
// 3. Connections & Multi-Provider Manager
// ---------------------------------------------------------------------------

export async function renderClusters(ctx) {
  const { container, clusters, presets, reloadClusters, selectCluster, openModal, closeModal, toast, isAdmin } = ctx;

  container.innerHTML = `
    <div class="toolbar">
      <div class="toolbar-group">
        <span class="muted">Manage connections for Apache Kafka, Confluent Cloud/Platform, AWS MSK IAM, Redpanda, Aiven, Azure Event Hubs, Upstash, Strimzi, and Custom clusters.</span>
      </div>
      <div class="toolbar-group">
        <button id="btnExportProfiles" class="btn btn-secondary btn-sm">↓ Export JSON</button>
        ${isAdmin ? '<button id="btnNewCluster" class="btn btn-sm">+ Add Cluster</button>' : ''}
      </div>
    </div>

    <div class="grid-3">
      ${clusters.map((c) => `
        <div class="card" style="margin-bottom:0; border-top: 3px solid ${esc(c.color || '#6366f1')}">
          <div class="card-header">
            <div>
              <div style="font-weight:700; font-size:14.5px">${esc(c.name)}</div>
              <div class="muted" style="font-size:11.5px">${esc(providerLabel(c.provider))}</div>
            </div>
            ${c.read_only ? '<span class="pill pill-warn">RO</span>' : '<span class="pill pill-ok">RW</span>'}
          </div>
          <div class="card-body">
            <div class="mono muted" style="font-size:11.5px; word-break:break-all; margin-bottom:10px">
              ${esc((c.bootstrap_servers || []).join(', '))}
            </div>
            <div style="display:flex; flex-wrap:wrap; gap:5px; margin-bottom:14px">
              <span class="pill pill-neutral">${esc((c.security_protocol || 'plaintext').toUpperCase())}</span>
              ${c.sasl?.mechanism && c.sasl.mechanism !== 'none' ? `<span class="pill pill-accent">${esc(c.sasl.mechanism.toUpperCase())}</span>` : ''}
              ${c.schema_registry?.url ? '<span class="pill pill-ok">Schema Registry</span>' : ''}
              ${(c.kafka_connect || []).length ? `<span class="pill pill-ok">${c.kafka_connect.length} Connect</span>` : ''}
              ${c.pii_masking?.enabled ? '<span class="pill pill-warn">PII Masked</span>' : ''}
            </div>
            <div style="display:flex; gap:6px; flex-wrap:wrap">
              <button class="btn btn-sm btn-use" data-id="${esc(c.id)}">Open</button>
              <button class="btn btn-secondary btn-sm btn-test" data-id="${esc(c.id)}">Test</button>
              ${isAdmin ? `<button class="btn btn-secondary btn-sm btn-edit" data-id="${esc(c.id)}">Edit</button>` : ''}
              ${isAdmin ? `<button class="btn btn-danger btn-sm btn-del" data-id="${esc(c.id)}">Delete</button>` : ''}
            </div>
          </div>
        </div>
      `).join('')}
    </div>
  `;

  const btnNew = container.querySelector('#btnNewCluster');
  if (btnNew) btnNew.onclick = () => openClusterWizard(ctx, null);
  container.querySelector('#btnExportProfiles').onclick = () => {
    downloadFile('kafkaloom-clusters.json', JSON.stringify(clusters, null, 2));
    toast('Exported cluster profiles JSON', 'ok');
  };

  container.querySelectorAll('.btn-use').forEach((b) => {
    b.onclick = () => selectCluster(b.dataset.id, 'overview');
  });
  container.querySelectorAll('.btn-edit').forEach((b) => {
    b.onclick = () => {
      const prof = clusters.find((x) => x.id === b.dataset.id);
      if (prof) openClusterWizard(ctx, prof);
    };
  });
  container.querySelectorAll('.btn-test').forEach((b) => {
    b.onclick = async () => {
      const prof = clusters.find((x) => x.id === b.dataset.id);
      if (!prof) return;
      b.disabled = true;
      b.textContent = 'Testing...';
      try {
        const res = await apiFetch('/clusters/test', { method: 'POST', body: prof });
        toast(res.ok ? `✓ ${res.message} (${res.latency_ms}ms)` : `✕ ${res.message}`, res.ok ? 'ok' : 'err');
      } catch (e) {
        toast(e.message, 'err');
      } finally {
        b.disabled = false;
        b.textContent = 'Test';
      }
    };
  });
  container.querySelectorAll('.btn-del').forEach((b) => {
    b.onclick = async () => {
      if (!confirm(`Delete cluster profile "${b.dataset.id}"?`)) return;
      try {
        await apiFetch(`/clusters/${encodeURIComponent(b.dataset.id)}`, { method: 'DELETE' });
        toast('Cluster profile deleted', 'ok');
        await reloadClusters();
      } catch (e) {
        toast(e.message, 'err');
      }
    };
  });
}

export function openClusterWizard(ctx, existing = null) {
  const { presets, openModal, closeModal, reloadClusters, selectCluster, toast } = ctx;
  const p = existing ? JSON.parse(JSON.stringify(existing)) : {
    id: '',
    name: '',
    provider: 'apache_kafka',
    color: '#6366f1',
    bootstrap_servers: ['localhost:9092'],
    security_protocol: 'plaintext',
    tls: { enabled: false, skip_verify: false, ca_cert_pem: '', client_cert_pem: '', client_key_pem: '' },
    sasl: { mechanism: 'none', username: '', password: '' },
    schema_registry: null,
    kafka_connect: [],
    read_only: false,
    request_timeout_ms: 12000,
    tags: [],
  };

  const presetMap = Object.fromEntries(presets.map((pr) => [pr.provider, pr]));

  openModal({
    title: existing ? `Edit Connection: ${existing.name}` : 'Add Kafka Cluster Connection',
    wide: true,
    body: `
      <div class="form-group">
        <label class="form-label">Select Provider Preset</label>
        <div class="provider-grid" id="wProviders">
          ${presets.map((pr) => `
            <button type="button" class="provider-card ${pr.provider === p.provider ? 'selected' : ''}" data-prov="${pr.provider}">
              <div class="provider-card-head">
                <span>${esc(pr.name)}</span>
                <span class="pill pill-neutral" style="font-size:10px">${esc(pr.badge)}</span>
              </div>
              <div class="provider-card-desc">${esc(pr.description)}</div>
            </button>
          `).join('')}
        </div>
        <div id="wAuthHint" class="info-banner">${esc(presetMap[p.provider]?.auth_hint || '')}</div>
      </div>

      <div class="form-grid">
        <div class="form-group">
          <label class="form-label">Display Name *</label>
          <input id="wName" class="input" value="${esc(p.name)}" placeholder="Production Orders Cluster" />
        </div>
        <div class="form-group">
          <label class="form-label">Bootstrap Servers (comma-separated) *</label>
          <input id="wBootstrap" class="input mono" value="${esc((p.bootstrap_servers || []).join(','))}" placeholder="localhost:9092" />
        </div>
        <div class="form-group">
          <label class="form-label">Security Protocol</label>
          <select id="wSecProto" class="select">
            <option value="plaintext" ${p.security_protocol === 'plaintext' ? 'selected' : ''}>PLAINTEXT</option>
            <option value="ssl" ${p.security_protocol === 'ssl' ? 'selected' : ''}>SSL / mTLS</option>
            <option value="sasl_plaintext" ${p.security_protocol === 'sasl_plaintext' ? 'selected' : ''}>SASL_PLAINTEXT</option>
            <option value="sasl_ssl" ${p.security_protocol === 'sasl_ssl' ? 'selected' : ''}>SASL_SSL</option>
          </select>
        </div>
        <div class="form-group">
          <label class="form-label">SASL Mechanism</label>
          <select id="wSaslMech" class="select">
            <option value="none" ${p.sasl?.mechanism === 'none' ? 'selected' : ''}>None</option>
            <option value="plain" ${p.sasl?.mechanism === 'plain' ? 'selected' : ''}>PLAIN (Confluent / Event Hubs)</option>
            <option value="scram_sha256" ${p.sasl?.mechanism === 'scram_sha256' ? 'selected' : ''}>SCRAM-SHA-256</option>
            <option value="scram_sha512" ${p.sasl?.mechanism === 'scram_sha512' ? 'selected' : ''}>SCRAM-SHA-512</option>
            <option value="aws_msk_iam" ${p.sasl?.mechanism === 'aws_msk_iam' ? 'selected' : ''}>AWS_MSK_IAM (Native SigV4)</option>
            <option value="oauth_bearer" ${p.sasl?.mechanism === 'oauth_bearer' ? 'selected' : ''}>OAUTHBEARER (OIDC)</option>
          </select>
        </div>
      </div>

      <!-- SASL User/Pass -->
      <div id="secSaslBasic" class="form-grid hidden">
        <div class="form-group">
          <label class="form-label">SASL Username / API Key</label>
          <input id="wSaslUser" class="input mono" value="${esc(p.sasl?.username || '')}" placeholder="API Key or username (or $ConnectionString)" />
        </div>
        <div class="form-group">
          <label class="form-label">SASL Password / API Secret</label>
          <input id="wSaslPass" type="password" class="input mono" value="${esc(p.sasl?.password || '')}" placeholder="Secret" />
        </div>
      </div>

      <!-- AWS MSK IAM -->
      <div id="secAwsIam" class="form-grid hidden">
        <div class="form-group">
          <label class="form-label">AWS Region</label>
          <input id="wAwsRegion" class="input mono" value="${esc(p.sasl?.aws_region || '')}" placeholder="us-east-1 (auto-inferred from broker host)" />
        </div>
        <div class="form-group">
          <label class="form-label">AWS Access Key ID (optional if env set)</label>
          <input id="wAwsKey" class="input mono" value="${esc(p.sasl?.aws_access_key_id || '')}" placeholder="AKIA..." />
        </div>
        <div class="form-group">
          <label class="form-label">AWS Secret Access Key</label>
          <input id="wAwsSecret" type="password" class="input mono" value="${esc(p.sasl?.aws_secret_access_key || '')}" />
        </div>
        <div class="form-group">
          <label class="form-label">AWS Session Token (STS, optional)</label>
          <input id="wAwsToken" type="password" class="input mono" value="${esc(p.sasl?.aws_session_token || '')}" />
        </div>
      </div>

      <!-- OAuthBearer -->
      <div id="secOauth" class="form-grid hidden">
        <div class="form-group">
          <label class="form-label">OIDC Token Endpoint URL</label>
          <input id="wOauthUrl" class="input mono" value="${esc(p.sasl?.oauth_token_url || '')}" placeholder="https://idp.example.com/oauth2/token" />
        </div>
        <div class="form-group">
          <label class="form-label">Client ID</label>
          <input id="wOauthCid" class="input mono" value="${esc(p.sasl?.oauth_client_id || '')}" />
        </div>
        <div class="form-group">
          <label class="form-label">Client Secret</label>
          <input id="wOauthCsec" type="password" class="input mono" value="${esc(p.sasl?.oauth_client_secret || '')}" />
        </div>
        <div class="form-group">
          <label class="form-label">Scope / Static Bearer Token</label>
          <input id="wOauthScope" class="input mono" value="${esc(p.sasl?.oauth_scope || '')}" placeholder="optional scope" />
        </div>
      </div>

      <!-- TLS / mTLS -->
      <div id="secTls" class="hidden" style="border-top:1px solid var(--border); padding-top:12px; margin-top:6px">
        <div style="display:flex; justify-content:space-between; align-items:center; margin-bottom:8px">
          <strong style="font-size:12.5px">TLS / mTLS Certificates (PEM, optional)</strong>
          <label class="checkbox-row"><input type="checkbox" id="wSkipVerify" ${p.tls?.skip_verify ? 'checked' : ''} /> Skip TLS certificate verification</label>
        </div>
        <div class="form-grid">
          <div class="form-group full">
            <label class="form-label">Custom CA Certificate PEM</label>
            <textarea id="wCaPem" class="textarea" style="min-height:68px" placeholder="-----BEGIN CERTIFICATE-----">${esc(p.tls?.ca_cert_pem || '')}</textarea>
          </div>
          <div class="form-group">
            <label class="form-label">mTLS Client Certificate PEM</label>
            <textarea id="wClientCert" class="textarea" style="min-height:68px" placeholder="-----BEGIN CERTIFICATE-----">${esc(p.tls?.client_cert_pem || '')}</textarea>
          </div>
          <div class="form-group">
            <label class="form-label">mTLS Client Private Key PEM</label>
            <textarea id="wClientKey" class="textarea" style="min-height:68px" placeholder="-----BEGIN PRIVATE KEY-----">${esc(p.tls?.client_key_pem || '')}</textarea>
          </div>
        </div>
      </div>

      <!-- Integrations -->
      <div style="border-top:1px solid var(--border); padding-top:12px; margin-top:6px">
        <strong style="font-size:12.5px; display:block; margin-bottom:8px">Schema Registry &amp; Kafka Connect (Optional)</strong>
        <div class="form-grid">
          <div class="form-group">
            <label class="form-label">Schema Registry URL</label>
            <input id="wSrUrl" class="input mono" value="${esc(p.schema_registry?.url || '')}" placeholder="https://psrc-xxx.region.confluent.cloud or http://localhost:8081" />
          </div>
          <div class="form-group">
            <label class="form-label">Schema Registry User : Password</label>
            <div style="display:flex; gap:6px">
              <input id="wSrUser" class="input mono" value="${esc(p.schema_registry?.username || '')}" placeholder="API Key / User" />
              <input id="wSrPass" type="password" class="input mono" value="${esc(p.schema_registry?.password || '')}" placeholder="Secret" />
            </div>
          </div>
          <div class="form-group">
            <label class="form-label">Kafka Connect URL</label>
            <input id="wKcUrl" class="input mono" value="${esc(p.kafka_connect?.[0]?.url || '')}" placeholder="http://localhost:8083" />
          </div>
          <div class="form-group">
            <label class="form-label">Cluster Accent &amp; Safety</label>
            <div style="display:flex; align-items:center; gap:12px; padding-top:4px; flex-wrap:wrap">
              <input id="wColor" type="color" value="${esc(p.color || '#6366f1')}" style="width:36px;height:28px;border:0;background:none;cursor:pointer" />
              <label class="checkbox-row"><input type="checkbox" id="wReadOnly" ${p.read_only ? 'checked' : ''} /> Read-Only</label>
              <label class="checkbox-row"><input type="checkbox" id="wPiiEnabled" ${p.pii_masking?.enabled ? 'checked' : ''} /> Mask PII Data</label>
            </div>
          </div>
          <div class="form-group">
            <label class="form-label">PII Masking Mode</label>
            <select id="wPiiMode" class="select">
              <option value="partial" ${(p.pii_masking?.mode || 'partial') === 'partial' ? 'selected' : ''}>Partial (a***@domain.com / ****4242)</option>
              <option value="redact" ${p.pii_masking?.mode === 'redact' ? 'selected' : ''}>Full Redact ([REDACTED])</option>
              <option value="hash" ${p.pii_masking?.mode === 'hash' ? 'selected' : ''}>SHA-256 Hash (sha256:9f86d0...)</option>
            </select>
          </div>
          <div class="form-group">
            <label class="form-label">Custom PII Field Names (comma-separated; blank = default presets)</label>
            <input id="wPiiFields" class="input mono" value="${esc((p.pii_masking?.field_names || []).join(','))}" placeholder="email,ssn,credit_card,password,token" />
          </div>
        </div>
      </div>

      <div id="wTestResult" class="hidden" style="margin-top:8px"></div>
    `,
    footer: `
      <button class="btn btn-secondary" id="wTestBtn">Test Connection</button>
      <div style="flex:1"></div>
      <button class="btn btn-secondary" id="wCancelBtn">Cancel</button>
      <button class="btn" id="wSaveBtn">${existing ? 'Save Changes' : 'Create Connection'}</button>
    `,
    onMount: (dlg) => {
      let chosenProvider = p.provider;

      const syncVisibility = () => {
        const sp = dlg.querySelector('#wSecProto').value;
        const mech = dlg.querySelector('#wSaslMech').value;
        const usesSasl = sp === 'sasl_plaintext' || sp === 'sasl_ssl';
        const usesTls = sp === 'ssl' || sp === 'sasl_ssl';
        dlg.querySelector('#secTls').classList.toggle('hidden', !usesTls);
        dlg.querySelector('#secSaslBasic').classList.toggle('hidden', !(usesSasl && ['plain', 'scram_sha256', 'scram_sha512'].includes(mech)));
        dlg.querySelector('#secAwsIam').classList.toggle('hidden', !(usesSasl && mech === 'aws_msk_iam'));
        dlg.querySelector('#secOauth').classList.toggle('hidden', !(usesSasl && mech === 'oauth_bearer'));
      };
      syncVisibility();

      dlg.querySelector('#wSecProto').onchange = syncVisibility;
      dlg.querySelector('#wSaslMech').onchange = syncVisibility;

      dlg.querySelectorAll('#wProviders .provider-card').forEach((card) => {
        card.onclick = () => {
          chosenProvider = card.dataset.prov;
          dlg.querySelectorAll('#wProviders .provider-card').forEach((c) => c.classList.toggle('selected', c === card));
          const pr = presetMap[chosenProvider];
          if (pr) {
            dlg.querySelector('#wAuthHint').textContent = pr.auth_hint;
            dlg.querySelector('#wSecProto').value = pr.default_security_protocol;
            dlg.querySelector('#wSaslMech').value = pr.default_sasl_mechanism;
            dlg.querySelector('#wBootstrap').placeholder = pr.bootstrap_placeholder;
            if (!existing && !dlg.querySelector('#wName').value.trim()) {
              dlg.querySelector('#wName').placeholder = `${pr.name} Cluster`;
            }
            syncVisibility();
          }
        };
      });

      const collectProfile = () => {
        const srUrl = dlg.querySelector('#wSrUrl').value.trim();
        const kcUrl = dlg.querySelector('#wKcUrl').value.trim();
        const sp = dlg.querySelector('#wSecProto').value;
        const servers = dlg.querySelector('#wBootstrap').value.split(',').map((s) => s.trim()).filter(Boolean);
        return {
          id: existing ? existing.id : '',
          name: dlg.querySelector('#wName').value.trim(),
          provider: chosenProvider,
          color: dlg.querySelector('#wColor').value,
          bootstrap_servers: servers,
          security_protocol: sp,
          tls: {
            enabled: sp === 'ssl' || sp === 'sasl_ssl',
            skip_verify: dlg.querySelector('#wSkipVerify').checked,
            ca_cert_pem: dlg.querySelector('#wCaPem').value.trim() || null,
            client_cert_pem: dlg.querySelector('#wClientCert').value.trim() || null,
            client_key_pem: dlg.querySelector('#wClientKey').value.trim() || null,
          },
          sasl: {
            mechanism: dlg.querySelector('#wSaslMech').value,
            username: dlg.querySelector('#wSaslUser').value.trim() || null,
            password: dlg.querySelector('#wSaslPass').value || null,
            aws_region: dlg.querySelector('#wAwsRegion').value.trim() || null,
            aws_access_key_id: dlg.querySelector('#wAwsKey').value.trim() || null,
            aws_secret_access_key: dlg.querySelector('#wAwsSecret').value.trim() || null,
            aws_session_token: dlg.querySelector('#wAwsToken').value.trim() || null,
            oauth_token_url: dlg.querySelector('#wOauthUrl').value.trim() || null,
            oauth_client_id: dlg.querySelector('#wOauthCid').value.trim() || null,
            oauth_client_secret: dlg.querySelector('#wOauthCsec').value || null,
            oauth_scope: dlg.querySelector('#wOauthScope').value.trim() || null,
          },
          schema_registry: srUrl ? {
            url: srUrl,
            username: dlg.querySelector('#wSrUser').value.trim() || null,
            password: dlg.querySelector('#wSrPass').value || null,
          } : null,
          kafka_connect: kcUrl ? [{ name: 'default-connect', url: kcUrl }] : [],
          read_only: dlg.querySelector('#wReadOnly').checked,
          request_timeout_ms: 12000,
          tags: [],
          pii_masking: {
            enabled: dlg.querySelector('#wPiiEnabled').checked,
            mode: dlg.querySelector('#wPiiMode').value,
            field_names: dlg.querySelector('#wPiiFields').value.split(',').map((s) => s.trim()).filter(Boolean),
            mask_common_patterns: true,
          },
        };
      };

      dlg.querySelector('#wTestBtn').onclick = async () => {
        const resBox = dlg.querySelector('#wTestResult');
        resBox.className = 'info-banner';
        resBox.textContent = 'Testing TCP / TLS / SASL handshake...';
        try {
          const res = await apiFetch('/clusters/test', { method: 'POST', body: collectProfile() });
          resBox.className = res.ok ? 'info-banner' : 'error-banner';
          resBox.innerHTML = `<strong>${res.ok ? '✓ Connected' : '✕ Connection Failed'}</strong> (${res.latency_ms}ms) — ${esc(res.message)}`
            + (res.schema_registry_ok !== null ? ` · Schema Registry: ${res.schema_registry_ok ? '✓' : '✕'}` : '');
        } catch (e) {
          resBox.className = 'error-banner';
          resBox.textContent = e.message;
        }
      };

      dlg.querySelector('#wCancelBtn').onclick = closeModal;
      dlg.querySelector('#wSaveBtn').onclick = async () => {
        const prof = collectProfile();
        if (!prof.name) return toast('Display name is required', 'warn');
        try {
          const saved = existing
            ? await apiFetch(`/clusters/${encodeURIComponent(existing.id)}`, { method: 'PUT', body: prof })
            : await apiFetch('/clusters', { method: 'POST', body: prof });
          closeModal();
          toast(`Saved cluster "${saved.name}"`, 'ok');
          await reloadClusters();
          selectCluster(saved.id, 'overview');
        } catch (e) {
          toast(e.message, 'err');
        }
      };
    },
  });
}
