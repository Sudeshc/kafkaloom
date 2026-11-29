// Copyright (c) 2026 Sudesh
// SPDX-License-Identifier: MIT

import { apiFetch, esc, formatNum, highlightJson, computeLineDiff } from './api.js';

// ---------------------------------------------------------------------------
// 1. Consumer Groups & Offset Reset
// ---------------------------------------------------------------------------

export async function renderGroups(ctx) {
  if (ctx.selectedGroup) {
    return renderGroupDetail(ctx, ctx.selectedGroup);
  }
  const { container, clusterId, openGroup, toast, readOnly } = ctx;
  const groups = await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/consumer-groups`);
  const maxLag = Math.max(1, ...groups.map((g) => g.total_lag));

  container.innerHTML = `
    <div class="toolbar">
      <div class="toolbar-group">
        <input id="grpSearch" class="input input-sm" style="width:280px" placeholder="Search consumer groups or topics..." />
      </div>
      <span class="muted">${groups.length} consumer group(s)</span>
    </div>
    <div class="card">
      <div class="card-body no-pad table-wrap">
        <table>
          <thead>
            <tr>
              <th>Group ID</th>
              <th>State</th>
              <th>Members</th>
              <th>Topics</th>
              <th>Coordinator</th>
              <th>Total Lag</th>
              <th>Lag Bar</th>
              <th></th>
            </tr>
          </thead>
          <tbody id="grpRows"></tbody>
        </table>
      </div>
    </div>
  `;

  const tbody = container.querySelector('#grpRows');
  const draw = (q = '') => {
    const fl = q.toLowerCase();
    const list = groups.filter((g) =>
      !fl || g.group_id.toLowerCase().includes(fl) || (g.topics || []).some((t) => t.toLowerCase().includes(fl))
    );
    tbody.innerHTML = list.map((g) => {
      const pct = Math.min(100, Math.round((g.total_lag / maxLag) * 100));
      const stateCls = g.state === 'Stable' ? 'pill-ok' : g.state === 'Empty' ? 'pill-warn' : 'pill-neutral';
      const barCls = g.total_lag > 100 ? 'err' : g.total_lag > 10 ? 'warn' : '';
      return `
        <tr class="clickable" data-g="${esc(g.group_id)}">
          <td class="mono"><strong>${esc(g.group_id)}</strong></td>
          <td><span class="pill ${stateCls}">${esc(g.state)}</span></td>
          <td class="num">${g.member_count}</td>
          <td class="mono muted" style="max-width:220px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap">${esc((g.topics || []).join(', ') || '—')}</td>
          <td class="mono">${g.coordinator_id !== null ? `#${g.coordinator_id}` : '—'}</td>
          <td class="mono num"><strong>${formatNum(g.total_lag)}</strong></td>
          <td style="min-width:100px"><div class="bar-track"><div class="bar-fill ${barCls}" style="width:${g.total_lag === 0 ? 0 : Math.max(6, pct)}%"></div></div></td>
          <td style="text-align:right">
            <button class="btn btn-secondary btn-xs">Details</button>
            ${!readOnly ? `<button class="btn btn-danger btn-xs btn-del-grp" data-g="${esc(g.group_id)}">Delete</button>` : ''}
          </td>
        </tr>
      `;
    }).join('') || '<tr><td colspan="8" class="muted" style="text-align:center;padding:28px">No consumer groups found</td></tr>';

    tbody.querySelectorAll('tr.clickable').forEach((tr) => {
      tr.onclick = (e) => {
        if (e.target.closest('.btn-del-grp')) return;
        openGroup(tr.dataset.g);
      };
    });
    tbody.querySelectorAll('.btn-del-grp').forEach((b) => {
      b.onclick = async (e) => {
        e.stopPropagation();
        const gid = b.dataset.g;
        if (!confirm(`Delete consumer group "${gid}"? (Group must have no active members)`)) return;
        try {
          await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/consumer-groups/${encodeURIComponent(gid)}`, { method: 'DELETE' });
          toast(`Deleted consumer group "${gid}"`, 'ok');
          renderGroups(ctx);
        } catch (err) {
          toast(err.message, 'err');
        }
      };
    });
  };

  draw();
  container.querySelector('#grpSearch').oninput = (e) => draw(e.target.value);
}

async function renderGroupDetail(ctx, groupId) {
  const { container, clusterId, openGroup, openModal, closeModal, toast, readOnly } = ctx;
  const g = await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/consumer-groups/${encodeURIComponent(groupId)}`);
  const topics = [...new Set(g.offsets.map((o) => o.topic))];

  container.innerHTML = `
    <div class="breadcrumb">
      <a id="bcGrpBack">← All Consumer Groups</a>
      <span class="muted">/</span>
      <strong class="mono">${esc(g.group_id)}</strong>
      <span class="pill ${g.state === 'Stable' ? 'pill-ok' : 'pill-warn'}">${esc(g.state)}</span>
      <span class="pill pill-accent num">Total Lag: ${formatNum(g.total_lag)}</span>
    </div>

    <div class="toolbar">
      <div class="toolbar-group">
        <span class="muted">Coordinator: <strong class="mono">#${g.coordinator_id ?? '—'}</strong> · Protocol: <strong class="mono">${esc(g.protocol || g.protocol_type)}</strong> · Members: <strong>${g.members.length}</strong></span>
      </div>
      <div class="toolbar-group">
        <button id="btnResetOffsets" class="btn btn-sm" ${readOnly ? 'disabled' : ''}>⇄ Reset / Seek Offsets</button>
        <button id="btnDelGroup" class="btn btn-danger btn-sm" ${readOnly ? 'disabled' : ''}>Delete Group</button>
      </div>
    </div>

    <div class="card">
      <div class="card-header"><h3 class="card-title">Partition Offsets &amp; Lag (${g.offsets.length})</h3></div>
      <div class="card-body no-pad table-wrap">
        <table>
          <thead>
            <tr>
              <th>Topic</th>
              <th>Partition</th>
              <th>Current Offset</th>
              <th>End Offset</th>
              <th>Lag</th>
              <th>Assigned Client</th>
              <th>Host</th>
            </tr>
          </thead>
          <tbody>
            ${g.offsets.map((o) => `
              <tr>
                <td class="mono"><strong>${esc(o.topic)}</strong></td>
                <td class="num">P${o.partition}</td>
                <td class="mono num">${o.current_offset < 0 ? '<span class="muted">uncommitted</span>' : formatNum(o.current_offset)}</td>
                <td class="mono num">${formatNum(o.end_offset)}</td>
                <td class="mono num"><span class="pill ${o.lag === 0 ? 'pill-ok' : o.lag > 50 ? 'pill-err' : 'pill-warn'}">${formatNum(o.lag)}</span></td>
                <td class="mono">${o.client_id ? esc(o.client_id) : '<span class="muted">unassigned</span>'}</td>
                <td class="mono muted">${o.client_host ? esc(o.client_host) : '—'}</td>
              </tr>
            `).join('') || '<tr><td colspan="7" class="muted" style="text-align:center;padding:24px">No committed offsets</td></tr>'}
          </tbody>
        </table>
      </div>
    </div>

    <div class="card">
      <div class="card-header"><h3 class="card-title">Active Members (${g.members.length})</h3></div>
      <div class="card-body no-pad table-wrap">
        <table>
          <thead><tr><th>Member ID</th><th>Client ID</th><th>Host</th><th>Assigned Partitions</th></tr></thead>
          <tbody>
            ${g.members.map((m) => `
              <tr>
                <td class="mono">${esc(m.member_id)}</td>
                <td class="mono">${esc(m.client_id)}</td>
                <td class="mono muted">${esc(m.client_host)}</td>
                <td class="mono">${m.assignments.map((a) => `${esc(a.topic)}:[${a.partitions.join(',')}]`).join(' · ') || '—'}</td>
              </tr>
            `).join('') || '<tr><td colspan="4" class="muted" style="text-align:center;padding:24px">No active members (group is idle — safe to reset offsets)</td></tr>'}
          </tbody>
        </table>
      </div>
    </div>
  `;

  container.querySelector('#bcGrpBack').onclick = () => openGroup(null);
  container.querySelector('#btnDelGroup').onclick = async () => {
    if (!confirm(`Delete consumer group "${groupId}"?`)) return;
    try {
      await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/consumer-groups/${encodeURIComponent(groupId)}`, { method: 'DELETE' });
      toast(`Deleted group "${groupId}"`, 'ok');
      openGroup(null);
    } catch (e) {
      toast(e.message, 'err');
    }
  };

  container.querySelector('#btnResetOffsets').onclick = () => {
    openModal({
      title: `Reset Offsets for "${groupId}"`,
      body: `
        <div class="info-banner">Note: Kafka requires a consumer group to be in <strong>Empty</strong> state (all consumers stopped) before committing reset offsets.</div>
        <div class="form-group">
          <label class="form-label">Target Topic *</label>
          <input id="roTopic" class="input mono" list="roTopicList" value="${esc(topics[0] || '')}" placeholder="orders.events" />
          <datalist id="roTopicList">${topics.map((t) => `<option value="${esc(t)}">`).join('')}</datalist>
        </div>
        <div class="form-group">
          <label class="form-label">Reset Strategy</label>
          <select id="roStrategy" class="select">
            <option value="earliest">To Earliest Offset</option>
            <option value="latest">To Latest Offset (Skip Lag)</option>
            <option value="specific_offset">To Specific Offset</option>
            <option value="timestamp">To Timestamp (Epoch ms)</option>
            <option value="shift_by">Shift By (+/- records)</option>
          </select>
        </div>
        <div id="roParamGroup" class="form-group hidden">
          <label id="roParamLabel" class="form-label">Value</label>
          <input id="roParamVal" type="number" class="input mono" />
        </div>
        <div class="form-group">
          <label class="form-label">Partitions (optional comma-separated; blank = all partitions)</label>
          <input id="roParts" class="input mono" placeholder="0,1,2" />
        </div>
      `,
      footer: `<button class="btn btn-secondary" id="roCancel">Cancel</button><button class="btn" id="roApply">Commit New Offsets</button>`,
      onMount: (dlg) => {
        const stratEl = dlg.querySelector('#roStrategy');
        const pGroup = dlg.querySelector('#roParamGroup');
        const pLabel = dlg.querySelector('#roParamLabel');
        const sync = () => {
          const s = stratEl.value;
          pGroup.classList.toggle('hidden', s === 'earliest' || s === 'latest');
          if (s === 'specific_offset') pLabel.textContent = 'Target Offset';
          else if (s === 'timestamp') pLabel.textContent = 'Timestamp (Unix Epoch ms)';
          else if (s === 'shift_by') pLabel.textContent = 'Offset Delta (e.g. -100 or +50)';
        };
        stratEl.onchange = sync;
        sync();

        dlg.querySelector('#roCancel').onclick = closeModal;
        dlg.querySelector('#roApply').onclick = async () => {
          const topic = dlg.querySelector('#roTopic').value.trim();
          if (!topic) return toast('Topic is required', 'warn');
          const strategy = stratEl.value;
          const pVal = Number(dlg.querySelector('#roParamVal').value);
          const partsRaw = dlg.querySelector('#roParts').value.trim();
          const partitions = partsRaw ? partsRaw.split(',').map((x) => Number(x.trim())).filter((n) => !isNaN(n)) : [];
          const body = {
            topic,
            partitions,
            strategy,
            offset: strategy === 'specific_offset' ? pVal : null,
            timestamp_ms: strategy === 'timestamp' ? pVal : null,
            shift_by: strategy === 'shift_by' ? pVal : null,
          };
          try {
            const res = await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/consumer-groups/${encodeURIComponent(groupId)}/reset-offsets`, {
              method: 'POST',
              body,
            });
            closeModal();
            toast(`Reset offsets on ${res.updated_partitions.length} partition(s)`, 'ok');
            renderGroupDetail(ctx, groupId);
          } catch (e) {
            toast(e.message, 'err');
          }
        };
      },
    });
  };
}

// ---------------------------------------------------------------------------
// 2. Security: ACLs & Client Quotas
// ---------------------------------------------------------------------------

export async function renderSecurity(ctx) {
  const { container, clusterId, openModal, closeModal, toast, readOnly } = ctx;
  let tab = 'acls';

  container.innerHTML = `
    <div class="tabs" id="secTabs">
      <button class="tab-btn active" data-tab="acls">Access Control Lists (ACLs)</button>
      <button class="tab-btn" data-tab="quotas">Client Quotas</button>
    </div>
    <div id="secBody"></div>
  `;
  const body = container.querySelector('#secBody');

  async function drawTab() {
    container.querySelectorAll('#secTabs .tab-btn').forEach((b) => b.classList.toggle('active', b.dataset.tab === tab));
    body.innerHTML = '<div class="loading-box"><div class="spinner"></div><span>Loading...</span></div>';

    if (tab === 'acls') {
      let acls = [];
      try {
        acls = await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/acls`);
      } catch (e) {
        body.innerHTML = `<div class="error-banner">Could not list ACLs: ${esc(e.message)}<div class="muted" style="margin-top:4px">Ensure an Authorizer is enabled on your Kafka brokers.</div></div>`;
        return;
      }

      body.innerHTML = `
        <div class="toolbar">
          <input id="aclSearch" class="input input-sm" style="width:280px" placeholder="Filter by principal, resource, operation..." />
          <button id="btnAddAcl" class="btn btn-sm" ${readOnly ? 'disabled' : ''}>+ Create ACL</button>
        </div>
        <div class="card">
          <div class="card-body no-pad table-wrap">
            <table>
              <thead>
                <tr>
                  <th>Permission</th>
                  <th>Principal</th>
                  <th>Resource Type</th>
                  <th>Resource Name</th>
                  <th>Pattern</th>
                  <th>Operation</th>
                  <th>Host</th>
                  <th></th>
                </tr>
              </thead>
              <tbody id="aclRows"></tbody>
            </table>
          </div>
        </div>
      `;

      const tbody = body.querySelector('#aclRows');
      const renderRows = (q = '') => {
        const fl = q.toLowerCase();
        const filtered = acls.filter((a) => !fl || JSON.stringify(a).toLowerCase().includes(fl));
        tbody.innerHTML = filtered.map((a, i) => `
          <tr>
            <td><span class="pill ${a.permission_type === 'ALLOW' ? 'pill-ok' : 'pill-err'}">${esc(a.permission_type)}</span></td>
            <td class="mono"><strong>${esc(a.principal)}</strong></td>
            <td><span class="pill pill-neutral">${esc(a.resource_type)}</span></td>
            <td class="mono">${esc(a.resource_name)}</td>
            <td><span class="pill pill-neutral">${esc(a.pattern_type)}</span></td>
            <td class="mono">${esc(a.operation)}</td>
            <td class="mono muted">${esc(a.host)}</td>
            <td>${!readOnly ? `<button class="btn btn-danger btn-xs btn-del-acl" data-idx="${i}">Delete</button>` : ''}</td>
          </tr>
        `).join('') || '<tr><td colspan="8" class="muted" style="text-align:center;padding:24px">No ACL entries found</td></tr>';

        tbody.querySelectorAll('.btn-del-acl').forEach((b) => {
          b.onclick = async () => {
            const entry = filtered[Number(b.dataset.idx)];
            if (!confirm(`Delete ACL for ${entry.principal} on ${entry.resource_type}:${entry.resource_name}?`)) return;
            try {
              await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/acls`, { method: 'DELETE', body: entry });
              toast('ACL deleted', 'ok');
              drawTab();
            } catch (err) {
              toast(err.message, 'err');
            }
          };
        });
      };
      renderRows();
      body.querySelector('#aclSearch').oninput = (e) => renderRows(e.target.value);

      body.querySelector('#btnAddAcl').onclick = () => {
        openModal({
          title: 'Create Kafka ACL',
          body: `
            <div class="form-grid">
              <div class="form-group">
                <label class="form-label">Principal *</label>
                <input id="aPrincipal" class="input mono" value="User:" placeholder="User:svc-orders" />
              </div>
              <div class="form-group">
                <label class="form-label">Host</label>
                <input id="aHost" class="input mono" value="*" />
              </div>
              <div class="form-group">
                <label class="form-label">Resource Type</label>
                <select id="aResType" class="select">
                  <option value="TOPIC">TOPIC</option>
                  <option value="GROUP">GROUP</option>
                  <option value="CLUSTER">CLUSTER</option>
                  <option value="TRANSACTIONAL_ID">TRANSACTIONAL_ID</option>
                </select>
              </div>
              <div class="form-group">
                <label class="form-label">Resource Name *</label>
                <input id="aResName" class="input mono" placeholder="orders.events or *" />
              </div>
              <div class="form-group">
                <label class="form-label">Pattern Type</label>
                <select id="aPattern" class="select">
                  <option value="LITERAL">LITERAL</option>
                  <option value="PREFIXED">PREFIXED</option>
                </select>
              </div>
              <div class="form-group">
                <label class="form-label">Operation</label>
                <select id="aOp" class="select">
                  <option value="READ">READ</option>
                  <option value="WRITE">WRITE</option>
                  <option value="ALL">ALL</option>
                  <option value="CREATE">CREATE</option>
                  <option value="DELETE">DELETE</option>
                  <option value="ALTER">ALTER</option>
                  <option value="DESCRIBE">DESCRIBE</option>
                  <option value="DESCRIBE_CONFIGS">DESCRIBE_CONFIGS</option>
                  <option value="ALTER_CONFIGS">ALTER_CONFIGS</option>
                  <option value="IDEMPOTENT_WRITE">IDEMPOTENT_WRITE</option>
                </select>
              </div>
              <div class="form-group full">
                <label class="form-label">Permission</label>
                <select id="aPerm" class="select">
                  <option value="ALLOW">ALLOW</option>
                  <option value="DENY">DENY</option>
                </select>
              </div>
            </div>
          `,
          footer: `<button class="btn btn-secondary" id="aCancel">Cancel</button><button class="btn" id="aSave">Create ACL</button>`,
          onMount: (dlg) => {
            dlg.querySelector('#aCancel').onclick = closeModal;
            dlg.querySelector('#aSave').onclick = async () => {
              const entry = {
                principal: dlg.querySelector('#aPrincipal').value.trim(),
                host: dlg.querySelector('#aHost').value.trim() || '*',
                resource_type: dlg.querySelector('#aResType').value,
                resource_name: dlg.querySelector('#aResName').value.trim(),
                pattern_type: dlg.querySelector('#aPattern').value,
                operation: dlg.querySelector('#aOp').value,
                permission_type: dlg.querySelector('#aPerm').value,
              };
              if (!entry.principal || !entry.resource_name) return toast('Principal and Resource Name required', 'warn');
              try {
                await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/acls`, { method: 'POST', body: entry });
                closeModal();
                toast('ACL created', 'ok');
                drawTab();
              } catch (err) {
                toast(err.message, 'err');
              }
            };
          },
        });
      };
    } else {
      const quotas = await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/quotas`).catch(() => []);
      body.innerHTML = `
        <div class="toolbar">
          <span class="muted">Throttle producer/consumer throughput (bytes/sec) or broker request percentage per user/client-id/IP.</span>
          <button id="btnAddQuota" class="btn btn-sm" ${readOnly ? 'disabled' : ''}>+ Set Client Quota</button>
        </div>
        <div class="card">
          <div class="card-body no-pad table-wrap">
            <table>
              <thead><tr><th>Entity</th><th>Quota Keys &amp; Values</th><th>Action</th></tr></thead>
              <tbody>
                ${quotas.map((q, idx) => `
                  <tr>
                    <td class="mono">${q.entities.map((e) => `<span class="pill pill-accent">${esc(e.entity_type)}=${esc(e.entity_name ?? '<default>')}</span>`).join(' ')}</td>
                    <td class="mono">${Object.entries(q.values).map(([k, v]) => `<div>${esc(k)}: <strong>${formatNum(v)}</strong></div>`).join('')}</td>
                    <td>${!readOnly ? `<button class="btn btn-danger btn-xs btn-rm-q" data-idx="${idx}">Clear</button>` : ''}</td>
                  </tr>
                `).join('') || '<tr><td colspan="3" class="muted" style="text-align:center;padding:24px">No client quotas configured</td></tr>'}
              </tbody>
            </table>
          </div>
        </div>
      `;

      body.querySelectorAll('.btn-rm-q').forEach((b) => {
        b.onclick = async () => {
          const q = quotas[Number(b.dataset.idx)];
          const values = Object.fromEntries(Object.keys(q.values).map((k) => [k, null]));
          try {
            await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/quotas`, {
              method: 'PUT',
              body: { entities: q.entities, values },
            });
            toast('Client quota cleared', 'ok');
            drawTab();
          } catch (err) {
            toast(err.message, 'err');
          }
        };
      });

      body.querySelector('#btnAddQuota').onclick = () => {
        openModal({
          title: 'Set Client Quota',
          body: `
            <div class="form-grid">
              <div class="form-group">
                <label class="form-label">Entity Type</label>
                <select id="qType" class="select">
                  <option value="user">user</option>
                  <option value="client-id">client-id</option>
                  <option value="ip">ip</option>
                </select>
              </div>
              <div class="form-group">
                <label class="form-label">Entity Name (blank = default)</label>
                <input id="qName" class="input mono" placeholder="svc-checkout" />
              </div>
              <div class="form-group">
                <label class="form-label">Quota Parameter</label>
                <select id="qKey" class="select">
                  <option value="producer_byte_rate">producer_byte_rate (bytes/sec)</option>
                  <option value="consumer_byte_rate">consumer_byte_rate (bytes/sec)</option>
                  <option value="request_percentage">request_percentage (%)</option>
                  <option value="controller_mutation_rate">controller_mutation_rate (mutations/sec)</option>
                </select>
              </div>
              <div class="form-group">
                <label class="form-label">Limit Value</label>
                <input id="qVal" type="number" class="input mono" value="10485760" />
              </div>
            </div>
          `,
          footer: `<button class="btn btn-secondary" id="qCancel">Cancel</button><button class="btn" id="qSave">Apply Quota</button>`,
          onMount: (dlg) => {
            dlg.querySelector('#qCancel').onclick = closeModal;
            dlg.querySelector('#qSave').onclick = async () => {
              const body = {
                entities: [{
                  entity_type: dlg.querySelector('#qType').value,
                  entity_name: dlg.querySelector('#qName').value.trim() || null,
                }],
                values: { [dlg.querySelector('#qKey').value]: Number(dlg.querySelector('#qVal').value) },
              };
              try {
                await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/quotas`, { method: 'PUT', body });
                closeModal();
                toast('Client quota updated', 'ok');
                drawTab();
              } catch (err) {
                toast(err.message, 'err');
              }
            };
          },
        });
      };
    }
  }

  container.querySelectorAll('#secTabs .tab-btn').forEach((b) => {
    b.onclick = () => { tab = b.dataset.tab; drawTab(); };
  });
  await drawTab();
}

// ---------------------------------------------------------------------------
// 3. Schema Registry (CRUD, Diff & Compatibility Tester)
// ---------------------------------------------------------------------------

export async function renderSchemas(ctx) {
  const { container, clusterId, openModal, closeModal, toast, readOnly } = ctx;
  let ov;
  try {
    ov = await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/schemas`);
  } catch (e) {
    container.innerHTML = `
      <div class="empty-box">
        <div style="font-size:28px">{ }</div>
        <strong>Schema Registry Not Connected</strong>
        <p class="muted" style="max-width:460px">${esc(e.message)}. Edit this cluster under <strong>Connections</strong> to add your Confluent, Redpanda, or Karapace Schema Registry URL.</p>
      </div>
    `;
    return;
  }

  const levels = ['BACKWARD', 'BACKWARD_TRANSITIVE', 'FORWARD', 'FORWARD_TRANSITIVE', 'FULL', 'FULL_TRANSITIVE', 'NONE'];

  container.innerHTML = `
    <div class="toolbar">
      <div class="toolbar-group">
        <input id="srSearch" class="input input-sm" style="width:240px" placeholder="Search subjects..." />
        <span class="pill pill-neutral mono">${esc(ov.url)}</span>
      </div>
      <div class="toolbar-group">
        <label class="form-label" style="margin:0">Global Compat:</label>
        <select id="srGlobalCompat" class="select select-sm" ${readOnly ? 'disabled' : ''}>
          ${levels.map((l) => `<option value="${l}" ${l === ov.compatibility_level ? 'selected' : ''}>${l}</option>`).join('')}
        </select>
        <button id="btnRegSchema" class="btn btn-sm" ${readOnly ? 'disabled' : ''}>+ Register Schema</button>
      </div>
    </div>

    <div class="grid-2" style="grid-template-columns: 340px 1fr">
      <div class="card" style="margin-bottom:0">
        <div class="card-header"><h3 class="card-title">Subjects (${ov.subject_count})</h3></div>
        <div class="card-body no-pad" id="srSubjectList" style="max-height:68vh; overflow-y:auto"></div>
      </div>
      <div class="card" style="margin-bottom:0">
        <div class="card-header">
          <h3 class="card-title" id="srDetailTitle">Select a subject</h3>
          <div id="srDetailActions" class="toolbar-group"></div>
        </div>
        <div class="card-body" id="srDetailBody">
          <div class="empty-box">Pick a schema subject on the left to view versions, compare diffs, or test compatibility.</div>
        </div>
      </div>
    </div>
  `;

  container.querySelector('#srGlobalCompat').onchange = async (e) => {
    try {
      await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/schemas/compatibility`, {
        method: 'PUT',
        body: { compatibility: e.target.value },
      });
      toast(`Global compatibility set to ${e.target.value}`, 'ok');
    } catch (err) {
      toast(err.message, 'err');
    }
  };

  let activeSubject = ov.subjects[0]?.subject || null;

  async function loadSubject(subject, version = 'latest') {
    activeSubject = subject;
    const detailBody = container.querySelector('#srDetailBody');
    const detailTitle = container.querySelector('#srDetailTitle');
    const detailActs = container.querySelector('#srDetailActions');
    detailTitle.textContent = subject;
    detailBody.innerHTML = '<div class="loading-box"><div class="spinner"></div></div>';

    const sv = await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/schemas/subjects/${encodeURIComponent(subject)}/versions/${encodeURIComponent(version)}`);

    detailActs.innerHTML = `
      <select id="srVerSel" class="select select-sm">
        ${sv.versions.map((v) => `<option value="${v}" ${v === sv.version ? 'selected' : ''}>v${v}</option>`).join('')}
      </select>
      ${sv.versions.length > 1 ? `<button id="btnDiffSchema" class="btn btn-secondary btn-xs">Diff vs Prev</button>` : ''}
      <button id="btnCompatTest" class="btn btn-secondary btn-xs">Test Compat</button>
      ${!readOnly ? `<button id="btnDelSubj" class="btn btn-danger btn-xs">Delete Subject</button>` : ''}
    `;

    detailBody.innerHTML = `
      <div style="display:flex; gap:8px; flex-wrap:wrap; margin-bottom:12px">
        <span class="pill pill-accent">${esc(sv.schema_type)}</span>
        <span class="pill pill-neutral mono">Schema ID #${sv.id}</span>
        <span class="pill pill-neutral">Version ${sv.version} of ${sv.versions.length}</span>
        <span class="pill pill-ok">Compat: ${esc(sv.compatibility || ov.compatibility_level)}</span>
      </div>
      <pre id="srSchemaPre" class="code-block" style="max-height:520px">${sv.schema_type === 'PROTOBUF' ? esc(sv.schema) : highlightJson(sv.schema)}</pre>
    `;

    detailActs.querySelector('#srVerSel').onchange = (e) => loadSubject(subject, e.target.value);

    const diffBtn = detailActs.querySelector('#btnDiffSchema');
    if (diffBtn) {
      diffBtn.onclick = async () => {
        const prevIdx = sv.versions.indexOf(sv.version) - 1;
        const prevVer = prevIdx >= 0 ? sv.versions[prevIdx] : sv.versions[0];
        const prev = await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/schemas/subjects/${encodeURIComponent(subject)}/versions/${prevVer}`);
        const fmt = (raw) => { try { return JSON.stringify(JSON.parse(raw), null, 2); } catch { return raw; } };
        const lines = computeLineDiff(fmt(prev.schema), fmt(sv.schema));
        detailBody.querySelector('#srSchemaPre').innerHTML = lines.map((l) =>
          `<span class="diff-line ${l.type === 'add' ? 'diff-add' : l.type === 'del' ? 'diff-del' : ''}">${l.type === 'add' ? '+ ' : l.type === 'del' ? '- ' : '  '}${esc(l.text)}</span>`
        ).join('');
      };
    }

    detailActs.querySelector('#btnCompatTest').onclick = () => {
      openModal({
        title: `Test Compatibility: ${subject}`,
        wide: true,
        body: `
          <div class="form-group">
            <label class="form-label">Candidate Schema (${esc(sv.schema_type)})</label>
            <textarea id="cmpSchema" class="textarea" style="min-height:240px">${esc(sv.schema)}</textarea>
          </div>
          <div id="cmpRes"></div>
        `,
        footer: `<button class="btn btn-secondary" id="cmpClose">Close</button><button class="btn" id="cmpRun">Check Compatibility</button>`,
        onMount: (dlg) => {
          dlg.querySelector('#cmpClose').onclick = closeModal;
          dlg.querySelector('#cmpRun').onclick = async () => {
            try {
              const res = await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/schemas/subjects/${encodeURIComponent(subject)}/compatibility`, {
                method: 'POST',
                body: { schema: dlg.querySelector('#cmpSchema').value, schema_type: sv.schema_type },
              });
              dlg.querySelector('#cmpRes').innerHTML = res.is_compatible
                ? '<div class="info-banner">✓ <strong>Compatible</strong> with latest version!</div>'
                : `<div class="error-banner">✕ <strong>Incompatible</strong>: ${esc((res.messages || []).join('; '))}</div>`;
            } catch (err) {
              dlg.querySelector('#cmpRes').innerHTML = `<div class="error-banner">${esc(err.message)}</div>`;
            }
          };
        },
      });
    };

    const delBtn = detailActs.querySelector('#btnDelSubj');
    if (delBtn) {
      delBtn.onclick = async () => {
        if (!confirm(`Delete subject "${subject}" and all its versions?`)) return;
        try {
          await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/schemas/subjects/${encodeURIComponent(subject)}`, { method: 'DELETE' });
          toast(`Deleted subject "${subject}"`, 'ok');
          renderSchemas(ctx);
        } catch (err) {
          toast(err.message, 'err');
        }
      };
    }
  }

  const listEl = container.querySelector('#srSubjectList');
  const drawSubjects = (q = '') => {
    const fl = q.toLowerCase();
    const filtered = ov.subjects.filter((s) => !fl || s.subject.toLowerCase().includes(fl));
    listEl.innerHTML = filtered.map((s) => `
      <div class="nav-item ${s.subject === activeSubject ? 'active' : ''}" data-subj="${esc(s.subject)}" style="border-radius:0; border-bottom:1px solid var(--border); padding:10px 14px; display:block">
        <div class="mono" style="font-weight:600; word-break:break-all">${esc(s.subject)}</div>
        <div style="display:flex; gap:6px; margin-top:4px">
          <span class="pill pill-accent" style="font-size:10px">${esc(s.schema_type)}</span>
          <span class="muted" style="font-size:11px">v${s.latest_version} · ID #${s.schema_id}</span>
        </div>
      </div>
    `).join('') || '<div class="empty-box">No subjects registered</div>';

    listEl.querySelectorAll('[data-subj]').forEach((el) => {
      el.onclick = () => {
        activeSubject = el.dataset.subj;
        drawSubjects(container.querySelector('#srSearch').value);
        loadSubject(activeSubject);
      };
    });
  };
  drawSubjects();
  container.querySelector('#srSearch').oninput = (e) => drawSubjects(e.target.value);
  if (activeSubject) await loadSubject(activeSubject);

  container.querySelector('#btnRegSchema').onclick = () => {
    openModal({
      title: 'Register New Schema',
      wide: true,
      body: `
        <div class="form-grid">
          <div class="form-group">
            <label class="form-label">Subject Name *</label>
            <input id="rsSubj" class="input mono" placeholder="orders.events-value" />
          </div>
          <div class="form-group">
            <label class="form-label">Schema Type</label>
            <select id="rsType" class="select">
              <option value="AVRO">AVRO</option>
              <option value="JSON">JSON Schema</option>
              <option value="PROTOBUF">PROTOBUF</option>
            </select>
          </div>
        </div>
        <div class="form-group">
          <label class="form-label">Schema Definition *</label>
          <textarea id="rsBody" class="textarea" style="min-height:220px">{\n  "type": "record",\n  "name": "SampleEvent",\n  "namespace": "com.example",\n  "fields": [\n    { "name": "id", "type": "string" },\n    { "name": "created_at", "type": "long" }\n  ]\n}</textarea>
        </div>
      `,
      footer: `<button class="btn btn-secondary" id="rsCancel">Cancel</button><button class="btn" id="rsSave">Register Schema</button>`,
      onMount: (dlg) => {
        dlg.querySelector('#rsCancel').onclick = closeModal;
        dlg.querySelector('#rsSave').onclick = async () => {
          const subject = dlg.querySelector('#rsSubj').value.trim();
          const schema = dlg.querySelector('#rsBody').value.trim();
          const schema_type = dlg.querySelector('#rsType').value;
          if (!subject || !schema) return toast('Subject and Schema are required', 'warn');
          try {
            const res = await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/schemas`, {
              method: 'POST',
              body: { subject, schema, schema_type },
            });
            closeModal();
            toast(`Registered schema ID #${res.id} under "${subject}"`, 'ok');
            renderSchemas(ctx);
          } catch (err) {
            toast(err.message, 'err');
          }
        };
      },
    });
  };
}

// ---------------------------------------------------------------------------
// 4. Kafka Connect Manager
// ---------------------------------------------------------------------------

export async function renderConnect(ctx) {
  const { container, clusterId, openModal, closeModal, toast, readOnly } = ctx;
  const connectClusters = await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/connect`);
  if (!connectClusters.length) {
    container.innerHTML = `
      <div class="empty-box">
        <div style="font-size:28px">⚡</div>
        <strong>No Kafka Connect Clusters Configured</strong>
        <p class="muted">Edit this cluster under <strong>Connections</strong> to attach a Kafka Connect REST endpoint (e.g. http://localhost:8083).</p>
      </div>
    `;
    return;
  }

  let selectedConnect = connectClusters[0].name;

  async function drawConnect() {
    container.innerHTML = '<div class="loading-box"><div class="spinner"></div><span>Loading Kafka Connect...</span></div>';
    let ov;
    try {
      ov = await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/connect/${encodeURIComponent(selectedConnect)}/overview`);
    } catch (e) {
      container.innerHTML = `<div class="error-banner">Failed to reach Kafka Connect "${esc(selectedConnect)}": ${esc(e.message)}</div>`;
      return;
    }

    const isDemo = ctx.profile?.provider === 'demo';
    container.innerHTML = `
      ${isDemo ? `
        <div class="info-banner">
          <strong>Demo Sandbox (Simulated Data):</strong> These connectors and error traces are pre-seeded sample data for testing the UI.
          Click <strong>↻ Restart Task</strong> on any failed task to test recovery, or switch to a real cluster in the sidebar.
        </div>
      ` : ''}
      <div class="toolbar">
        <div class="toolbar-group">
          <select id="kcSelect" class="select select-sm">
            ${connectClusters.map((c) => `<option value="${esc(c.name)}" ${c.name === selectedConnect ? 'selected' : ''}>${esc(c.name)} (${esc(c.url)})</option>`).join('')}
          </select>
          <span class="pill pill-neutral mono">v${esc(ov.version)}</span>
          <span class="pill pill-ok">${ov.running_tasks} running tasks</span>
          ${ov.failed_tasks > 0 ? `<span class="pill pill-err">${ov.failed_tasks} failed tasks</span>` : ''}
        </div>
        <button id="btnNewConn" class="btn btn-sm" ${readOnly ? 'disabled' : ''}>+ Create Connector</button>
      </div>

      ${ov.connectors.map((c) => {
        const stCls = c.state === 'RUNNING' ? 'pill-ok' : c.state === 'PAUSED' ? 'pill-warn' : 'pill-err';
        return `
          <div class="card">
            <div class="card-header">
              <div>
                <span class="mono" style="font-weight:700; font-size:14.5px">${esc(c.name)}</span>
                <span class="pill ${stCls}" style="margin-left:8px">${esc(c.state)}</span>
                <span class="pill pill-neutral" style="margin-left:4px">${esc(c.connector_type)}</span>
                <div class="muted mono" style="font-size:11.5px; margin-top:2px">${esc(c.config['connector.class'] || '')} · ${esc(c.worker_id)}</div>
              </div>
              <div class="toolbar-group">
                ${!readOnly ? `
                  ${c.state === 'PAUSED'
                    ? `<button class="btn btn-success btn-xs kc-act" data-act="resume" data-c="${esc(c.name)}">▶ Resume</button>`
                    : `<button class="btn btn-secondary btn-xs kc-act" data-act="pause" data-c="${esc(c.name)}">⏸ Pause</button>`}
                  <button class="btn btn-secondary btn-xs kc-act" data-act="restart" data-c="${esc(c.name)}">↻ Restart</button>
                  <button class="btn btn-secondary btn-xs kc-cfg" data-c="${esc(c.name)}">Config</button>
                  <button class="btn btn-danger btn-xs kc-act" data-act="delete" data-c="${esc(c.name)}">Delete</button>
                ` : ''}
              </div>
            </div>
            <div class="card-body no-pad table-wrap">
              <table>
                <thead><tr><th style="width:95px">Task ID</th><th style="width:110px">State</th><th style="width:130px">Actions</th><th style="width:190px">Worker</th><th>Error Trace</th></tr></thead>
                <tbody>
                  ${c.tasks.map((t) => `
                    <tr>
                      <td class="mono">Task #${t.id}</td>
                      <td><span class="pill ${t.state === 'RUNNING' ? 'pill-ok' : t.state === 'PAUSED' ? 'pill-warn' : 'pill-err'}">${esc(t.state)}</span></td>
                      <td>
                        ${!readOnly ? `<button class="btn ${t.state === 'FAILED' ? 'btn-success' : 'btn-secondary'} btn-xs kc-rtask" data-c="${esc(c.name)}" data-t="${t.id}">↻ Restart Task</button>` : '<span class="muted">Read-only</span>'}
                      </td>
                      <td class="mono muted">${esc(t.worker_id)}</td>
                      <td>${t.trace ? `<pre class="code-block" style="max-height:110px;max-width:560px;overflow-wrap:anywhere;color:var(--red)">${esc(t.trace)}</pre>` : '<span class="muted">—</span>'}</td>
                    </tr>
                  `).join('') || '<tr><td colspan="5" class="muted" style="text-align:center;padding:14px">No tasks assigned</td></tr>'}
                </tbody>
              </table>
            </div>
          </div>
        `;
      }).join('') || '<div class="empty-box">No connectors deployed on this Kafka Connect cluster yet.</div>'}
    `;

    container.querySelector('#kcSelect').onchange = (e) => {
      selectedConnect = e.target.value;
      drawConnect();
    };

    container.querySelectorAll('.kc-act').forEach((b) => {
      b.onclick = async () => {
        const name = b.dataset.c;
        const act = b.dataset.act;
        if (act === 'delete' && !confirm(`Delete connector "${name}"?`)) return;
        const base = `/clusters/${encodeURIComponent(clusterId)}/connect/${encodeURIComponent(selectedConnect)}/connectors/${encodeURIComponent(name)}`;
        try {
          if (act === 'delete') await apiFetch(base, { method: 'DELETE' });
          else await apiFetch(`${base}/${act}`, { method: 'POST' });
          toast(`Connector "${name}": ${act} succeeded`, 'ok');
          drawConnect();
        } catch (err) {
          toast(err.message, 'err');
        }
      };
    });

    container.querySelectorAll('.kc-rtask').forEach((b) => {
      b.onclick = async () => {
        try {
          await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/connect/${encodeURIComponent(selectedConnect)}/connectors/${encodeURIComponent(b.dataset.c)}/tasks/${b.dataset.t}/restart`, { method: 'POST' });
          toast(`Restarted ${b.dataset.c} task #${b.dataset.t}`, 'ok');
          drawConnect();
        } catch (err) {
          toast(err.message, 'err');
        }
      };
    });

    container.querySelectorAll('.kc-cfg').forEach((b) => {
      b.onclick = () => {
        const conn = ov.connectors.find((x) => x.name === b.dataset.c);
        if (!conn) return;
        openModal({
          title: `Edit Connector Config: ${conn.name}`,
          wide: true,
          body: `
            <div class="form-group">
              <label class="form-label">Connector Configuration (JSON map of string key/values)</label>
              <textarea id="kcEditJson" class="textarea" style="min-height:260px">${esc(JSON.stringify(conn.config, null, 2))}</textarea>
            </div>
          `,
          footer: `<button class="btn btn-secondary" id="kcCancel">Cancel</button><button class="btn" id="kcSave">Update Config</button>`,
          onMount: (dlg) => {
            dlg.querySelector('#kcCancel').onclick = closeModal;
            dlg.querySelector('#kcSave').onclick = async () => {
              try {
                const config = JSON.parse(dlg.querySelector('#kcEditJson').value);
                await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/connect/${encodeURIComponent(selectedConnect)}/connectors/${encodeURIComponent(conn.name)}`, {
                  method: 'PUT',
                  body: { config },
                });
                closeModal();
                toast(`Updated config for "${conn.name}"`, 'ok');
                drawConnect();
              } catch (err) {
                toast(err.message, 'err');
              }
            };
          },
        });
      };
    });

    container.querySelector('#btnNewConn').onclick = () => {
      const defaultClass = ov.plugins[0]?.class || 'org.apache.kafka.connect.file.FileStreamSinkConnector';
      openModal({
        title: 'Create Kafka Connector',
        wide: true,
        body: `
          <div class="form-grid">
            <div class="form-group">
              <label class="form-label">Connector Name *</label>
              <input id="ncName" class="input mono" placeholder="my-s3-sink-connector" />
            </div>
            <div class="form-group">
              <label class="form-label">Installed Plugin Preset</label>
              <select id="ncPlugin" class="select">
                ${ov.plugins.map((pl) => `<option value="${esc(pl.class)}">[${esc(pl.type)}] ${esc(pl.class)}</option>`).join('')}
              </select>
            </div>
          </div>
          <div class="form-group">
            <label class="form-label">Connector Config JSON *</label>
            <textarea id="ncCfg" class="textarea" style="min-height:220px">${esc(JSON.stringify({
              'connector.class': defaultClass,
              'tasks.max': '1',
              'topics': 'orders.events',
            }, null, 2))}</textarea>
          </div>
        `,
        footer: `<button class="btn btn-secondary" id="ncCancel">Cancel</button><button class="btn" id="ncCreate">Deploy Connector</button>`,
        onMount: (dlg) => {
          dlg.querySelector('#ncPlugin').onchange = (e) => {
            try {
              const cur = JSON.parse(dlg.querySelector('#ncCfg').value);
              cur['connector.class'] = e.target.value;
              dlg.querySelector('#ncCfg').value = JSON.stringify(cur, null, 2);
            } catch {}
          };
          dlg.querySelector('#ncCancel').onclick = closeModal;
          dlg.querySelector('#ncCreate').onclick = async () => {
            const name = dlg.querySelector('#ncName').value.trim();
            if (!name) return toast('Connector name is required', 'warn');
            try {
              const config = JSON.parse(dlg.querySelector('#ncCfg').value);
              await apiFetch(`/clusters/${encodeURIComponent(clusterId)}/connect/${encodeURIComponent(selectedConnect)}/connectors`, {
                method: 'POST',
                body: { name, config },
              });
              closeModal();
              toast(`Deployed connector "${name}"`, 'ok');
              drawConnect();
            } catch (err) {
              toast(err.message, 'err');
            }
          };
        },
      });
    };
  }

  await drawConnect();
}
