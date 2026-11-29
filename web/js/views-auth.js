// Copyright (c) 2026 Sudesh
// SPDX-License-Identifier: MIT

import { apiFetch, esc, formatTime, downloadFile } from './api.js';

// ---------------------------------------------------------------------------
// Full-Screen Login & First-Run Admin Setup Gate
// ---------------------------------------------------------------------------

export function renderAuthGate({ setupRequired, oidc, onAuthenticated }) {
  const screen = document.getElementById('authScreen');
  screen.classList.remove('hidden');

  if (setupRequired) {
    screen.innerHTML = `
      <div class="auth-card">
        <div class="auth-brand">
          <svg viewBox="0 0 32 32" width="38" height="38">
            <defs>
              <linearGradient id="klgAuth" x1="0" y1="0" x2="1" y2="1">
                <stop offset="0" stop-color="#6366f1"/>
                <stop offset="1" stop-color="#06b6d4"/>
              </linearGradient>
            </defs>
            <rect width="32" height="32" rx="8" fill="url(#klgAuth)"/>
            <circle cx="10.5" cy="10" r="2.8" fill="#fff"/>
            <circle cx="21.5" cy="10" r="2.8" fill="#fff"/>
            <circle cx="10.5" cy="22" r="2.8" fill="#fff"/>
            <circle cx="21.5" cy="22" r="2.8" fill="#fff"/>
            <path d="M10.5 12.8v6.4M21.5 12.8v6.4M12.8 11.8l6.4 8.4M19.2 11.8l-6.4 8.4" stroke="#fff" stroke-width="1.7" stroke-linecap="round"/>
          </svg>
          <div>
            <h2>Welcome to Kafkaloom</h2>
            <p class="muted">Create your initial Administrator account</p>
          </div>
        </div>
        <div class="info-banner" style="margin-bottom:14px">
          First-time setup: this account will have the <strong>Admin</strong> role and can create additional Operator or Viewer users.
        </div>
        <div id="authErr" class="error-banner hidden"></div>
        <form id="setupForm">
          <div class="form-group">
            <label class="form-label">Admin Username *</label>
            <input id="suUser" class="input mono" placeholder="admin" value="admin" required autocomplete="username" />
          </div>
          <div class="form-group">
            <label class="form-label">Display Name</label>
            <input id="suDisplay" class="input" placeholder="Cluster Administrator" />
          </div>
          <div class="form-group">
            <label class="form-label">Password (min 8 characters) *</label>
            <input id="suPass" type="password" class="input" placeholder="••••••••••••" required minlength="8" autocomplete="new-password" />
          </div>
          <div class="form-group">
            <label class="form-label">Confirm Password *</label>
            <input id="suPass2" type="password" class="input" placeholder="••••••••••••" required minlength="8" autocomplete="new-password" />
          </div>
          <button type="submit" id="suSubmit" class="btn" style="width:100%; padding:10px; margin-top:6px">
            Create Admin Account &amp; Sign In
          </button>
        </form>
      </div>
    `;

    const form = screen.querySelector('#setupForm');
    const errBox = screen.querySelector('#authErr');
    form.onsubmit = async (e) => {
      e.preventDefault();
      errBox.classList.add('hidden');
      const username = screen.querySelector('#suUser').value.trim();
      const display_name = screen.querySelector('#suDisplay').value.trim() || null;
      const password = screen.querySelector('#suPass').value;
      const pass2 = screen.querySelector('#suPass2').value;
      if (password !== pass2) {
        errBox.textContent = 'Passwords do not match.';
        errBox.classList.remove('hidden');
        return;
      }
      const btn = screen.querySelector('#suSubmit');
      btn.disabled = true;
      btn.textContent = 'Creating account...';
      try {
        const res = await apiFetch('/auth/setup', {
          method: 'POST',
          body: { username, display_name, password },
        });
        screen.classList.add('hidden');
        await onAuthenticated(res.user);
      } catch (err) {
        errBox.textContent = err.message;
        errBox.classList.remove('hidden');
        btn.disabled = false;
        btn.textContent = 'Create Admin Account & Sign In';
      }
    };
    return;
  }

  // Standard Sign-In screen
  screen.innerHTML = `
    <div class="auth-card">
      <div class="auth-brand">
        <svg viewBox="0 0 32 32" width="38" height="38">
          <defs>
            <linearGradient id="klgLogin" x1="0" y1="0" x2="1" y2="1">
              <stop offset="0" stop-color="#6366f1"/>
              <stop offset="1" stop-color="#06b6d4"/>
            </linearGradient>
          </defs>
          <rect width="32" height="32" rx="8" fill="url(#klgLogin)"/>
          <circle cx="10.5" cy="10" r="2.8" fill="#fff"/>
          <circle cx="21.5" cy="10" r="2.8" fill="#fff"/>
          <circle cx="10.5" cy="22" r="2.8" fill="#fff"/>
          <circle cx="21.5" cy="22" r="2.8" fill="#fff"/>
          <path d="M10.5 12.8v6.4M21.5 12.8v6.4M12.8 11.8l6.4 8.4M19.2 11.8l-6.4 8.4" stroke="#fff" stroke-width="1.7" stroke-linecap="round"/>
        </svg>
        <div>
          <h2>Sign in to Kafkaloom</h2>
          <p class="muted">Kafka Cluster Management Studio</p>
        </div>
      </div>
      <div id="authErr" class="error-banner hidden"></div>
      <form id="loginForm">
        <div class="form-group">
          <label class="form-label">Username</label>
          <input id="lgUser" class="input mono" placeholder="admin" required autocomplete="username" autofocus />
        </div>
        <div class="form-group">
          <label class="form-label">Password</label>
          <input id="lgPass" type="password" class="input" placeholder="••••••••" required autocomplete="current-password" />
        </div>
        <button type="submit" id="lgSubmit" class="btn" style="width:100%; padding:10px; margin-top:6px">
          Sign In
        </button>
      </form>
      ${oidc && oidc.enabled ? `
        <div style="display:flex; align-items:center; gap:10px; margin:14px 0">
          <div style="flex:1; height:1px; background:var(--border)"></div>
          <span class="muted" style="font-size:11.5px">OR</span>
          <div style="flex:1; height:1px; background:var(--border)"></div>
        </div>
        <a href="/api/auth/oidc/login" class="btn btn-secondary" style="width:100%; padding:10px; text-decoration:none">
          🔐 Sign in with ${esc(oidc.provider_name || 'SSO')}
        </a>
      ` : ''}
      <div class="muted" style="text-align:center; font-size:11.5px; margin-top:14px">
        Protected with PBKDF2-HMAC-SHA256 &amp; HttpOnly session cookies
      </div>
    </div>
  `;

  const form = screen.querySelector('#loginForm');
  const errBox = screen.querySelector('#authErr');
  form.onsubmit = async (e) => {
    e.preventDefault();
    errBox.classList.add('hidden');
    const username = screen.querySelector('#lgUser').value.trim();
    const password = screen.querySelector('#lgPass').value;
    const btn = screen.querySelector('#lgSubmit');
    btn.disabled = true;
    btn.textContent = 'Signing in...';
    try {
      const res = await apiFetch('/auth/login', {
        method: 'POST',
        body: { username, password },
      });
      screen.classList.add('hidden');
      await onAuthenticated(res.user);
    } catch (err) {
      errBox.textContent = err.message;
      errBox.classList.remove('hidden');
      btn.disabled = false;
      btn.textContent = 'Sign In';
    }
  };
}

export function hideAuthGate() {
  document.getElementById('authScreen')?.classList.add('hidden');
}

// ---------------------------------------------------------------------------
// Self-Service Change Password Modal
// ---------------------------------------------------------------------------

export function openChangePasswordModal({ openModal, closeModal, toast }) {
  openModal({
    title: 'Change Password',
    body: `
      <div class="form-group">
        <label class="form-label">Current Password *</label>
        <input id="cpOld" type="password" class="input" autocomplete="current-password" />
      </div>
      <div class="form-group">
        <label class="form-label">New Password (min 8 chars) *</label>
        <input id="cpNew" type="password" class="input" autocomplete="new-password" />
      </div>
      <div class="form-group">
        <label class="form-label">Confirm New Password *</label>
        <input id="cpNew2" type="password" class="input" autocomplete="new-password" />
      </div>
    `,
    footer: `
      <button class="btn btn-secondary" id="cpCancel">Cancel</button>
      <button class="btn" id="cpSave">Update Password</button>
    `,
    onMount: (dlg) => {
      dlg.querySelector('#cpCancel').onclick = closeModal;
      dlg.querySelector('#cpSave').onclick = async () => {
        const current_password = dlg.querySelector('#cpOld').value;
        const new_password = dlg.querySelector('#cpNew').value;
        const confirm_pw = dlg.querySelector('#cpNew2').value;
        if (!current_password || !new_password) return toast('All fields are required', 'warn');
        if (new_password.length < 8) return toast('New password must be at least 8 characters', 'warn');
        if (new_password !== confirm_pw) return toast('New passwords do not match', 'warn');
        try {
          await apiFetch('/auth/change-password', {
            method: 'POST',
            body: { current_password, new_password },
          });
          closeModal();
          toast('Password updated successfully (other sessions signed out)', 'ok');
        } catch (err) {
          toast(err.message, 'err');
        }
      };
    },
  });
}

// ---------------------------------------------------------------------------
// Admin Users & Role-Based Access Management View
// ---------------------------------------------------------------------------

export async function renderUsers(ctx) {
  const { container, currentUser, clusters, openModal, closeModal, toast } = ctx;
  const users = await apiFetch('/users');

  const roleBadge = (r) => {
    if (r === 'admin') return '<span class="pill pill-accent">ADMIN</span>';
    if (r === 'operator') return '<span class="pill pill-ok">OPERATOR</span>';
    return '<span class="pill pill-neutral">VIEWER</span>';
  };

  const clusterCheckboxes = (selected = []) => {
    if (!clusters || !clusters.length) return '<span class="muted">No clusters configured</span>';
    return clusters.map((c) => `
      <label class="checkbox-row" style="margin-right:12px">
        <input type="checkbox" class="u-cluster-chk" value="${esc(c.id)}" ${selected.includes(c.id) ? 'checked' : ''} />
        <span>${esc(c.name)}</span>
      </label>
    `).join('');
  };

  container.innerHTML = `
    <div class="toolbar">
      <div class="toolbar-group">
        <span class="muted">
          <strong>Admin</strong>: full access + users &amp; audit ·
          <strong>Operator</strong>: read/write Kafka ops ·
          <strong>Viewer</strong>: read-only
        </span>
      </div>
      <button id="btnAddUser" class="btn btn-sm">+ Create User</button>
    </div>

    <div class="card">
      <div class="card-header">
        <h3 class="card-title">Application Users (${users.length})</h3>
      </div>
      <div class="card-body no-pad table-wrap">
        <table>
          <thead>
            <tr>
              <th>Username</th>
              <th>Display Name</th>
              <th>Role</th>
              <th>Cluster Scope</th>
              <th>Status</th>
              <th>Last Login</th>
              <th></th>
            </tr>
          </thead>
          <tbody>
            ${users.map((u) => `
              <tr>
                <td class="mono">
                  <strong>${esc(u.username)}</strong>
                  ${u.auth_source === 'oidc' ? '<span class="pill pill-accent" style="margin-left:5px;font-size:10px">SSO</span>' : ''}
                  ${currentUser && currentUser.id === u.id ? '<span class="pill pill-neutral" style="margin-left:5px">you</span>' : ''}
                </td>
                <td>${esc(u.display_name)}</td>
                <td>${roleBadge(u.role)}</td>
                <td class="mono" style="font-size:11.5px">${u.role === 'admin' || !(u.allowed_clusters || []).length ? '<span class="muted">All clusters</span>' : esc(u.allowed_clusters.join(', '))}</td>
                <td>${u.enabled ? '<span class="pill pill-ok">Active</span>' : '<span class="pill pill-err">Disabled</span>'}</td>
                <td class="mono muted" style="font-size:11.5px">${u.last_login_at ? esc(formatTime(u.last_login_at)) : 'Never'}</td>
                <td style="text-align:right">
                  <button class="btn btn-secondary btn-xs btn-edit-u" data-id="${esc(u.id)}">Edit</button>
                  ${(!currentUser || currentUser.id !== u.id) ? `<button class="btn btn-danger btn-xs btn-del-u" data-id="${esc(u.id)}" data-name="${esc(u.username)}">Delete</button>` : ''}
                </td>
              </tr>
            `).join('')}
          </tbody>
        </table>
      </div>
    </div>
  `;

  container.querySelector('#btnAddUser').onclick = () => {
    openModal({
      title: 'Create Kafkaloom User',
      body: `
        <div class="form-grid">
          <div class="form-group">
            <label class="form-label">Username *</label>
            <input id="cuUser" class="input mono" placeholder="jdoe" />
          </div>
          <div class="form-group">
            <label class="form-label">Display Name</label>
            <input id="cuDisplay" class="input" placeholder="Jane Doe" />
          </div>
          <div class="form-group">
            <label class="form-label">Role</label>
            <select id="cuRole" class="select">
              <option value="viewer">Viewer (Read-Only)</option>
              <option value="operator" selected>Operator (Read &amp; Write Kafka Ops)</option>
              <option value="admin">Admin (Full Control + Users &amp; Connections)</option>
            </select>
          </div>
          <div class="form-group">
            <label class="form-label">Initial Password (min 8 chars) *</label>
            <input id="cuPass" type="password" class="input" placeholder="••••••••" />
          </div>
          <div class="form-group full">
            <label class="form-label">Allowed Clusters (leave all unchecked for ALL clusters)</label>
            <div style="display:flex; flex-wrap:wrap; gap:8px; padding-top:4px">${clusterCheckboxes([])}</div>
          </div>
        </div>
      `,
      footer: `<button class="btn btn-secondary" id="cuCancel">Cancel</button><button class="btn" id="cuSave">Create User</button>`,
      onMount: (dlg) => {
        dlg.querySelector('#cuCancel').onclick = closeModal;
        dlg.querySelector('#cuSave').onclick = async () => {
          const username = dlg.querySelector('#cuUser').value.trim();
          const display_name = dlg.querySelector('#cuDisplay').value.trim() || null;
          const role = dlg.querySelector('#cuRole').value;
          const password = dlg.querySelector('#cuPass').value;
          const allowed_clusters = [...dlg.querySelectorAll('.u-cluster-chk:checked')].map((el) => el.value);
          if (!username || !password) return toast('Username and password are required', 'warn');
          try {
            await apiFetch('/users', { method: 'POST', body: { username, display_name, role, password, allowed_clusters } });
            closeModal();
            toast(`Created user "${username}" (${role})`, 'ok');
            renderUsers(ctx);
          } catch (err) {
            toast(err.message, 'err');
          }
        };
      },
    });
  };

  container.querySelectorAll('.btn-edit-u').forEach((btn) => {
    btn.onclick = () => {
      const u = users.find((x) => x.id === btn.dataset.id);
      if (!u) return;
      openModal({
        title: `Edit User: ${u.username}`,
        body: `
          <div class="form-grid">
            <div class="form-group">
              <label class="form-label">Display Name</label>
              <input id="euDisplay" class="input" value="${esc(u.display_name)}" />
            </div>
            <div class="form-group">
              <label class="form-label">Role</label>
              <select id="euRole" class="select">
                <option value="viewer" ${u.role === 'viewer' ? 'selected' : ''}>Viewer (Read-Only)</option>
                <option value="operator" ${u.role === 'operator' ? 'selected' : ''}>Operator (Read/Write)</option>
                <option value="admin" ${u.role === 'admin' ? 'selected' : ''}>Admin (Full Control)</option>
              </select>
            </div>
            <div class="form-group full">
              <label class="form-label">Allowed Clusters (unchecked = all clusters; Admins always have all)</label>
              <div style="display:flex; flex-wrap:wrap; gap:8px; padding-top:4px">${clusterCheckboxes(u.allowed_clusters || [])}</div>
            </div>
            <div class="form-group full">
              <label class="form-label">Reset Password (optional — leave blank to keep existing)</label>
              <input id="euPass" type="password" class="input" placeholder="New password (min 8 chars)" />
            </div>
            <div class="form-group full">
              <label class="checkbox-row">
                <input type="checkbox" id="euEnabled" ${u.enabled ? 'checked' : ''} /> Account Enabled (unchecking immediately revokes active sessions)
              </label>
            </div>
          </div>
        `,
        footer: `<button class="btn btn-secondary" id="euCancel">Cancel</button><button class="btn" id="euSave">Save Changes</button>`,
        onMount: (dlg) => {
          dlg.querySelector('#euCancel').onclick = closeModal;
          dlg.querySelector('#euSave').onclick = async () => {
            const allowed_clusters = [...dlg.querySelectorAll('.u-cluster-chk:checked')].map((el) => el.value);
            const body = {
              display_name: dlg.querySelector('#euDisplay').value.trim(),
              role: dlg.querySelector('#euRole').value,
              enabled: dlg.querySelector('#euEnabled').checked,
              password: dlg.querySelector('#euPass').value || null,
              allowed_clusters,
            };
            try {
              await apiFetch(`/users/${encodeURIComponent(u.id)}`, { method: 'PUT', body });
              closeModal();
              toast(`Updated user "${u.username}"`, 'ok');
              renderUsers(ctx);
            } catch (err) {
              toast(err.message, 'err');
            }
          };
        },
      });
    };
  });

  container.querySelectorAll('.btn-del-u').forEach((btn) => {
    btn.onclick = async () => {
      if (!confirm(`Permanently delete user "${btn.dataset.name}"?`)) return;
      try {
        await apiFetch(`/users/${encodeURIComponent(btn.dataset.id)}`, { method: 'DELETE' });
        toast(`Deleted user "${btn.dataset.name}"`, 'ok');
        renderUsers(ctx);
      } catch (err) {
        toast(err.message, 'err');
      }
    };
  });
}

// ---------------------------------------------------------------------------
// Admin Security & Operations Audit Log View
// ---------------------------------------------------------------------------

export async function renderAudit(ctx) {
  const { container, toast } = ctx;
  let events = [];

  container.innerHTML = `
    <div class="toolbar">
      <div class="toolbar-group">
        <input id="auUser" class="input input-sm" style="width:160px" placeholder="Filter user..." />
        <input id="auAction" class="input input-sm" style="width:180px" placeholder="Filter action/path..." />
        <select id="auOutcome" class="select select-sm">
          <option value="">All Outcomes</option>
          <option value="success">Success</option>
          <option value="denied">Denied (401/403)</option>
          <option value="error">Error</option>
        </select>
        <button id="btnAuFilter" class="btn btn-sm">Filter</button>
      </div>
      <div class="toolbar-group">
        <button id="btnAuExport" class="btn btn-secondary btn-sm">↓ Export JSON</button>
        <button id="btnAuClear" class="btn btn-danger btn-sm">Clear Log</button>
      </div>
    </div>
    <div class="card">
      <div class="card-header"><h3 class="card-title" id="auCount">Audit Events</h3></div>
      <div class="card-body no-pad table-wrap">
        <table>
          <thead>
            <tr>
              <th>Timestamp (UTC)</th>
              <th>User</th>
              <th>Role</th>
              <th>Action</th>
              <th>Cluster</th>
              <th>Request</th>
              <th>Outcome</th>
            </tr>
          </thead>
          <tbody id="auRows"></tbody>
        </table>
      </div>
    </div>
  `;

  async function loadAudit() {
    const params = new URLSearchParams({ limit: '250' });
    const u = container.querySelector('#auUser').value.trim();
    const a = container.querySelector('#auAction').value.trim();
    const o = container.querySelector('#auOutcome').value;
    if (u) params.set('username', u);
    if (a) params.set('action', a);
    if (o) params.set('outcome', o);

    events = await apiFetch(`/audit?${params}`);
    container.querySelector('#auCount').textContent = `Audit Events (${events.length})`;
    container.querySelector('#auRows').innerHTML = events.map((e) => {
      const cls = e.outcome === 'success' ? 'pill-ok' : e.outcome === 'denied' ? 'pill-err' : 'pill-warn';
      return `
        <tr>
          <td class="mono muted" style="font-size:11.5px">${esc(formatTime(e.timestamp))}</td>
          <td class="mono"><strong>${esc(e.username)}</strong></td>
          <td><span class="pill pill-neutral">${esc(e.role)}</span></td>
          <td class="mono">${esc(e.action)}</td>
          <td class="mono muted">${e.cluster_id ? esc(e.cluster_id) : '—'}</td>
          <td class="mono muted" style="font-size:11.5px; max-width:260px; overflow:hidden; text-overflow:ellipsis; white-space:nowrap">${esc(e.method)} ${esc(e.path)}</td>
          <td><span class="pill ${cls}">${esc(e.outcome)} (${e.status_code})</span></td>
        </tr>
      `;
    }).join('') || '<tr><td colspan="7" class="muted" style="text-align:center;padding:26px">No audit events recorded yet</td></tr>';
  }

  container.querySelector('#btnAuFilter').onclick = loadAudit;
  container.querySelector('#btnAuExport').onclick = () => {
    downloadFile('kafkaloom-audit-log.json', JSON.stringify(events, null, 2));
    toast(`Exported ${events.length} audit event(s)`, 'ok');
  };
  container.querySelector('#btnAuClear').onclick = async () => {
    if (!confirm('Permanently clear the audit log?')) return;
    try {
      await apiFetch('/audit', { method: 'DELETE' });
      toast('Audit log cleared', 'ok');
      loadAudit();
    } catch (err) {
      toast(err.message, 'err');
    }
  };

  await loadAudit();
}
