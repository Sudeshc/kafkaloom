// Copyright (c) 2026 Sudesh
// SPDX-License-Identifier: MIT

import { apiFetch, esc, formatTime } from './api.js';

// ---------------------------------------------------------------------------
// Full-Screen Login & First-Run Admin Setup Gate
// ---------------------------------------------------------------------------

export function renderAuthGate({ setupRequired, onAuthenticated }) {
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
  const { container, currentUser, openModal, closeModal, toast } = ctx;
  const users = await apiFetch('/users');

  const roleBadge = (r) => {
    if (r === 'admin') return '<span class="pill pill-accent">ADMIN</span>';
    if (r === 'operator') return '<span class="pill pill-ok">OPERATOR</span>';
    return '<span class="pill pill-neutral">VIEWER</span>';
  };

  container.innerHTML = `
    <div class="toolbar">
      <div class="toolbar-group">
        <span class="muted">
          <strong>Admin</strong>: full access + users &amp; connections ·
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
              <th>Status</th>
              <th>Created</th>
              <th>Last Login</th>
              <th></th>
            </tr>
          </thead>
          <tbody>
            ${users.map((u) => `
              <tr>
                <td class="mono">
                  <strong>${esc(u.username)}</strong>
                  ${currentUser && currentUser.id === u.id ? '<span class="pill pill-neutral" style="margin-left:6px">you</span>' : ''}
                </td>
                <td>${esc(u.display_name)}</td>
                <td>${roleBadge(u.role)}</td>
                <td>${u.enabled ? '<span class="pill pill-ok">Active</span>' : '<span class="pill pill-err">Disabled</span>'}</td>
                <td class="mono muted" style="font-size:11.5px">${esc(formatTime(u.created_at))}</td>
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
          if (!username || !password) return toast('Username and password are required', 'warn');
          try {
            await apiFetch('/users', { method: 'POST', body: { username, display_name, role, password } });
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
            const body = {
              display_name: dlg.querySelector('#euDisplay').value.trim(),
              role: dlg.querySelector('#euRole').value,
              enabled: dlg.querySelector('#euEnabled').checked,
              password: dlg.querySelector('#euPass').value || null,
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
