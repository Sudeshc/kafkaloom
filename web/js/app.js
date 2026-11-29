// Copyright (c) 2026 Sudesh
// SPDX-License-Identifier: MIT

import { apiFetch, esc, providerLabel, setUnauthorizedHandler } from './api.js';
import { renderOverview, renderBrokers, renderClusters, openClusterWizard } from './views-cluster.js';
import { renderTopics } from './views-topics.js';
import { renderGroups, renderSecurity, renderSchemas, renderConnect } from './views-ops.js';
import {
  renderAuthGate,
  hideAuthGate,
  openChangePasswordModal,
  renderUsers,
  renderAudit,
} from './views-auth.js';

const state = {
  clusters: [],
  presets: [],
  activeClusterId: localStorage.getItem('kafkaloom.cluster') || null,
  activeView: 'overview',
  selectedTopic: null,
  selectedGroup: null,
  globalReadOnly: false,
  authEnabled: false,
  oidcInfo: { enabled: false, provider_name: '' },
  currentUser: null,
  cleanupFns: [],
};

const VIEW_META = {
  overview: ['Cluster Overview', 'Real-time cluster health, broker distribution & topology'],
  brokers: ['Brokers & Maintenance', 'Broker configs, log directories, partition reassignments & leader election'],
  topics: ['Topics & Messages', 'Topic lifecycle, message browser, clear/purge, live tail & producer'],
  groups: ['Consumer Groups', 'Lag tracking, member assignments & offset reset'],
  security: ['ACLs & Quotas', 'Access Control Lists & client throughput quotas'],
  schemas: ['Schema Registry', 'Avro, Protobuf & JSON Schema management, diff & compatibility'],
  connect: ['Kafka Connect', 'Distributed connectors, task lifecycle & error diagnostics'],
  clusters: ['Cluster Connections', 'Apache Kafka, Confluent, AWS MSK, Redpanda, Aiven, Event Hubs & more'],
  users: ['Users & Access (RBAC)', 'Manage Kafkaloom accounts, roles (Admin / Operator / Viewer) & cluster scope'],
  audit: ['Audit Log', 'Security & operational trail of logins, mutations, and denied access attempts'],
};

const contentEl = document.getElementById('content');
const clusterSelect = document.getElementById('clusterSelect');
const clusterMetaBadge = document.getElementById('clusterMetaBadge');
const viewTitleEl = document.getElementById('viewTitle');
const viewSubtitleEl = document.getElementById('viewSubtitle');
const providerPill = document.getElementById('providerPill');
const readOnlyPill = document.getElementById('readOnlyPill');
const userControls = document.getElementById('userControls');
const userChip = document.getElementById('userChip');
const navUsers = document.getElementById('navUsers');
const navAudit = document.getElementById('navAudit');
const btnQuickAddCluster = document.getElementById('btnQuickAddCluster');
const modalBackdrop = document.getElementById('modalBackdrop');
const modalDialog = document.getElementById('modalDialog');
const modalTitle = document.getElementById('modalTitle');
const modalBody = document.getElementById('modalBody');
const modalFooter = document.getElementById('modalFooter');

function toast(message, kind = 'info') {
  const box = document.getElementById('toastContainer');
  const el = document.createElement('div');
  el.className = `toast ${kind}`;
  el.textContent = message;
  box.appendChild(el);
  setTimeout(() => {
    el.style.opacity = '0';
    el.style.transition = 'opacity 0.25s';
    setTimeout(() => el.remove(), 260);
  }, 4200);
}

function openModal({ title, body, footer = '', wide = false, onMount }) {
  modalTitle.textContent = title;
  modalBody.innerHTML = body;
  modalFooter.innerHTML = footer;
  modalDialog.classList.toggle('wide', !!wide);
  modalBackdrop.classList.remove('hidden');
  if (onMount) onMount(modalDialog);
}

function closeModal() {
  modalBackdrop.classList.add('hidden');
  modalBody.innerHTML = '';
  modalFooter.innerHTML = '';
}

function runCleanups() {
  while (state.cleanupFns.length) {
    try { state.cleanupFns.pop()(); } catch {}
  }
}

function activeProfile() {
  return state.clusters.find((c) => c.id === state.activeClusterId) || state.clusters[0] || null;
}

function isAdminUser() {
  return !state.authEnabled || state.currentUser?.role === 'admin';
}

function isViewerUser() {
  return state.authEnabled && state.currentUser?.role === 'viewer';
}

function syncUserUi() {
  const admin = isAdminUser();
  navUsers.classList.toggle('hidden', !(state.authEnabled && admin));
  navAudit.classList.toggle('hidden', !admin);
  btnQuickAddCluster.classList.toggle('hidden', !admin);

  if (state.authEnabled && state.currentUser) {
    userControls.classList.remove('hidden');
    const r = (state.currentUser.role || 'viewer').toUpperCase();
    userChip.innerHTML = `<span>${esc(state.currentUser.username)}</span> <span class="pill ${r === 'ADMIN' ? 'pill-accent' : r === 'OPERATOR' ? 'pill-ok' : 'pill-neutral'}" style="font-size:10px;padding:1px 6px">${r}</span>`;
  } else {
    userControls.classList.add('hidden');
  }
}

function syncHeader() {
  syncUserUi();
  const prof = activeProfile();
  const [title, sub] = VIEW_META[state.activeView] || ['Kafkaloom', ''];
  viewTitleEl.textContent = title;
  viewSubtitleEl.textContent = sub;

  document.querySelectorAll('#mainNav .nav-item').forEach((btn) => {
    btn.classList.toggle('active', btn.dataset.view === state.activeView);
  });

  if (prof) {
    providerPill.textContent = providerLabel(prof.provider);
    providerPill.classList.remove('hidden');
    const ro = state.globalReadOnly || prof.read_only || isViewerUser();
    readOnlyPill.classList.toggle('hidden', !ro);
    clusterMetaBadge.innerHTML = `
      <span class="status-dot" style="background:${esc(prof.color || '#10b981')}"></span>
      <span class="mono">${esc((prof.bootstrap_servers || [])[0] || prof.provider)}</span>
    `;
  } else {
    providerPill.classList.add('hidden');
    clusterMetaBadge.textContent = 'No cluster selected';
  }
}

function buildContext() {
  const prof = activeProfile();
  return {
    container: contentEl,
    clusterId: prof?.id,
    profile: prof,
    clusters: state.clusters,
    presets: state.presets,
    selectedTopic: state.selectedTopic,
    selectedGroup: state.selectedGroup,
    currentUser: state.currentUser,
    isAdmin: isAdminUser(),
    readOnly: state.globalReadOnly || !!prof?.read_only || isViewerUser(),
    toast,
    openModal,
    closeModal,
    registerCleanup: (fn) => state.cleanupFns.push(fn),
    navigate: (view) => {
      state.activeView = view;
      state.selectedTopic = null;
      state.selectedGroup = null;
      renderCurrentView();
    },
    openTopic: (topicName) => {
      state.activeView = 'topics';
      state.selectedTopic = topicName;
      renderCurrentView();
    },
    openGroup: (groupId) => {
      state.activeView = 'groups';
      state.selectedGroup = groupId;
      renderCurrentView();
    },
    selectCluster: (id, view) => {
      state.activeClusterId = id;
      localStorage.setItem('kafkaloom.cluster', id);
      clusterSelect.value = id;
      state.selectedTopic = null;
      state.selectedGroup = null;
      if (view) state.activeView = view;
      renderCurrentView();
    },
    reloadClusters: async () => {
      await loadClusters();
      renderCurrentView();
    },
  };
}

async function renderCurrentView() {
  runCleanups();
  syncHeader();
  const ctx = buildContext();

  if (state.activeView !== 'clusters' && state.activeView !== 'users' && state.activeView !== 'audit' && !ctx.clusterId) {
    contentEl.innerHTML = `
      <div class="empty-box">
        <strong>No Kafka Clusters Configured</strong>
        <p class="muted">Click "+ Add Cluster" to connect to Apache Kafka, Confluent Cloud, AWS MSK, Redpanda, Aiven, Event Hubs, or the Demo Sandbox.</p>
        ${ctx.isAdmin ? '<button class="btn" id="btnEmptyAdd">+ Add Cluster Connection</button>' : ''}
      </div>
    `;
    const btn = contentEl.querySelector('#btnEmptyAdd');
    if (btn) btn.onclick = () => openClusterWizard(ctx, null);
    return;
  }

  contentEl.innerHTML = '<div class="loading-box"><div class="spinner"></div><span>Loading...</span></div>';
  try {
    switch (state.activeView) {
      case 'overview': await renderOverview(ctx); break;
      case 'brokers': await renderBrokers(ctx); break;
      case 'topics': await renderTopics(ctx); break;
      case 'groups': await renderGroups(ctx); break;
      case 'security': await renderSecurity(ctx); break;
      case 'schemas': await renderSchemas(ctx); break;
      case 'connect': await renderConnect(ctx); break;
      case 'clusters': await renderClusters(ctx); break;
      case 'users': await renderUsers(ctx); break;
      case 'audit': await renderAudit(ctx); break;
    }
  } catch (err) {
    contentEl.innerHTML = `
      <div class="error-banner">
        <strong>Unable to load view</strong>
        <div class="mono" style="margin-top:6px; font-size:12px">${esc(err.message)}</div>
        <div style="margin-top:12px; display:flex; gap:8px">
          <button class="btn btn-sm" id="btnErrRetry">↻ Retry</button>
          ${ctx.isAdmin && ctx.profile ? '<button class="btn btn-secondary btn-sm" id="btnErrEdit">⚙ Edit Connection</button>' : ''}
        </div>
      </div>
    `;
    contentEl.querySelector('#btnErrRetry').onclick = () => renderCurrentView();
    const editBtn = contentEl.querySelector('#btnErrEdit');
    if (editBtn) editBtn.onclick = () => openClusterWizard(ctx, ctx.profile);
  }
}

async function loadClusters() {
  state.clusters = await apiFetch('/clusters');
  clusterSelect.innerHTML = state.clusters
    .map((c) => `<option value="${esc(c.id)}">${esc(c.name)}</option>`)
    .join('');
  if (!state.activeClusterId || !state.clusters.some((c) => c.id === state.activeClusterId)) {
    state.activeClusterId = state.clusters[0]?.id || null;
  }
  if (state.activeClusterId) {
    clusterSelect.value = state.activeClusterId;
  }
}

async function bootAuthenticatedApp() {
  hideAuthGate();
  syncUserUi();
  const [health, presets] = await Promise.all([apiFetch('/health'), apiFetch('/providers')]);
  state.globalReadOnly = !!health.read_only;
  state.presets = presets;
  document.getElementById('appVersion').textContent = `v${health.version}`;
  await loadClusters();
  await renderCurrentView();
}

function showLoginScreen(setupRequired = false) {
  runCleanups();
  closeModal();
  renderAuthGate({
    setupRequired,
    oidc: state.oidcInfo,
    onAuthenticated: async (user) => {
      state.currentUser = user;
      state.activeView = 'overview';
      toast(`Signed in as ${user.username} (${user.role})`, 'ok');
      await bootAuthenticatedApp();
    },
  });
}

async function init() {
  // Theme restore
  const savedTheme = localStorage.getItem('kafkaloom.theme') || 'dark';
  document.documentElement.dataset.theme = savedTheme;

  document.getElementById('btnTheme').onclick = () => {
    const next = document.documentElement.dataset.theme === 'dark' ? 'light' : 'dark';
    document.documentElement.dataset.theme = next;
    localStorage.setItem('kafkaloom.theme', next);
  };

  document.getElementById('btnRefresh').onclick = () => renderCurrentView();
  document.getElementById('modalClose').onclick = closeModal;
  modalBackdrop.onclick = (e) => { if (e.target === modalBackdrop) closeModal(); };

  btnQuickAddCluster.onclick = () => openClusterWizard(buildContext(), null);

  document.getElementById('btnChangePass').onclick = () => {
    openChangePasswordModal({ openModal, closeModal, toast });
  };

  document.getElementById('btnLogout').onclick = async () => {
    try {
      await apiFetch('/auth/logout', { method: 'POST' });
    } catch {}
    state.currentUser = null;
    toast('Signed out', 'info');
    showLoginScreen(false);
  };

  clusterSelect.onchange = (e) => {
    state.activeClusterId = e.target.value;
    localStorage.setItem('kafkaloom.cluster', state.activeClusterId);
    state.selectedTopic = null;
    state.selectedGroup = null;
    renderCurrentView();
  };

  document.querySelectorAll('#mainNav .nav-item').forEach((btn) => {
    btn.onclick = () => {
      state.activeView = btn.dataset.view;
      state.selectedTopic = null;
      state.selectedGroup = null;
      renderCurrentView();
    };
  });

  // Keyboard shortcuts
  document.addEventListener('keydown', (e) => {
    if (e.key === 'Escape' && !modalBackdrop.classList.contains('hidden')) {
      closeModal();
    }
    if (e.key === 'r' && !['INPUT', 'TEXTAREA', 'SELECT'].includes(document.activeElement.tagName) && !e.ctrlKey && !e.metaKey) {
      renderCurrentView();
    }
  });

  // Redirect back to Login if session expires mid-use
  setUnauthorizedHandler(() => {
    if (state.authEnabled) {
      state.currentUser = null;
      showLoginScreen(false);
    }
  });

  try {
    const authStatus = await apiFetch('/auth/status');
    state.authEnabled = !!authStatus.auth_enabled;
    state.currentUser = authStatus.user || null;
    state.oidcInfo = authStatus.oidc || { enabled: false, provider_name: '' };

    if (state.authEnabled && !authStatus.authenticated) {
      showLoginScreen(!!authStatus.setup_required);
    } else {
      await bootAuthenticatedApp();
    }
  } catch (err) {
    contentEl.innerHTML = `<div class="error-banner">Failed to initialize Kafkaloom API: ${esc(err.message)}</div>`;
  }
}

init();
