// Copyright (c) 2026 Sudesh
// SPDX-License-Identifier: MIT

let unauthorizedHandler = null;
export function setUnauthorizedHandler(fn) {
  unauthorizedHandler = fn;
}

export async function apiFetch(path, options = {}) {
  const opts = {
    credentials: 'same-origin',
    headers: { 'Content-Type': 'application/json', ...(options.headers || {}) },
    ...options,
  };
  if (opts.body && typeof opts.body !== 'string') {
    opts.body = JSON.stringify(opts.body);
  }
  const resp = await fetch(`/api${path}`, opts);
  const text = await resp.text();
  let data = null;
  try {
    data = text ? JSON.parse(text) : null;
  } catch {
    data = text;
  }
  if (!resp.ok) {
    if (resp.status === 401 && unauthorizedHandler && !path.startsWith('/auth/')) {
      unauthorizedHandler();
    }
    const msg = (data && data.error) ? data.error : `HTTP ${resp.status}: ${text || resp.statusText}`;
    throw new Error(msg);
  }
  return data;
}

export function wsUrl(path) {
  const proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
  return `${proto}//${location.host}/api${path}`;
}

export function esc(str) {
  if (str === null || str === undefined) return '';
  return String(str)
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');
}

export function formatBytes(bytes) {
  if (bytes === null || bytes === undefined || isNaN(bytes)) return '—';
  const units = ['B', 'KB', 'MB', 'GB', 'TB'];
  let v = Number(bytes);
  let i = 0;
  while (v >= 1024 && i < units.length - 1) {
    v /= 1024;
    i++;
  }
  return `${v.toFixed(i === 0 ? 0 : 1)} ${units[i]}`;
}

export function formatNum(n) {
  if (n === null || n === undefined) return '—';
  return Number(n).toLocaleString();
}

export function formatMs(ms) {
  if (!ms || ms < 0) return '∞';
  const n = Number(ms);
  if (isNaN(n)) return String(ms);
  if (n < 0) return 'Infinite';
  if (n % 86400000 === 0) return `${n / 86400000}d`;
  if (n % 3600000 === 0) return `${n / 3600000}h`;
  if (n % 60000 === 0) return `${n / 60000}m`;
  return `${n}ms`;
}

export function formatTime(ts) {
  if (!ts) return '—';
  const d = new Date(Number(ts));
  if (isNaN(d.getTime())) return String(ts);
  return d.toISOString().replace('T', ' ').replace('Z', '');
}

export function highlightJson(raw) {
  if (raw === null || raw === undefined) return '<span class="json-null">null</span>';
  let text = typeof raw === 'string' ? raw : JSON.stringify(raw, null, 2);
  try {
    text = JSON.stringify(JSON.parse(text), null, 2);
  } catch {
    return esc(text);
  }
  const safe = esc(text);
  return safe.replace(
    /("(\\u[a-zA-Z0-9]{4}|\\[^u]|[^\\"])*"(\s*:)?|\b(true|false|null)\b|-?\d+(?:\.\d*)?(?:[eE][+-]?\d+)?)/g,
    (match) => {
      if (match.startsWith('"')) {
        if (match.endsWith(':')) return `<span class="json-key">${match}</span>`;
        return `<span class="json-str">${match}</span>`;
      }
      if (match === 'true' || match === 'false') return `<span class="json-bool">${match}</span>`;
      if (match === 'null') return `<span class="json-null">${match}</span>`;
      return `<span class="json-num">${match}</span>`;
    }
  );
}

export function toHexDump(base64Str) {
  if (!base64Str) return '(empty)';
  try {
    const bin = atob(base64Str);
    const lines = [];
    for (let i = 0; i < bin.length; i += 16) {
      const hexParts = [];
      let ascii = '';
      for (let j = 0; j < 16; j++) {
        if (i + j < bin.length) {
          const code = bin.charCodeAt(i + j);
          hexParts.push(code.toString(16).padStart(2, '0'));
          ascii += code >= 32 && code <= 126 ? bin[i + j] : '.';
        } else {
          hexParts.push('  ');
        }
      }
      lines.push(`${i.toString(16).padStart(6, '0')}  ${hexParts.join(' ')}  |${ascii}|`);
    }
    return lines.join('\n');
  } catch {
    return '(invalid binary)';
  }
}

export function computeLineDiff(oldStr, newStr) {
  const a = (oldStr || '').split('\n');
  const b = (newStr || '').split('\n');
  const m = a.length, n = b.length;
  const dp = Array.from({ length: m + 1 }, () => new Array(n + 1).fill(0));
  for (let i = m - 1; i >= 0; i--) {
    for (let j = n - 1; j >= 0; j--) {
      dp[i][j] = a[i] === b[j] ? dp[i + 1][j + 1] + 1 : Math.max(dp[i + 1][j], dp[i][j + 1]);
    }
  }
  const out = [];
  let i = 0, j = 0;
  while (i < m && j < n) {
    if (a[i] === b[j]) {
      out.push({ type: 'same', text: a[i] });
      i++; j++;
    } else if (dp[i + 1][j] >= dp[i][j + 1]) {
      out.push({ type: 'del', text: a[i] });
      i++;
    } else {
      out.push({ type: 'add', text: b[j] });
      j++;
    }
  }
  while (i < m) out.push({ type: 'del', text: a[i++] });
  while (j < n) out.push({ type: 'add', text: b[j++] });
  return out;
}

export function downloadFile(filename, content, mime = 'application/json') {
  const blob = new Blob([content], { type: mime });
  const a = document.createElement('a');
  a.href = URL.createObjectURL(blob);
  a.download = filename;
  a.click();
  setTimeout(() => URL.revokeObjectURL(a.href), 1000);
}

export function providerLabel(kind) {
  const map = {
    apache_kafka: 'Apache Kafka',
    confluent_cloud: 'Confluent Cloud',
    confluent_platform: 'Confluent Platform',
    aws_msk: 'AWS MSK',
    redpanda: 'Redpanda',
    aiven: 'Aiven for Kafka',
    azure_event_hubs: 'Azure Event Hubs',
    upstash: 'Upstash Kafka',
    strimzi: 'Strimzi K8s',
    demo: 'Demo Sandbox',
    custom: 'Custom Kafka',
  };
  return map[kind] || kind;
}
