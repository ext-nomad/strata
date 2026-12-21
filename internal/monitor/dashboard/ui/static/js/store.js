import { signal, batch } from '@preact/signals';
import {
  syncServerClock,
  pushGlobalSample,
  pushStreamSample,
  deleteStreamTimeline,
  setPlayoutVisible,
} from './playout.js';

const apiBase = (window.STRATA_API_BASE || '').replace(/\/$/, '');
const MAX_SPEED_POINTS = 150;
const SHIELD_WINDOW_MS = 10 * 60 * 1000;

export function wsURL(path) {
  return apiBase
    ? apiBase.replace(/^http/, 'ws') + path
    : `${location.protocol === 'https:' ? 'wss:' : 'ws:'}//${location.host}${path}`;
}

export const pageVisible = signal(typeof document === 'undefined' ? true : !document.hidden);
if (typeof document !== 'undefined') {
  document.addEventListener('visibilitychange', () => {
    const vis = !document.hidden;
    pageVisible.value = vis;
    setPlayoutVisible(vis);
  });
}

export const view = signal(
  window.location.hash === '#settings' || window.location.pathname === '/control'
    ? 'settings'
    : 'dashboard'
);

const savedTheme = (() => {
  try {
    const t = localStorage.getItem('strata_theme');
    return t === 'light' || t === 'dark' ? t : 'dark';
  } catch (_) {
    return 'dark';
  }
})();

export const theme = signal(savedTheme);

export function applyTheme(mode) {
  const next = mode === 'light' ? 'light' : 'dark';
  if (typeof window.ui === 'function') {
    window.ui('mode', next);
  } else {
    document.body.classList.remove('light', 'dark');
    document.body.classList.add(next);
  }
  theme.value = next;
  try { localStorage.setItem('strata_theme', next); } catch (_) {}
}

export function toggleTheme() {
  applyTheme(theme.value === 'dark' ? 'light' : 'dark');
}

delete document.body.dataset.accent;
applyTheme(savedTheme);

const savedAdvanced = (() => {
  try { return localStorage.getItem('strata_advanced') === '1'; } catch (_) { return false; }
})();
export const showAdvanced = signal(savedAdvanced);
export function setShowAdvanced(v) {
  const next = !!v;
  showAdvanced.value = next;
  try { localStorage.setItem('strata_advanced', next ? '1' : '0'); } catch (_) {}
}

export const settingsCache = signal(null);

export const wsState = signal('connecting'); // 'connecting' | 'connected' | 'disconnected'
export const health = signal({});
export const usmaBudgets = signal({ fuse: 384, swarm: 128 });
export const torrents = signal([]);
export const activeStreamKeys = signal([]);
export const speedHistory = signal([]);
export const shieldEvents = signal([]);
export const scheduler = signal({});
export const logFile = signal('strata');
export const appVersion = signal('');
export const updateInfo = signal(null);
export const toast = signal(null);

const streamOrderMap = new Map();
let streamOrderSeq = 0;

const streamSignals = new Map(); // key (lowercase hash/title) -> signal(torrentObj)
const streamCleanupTimers = new Map();

export function getStreamSignal(key) {
  let sig = streamSignals.get(key);
  if (!sig) {
    sig = signal(null);
    streamSignals.set(key, sig);
  }
  return sig;
}

export function sortActiveStreams(list) {
  const active = (list || []).filter((t) => t.status !== 'idle');
  const present = new Set();
  // Deterministic hash order for torrents arriving in the same initial snapshot
  const newcomers = [];
  for (const t of active) {
    const key = (t.hash || t.title || '').toLowerCase();
    present.add(key);
    if (!streamOrderMap.has(key)) newcomers.push(key);
  }
  newcomers.sort();
  for (const key of newcomers) {
    streamOrderMap.set(key, ++streamOrderSeq);
  }
  for (const key of streamOrderMap.keys()) {
    if (!present.has(key)) streamOrderMap.delete(key);
  }
  return active.slice().sort((a, b) => {
    const ka = (a.hash || a.title || '').toLowerCase();
    const kb = (b.hash || b.title || '').toLowerCase();
    return (streamOrderMap.get(ka) ?? 0) - (streamOrderMap.get(kb) ?? 0);
  });
}

function syncUsmaBudgets(h) {
  if (!h) return;
  const fuse = h.fuse_budget_mb || h.usma_fuse_budget_mb || 384;
  const swarm = h.swarm_budget_mb || h.usma_swarm_budget_mb || 128;
  const cur = usmaBudgets.peek();
  if (cur.fuse !== fuse || cur.swarm !== swarm) {
    usmaBudgets.value = { fuse, swarm };
  }
}

function syncStreamSignals(list) {
  const ordered = sortActiveStreams(list);
  const nextKeys = [];
  const nextSet = new Set();

  for (let i = 0; i < ordered.length; i++) {
    const t = ordered[i];
    const key = (t.hash || t.title || '').toLowerCase();
    nextKeys.push(key);
    nextSet.add(key);
    const pendingCleanup = streamCleanupTimers.get(key);
    if (pendingCleanup != null) {
      clearTimeout(pendingCleanup);
      streamCleanupTimers.delete(key);
    }
    const sig = getStreamSignal(key);
    if (sig.peek() !== t) {
      sig.value = t;
    }
  }

  const prevKeys = activeStreamKeys.peek();
  let keysChanged = prevKeys.length !== nextKeys.length;
  if (!keysChanged) {
    for (let i = 0; i < nextKeys.length; i++) {
      if (prevKeys[i] !== nextKeys[i]) {
        keysChanged = true;
        break;
      }
    }
  }
  if (keysChanged) {
    activeStreamKeys.value = nextKeys;
  }

  for (const key of streamSignals.keys()) {
    if (!nextSet.has(key) && !streamCleanupTimers.has(key)) {
      const timer = setTimeout(() => {
        streamCleanupTimers.delete(key);
        if (!activeStreamKeys.peek().includes(key)) {
          streamSignals.delete(key);
          deleteStreamTimeline(key);
        }
      }, 400);
      streamCleanupTimers.set(key, timer);
    }
  }
}

let toastTimer = null;
export function notify(text, kind = 'ok') {
  clearTimeout(toastTimer);
  toast.value = { text, kind };
  toastTimer = setTimeout(() => { toast.value = null; }, 4500);
}

export function switchView(next) {
  view.value = next;
  history.replaceState(null, '', next === 'settings' ? '#settings' : '#dashboard');
}

export async function api(path, opts = {}) {
  return fetch(apiBase + path, opts);
}

export async function optimisticSchedulerAction(name, action) {
  const prevSched = scheduler.value;
  if (prevSched && prevSched[name]) {
    scheduler.value = {
      ...prevSched,
      [name]: {
        ...prevSched[name],
        running: action === 'run',
        last_error: action === 'run' ? '' : prevSched[name].last_error,
      },
    };
  }
  try {
    const r = await api(`/api/scheduler/${name}/${action}`, { method: 'POST' });
    if (r.status === 409) {
      notify(`${name} is already running`, 'warn');
      return { ok: false, conflict: true };
    }
    if (!r.ok) {
      scheduler.value = prevSched;
      const txt = await r.text().catch(() => '');
      notify(txt || `Failed to ${action} ${name}`, 'err');
      return { ok: false };
    }
    return { ok: true };
  } catch (err) {
    scheduler.value = prevSched;
    notify(`Failed to ${action} ${name}: ${err.message}`, 'err');
    return { ok: false };
  }
}

export async function optimisticKillStream(hash) {
  if (!confirm('Kill this stream? Playback will stop.')) return false;
  const targetKey = (hash || '').toLowerCase();
  const prevTorrents = torrents.value;
  const nextTorrents = (prevTorrents || []).filter(
    (t) => (t.hash || t.title || '').toLowerCase() !== targetKey
  );
  batch(() => {
    torrents.value = nextTorrents;
    syncStreamSignals(nextTorrents);
  });
  try {
    const r = await api(`/api/kill-stream/${hash}`, { method: 'POST' });
    const d = await r.json().catch(() => ({}));
    if (r.ok && d.status === 'ok') {
      notify('Stream killed');
      return true;
    }
    batch(() => {
      torrents.value = prevTorrents;
      syncStreamSignals(prevTorrents);
    });
    notify(`Kill failed: ${d?.message || 'unknown error'}`, 'err');
    return false;
  } catch (err) {
    batch(() => {
      torrents.value = prevTorrents;
      syncStreamSignals(prevTorrents);
    });
    notify(`Kill failed: ${err?.message || 'connection error'}`, 'err');
    return false;
  }
}

let ws = null;
let retryMs = 600;
let retryTimer = null;

function resolveServerMs(healthObj, pt, historyArr) {
  if (pt && Number.isFinite(pt.t) && pt.t > 0) return pt.t;
  if (Array.isArray(historyArr) && historyArr.length) {
    const last = historyArr[historyArr.length - 1];
    if (last && Number.isFinite(last.t) && last.t > 0) return last.t;
  }
  if (healthObj?.timestamp) {
    const parsed = Date.parse(healthObj.timestamp);
    if (Number.isFinite(parsed) && parsed > 0) return parsed;
  }
  return Date.now();
}

function appendSpeedPoint(prev, pt) {
  if (!pt) return prev || [];
  if (prev && prev.length && pt.t <= prev[prev.length - 1].t) {
    const next = prev.slice();
    next[next.length - 1] = pt;
    return next;
  }
  const next = prev ? prev.concat(pt) : [pt];
  return next.length > MAX_SPEED_POINTS ? next.slice(next.length - MAX_SPEED_POINTS) : next;
}

function mergeShieldEvents(prev, incoming, nowMs) {
  const cutoff = nowMs - SHIELD_WINDOW_MS;
  if (!incoming || !incoming.length) {
    if (!prev || !prev.length) return prev || [];
    if (prev[0].t >= cutoff) return prev;
    return prev.filter((ev) => ev.t >= cutoff);
  }
  const seen = new Set();
  const out = [];
  const push = (ev) => {
    if (!ev || ev.t < cutoff) return;
    const key = `${(ev.hash || '').toLowerCase()}|${ev.type}|${ev.t}|${ev.piece_id || 0}`;
    if (seen.has(key)) return;
    seen.add(key);
    out.push(ev);
  };
  if (prev) {
    for (const ev of prev) push(ev);
  }
  for (const ev of incoming) push(ev);
  return out;
}

function applyTelemetry(data) {
  if (!data) return;
  batch(() => {
    const serverMs = resolveServerMs(data.health, null, data.speed_history);
    syncServerClock(serverMs);
    if (data.health) {
      pushGlobalSample(serverMs, {
        totalMbps: data.health.download_mbps ?? 0,
        cpu: data.health.cpu_pct ?? null,
      });
      health.value = data.health;
      syncUsmaBudgets(data.health);
    }
    if (Array.isArray(data.torrents)) {
      for (const t of data.torrents) {
        if (!t || t.status === 'idle') continue;
        const hist = t.speed_history;
        const lastPt = Array.isArray(hist) && hist.length ? hist[hist.length - 1] : null;
        const tMs = (lastPt && Number.isFinite(lastPt.t) && lastPt.t > 0) ? lastPt.t : serverMs;
        const key = (t.hash || t.title || '').toLowerCase();
        if (key) {
          pushStreamSample(key, {
            t: tMs,
            mbps: (t.speed_mbs || 0) * 8,
            l1Active: t.l1_active_mb || 0,
            l1Rewind: t.l1_rewind_mb || 0,
            l1Stale: t.l1_stale_mb || 0,
            l2Filled: t.l2_filled_mb || 0,
            l2Budget: t.l2_budget_mb || 0,
          });
        }
      }
      torrents.value = data.torrents;
      syncStreamSignals(data.torrents);
    }
    if (Array.isArray(data.speed_history)) speedHistory.value = data.speed_history;
    if (Array.isArray(data.shield_events)) shieldEvents.value = data.shield_events;
    if (data.scheduler) scheduler.value = data.scheduler;
  });
}

function applyTick(data) {
  if (!data) return;
  batch(() => {
    const serverMs = resolveServerMs(data.health, data.speed_point, null);
    syncServerClock(serverMs);
    if (data.health) {
      pushGlobalSample(serverMs, {
        totalMbps: data.health.download_mbps ?? 0,
        cpu: data.health.cpu_pct ?? null,
      });
      health.value = data.health;
      syncUsmaBudgets(data.health);
    }
    if (data.speed_point) speedHistory.value = appendSpeedPoint(speedHistory.value, data.speed_point);
    const nowMs = Date.now();
    const incomingShield = Array.isArray(data.shield_events) ? data.shield_events : null;
    if (incomingShield && incomingShield.length) {
      shieldEvents.value = mergeShieldEvents(shieldEvents.value, incomingShield, nowMs);
    }
    const eventsByHash = new Map();
    if (incomingShield && incomingShield.length) {
      for (const ev of incomingShield) {
        const h = (ev.hash || '').toLowerCase();
        if (!h) continue;
        let list = eventsByHash.get(h);
        if (!list) {
          list = [];
          eventsByHash.set(h, list);
        }
        list.push(ev);
      }
    }
    if (Array.isArray(data.torrents)) {
      const tickMap = new Map();
      for (const td of data.torrents) {
        if (td && td.hash) tickMap.set(td.hash.toLowerCase(), td);
        if (td && td.status !== 'idle') {
          const key = (td.hash || '').toLowerCase();
          if (key) {
            pushStreamSample(key, {
              t: (td.point && td.point.t) || serverMs,
              mbps: (td.speed_mbs || 0) * 8,
              l1Active: td.l1_active_mb || 0,
              l1Rewind: td.l1_rewind_mb || 0,
              l1Stale: td.l1_stale_mb || 0,
              l2Filled: td.l2_filled_mb || 0,
              l2Budget: td.l2_budget_mb || 0,
            });
          }
        }
      }
      torrents.value = (torrents.value || []).map((cur) => {
        const h = (cur.hash || '').toLowerCase();
        const td = tickMap.get(h);
        if (!td) return cur;
        return {
          ...cur,
          speed_mbs: td.speed_mbs,
          peers: td.peers,
          seeders: td.seeders,
          bytes_read: td.bytes_read,
          is_priority: td.is_priority,
          status: td.status,
          shield_mode: td.shield_mode || cur.shield_mode,
          l1_active_mb: td.l1_active_mb,
          l1_rewind_mb: td.l1_rewind_mb,
          l1_stale_mb: td.l1_stale_mb,
          l2_filled_mb: td.l2_filled_mb,
          l2_budget_mb: td.l2_budget_mb,
          l2_pieces: td.l2_pieces,
          throttle_engaged: td.throttle_engaged,
          throttle_pct: td.throttle_pct,
          speed_history: appendSpeedPoint(cur.speed_history, td.point),
          shield_events: mergeShieldEvents(cur.shield_events, eventsByHash.get(h), nowMs),
        };
      });
      syncStreamSignals(torrents.value);
    }
  });
}

export function connectTelemetryWS() {
  if (ws && (ws.readyState === WebSocket.OPEN || ws.readyState === WebSocket.CONNECTING)) return;
  clearTimeout(retryTimer);
  wsState.value = 'connecting';

  ws = new WebSocket(wsURL('/api/ws/telemetry'));

  ws.onopen = () => {
    wsState.value = 'connected';
    retryMs = 600;
  };

  ws.onmessage = (ev) => {
    try {
      const msg = JSON.parse(ev.data);
      if (msg.type === 'snapshot' || msg.type === 'telemetry') {
        applyTelemetry(msg.data);
      } else if (msg.type === 'tick') {
        applyTick(msg.data);
      } else if (msg.type === 'scheduler' && msg.data) {
        scheduler.value = msg.data;
      }
    } catch (err) {
      console.error('Telemetry WS parse error:', err);
    }
  };

  ws.onclose = () => {
    wsState.value = 'disconnected';
    ws = null;
    retryTimer = setTimeout(() => {
      retryMs = Math.min(5000, Math.round(retryMs * 1.5));
      connectTelemetryWS();
    }, retryMs);
  };

  ws.onerror = () => ws?.close();
}

export async function checkUpdate() {
  try {
    const r = await api('/metrics');
    if (!r.ok) return;
    const d = await r.json();
    if (d.version) appVersion.value = String(d.version);
    if (d.update_available && d.latest_version) {
      updateInfo.value = { version: d.version, latest: d.latest_version };
    }
  } catch (_) {}
}
