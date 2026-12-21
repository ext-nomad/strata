import { html } from 'htm/preact';
import { useEffect, useRef, useState } from 'preact/hooks';
import {
  api, notify, scheduler, showAdvanced, setShowAdvanced, settingsCache, optimisticSchedulerAction
} from './store.js';
import { Dropdown } from './Dropdown.js';
import {
  LANG_COUNTRIES, QUALITY_MOVIE_DEFAULTS, QUALITY_TV_DEFAULTS,
  QUALITY_PRESETS, detectPreset, computeQualityPreview, toFlag
} from './quality.js';

const NEGATIVE_KEYS = ['disable_dht', 'disable_utp', 'disable_upload'];
const DAY_LABELS = ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'];
const toTime = (h, m) => `${String(h ?? 3).padStart(2, '0')}:${String(m ?? 0).padStart(2, '0')}`;

const parseIntOr = (raw, fallback = 0) => {
  const n = parseInt(raw, 10);
  return isNaN(n) ? fallback : n;
};

const parseNonNegInt = (raw, fallback = 0) => {
  const n = parseInt(raw, 10);
  return isNaN(n) || n < 0 ? fallback : n;
};

const formatRateInput = (val) => (val && Number(val) > 0 ? val : '');

const normalizeConfig = (raw) => {
  const c = structuredClone(raw || {});
  c.quality_scoring = {
    movies: { ...QUALITY_MOVIE_DEFAULTS, ...(c.quality_scoring?.movies || {}) },
    tv: { ...QUALITY_TV_DEFAULTS, ...(c.quality_scoring?.tv || {}) },
  };
  c.warmup = c.warmup || {};
  c.swarm = c.swarm || {};
  return c;
};

const normalizeWeights = (obj, defaults) => {
  const out = {};
  for (const k of Object.keys(defaults)) {
    out[k] = parseIntOr(obj?.[k], 0);
  }
  return out;
};

function timeAgo(iso) {
  if (!iso) return null;
  const d = Math.floor((Date.now() - new Date(iso).getTime()) / 1000);
  if (d < 60) return `${d}s ago`;
  if (d < 3600) return `${Math.floor(d / 60)}m ago`;
  if (d < 86400) return `${Math.floor(d / 3600)}h ago`;
  return `${Math.floor(d / 86400)}d ago`;
}

function getIn(obj, path, def = '') {
  return path.split('.').reduce((acc, k) => (acc && acc[k] !== undefined ? acc[k] : undefined), obj) ?? def;
}

function setIn(obj, path, val) {
  const keys = path.split('.');
  const clone = structuredClone(obj);
  let cur = clone;
  for (let i = 0; i < keys.length - 1; i++) {
    if (!cur[keys[i]] || typeof cur[keys[i]] !== 'object') cur[keys[i]] = {};
    cur = cur[keys[i]];
  }
  cur[keys[keys.length - 1]] = val;
  return clone;
}

function InputField({ label, value, onInput, onBlur, type = 'text', hint, placeholder, step, min, max, disabled, readOnly, warnBelow, warnAbove }) {
  const num = parseFloat(value);
  const cls = !isNaN(num) && warnBelow != null && num < warnBelow
    ? 'danger'
    : (!isNaN(num) && warnAbove != null && num > warnAbove ? 'warn' : '');
  const hasPlaceholder = Boolean(placeholder && String(placeholder).trim());
  return html`
    <div style="margin-bottom:10px">
      <div class=${`field label border small ${cls}`}>
        <input class=${hasPlaceholder ? 'active' : ''} type=${type} value=${value ?? ''} step=${step} min=${min} max=${max}
          placeholder=${placeholder || ' '} disabled=${disabled} readOnly=${readOnly}
          onInput=${(e) => onInput && onInput(e.currentTarget.value)}
          onBlur=${(e) => onBlur && onBlur(e.currentTarget.value)} />
        <label class=${hasPlaceholder ? 'active' : ''}>${label}</label>
      </div>
      ${hint && html`<div class="small-text" style="opacity:.6;margin:-4px 0 4px 2px">${hint}</div>`}
    </div>
  `;
}

function SelectField({ label, value, options, onChange, hint, disabled = false }) {
  return html`
    <${Dropdown}
      label=${label}
      value=${value ?? ''}
      options=${options}
      onChange=${onChange}
      hint=${hint}
      disabled=${disabled}
    />
  `;
}

function ToggleRow({ label, hint, badge, checked, disabled, onChange }) {
  return html`
    <div class="row middle-align" style=${{ padding: '6px 0', opacity: disabled ? 0.45 : 1 }}>
      <div class="max">
        <div class="toggle-title">
          <span>${label}</span>${badge && html`<span class="badge-restart">${badge}</span>`}
        </div>
        ${hint && html`<div class="small-text" style="opacity:.6">${hint}</div>`}
      </div>
      <label class="switch">
        <input type="checkbox" checked=${!!checked} disabled=${disabled} onChange=${(e) => onChange(e.currentTarget.checked)} />
        <span></span>
      </label>
    </div>
  `;
}

function FlagPicker({ label, hint, codes, onChange }) {
  const [open, setOpen] = useState(false);
  const [placement, setPlacement] = useState({ openUp: false, alignRight: false, maxHeight: 240 });
  const [q, setQ] = useState('');
  const wrapRef = useRef(null);

  const computePlacement = () => {
    const el = wrapRef.current;
    if (!el) return { openUp: false, alignRight: false, maxHeight: 240 };
    const rect = el.getBoundingClientRect();
    const spaceBelow = Math.max(0, window.innerHeight - rect.bottom - 12);
    const spaceAbove = Math.max(0, rect.top - 12);
    const openUp = spaceBelow < 240 && spaceAbove > spaceBelow;
    const maxHeight = Math.max(120, Math.min(240, Math.floor(openUp ? spaceAbove : spaceBelow)));
    const alignRight = rect.left + 250 > window.innerWidth - 12;
    return { openUp, alignRight, maxHeight };
  };

  useEffect(() => {
    const close = (e) => { if (wrapRef.current && !wrapRef.current.contains(e.target)) setOpen(false); };
    document.addEventListener('click', close);
    return () => document.removeEventListener('click', close);
  }, []);

  useEffect(() => {
    if (!open) return;
    const update = () => setPlacement(computePlacement());
    window.addEventListener('resize', update);
    window.addEventListener('scroll', update, true);
    return () => {
      window.removeEventListener('resize', update);
      window.removeEventListener('scroll', update, true);
    };
  }, [open]);

  const present = new Set(codes || []);
  const filtered = LANG_COUNTRIES.filter(([c, n]) => !q || `${c} ${n}`.toLowerCase().includes(q.toLowerCase()));

  return html`
    <div ref=${wrapRef} style="margin:10px 0;position:relative">
      <div class="small-text bold">${label}</div>
      ${hint && html`<div class="small-text" style="opacity:.6;margin-bottom:6px">${hint}</div>`}
      <div class="row wrap" style="gap:6px">
        ${(codes || []).map((c) => {
          const entry = LANG_COUNTRIES.find(([code]) => code === c);
          return html`
            <span class="flag-pill">
              <span>${toFlag(c)} ${entry ? entry[1] : c}</span>
              <button type="button" aria-label=${`Remove ${c}`} onClick=${() => onChange(codes.filter((x) => x !== c))}>✕</button>
            </span>
          `;
        })}
        <button
          type="button"
          class="flag-add-btn"
          onClick=${() => {
            if (!open) {
              setPlacement(computePlacement());
              setOpen(true);
            } else {
              setOpen(false);
            }
          }}
        >+ Add flag</button>
      </div>
      ${open && html`
        <article
          class="round strata-card"
          style=${{
            position: 'absolute',
            zIndex: 20,
            width: '250px',
            maxHeight: `${placement.maxHeight}px`,
            overflow: 'auto',
            padding: '8px',
            ...(placement.openUp
              ? { bottom: 'calc(100% + 4px)', top: 'auto', margin: 0 }
              : { top: 'calc(100% + 4px)', bottom: 'auto', margin: 0 }),
            ...(placement.alignRight ? { right: 0, left: 'auto' } : { left: 0, right: 'auto' }),
          }}
        >
          <div class="field border small" style="margin-bottom:6px">
            <input type="text" placeholder="Search country or ISO..." value=${q} onInput=${(e) => setQ(e.currentTarget.value)} />
          </div>
          ${filtered.map(([code, name]) => html`
            <button type="button" class="transparent small max left-align" style="width:100%;justify-content:flex-start;padding:4px 8px"
              disabled=${present.has(code)}
              onClick=${() => { onChange([...(codes || []), code]); setOpen(false); setQ(''); }}>
              <span>${toFlag(code)} ${name}</span>
              <span class="max"></span>
              <span class="mono small-text" style="opacity:.6">${code}</span>
            </button>
          `)}
        </article>
      `}
    </div>
  `;
}

export function Settings() {
  const cached = settingsCache.value;
  const [cfg, setCfg] = useState(() => cached?.cfg ?? null);
  const [usma, setUsma] = useState(() => cached?.usma ?? null);
  const [preferredTermsText, setPreferredTermsText] = useState(() => cached?.preferredTermsText ?? '');
  const [qProfile, setQProfile] = useState('movies');
  const [saving, setSaving] = useState(false);
  const [busyJobs, setBusyJobs] = useState({});
  const warmupSnapRef = useRef(cached ? {
    useDisk: !!cached.cfg?.warmup?.use_disk,
    path: cached.cfg?.warmup?.path || '',
    quotaGB: parseIntOr(cached.cfg?.warmup?.quota_gb, 15),
  } : null);

  const isAdvanced = showAdvanced.value;

  const loadAll = async () => {
    try {
      const cRes = await api('/api/config');
      if (!cRes.ok) throw new Error((await cRes.text().catch(() => '')) || `Config load failed (${cRes.status})`);
      const raw = await cRes.json();
      const normCfg = normalizeConfig(raw);
      const initRam = parseIntOr(normCfg.cache?.streaming_ram_budget_mb, 512);
      const initRewind = parseIntOr(normCfg.cache?.rewind_protection_pct, 15);
      const cachedUsma = settingsCache.value?.usma || usma;
      let nextUsma = cachedUsma || null;
      if (!cachedUsma || cachedUsma.total_budget_mb !== initRam || cachedUsma.rewind_protection_pct !== initRewind) {
        const uRes = await api(`/api/usma/profile?total_mb=${initRam}&rewind_pct=${initRewind}`).catch(() => null);
        const u = uRes && uRes.ok ? await uRes.json().catch(() => null) : null;
        if (u) nextUsma = u;
      }
      warmupSnapRef.current = {
        useDisk: !!normCfg.warmup.use_disk,
        path: normCfg.warmup.path || '',
        quotaGB: parseIntOr(normCfg.warmup?.quota_gb, 15),
      };
      const termsText = (normCfg.language?.preferred_terms || []).join(', ');
      setPreferredTermsText(termsText);
      if (nextUsma) setUsma(nextUsma);
      setCfg(normCfg);
      settingsCache.value = { cfg: normCfg, usma: nextUsma, preferredTermsText: termsText };
    } catch (err) {
      notify(`Load error: ${err.message}`, 'err');
    }
  };

  useEffect(() => { loadAll(); }, []);

  const ramMB = parseIntOr(getIn(cfg, 'cache.streaming_ram_budget_mb', 512), 512);
  const rewindPct = parseIntOr(getIn(cfg, 'cache.rewind_protection_pct', 15), 15);
  const ramEndPct = Math.max(0, Math.min(100, (1 - (ramMB - 256) / (2048 - 256)) * 100));
  const rewindEndPct = Math.max(0, Math.min(100, (1 - (rewindPct - 5) / (25 - 5)) * 100));
  useEffect(() => {
    if (!cfg) return;
    if (usma && usma.total_budget_mb === ramMB && usma.rewind_protection_pct === rewindPct) return;
    let cancelled = false;
    const t = setTimeout(async () => {
      try {
        const r = await api(`/api/usma/profile?total_mb=${ramMB}&rewind_pct=${rewindPct}`);
        if (!cancelled && r.ok) {
          const data = await r.json();
          if (!cancelled) setUsma(data);
        }
      } catch (_) {}
    }, 120);
    return () => {
      cancelled = true;
      clearTimeout(t);
    };
  }, [ramMB, rewindPct, !!cfg]);

  if (!cfg) {
    return html`<div class="padding center-align"><progress class="circle"></progress></div>`;
  }

  const setCfgPath = (path, val) => setCfg((prev) => setIn(prev, path, val));
  const setCfgIntBlur = (path, raw, fallback = 0) => setCfgPath(path, parseIntOr(raw, fallback));

  const qMovies = cfg.quality_scoring.movies;
  const qTV = cfg.quality_scoring.tv;
  const activePreset = detectPreset(qMovies, qTV);
  const previewRows = computeQualityPreview(
    qProfile,
    qProfile === 'tv'
      ? normalizeWeights(qTV, QUALITY_TV_DEFAULTS)
      : normalizeWeights(qMovies, QUALITY_MOVIE_DEFAULTS),
    preferredTermsText
  );

  const moviesDays = getIn(cfg, 'scheduler.movies_sync.days_of_week', []);
  const tvDays = getIn(cfg, 'scheduler.tv_sync.days_of_week', []);
  const moviesTime = toTime(getIn(cfg, 'scheduler.movies_sync.hour', 3), getIn(cfg, 'scheduler.movies_sync.minute', 0));
  const tvTime = toTime(getIn(cfg, 'scheduler.tv_sync.hour', 4), getIn(cfg, 'scheduler.tv_sync.minute', 0));

  const toggleDay = (which, day) => {
    const path = `scheduler.${which}_sync.days_of_week`;
    const cur = getIn(cfg, path, []);
    const next = cur.includes(day) ? cur.filter((d) => d !== day) : [...cur, day].sort((a, b) => a - b);
    setCfgPath(path, next);
  };

  const saveSyncModes = async (prevCfg, nextCfg) => {
    try {
      const r = await api('/api/config', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          discovery: {
            movies: nextCfg.discovery?.movies ?? true,
            tv: nextCfg.discovery?.tv ?? false,
          },
          upgrade: {
            movies: nextCfg.upgrade?.movies ?? true,
            tv: nextCfg.upgrade?.tv ?? true,
          },
        }),
      });
      if (!r.ok) {
        setCfg(prevCfg);
        const txt = await r.text().catch(() => '');
        notify(txt || `Sync mode save failed (${r.status})`, 'err');
        return;
      }
      const body = await r.json().catch(() => null);
      if (body?.config && settingsCache.value) {
        const normCfg = normalizeConfig(body.config);
        settingsCache.value = {
          ...settingsCache.value,
          cfg: normCfg,
          ...(body.usma ? { usma: body.usma } : {}),
        };
      }
    } catch (err) {
      setCfg(prevCfg);
      notify(`Sync mode save failed: ${err.message}`, 'err');
    }
  };

  const schedTrigger = async (job, action) => {
    if (busyJobs[job]) return;
    setBusyJobs((prev) => ({ ...prev, [job]: true }));
    try {
      await optimisticSchedulerAction(job, action);
    } finally {
      setBusyJobs((prev) => ({ ...prev, [job]: false }));
    }
  };

  const saveAll = async () => {
    if (getIn(cfg, 'scheduler.enabled', false) && moviesTime === tvTime && moviesDays.some((d) => tvDays.includes(d))) {
      notify(`Schedule conflict: Movies and TV both set at ${moviesTime} on overlapping days`, 'err');
      return;
    }
    setSaving(true);
    try {
      let payload = structuredClone(cfg);
      payload.language = {
        ...(payload.language || {}),
        preferred_terms: preferredTermsText.split(',').map((s) => s.trim()).filter(Boolean),
      };

      payload = setIn(payload, 'cache.streaming_ram_budget_mb', parseIntOr(getIn(payload, 'cache.streaming_ram_budget_mb', 512), 512));
      payload = setIn(payload, 'cache.rewind_protection_pct', parseIntOr(getIn(payload, 'cache.rewind_protection_pct', 15), 15));
      payload = setIn(payload, 'media_server.libraries.movies', parseIntOr(getIn(payload, 'media_server.libraries.movies', 0), 0));
      payload = setIn(payload, 'media_server.libraries.tv', parseIntOr(getIn(payload, 'media_server.libraries.tv', 0), 0));

      payload.warmup = {
        ...(payload.warmup || {}),
        use_disk: !!getIn(payload, 'warmup.use_disk', false),
        path: String(getIn(payload, 'warmup.path', '') || ''),
        quota_gb: parseIntOr(getIn(payload, 'warmup.quota_gb', 15), 15),
      };

      const normMovies = {};
      for (const [k, def] of Object.entries(QUALITY_MOVIE_DEFAULTS)) {
        normMovies[k] = parseIntOr(payload.quality_scoring?.movies?.[k], def);
      }
      const normTV = {};
      for (const [k, def] of Object.entries(QUALITY_TV_DEFAULTS)) {
        normTV[k] = parseIntOr(payload.quality_scoring?.tv?.[k], def);
      }
      payload.quality_scoring = { movies: normMovies, tv: normTV };

      payload.scheduler = {
        ...(payload.scheduler || {}),
        enabled: !!getIn(payload, 'scheduler.enabled', false),
        movies_sync: {
          ...(payload.scheduler?.movies_sync || {}),
          enabled: moviesDays.length > 0,
          days_of_week: moviesDays,
          hour: parseIntOr(getIn(payload, 'scheduler.movies_sync.hour', 3), 3),
          minute: parseIntOr(getIn(payload, 'scheduler.movies_sync.minute', 0), 0),
        },
        tv_sync: {
          ...(payload.scheduler?.tv_sync || {}),
          enabled: tvDays.length > 0,
          days_of_week: tvDays,
          hour: parseIntOr(getIn(payload, 'scheduler.tv_sync.hour', 4), 4),
          minute: parseIntOr(getIn(payload, 'scheduler.tv_sync.minute', 0), 0),
        },
        watchlist_sync: {
          ...(payload.scheduler?.watchlist_sync || {}),
          enabled: true,
          interval_hours: parseIntOr(getIn(payload, 'scheduler.watchlist_sync.interval_hours', 1), 1),
        },
      };

      payload.swarm = {
        ...(payload.swarm || {}),
        download_rate_limit: parseNonNegInt(getIn(payload, 'swarm.download_rate_limit', 0), 0),
        upload_rate_limit: parseNonNegInt(getIn(payload, 'swarm.upload_rate_limit', 0), 0),
        connections_limit: parseNonNegInt(getIn(payload, 'swarm.connections_limit', 25), 25),
        peers_listen_port: parseNonNegInt(getIn(payload, 'swarm.peers_listen_port', 0), 0),
        enable_ipv6: !!getIn(payload, 'swarm.enable_ipv6', true),
        disable_dht: !!getIn(payload, 'swarm.disable_dht', false),
        disable_utp: !!getIn(payload, 'swarm.disable_utp', true),
        disable_upload: !!getIn(payload, 'swarm.disable_upload', false),
        force_encrypt: !!getIn(payload, 'swarm.force_encrypt', false),
      };

      const cRes = await api('/api/config', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
      });
      if (!cRes.ok) {
        const errTxt = await cRes.text().catch(() => '');
        notify(errTxt || `Config save failed (${cRes.status})`, 'err');
        return;
      }
      const body = await cRes.json().catch(() => ({}));

      const nextCfg = normalizeConfig(body.config || payload);
      const nextUsma = body.usma || usma;
      const termsText = (nextCfg.language?.preferred_terms || []).join(', ');
      const nextWarmup = {
        useDisk: !!nextCfg.warmup.use_disk,
        path: nextCfg.warmup.path || '',
        quotaGB: parseIntOr(nextCfg.warmup?.quota_gb, 15),
      };
      const snap = warmupSnapRef.current;
      const warmupChanged = snap && (
        snap.useDisk !== nextWarmup.useDisk ||
        snap.path !== nextWarmup.path ||
        snap.quotaGB !== nextWarmup.quotaGB
      );
      warmupSnapRef.current = nextWarmup;
      setCfg(nextCfg);
      setPreferredTermsText(termsText);
      if (nextUsma) setUsma(nextUsma);
      settingsCache.value = { cfg: nextCfg, usma: nextUsma, preferredTermsText: termsText };
      if (warmupChanged) {
        notify('Settings saved — restart Strata to apply SSD Warmup changes', 'warn');
      } else {
        notify('Settings saved (live)');
      }
    } catch (err) {
      notify(`Save failed: ${err.message}`, 'err');
    } finally {
      setSaving(false);
    }
  };

  const schedRT = scheduler.value || {};
  const renderSchedMeta = (job) => {
    const rt = schedRT[job];
    if (!rt) return null;
    return html`
      <span class="small-text" style="opacity:.7">
        ${rt.last_run ? `Last: ${timeAgo(rt.last_run)} · ` : ''}
        ${rt.next_run ? `Next: ${new Date(rt.next_run).toLocaleTimeString()}` : ''}
        ${rt.running ? html` · <b style="color:var(--tone-ok)">● Running</b>` : ''}
      </span>
    `;
  };

  const prowlarrEnabled = !!getIn(cfg, 'prowlarr.enabled', false);
  const blocklistEnabled = !!getIn(cfg, 'blocklist.enabled', false);
  const schedEnabled = !!getIn(cfg, 'scheduler.enabled', false);
  const mediaServerType = getIn(cfg, 'media_server.type', 'plex');

  return html`
    <article class="round strata-card" style="margin-bottom:14px">
      <div class="row wrap middle-align" style="gap:12px">
        <h6 class="small upper no-margin max">Control Panel</h6>
        <div class="row middle-align" style="gap:8px">
          <span class="small-text" style="color:var(--tone-muted)">Advanced</span>
          <label class="switch small">
            <input type="checkbox" checked=${isAdvanced} onChange=${(e) => setShowAdvanced(e.currentTarget.checked)} />
            <span></span>
          </label>
        </div>
        <button class="primary save-btn" disabled=${saving} onClick=${saveAll}>${saving ? 'Saving…' : 'Save All Settings'}
        </button>
      </div>
    </article>

    <div class="grid">
      <!-- LEFT COLUMN: Performance & Storage + Media Server & Indexer -->
      <div class="s12 m12 l6">
        <article class="round strata-card" style="margin-bottom:14px">
          <h6 style="margin-bottom:10px">Performance & Storage</h6>

          <div class="small-text upper bold" style="opacity:.6;margin:8px 0">Memory (USMA)</div>
          <div style="margin-bottom:10px">
            <div class="row small-text"><span class="max">Streaming RAM Budget (MB)</span><b class="mono">${ramMB} MB</b></div>
            <label class="slider" style=${{ '--_start': '0%', '--_end': `${ramEndPct}%` }}><input type="range" min="256" max="2048" step="64" value=${ramMB}
              onInput=${(e) => setCfgPath('cache.streaming_ram_budget_mb', parseIntOr(e.currentTarget.value, 512))} /><span></span></label>
            <div class="small-text" style="opacity:.6">
              ${usma ? `USMA: ${usma.fuse_budget_mb} MB FUSE L1 (lead ${usma.pump_lead_limit_mb} MB) / ${usma.swarm_budget_mb} MB SWARM L2` : 'Calculating USMA...'}
            </div>
          </div>

          ${isAdvanced && html`
            <div style="margin-bottom:12px">
              <div class="row small-text"><span class="max">Rewind Protection Window (%)</span><b class="mono">${rewindPct}%</b></div>
              <label class="slider" style=${{ '--_start': '0%', '--_end': `${rewindEndPct}%` }}><input type="range" min="5" max="25" step="1" value=${rewindPct}
                onInput=${(e) => setCfgPath('cache.rewind_protection_pct', parseIntOr(e.currentTarget.value, 15))} /><span></span></label>
              <div class="small-text" style="opacity:.6">
                ${usma ? `${usma.rewind_protection_pct}% (~${usma.rewind_guard_mb} MB · ~${Math.round(usma.rewind_guard_mb / 3.125)}s @ 25 Mbps / ~${Math.round(usma.rewind_guard_mb / 1.25)}s @ 10 Mbps)` : ''}
              </div>
            </div>
          `}

          <div class="small-text upper bold" style="opacity:.6;margin:10px 0 6px">Bandwidth</div>
          <div class="grid">
            <div class="s6"><${InputField} label="DL Rate (KB/s)" type="number" placeholder="0 = unlimited"
              value=${formatRateInput(getIn(cfg, 'swarm.download_rate_limit', 0))}
              onInput=${(v) => setCfgPath('swarm.download_rate_limit', v)}
              onBlur=${(v) => setCfgPath('swarm.download_rate_limit', parseNonNegInt(v, 0))} /></div>
            <div class="s6"><${InputField} label="UP Rate (KB/s)" type="number" placeholder="0 = unlimited"
              value=${formatRateInput(getIn(cfg, 'swarm.upload_rate_limit', 0))}
              onInput=${(v) => setCfgPath('swarm.upload_rate_limit', v)}
              onBlur=${(v) => setCfgPath('swarm.upload_rate_limit', parseNonNegInt(v, 0))} /></div>
          </div>

          <div class="small-text upper bold" style="opacity:.6;margin:6px 0">SSD Warmup</div>
          <${ToggleRow} label="Use SSD Warmup Cache" badge="Requires restart"
            hint="Caches file head/tail on SSD for instant cold starts"
            checked=${!!getIn(cfg, 'warmup.use_disk', false)} onChange=${(v) => setCfgPath('warmup.use_disk', v)} />
          ${!!getIn(cfg, 'warmup.use_disk', false) && html`
            <div style="margin-top:6px">
              <${InputField} label="Warmup Files Path" value=${getIn(cfg, 'warmup.path', '')}
                onInput=${(v) => setCfgPath('warmup.path', v)} />
              <${InputField} label="SSD Quota (GB)" type="number" value=${getIn(cfg, 'warmup.quota_gb', 15)}
                onInput=${(v) => setCfgPath('warmup.quota_gb', v)}
                onBlur=${(v) => setCfgIntBlur('warmup.quota_gb', v, 15)} />
            </div>
          `}

          <div class="small-text upper bold" style="opacity:.6;margin:10px 0 6px">IP Blocklist</div>
          <${ToggleRow} label="Enable IP BlockList" hint="Not needed if you use a VPN"
            checked=${blocklistEnabled} onChange=${(v) => setCfgPath('blocklist.enabled', v)} />
          ${isAdvanced && html`
            <div style="margin-top:6px">
              <${InputField} label="IP BlockList URL" disabled=${!blocklistEnabled} value=${getIn(cfg, 'blocklist.url')}
                onInput=${(v) => setCfgPath('blocklist.url', v)} />
              <${InputField} label="BlockList Filter (regexp)" disabled=${!blocklistEnabled} value=${getIn(cfg, 'blocklist.filter')}
                onInput=${(v) => setCfgPath('blocklist.filter', v)} />
            </div>
          `}

          ${isAdvanced && html`
            <div class="small-divider" style="margin:10px 0"></div>
            <div class="small-text upper bold" style="opacity:.6;margin:8px 0">Advanced Network & Logs</div>
            <div class="grid">
              <div class="s4"><${InputField} label="Connections Limit" type="number" warnAbove=${50} value=${getIn(cfg, 'swarm.connections_limit', 25)}
                onInput=${(v) => setCfgPath('swarm.connections_limit', v)}
                onBlur=${(v) => setCfgPath('swarm.connections_limit', parseNonNegInt(v, 25))} /></div>
              <div class="s4"><${InputField} label="Listen Port" type="number" value=${getIn(cfg, 'swarm.peers_listen_port', 0)}
                onInput=${(v) => setCfgPath('swarm.peers_listen_port', v)}
                onBlur=${(v) => setCfgPath('swarm.peers_listen_port', parseNonNegInt(v, 0))} /></div>
              <div class="s4"><${SelectField} label="Log Level" value=${cfg.log_level || 'INFO'}
                options=${[['INFO', 'INFO'], ['DEBUG', 'DEBUG'], ['ERROR', 'ERROR']]}
                onChange=${(v) => setCfgPath('log_level', v)} /></div>
            </div>
            ${[
              ['enable_ipv6', 'Enable IPv6', true],
              ['disable_dht', 'Enable DHT', false],
              ['disable_utp', 'Enable uTP', true],
              ['disable_upload', 'Enable Upload', false],
              ['force_encrypt', 'Force Encrypt', false],
            ].map(([k, lbl, defVal]) => {
              const inv = NEGATIVE_KEYS.includes(k);
              const cur = !!getIn(cfg, `swarm.${k}`, defVal);
              return html`<${ToggleRow} label=${lbl} checked=${inv ? !cur : cur}
                onChange=${(v) => setCfgPath(`swarm.${k}`, inv ? !v : v)} />`;
            })}
          `}
        </article>

        <article class="round strata-card">
          <h6 style="margin-bottom:10px">Media Server & Indexer</h6>

          <div class="row middle-align" style="margin-bottom:10px">
            <span class="small-text upper bold max" style="opacity:.6">Indexer Source</span>
            <div class="seg-toggle">
              <button type="button" class=${!prowlarrEnabled ? 'active' : ''}
                onClick=${() => setCfgPath('prowlarr.enabled', false)}>Torrentio</button>
              <button type="button" class=${prowlarrEnabled ? 'active' : ''}
                onClick=${() => setCfgPath('prowlarr.enabled', true)}>Prowlarr</button>
            </div>
          </div>

          ${!prowlarrEnabled
            ? html`
                <${InputField} label="Torrentio URL" value=${getIn(cfg, 'torrentio.url')}
                  onInput=${(v) => setCfgPath('torrentio.url', v)} />
              `
            : html`
                <div class="grid">
                  <div class="s6"><${InputField} label="Prowlarr URL" value=${getIn(cfg, 'prowlarr.url')}
                    onInput=${(v) => setCfgPath('prowlarr.url', v)} /></div>
                  <div class="s6"><${InputField} label="Prowlarr API Key" value=${getIn(cfg, 'prowlarr.api_key')}
                    onInput=${(v) => setCfgPath('prowlarr.api_key', v)} /></div>
                </div>
              `}
          <${InputField} label="TMDB API Key" value=${getIn(cfg, 'tmdb.api_key')}
            onInput=${(v) => setCfgPath('tmdb.api_key', v)} />

          <div class="small-divider" style="margin:10px 0"></div>
          <div class="small-text upper bold" style="opacity:.6;margin:8px 0">Media Server</div>
          <div class="grid">
            <div class=${mediaServerType !== 'none' ? 's4' : 's12'}>
              <${SelectField} label="Server Type" value=${mediaServerType}
                options=${[['plex', 'Plex'], ['jellyfin', 'Jellyfin'], ['none', 'None']]}
                onChange=${(v) => setCfgPath('media_server.type', v)} />
            </div>
            ${mediaServerType !== 'none' && html`
              <div class="s8"><${InputField} label="Media Server URL" value=${getIn(cfg, 'media_server.url')}
                onInput=${(v) => setCfgPath('media_server.url', v)} /></div>
              <div class="s12"><${InputField} label="Media Server Token" type="password" value=${getIn(cfg, 'media_server.token')}
                onInput=${(v) => setCfgPath('media_server.token', v)} /></div>
              <div class="s6"><${InputField} label="Movies Library ID" type="number" value=${getIn(cfg, 'media_server.libraries.movies', 0)}
                onInput=${(v) => setCfgPath('media_server.libraries.movies', v)}
                onBlur=${(v) => setCfgIntBlur('media_server.libraries.movies', v, 0)} /></div>
              <div class="s6"><${InputField} label="TV Library ID" type="number" value=${getIn(cfg, 'media_server.libraries.tv', 0)}
                onInput=${(v) => setCfgPath('media_server.libraries.tv', v)}
                onBlur=${(v) => setCfgIntBlur('media_server.libraries.tv', v, 0)} /></div>
            `}
          </div>
        </article>
      </div>

      <!-- RIGHT COLUMN: Release Selection + Sync Scheduler -->
      <div class="s12 m12 l6">
        <article class="round strata-card" style="margin-bottom:14px">
          <h6 style="margin-bottom:8px">Release Selection</h6>
          <${InputField} label="Preferred Terms" placeholder="ita, multi, dual" value=${preferredTermsText}
            onInput=${(v) => setPreferredTermsText(v)}
            hint="Comma-separated terms granting a scoring bonus" />

          <${FlagPicker} label="Preferred Flags" codes=${getIn(cfg, 'language.preferred_flags', [])}
            onChange=${(codes) => setCfgPath('language.preferred_flags', codes)} />
          <${FlagPicker} label="Excluded Flags" hint="Torrents matching these flags are filtered out"
            codes=${getIn(cfg, 'language.excluded_flags', [])}
            onChange=${(codes) => setCfgPath('language.excluded_flags', codes)} />

          <div class="small-text upper bold" style="opacity:.6;margin:10px 0 6px">Quality Scoring Presets</div>
          <div class="row wrap" style="gap:6px;margin-bottom:10px">
            ${Object.entries(QUALITY_PRESETS).map(([key, p]) => html`
              <button type="button" class=${`small ${activePreset === key ? 'primary' : 'border'}`}
                onClick=${() => setCfg((prev) => ({
                  ...prev,
                  quality_scoring: {
                    movies: { ...QUALITY_MOVIE_DEFAULTS, ...p.movies },
                    tv: { ...QUALITY_TV_DEFAULTS, ...p.tv },
                  },
                }))}>${p.label}</button>
            `)}
          </div>

          <div class="tabs" style="margin-bottom:10px">
            <a class=${qProfile === 'movies' ? 'active' : ''} onClick=${() => setQProfile('movies')}>Movies</a>
            <a class=${qProfile === 'tv' ? 'active' : ''} onClick=${() => setQProfile('tv')}>TV Series</a>
          </div>

          ${isAdvanced && html`
            <div class="grid" style="margin-top:8px">
              <div class="s6"><${InputField} label="Language Bonus — Movies" type="number" value=${qMovies.preferred_language}
                onInput=${(v) => setCfgPath('quality_scoring.movies.preferred_language', v)}
                onBlur=${(v) => setCfgIntBlur('quality_scoring.movies.preferred_language', v, 60)} /></div>
              <div class="s6"><${InputField} label="Language Bonus — TV" type="number" value=${qTV.preferred_language}
                onInput=${(v) => setCfgPath('quality_scoring.tv.preferred_language', v)}
                onBlur=${(v) => setCfgIntBlur('quality_scoring.tv.preferred_language', v, 40)} /></div>
            </div>

            ${qProfile === 'movies'
              ? html`
                  <div class="grid">
                    ${[
                      ['res_4k', '4K'], ['res_1080p', '1080p'], ['dolby_vision', 'Dolby Vision'], ['hdr', 'HDR'],
                      ['atmos', 'Atmos'], ['audio_5_1', '5.1'], ['stereo_penalty', 'Stereo penalty'], ['remux', 'Remux'],
                      ['seeder_cap', 'Seeder cap'],
                    ].map(([k, lbl]) => html`
                      <div class="s6 m4"><${InputField} label=${lbl} type="number" value=${qMovies[k]}
                        onInput=${(v) => setCfgPath(`quality_scoring.movies.${k}`, v)}
                        onBlur=${(v) => setCfgIntBlur(`quality_scoring.movies.${k}`, v, QUALITY_MOVIE_DEFAULTS[k])} /></div>
                    `)}
                  </div>
                  <details>
                    <summary class="small-text bold" style="cursor:pointer;margin:6px 0">Filters</summary>
                    <div class="grid" style="margin-top:8px">
                      ${[
                        ['min_seeders', 'Min seeders'], ['min_4k_gb', 'Min 4K (GB)'], ['max_4k_gb', 'Max 4K (GB)'],
                        ['min_1080p_gb', 'Min 1080p (GB)'], ['max_1080p_gb', 'Max 1080p (GB)'], ['unknown_size_4k_penalty', 'Unknown 4K penalty'],
                      ].map(([k, lbl]) => html`
                        <div class="s6 m4"><${InputField} label=${lbl} type="number" value=${qMovies[k]}
                          onInput=${(v) => setCfgPath(`quality_scoring.movies.${k}`, v)}
                          onBlur=${(v) => setCfgIntBlur(`quality_scoring.movies.${k}`, v, QUALITY_MOVIE_DEFAULTS[k])} /></div>
                      `)}
                    </div>
                  </details>
                `
              : html`
                  <div class="grid">
                    ${[
                      ['res_4k', '4K'], ['res_1080p', '1080p'], ['dolby_vision', 'Dolby Vision'], ['hdr', 'HDR'],
                      ['atmos', 'Atmos'], ['audio_5_1', '5.1'], ['fullpack', 'Full Season Pack'],
                      ['seeder_tier_100', '100+ Seeders'], ['seeder_tier_50', '50+ Seeders'], ['seeder_tier_20', '20+ Seeders'],
                    ].map(([k, lbl]) => html`
                      <div class="s6 m4"><${InputField} label=${lbl} type="number" value=${qTV[k]}
                        onInput=${(v) => setCfgPath(`quality_scoring.tv.${k}`, v)}
                        onBlur=${(v) => setCfgIntBlur(`quality_scoring.tv.${k}`, v, QUALITY_TV_DEFAULTS[k])} /></div>
                    `)}
                  </div>
                  <details>
                    <summary class="small-text bold" style="cursor:pointer;margin:6px 0">Filters</summary>
                    <div class="grid" style="margin-top:8px">
                      ${[
                        ['min_seeders', 'Min seeders'], ['min_seeders_4k', 'Min seeders 4K'], ['season_skip_score', 'Season Skip Score'],
                      ].map(([k, lbl]) => html`
                        <div class="s6 m4"><${InputField} label=${lbl} type="number" value=${qTV[k]}
                          onInput=${(v) => setCfgPath(`quality_scoring.tv.${k}`, v)}
                          onBlur=${(v) => setCfgIntBlur(`quality_scoring.tv.${k}`, v, QUALITY_TV_DEFAULTS[k])} /></div>
                      `)}
                    </div>
                  </details>
                `}
          `}

          <div class="small-text upper bold" style="opacity:.6;margin:12px 0 6px">Preview — what wins right now</div>
          ${previewRows.map((r, i) => html`
            <div class="row middle-align strata-subcard round"
              style=${i === 0 ? 'padding:7px 10px;margin-bottom:6px;border:1px solid var(--primary) !important' : 'padding:7px 10px;margin-bottom:6px'}>
              <b style=${{ width: '18px', color: i === 0 ? 'var(--primary)' : 'var(--tone-muted)' }}>${i === 0 ? '★' : i + 1}</b>
              <div class="max" style="min-width:0">
                <div class="small-text bold truncate">${r.title}</div>
                <div class="small-text" style="opacity:.6;font-size:11px">${r.comps.map((c) => `${c.label} ${c.value >= 0 ? '+' : ''}${c.value}`).join(' · ')}</div>
              </div>
              ${r.sizeGB != null && html`<span class="small-text mono" style="opacity:.65">${r.sizeGB.toFixed(1)} GB</span>`}
              <b class="mono">${r.score}</b>
            </div>
          `)}
        </article>

        <article class="round strata-card">
          <h6>Sync Scheduler</h6>
          <${ToggleRow} label="Enable Scheduler" hint="Automatic background synchronization"
            checked=${schedEnabled}
            onChange=${(v) => setCfgPath('scheduler.enabled', v)} />

          ${[
            ['movies', 'Movies Sync', moviesDays, moviesTime],
            ['tv', 'TV Series Sync', tvDays, tvTime],
          ].map(([job, title, days, tval]) => html`
            <div class="small-divider" style="margin:10px 0"></div>
            <div class="row wrap middle-align" style="gap:10px;margin-bottom:8px">
              <b class="max">${title}</b>
              <label class="switch small">
                <input type="checkbox" checked=${getIn(cfg, `discovery.${job}`, job === 'movies')}
                  onChange=${(e) => { const n = setIn(cfg, `discovery.${job}`, e.currentTarget.checked); setCfg(n); saveSyncModes(cfg, n); }} />
                <span></span>
              </label><span class="small-text">Discovery</span>
              <label class="switch small">
                <input type="checkbox" checked=${getIn(cfg, `upgrade.${job}`, true)}
                  onChange=${(e) => { const n = setIn(cfg, `upgrade.${job}`, e.currentTarget.checked); setCfg(n); saveSyncModes(cfg, n); }} />
                <span></span>
              </label><span class="small-text">Upgrade</span>
              ${schedRT[job]?.running
                ? html`<button type="button" class="small error" disabled=${!!busyJobs[job]} onClick=${() => schedTrigger(job, 'stop')}>⏹ Stop</button>`
                : html`<button type="button" class="small border" disabled=${!!busyJobs[job]} onClick=${() => schedTrigger(job, 'run')}>▶ Run now</button>`}
            </div>
            <div class="row wrap middle-align" style=${{ gap: '6px', marginBottom: '8px', opacity: schedEnabled ? 1 : 0.45, pointerEvents: schedEnabled ? 'auto' : 'none' }}>
              ${DAY_LABELS.map((dl, idx) => {
                const sel = days.includes(idx);
                const conflict = (job === 'movies' ? tvDays : moviesDays).includes(idx) && !sel && moviesTime === tvTime;
                return html`
                  <button type="button" disabled=${!schedEnabled} class=${`small ${sel ? 'primary' : (conflict ? 'error' : 'border')}`}
                    style="padding:0 10px;min-width:44px" onClick=${() => toggleDay(job, idx)}>${dl}</button>
                `;
              })}
              <span class="max"></span>
              <div class="field border small no-margin" style="width:115px">
                <input type="time" disabled=${!schedEnabled} value=${tval} onInput=${(e) => {
                  const [hh, mm] = (e.currentTarget.value || '03:00').split(':');
                  setCfg((prev) => setIn(setIn(prev, `scheduler.${job}_sync.hour`, parseIntOr(hh, 0)), `scheduler.${job}_sync.minute`, parseIntOr(mm, 0)));
                }} />
              </div>
            </div>
            <div>${renderSchedMeta(job)}</div>
          `)}

          <div class="small-divider" style="margin:10px 0"></div>
          <div class="row wrap middle-align" style="gap:10px">
            <div class="max">
              <div><b>Watchlist Sync</b></div>
              ${renderSchedMeta('watchlist')}
            </div>
            <${Dropdown}
              compact=${true}
              width="130px"
              disabled=${!schedEnabled}
              value=${String(getIn(cfg, 'scheduler.watchlist_sync.interval_hours', 1))}
              options=${[1, 2, 3, 4, 6, 8, 12, 24].map((h) => [String(h), `Every ${h}h`])}
              onChange=${(v) => setCfgPath('scheduler.watchlist_sync.interval_hours', parseIntOr(v, 1))}
            />
            ${schedRT.watchlist?.running
              ? html`<button type="button" class="small error" disabled=${!!busyJobs.watchlist} onClick=${() => schedTrigger('watchlist', 'stop')}>⏹ Stop</button>`
              : html`<button type="button" class="small border" disabled=${!!busyJobs.watchlist} onClick=${() => schedTrigger('watchlist', 'run')}>▶ Run now</button>`}
          </div>
        </article>
      </div>
    </div>
  `;
}
