import { html } from 'htm/preact';
import { useState, useEffect, useRef } from 'preact/hooks';
import {
  health,
  usmaBudgets,
  activeStreamKeys,
  getStreamSignal,
  scheduler,
  appVersion,
  optimisticKillStream,
  optimisticSchedulerAction,
} from './store.js';
import {
  subscribeFrame,
  getRenderTimeMs,
  sampleGlobalMetrics,
  sampleStreamMetrics,
} from './playout.js';
import { SpeedChart } from './SpeedChart.js';
import { LogsPanel } from './LogsPanel.js';

function fmtSize(b) {
  if (!b || b < 1024) return '0 B';
  const u = ['B', 'KB', 'MB', 'GB', 'TB'];
  let i = 0, v = b;
  while (v >= 1024 && i < u.length - 1) { v /= 1024; i++; }
  return `${v.toFixed(1)} ${u[i]}`;
}

function trunc(t, n) {
  return t && t.length > n ? `${t.slice(0, n)}...` : (t || '--');
}

function formatCpu(v) {
  return v == null ? '--%' : `${v.toFixed(1)}%`;
}

function CpuValue({ fallbackCpu }) {
  const spanRef = useRef(null);
  const lastTxtRef = useRef('');
  const fallbackRef = useRef(fallbackCpu);
  fallbackRef.current = fallbackCpu;

  const init = sampleGlobalMetrics()?.cpu ?? fallbackCpu;
  const initTxt = formatCpu(init);
  lastTxtRef.current = initTxt;

  useEffect(() => {
    return subscribeFrame((renderMs) => {
      const s = sampleGlobalMetrics(renderMs);
      const txt = formatCpu(s ? s.cpu : fallbackRef.current);
      if (spanRef.current && txt !== lastTxtRef.current) {
        lastTxtRef.current = txt;
        spanRef.current.textContent = txt;
      }
    });
  }, []);

  return html`<span ref=${spanRef} class="mono">${initTxt}</span>`;
}

function useAnimatedStreams(keys) {
  const [items, setItems] = useState(() =>
    (keys || []).map((key) => ({
      key,
      lastData: getStreamSignal(key).peek(),
      phase: 'open',
    }))
  );
  const itemsRef = useRef(items);
  itemsRef.current = items;

  const leaveTimersRef = useRef(new Map());
  const enterRafsRef = useRef(new Map());

  useEffect(() => {
    const activeKeys = keys || [];
    const activeSet = new Set(activeKeys);
    const prev = itemsRef.current;

    const next = [];
    const seen = new Set();
    let changed = false;

    for (const item of prev) {
      if (activeSet.has(item.key)) {
        seen.add(item.key);
        if (item.phase === 'leaving') {
          const timer = leaveTimersRef.current.get(item.key);
          if (timer != null) {
            clearTimeout(timer);
            leaveTimersRef.current.delete(item.key);
          }
          next.push({
            key: item.key,
            lastData: getStreamSignal(item.key).peek() || item.lastData,
            phase: 'open',
          });
          changed = true;
        } else {
          next.push(item);
        }
      } else {
        if (item.phase !== 'leaving') {
          const raf = enterRafsRef.current.get(item.key);
          if (raf != null) {
            cancelAnimationFrame(raf.r1);
            if (raf.r2 != null) cancelAnimationFrame(raf.r2);
            enterRafsRef.current.delete(item.key);
          }
          const key = item.key;
          const snap = getStreamSignal(key).peek() || item.lastData;
          const timer = setTimeout(() => {
            leaveTimersRef.current.delete(key);
            setItems((cur) => {
              const filtered = cur.filter((x) => x.key !== key);
              itemsRef.current = filtered;
              return filtered;
            });
          }, 290);
          leaveTimersRef.current.set(key, timer);
          next.push({ key, lastData: snap, phase: 'leaving' });
          changed = true;
        } else {
          next.push(item);
        }
      }
    }

    const toEnter = [];
    for (const key of activeKeys) {
      if (!seen.has(key)) {
        next.push({ key, lastData: getStreamSignal(key).peek(), phase: 'entering' });
        toEnter.push(key);
        changed = true;
      }
    }

    if (changed) {
      itemsRef.current = next;
      setItems(next);
    }

    for (const key of toEnter) {
      const entry = { r1: 0, r2: null };
      entry.r1 = requestAnimationFrame(() => {
        entry.r2 = requestAnimationFrame(() => {
          enterRafsRef.current.delete(key);
          setItems((cur) => {
            let updated = false;
            const mapped = cur.map((x) => {
              if (x.key === key && x.phase === 'entering') {
                updated = true;
                return { ...x, phase: 'open' };
              }
              return x;
            });
            if (updated) itemsRef.current = mapped;
            return updated ? mapped : cur;
          });
        });
      });
      enterRafsRef.current.set(key, entry);
    }
  }, [keys]);

  useEffect(() => {
    return () => {
      for (const timer of leaveTimersRef.current.values()) clearTimeout(timer);
      leaveTimersRef.current.clear();
      for (const raf of enterRafsRef.current.values()) {
        cancelAnimationFrame(raf.r1);
        if (raf.r2 != null) cancelAnimationFrame(raf.r2);
      }
      enterRafsRef.current.clear();
    };
  }, []);

  return items;
}

function LayerHeader() {
  const h = health.value || {};
  const fuseBudget = h.fuse_budget_mb || h.usma_fuse_budget_mb || 384;
  const swarmBudget = h.swarm_budget_mb || h.usma_swarm_budget_mb || 128;
  const msList = h.media_servers;
  const primaryMS = Array.isArray(msList) && msList.length ? msList[0] : null;

  return html`
    <div class="s12 m6 l3">
      <article class="round strata-card" style="height:100%">
        <div class="row middle-align" style="margin-bottom:8px">
          <span class="small-text upper max" style="color:var(--tone-muted)">SwarmLayer</span>
          <span class=${`dot ${h.swarm?.ok ? 'dot-ok dot-pulse-1' : 'dot-err'}`}></span>
          <b class="small-text">${h.swarm?.ok ? 'Online' : (h.swarm?.message || 'down')}</b>
        </div>
        <div class="row small-text" style="margin-bottom:3px">
          <span class="max" style="color:var(--tone-muted)">Torrents</span>
          <span class="mono">${h.active_count ?? 0} active / ${h.total_torrents ?? 0} total</span>
        </div>
        <div class="row small-text" style="margin-bottom:3px">
          <span class="max" style="color:var(--tone-muted)">Peers / Seeds</span>
          <span class="mono">${h.total_peers ?? 0} · ${h.total_seeders ?? 0}</span>
        </div>
        <div class="row small-text" title=${`${h.ip_blocklist_ips ?? 0} distinct addresses, ${h.ip_blocklist_rejections ?? 0} rejections`}>
          <span class="max" style="color:var(--tone-muted)">Banned / Blocklist</span>
          <span class="mono">${h.banned_peers ?? 0} / ${h.ip_blocklist_ips ?? 0}</span>
        </div>
      </article>
    </div>

    <div class="s12 m6 l3">
      <article class="round strata-card" style="height:100%">
        <div class="row middle-align" style="margin-bottom:8px">
          <span class="small-text upper max" style="color:var(--tone-muted)">FuseLayer</span>
          <span class=${`dot ${h.fuse?.ok ? 'dot-ok dot-pulse-2' : 'dot-err'}`}></span>
          <b class="small-text">${h.fuse?.ok ? (h.fuse?.message || 'Online') : (h.fuse?.message || 'down')}</b>
        </div>
        <div class="row small-text" style="gap:8px;margin-bottom:3px">
          <span class="max" style="color:var(--tone-muted)">Real path</span>
          <span class="mono">${h.source_path || '—'}</span>
        </div>
        <div class="row small-text" style="gap:8px;margin-bottom:3px">
          <span class="max" style="color:var(--tone-muted)">Virtual path</span>
          <span class="mono">${h.fuse_mount_path || '—'}</span>
        </div>
        <div class="row small-text" style="gap:8px;margin-bottom:3px">
          <span class="max" style="color:var(--tone-muted)">USMA</span>
          <span class="mono">${fuseBudget.toFixed(0)}/${swarmBudget.toFixed(0)} MB</span>
        </div>
        <div class="row small-text" style="gap:8px">
          <span class="max" style="color:var(--tone-muted)">Hit rate</span>
          <span class="mono">${h.cache_hit_rate_pct == null ? '—' : `${h.cache_hit_rate_pct.toFixed(1)}%`}</span>
        </div>
      </article>
    </div>

    <div class="s12 m6 l3">
      <article class="round strata-card" style="height:100%">
        <div class="row middle-align" style="margin-bottom:8px">
          <span class="small-text upper max" style="color:var(--tone-muted)">MediaLayer</span>
          ${!msList
            ? html`<span class="dot dot-muted"></span><b class="small-text" style="color:var(--tone-muted)">checking...</b>`
            : (!primaryMS
              ? html`<span class="dot dot-muted"></span><b class="small-text" style="color:var(--tone-muted)">not active</b>`
              : html`<span class=${`dot ${primaryMS.ok ? 'dot-ok dot-pulse-3' : 'dot-err'}`}></span><b class="small-text mono">${primaryMS.ok ? (primaryMS.latency_ms ? `${primaryMS.latency_ms}ms` : (primaryMS.message || 'Online')) : (primaryMS.message || 'down')}</b>`)}
        </div>
        ${primaryMS && html`
          <div class="row small-text" style="margin-bottom:3px">
            <span class="max" style="color:var(--tone-muted)">Type</span>
            <span class="mono">${primaryMS.product || 'Media Server'}</span>
          </div>
          ${primaryMS.name && html`
            <div class="row small-text" style="margin-bottom:3px">
              <span class="max" style="color:var(--tone-muted)">Server</span>
              <span class="mono truncate" style="max-width:160px" title=${primaryMS.name}>${primaryMS.name}</span>
            </div>
          `}
          ${msList.slice(1).map((m) => html`
            <div class="row middle-align small-text" style="gap:6px;margin-top:3px">
              <span class=${`dot ${m.ok ? 'dot-ok' : 'dot-err'}`} style="width:7px;height:7px"></span>
              <span class="max truncate" style="color:var(--tone-muted)">${m.product || 'Media Server'}${m.name ? ` · ${m.name}` : ''}</span>
              <span class="mono">${m.ok ? (m.latency_ms ? `${m.latency_ms}ms` : (m.message || 'Online')) : (m.message || 'down')}</span>
            </div>
          `)}
        `}
      </article>
    </div>

    <div class="s12 m6 l3">
      <article class="round strata-card" style="height:100%">
        <div class="row middle-align" style="margin-bottom:8px">
          <span class="small-text upper max" style="color:var(--tone-muted)">System</span>
          <span class="small-text mono" style="color:var(--tone-muted)">${h.uptime || '--'}</span>
        </div>
        <div class="row small-text" style="margin-bottom:3px"><span class="max" style="color:var(--tone-muted)">CPU</span><${CpuValue} fallbackCpu=${h.cpu_pct} /></div>
        <div class="row small-text" style="margin-bottom:3px"><span class="max" style="color:var(--tone-muted)">RAM</span><span class="mono">${h.ram_pct != null ? h.ram_pct.toFixed(1) : '--'}%</span></div>
        <div class="row small-text"><span class="max" style="color:var(--tone-muted)">Disk</span><span class="mono">${h.disk_free_gb != null ? h.disk_free_gb.toFixed(1) : '--'} GB free</span></div>
      </article>
    </div>
  `;
}

function TotalSpeedBadge() {
  const spanRef = useRef(null);
  const lastTxtRef = useRef('');

  const initVal = sampleGlobalMetrics()?.totalMbps ?? health.peek()?.download_mbps ?? 0;
  const initTxt = `${initVal.toFixed(1)} Mbps`;
  lastTxtRef.current = initTxt;

  useEffect(() => {
    return subscribeFrame((renderMs) => {
      const s = sampleGlobalMetrics(renderMs);
      const val = s ? s.totalMbps : (health.peek()?.download_mbps ?? 0);
      const txt = `${val.toFixed(1)} Mbps`;
      if (spanRef.current && txt !== lastTxtRef.current) {
        lastTxtRef.current = txt;
        spanRef.current.textContent = txt;
      }
    });
  }, []);

  return html`<span ref=${spanRef} class="mono small-text" style="color:var(--tone-muted)">${initTxt}</span>`;
}

function computeCardMetrics(sample, meta) {
  const mbps = sample.mbps || 0;
  const isActiveSpeed = mbps >= 0.08;
  const speedTxt = isActiveSpeed
    ? `${mbps.toFixed(1)} Mbps`
    : (meta.status === 'streaming' ? 'Streaming' : 'Idle');

  const fuseBudget = meta.fuseBudget || 384;
  const l1Active = sample.l1Active || 0;
  const l1Rewind = sample.l1Rewind || 0;
  const l1Stale = sample.l1Stale || 0;
  const l1Total = l1Active + l1Rewind + l1Stale;
  const stalePct = fuseBudget > 0 ? Math.min(100, Math.max(0, (l1Stale / fuseBudget) * 100)) : 0;
  const rewindPct = fuseBudget > 0 ? Math.min(100 - stalePct, Math.max(0, (l1Rewind / fuseBudget) * 100)) : 0;
  const activePct = fuseBudget > 0 ? Math.min(100 - stalePct - rewindPct, Math.max(0, (l1Active / fuseBudget) * 100)) : 0;
  const l1Header = `${l1Total.toFixed(0)} / ${fuseBudget.toFixed(0)} MB`;
  const l1Footer = `Active ${l1Active.toFixed(0)} MB · Rewind ${l1Rewind.toFixed(0)} MB · Stale ${l1Stale.toFixed(0)} MB`;

  const l2Budget = sample.l2Budget || meta.swarmBudget || 128;
  const l2Filled = sample.l2Filled || 0;
  const l2Pct = l2Budget > 0 ? Math.min(100, Math.max(0, (l2Filled / l2Budget) * 100)) : 0;
  const l2BasePct = Math.min(l2Pct, 72);
  const l2WarnPct = Math.max(0, Math.min(l2Pct, 85) - 72);
  const l2CritPct = Math.max(0, Math.min(l2Pct, 100) - 85);
  const l2Header = `${l2Filled.toFixed(1)} / ${l2Budget.toFixed(0)} MB`;
  const l2Footer = `Filled ${l2Pct.toFixed(0)}% · Pieces ${meta.l2Pieces ?? 0} · 72% / 85%`;

  return {
    speedTxt,
    isActiveSpeed,
    l1Header,
    stalePct,
    rewindPct,
    activePct,
    l1Footer,
    l2Header,
    l2BasePct,
    l2WarnPct,
    l2CritPct,
    l2Footer,
  };
}

function StreamCard({ streamKey, fallbackData }) {
  const t = getStreamSignal(streamKey).value || fallbackData;
  const { fuse: fuseBudget, swarm: swarmBudget } = usmaBudgets.value;

  const speedRef = useRef(null);
  const l1HeaderRef = useRef(null);
  const l1StaleRef = useRef(null);
  const l1RewindRef = useRef(null);
  const l1ActiveRef = useRef(null);
  const l1FooterRef = useRef(null);
  const l2HeaderRef = useRef(null);
  const l2BaseRef = useRef(null);
  const l2WarnRef = useRef(null);
  const l2CritRef = useRef(null);
  const l2FooterRef = useRef(null);

  const metaRef = useRef({
    status: 'idle',
    fuseBudget: 384,
    swarmBudget: 128,
    l2Pieces: 0,
  });
  const domCacheRef = useRef({});

  metaRef.current = {
    status: t ? t.status : 'idle',
    fuseBudget,
    swarmBudget,
    l2Pieces: t ? (t.l2_pieces ?? 0) : 0,
  };

  useEffect(() => {
    return subscribeFrame((renderMs) => {
      const s = sampleStreamMetrics(streamKey, renderMs);
      if (!s) return;
      const m = computeCardMetrics(s, metaRef.current);
      const c = domCacheRef.current;

      if (speedRef.current) {
        if (m.speedTxt !== c.speedTxt) {
          c.speedTxt = m.speedTxt;
          speedRef.current.textContent = m.speedTxt;
        }
        if (m.isActiveSpeed !== c.isActiveSpeed) {
          c.isActiveSpeed = m.isActiveSpeed;
          speedRef.current.style.color = m.isActiveSpeed ? 'var(--tone-ok)' : 'var(--tone-muted)';
        }
      }

      if (l1HeaderRef.current && m.l1Header !== c.l1Header) {
        c.l1Header = m.l1Header;
        l1HeaderRef.current.textContent = m.l1Header;
      }
      if (l1FooterRef.current && m.l1Footer !== c.l1Footer) {
        c.l1Footer = m.l1Footer;
        l1FooterRef.current.textContent = m.l1Footer;
      }

      const staleW = `${m.stalePct.toFixed(2)}%`;
      if (l1StaleRef.current && staleW !== c.staleW) {
        c.staleW = staleW;
        l1StaleRef.current.style.width = staleW;
      }
      const rewindW = `${m.rewindPct.toFixed(2)}%`;
      if (l1RewindRef.current && rewindW !== c.rewindW) {
        c.rewindW = rewindW;
        l1RewindRef.current.style.width = rewindW;
      }
      const activeW = `${m.activePct.toFixed(2)}%`;
      if (l1ActiveRef.current && activeW !== c.activeW) {
        c.activeW = activeW;
        l1ActiveRef.current.style.width = activeW;
      }

      if (l2HeaderRef.current && m.l2Header !== c.l2Header) {
        c.l2Header = m.l2Header;
        l2HeaderRef.current.textContent = m.l2Header;
      }
      if (l2FooterRef.current && m.l2Footer !== c.l2Footer) {
        c.l2Footer = m.l2Footer;
        l2FooterRef.current.textContent = m.l2Footer;
      }

      const l2BaseW = `${m.l2BasePct.toFixed(2)}%`;
      if (l2BaseRef.current && l2BaseW !== c.l2BaseW) {
        c.l2BaseW = l2BaseW;
        l2BaseRef.current.style.width = l2BaseW;
      }
      const l2WarnW = `${m.l2WarnPct.toFixed(2)}%`;
      if (l2WarnRef.current && l2WarnW !== c.l2WarnW) {
        c.l2WarnW = l2WarnW;
        l2WarnRef.current.style.width = l2WarnW;
      }
      const l2CritW = `${m.l2CritPct.toFixed(2)}%`;
      if (l2CritRef.current && l2CritW !== c.l2CritW) {
        c.l2CritW = l2CritW;
        l2CritRef.current.style.width = l2CritW;
      }
    });
  }, [streamKey]);

  if (!t) return null;

  const isLive = t.speed_mbs > 0.01 || t.is_priority;
  const curSample = sampleStreamMetrics(streamKey, getRenderTimeMs()) || {
    mbps: (t.speed_mbs || 0) * 8,
    l1Active: t.l1_active_mb || 0,
    l1Rewind: t.l1_rewind_mb || 0,
    l1Stale: t.l1_stale_mb || 0,
    l2Filled: t.l2_filled_mb || 0,
    l2Budget: t.l2_budget_mb || 0,
  };
  const m = computeCardMetrics(curSample, metaRef.current);

  const staleW = `${m.stalePct.toFixed(2)}%`;
  const rewindW = `${m.rewindPct.toFixed(2)}%`;
  const activeW = `${m.activePct.toFixed(2)}%`;
  const l2BaseW = `${m.l2BasePct.toFixed(2)}%`;
  const l2WarnW = `${m.l2WarnPct.toFixed(2)}%`;
  const l2CritW = `${m.l2CritPct.toFixed(2)}%`;

  domCacheRef.current = {
    speedTxt: m.speedTxt,
    isActiveSpeed: m.isActiveSpeed,
    l1Header: m.l1Header,
    l1Footer: m.l1Footer,
    staleW,
    rewindW,
    activeW,
    l2Header: m.l2Header,
    l2Footer: m.l2Footer,
    l2BaseW,
    l2WarnW,
    l2CritW,
  };

  const title = t.clean_title || t.title || (t.hash ? `Torrent [${t.hash.slice(0, 8)}]` : '--');
  const throttleEngaged = !!t.throttle_engaged;
  const throttlePct = t.throttle_pct ?? 0;
  const throttleText = !throttleEngaged
    ? 'Throttle OFF'
    : (throttlePct <= -100 ? 'Throttle STOP' : `Throttle ${throttlePct > 0 ? '+' : ''}${throttlePct}%`);
  const throttleColor = !throttleEngaged
    ? 'var(--tone-muted)'
    : (throttlePct < 0 ? 'var(--tone-warn)' : 'var(--on-surface)');

  return html`
    <article class=${`round strata-subcard ${isLive ? '' : 'dimmed'}`} style="padding:12px 14px">
      <div class="row middle-align" style="gap:12px">
        ${t.poster && html`<img class="stream-poster" src=${t.poster} onError=${(e) => { e.currentTarget.style.display = 'none'; }} />`}
        <div class="max" style="min-width:0">
          <div class="bold truncate">${trunc(title, 68)}${t.year ? ` (${t.year})` : ''}</div>
          <div class="small-text mono" style="color:var(--tone-muted)">${(t.hash || '').slice(0, 8)} · ${fmtSize(t.size)}</div>
          <div class="row wrap" style="gap:6px;margin-top:5px">
            ${t.is_4k && html`<span class="tag-pill">4K</span>`}
            ${!t.is_4k && t.is_1080p && html`<span class="tag-pill">1080p</span>`}
            ${t.is_dv && html`<span class="tag-pill">DV</span>`}
            ${!t.is_dv && t.is_hdr && html`<span class="tag-pill">HDR</span>`}
            ${t.audio && html`<span class="tag-pill">${t.audio}${t.channels ? ` ${t.channels}` : ''}</span>`}
            ${t.is_priority && html`<span class="tag-pill priority">Priority</span>`}
            ${t.shield_mode === 'strict' && html`<span class="tag-pill strict">STRICT</span>`}
          </div>
        </div>
        <div class="right-align" style="flex-shrink:0">
          <div ref=${speedRef} class="bold mono" style=${{ color: m.isActiveSpeed ? 'var(--tone-ok)' : 'var(--tone-muted)' }}>${m.speedTxt}</div>
          <div class="small-text mono" style="color:var(--tone-muted)">${t.peers} · ${t.seeders} <span style="font-size:10px">peers · seeds</span></div>
          <div class="small-text mono" style=${{ color: throttleColor, fontSize: '11px' }}>${throttleText}</div>
        </div>
        <button class="circle transparent small" title="Kill stream" onClick=${() => optimisticKillStream(t.hash)}>✕</button>
      </div>

      <div class="small-divider" style="margin:10px 0"></div>

      <div class="grid">
        <div class="s12 l7">
          <${SpeedChart} history=${t.speed_history || []} events=${t.shield_events || []} height=${108} />
          <div class="row wrap middle-align small-text" style="gap:10px;margin-top:6px;color:var(--tone-muted)">
            <span><span class="dot" style="background:#f97316;margin-right:5px"></span>Adaptive Shield</span>
            <span><span style="display:inline-block;width:14px;height:7px;border-radius:3px;background:rgba(234,179,8,.55);margin-right:5px"></span>Strict Mode</span>
            <span class="max"></span>
            <span class="mono" style="font-size:11px">Shield: ${t.shield_mode === 'strict' ? 'STRICT' : 'FAST'}</span>
          </div>
        </div>

        <div class="s12 l5" style="display:flex;flex-direction:column;justify-content:center;gap:12px">
          <div>
            <div class="row middle-align small-text" style="margin-bottom:5px">
              <b class="max">L1 Buffer</b>
              <span ref=${l1HeaderRef} class="mono" style="color:var(--tone-muted)">${m.l1Header}</span>
            </div>
            <div class="bar-track">
              <div ref=${l1StaleRef} class="bar-seg" title="Stale" style=${{ width: staleW, background: 'var(--bar-stale)' }}></div>
              <div ref=${l1RewindRef} class="bar-seg" title="Rewind" style=${{ width: rewindW, background: 'var(--bar-rewind)' }}></div>
              <div ref=${l1ActiveRef} class="bar-seg" title="Active" style=${{ width: activeW, background: 'var(--bar-active)' }}></div>
            </div>
            <div ref=${l1FooterRef} class="small-text mono" style="margin-top:5px;color:var(--tone-muted)">${m.l1Footer}</div>
          </div>

          <div>
            <div class="row middle-align small-text" style="margin-bottom:5px">
              <b class="max">L2 Buffer</b>
              <span ref=${l2HeaderRef} class="mono" style="color:var(--tone-muted)">${m.l2Header}</span>
            </div>
            <div class="bar-track">
              <div ref=${l2BaseRef} class="bar-seg" title="L2 Normal (0–72%)" style=${{ width: l2BaseW, background: 'var(--bar-active)' }}></div>
              <div ref=${l2WarnRef} class="bar-seg" title="L2 High (72–85%)" style=${{ width: l2WarnW, background: 'var(--tone-warn)' }}></div>
              <div ref=${l2CritRef} class="bar-seg" title="L2 Soft Throttle (>85%)" style=${{ width: l2CritW, background: 'var(--tone-err)' }}></div>
            </div>
            <div ref=${l2FooterRef} class="small-text mono" style="margin-top:5px;color:var(--tone-muted)">${m.l2Footer}</div>
          </div>
        </div>
      </div>
    </article>
  `;
}

function ActiveStreams() {
  const keys = activeStreamKeys.value || [];
  const animatedStreams = useAnimatedStreams(keys);

  return html`
    <div class="s12">
      <article class="round strata-card">
        <div class="row middle-align" style="margin-bottom:10px">
          <div class="row middle-align max" style="gap:8px">
            <h6 class="small upper no-margin">Active Streams</h6>
          </div>
          ${keys.length > 1 && html`<${TotalSpeedBadge} />`}
        </div>

        ${!animatedStreams.length
          ? html`<div class="center-align small-text" style="color:var(--tone-muted);padding:10px 0">No active streams</div>`
          : html`<div>
              ${animatedStreams.map((item) => html`
                <div class=${`stream-collapse ${item.phase === 'open' ? 'open' : ''}`} key=${item.key}>
                  <div class="stream-collapse-inner">
                    <${StreamCard} streamKey=${item.key} fallbackData=${item.lastData} />
                  </div>
                </div>
              `)}
            </div>`}
      </article>
    </div>
  `;
}

function SchedulerCard() {
  const sched = scheduler.value || {};
  const schedOrder = ['movies', 'tv', 'watchlist'];
  const schedJobs = Object.entries(sched).sort(([a], [b]) => {
    const ia = schedOrder.indexOf(a), ib = schedOrder.indexOf(b);
    return (ia < 0 ? 99 : ia) - (ib < 0 ? 99 : ib);
  });

  return html`
    <div class="s12 m12 l6">
      <article class="round strata-card" style="height:100%">
        <div class="row middle-align" style="margin-bottom:10px">
          <h6 class="small upper max">Sync Scheduler</h6>
        </div>
        ${!schedJobs.length
          ? html`<div class="small-text" style="color:var(--tone-muted)">No jobs configured</div>`
          : schedJobs.map(([name, st]) => {
              const running = !!st.running;
              const status = running ? 'Running' : (st.last_status === 'ok' ? 'OK' : (st.last_status || 'Idle'));
              const next = st.next_run ? new Date(st.next_run).toLocaleTimeString() : '--';
              return html`
                <div class="row middle-align strata-subcard round" style="padding:8px 12px;margin-bottom:8px">
                  <span class=${`dot ${running ? 'dot-ok' : 'dot-muted'}`}></span>
                  <div class="max">
                    <span class="bold capitalize">${name}</span>
                    <span class="small-text" style="color:var(--tone-muted);margin-left:8px">${status} · Next: ${next}</span>
                    ${st.last_error && html`<div class="small-text" style="color:var(--tone-err)">${st.last_error}</div>`}
                  </div>
                  ${running
                    ? html`<button class="small error" onClick=${() => optimisticSchedulerAction(name, 'stop')}>Stop</button>`
                    : html`<button class="small border" onClick=${() => optimisticSchedulerAction(name, 'run')}>Run</button>`}
                </div>
              `;
            })}
      </article>
    </div>
  `;
}

function FooterBar() {
  const ver = appVersion.value;
  const verLabel = ver ? (ver.startsWith('v') ? ver : `v${ver}`) : '';

  return html`
    <div class="row small-text" style="color:var(--tone-muted);padding:12px 4px">
      <span class="max mono">${verLabel}</span>
      <span>Strata Unified Engine</span>
    </div>
  `;
}

export function Dashboard() {
  return html`
    <div class="grid">
      <${LayerHeader} />
      <${ActiveStreams} />
      <${SchedulerCard} />
      <div class="s12 m12 l6"><${LogsPanel} /></div>
    </div>
    <${FooterBar} />
  `;
}
