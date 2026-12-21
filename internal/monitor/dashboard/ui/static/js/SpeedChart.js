import { html } from 'htm/preact';
import { useEffect, useRef, useState } from 'preact/hooks';
import uPlot from 'uplot';
import { theme, pageVisible } from './store.js';
import { subscribeFrame, getRenderTimeMs, CHART_WINDOW_SEC } from './playout.js';

function readChartColors() {
  const cs = getComputedStyle(document.body);
  const get = (name, fallback) => cs.getPropertyValue(name).trim() || fallback;
  return {
    line: get('--chart-line', '#e4e4e7'),
    fillTop: get('--chart-fill-top', 'rgba(228, 228, 231, 0.22)'),
    fillBot: get('--chart-fill-bot', 'rgba(228, 228, 231, 0.01)'),
    grid: get('--chart-grid', 'rgba(255, 255, 255, 0.07)'),
    axis: get('--chart-axis', '#8e8e98'),
    pointStroke: get('--chart-point-stroke', '#141417'),
    shieldTrack: get('--shield-track', 'rgba(255, 255, 255, 0.06)'),
  };
}

function calcVisibleYMax(xs, ys, xMin, xMax) {
  let maxVal = 0;
  const lo = xMin - 2;
  const hi = xMax + 2;
  for (let i = 0; i < xs.length; i++) {
    const t = xs[i];
    if (t >= lo && t <= hi) {
      const v = ys[i];
      if (v > maxVal) maxVal = v;
    }
  }
  return Math.max(5, maxVal * 1.15);
}

function syncChartBuffers(buf, history) {
  const { xs, ys } = buf;
  if (!history || !history.length) {
    xs.length = 0;
    ys.length = 0;
    buf.lastSrc = history || null;
    buf.lastLen = 0;
    buf.lastT = -1;
    return [xs, ys];
  }
  if (history === buf.lastSrc) {
    return [xs, ys];
  }

  const len = history.length;
  const firstT = history[0].t / 1000;
  const lastPt = history[len - 1];
  const lastT = lastPt.t / 1000;

  // Fast incremental path: one new point appended
  if (len === buf.lastLen + 1 && xs.length === buf.lastLen && xs.length > 0 && firstT === xs[0]) {
    if (lastT > buf.lastT) {
      xs.push(lastT);
      ys.push(lastPt.v);
      buf.lastT = lastT;
    } else {
      ys[ys.length - 1] = lastPt.v;
    }
    buf.lastSrc = history;
    buf.lastLen = len;
    return [xs, ys];
  }

  // Fast incremental path: window shifted by one at 150-point cap
  if (len === buf.lastLen && xs.length === buf.lastLen && xs.length > 1) {
    if (firstT === xs[1] && lastT > buf.lastT) {
      xs.shift();
      ys.shift();
      xs.push(lastT);
      ys.push(lastPt.v);
      buf.lastT = lastT;
      buf.lastSrc = history;
      return [xs, ys];
    }
    if (firstT === xs[0] && (xs.length < 2 || history[len - 2].t / 1000 === xs[xs.length - 2]) && lastT === buf.lastT) {
      ys[ys.length - 1] = lastPt.v;
      buf.lastSrc = history;
      return [xs, ys];
    }
  }

  // Full in-place rebuild without allocating new arrays
  xs.length = 0;
  ys.length = 0;
  for (let i = 0; i < len; i++) {
    const t = history[i].t / 1000;
    const v = history[i].v;
    if (xs.length && t <= xs[xs.length - 1]) {
      ys[ys.length - 1] = v;
    } else {
      xs.push(t);
      ys.push(v);
    }
  }
  buf.lastSrc = history;
  buf.lastLen = len;
  buf.lastT = xs.length ? xs[xs.length - 1] : -1;
  return [xs, ys];
}

export function SpeedChart({ history = [], events = [], height = 112 } = {}) {
  const wrapRef = useRef(null);
  const shieldRef = useRef(null);
  const uRef = useRef(null);
  const historyRef = useRef(history);
  const eventsRef = useRef(events);
  const bufRef = useRef({ xs: [], ys: [], lastSrc: null, lastLen: 0, lastT: -1 });
  const colorsRef = useRef(readChartColors());
  const xRangeRef = useRef([0, CHART_WINDOW_SEC]);
  const yMaxRef = useRef(5);
  const yInitRef = useRef(false);
  const hoverRef = useRef(null);
  const [hover, setHover] = useState(null);

  historyRef.current = history;
  eventsRef.current = events;

  const curTheme = theme.value;
  const isVisible = pageVisible.value;

  useEffect(() => {
    const wrap = wrapRef.current;
    if (!wrap) return;

    const colors = readChartColors();
    colorsRef.current = colors;

    const getSize = () => ({
      width: Math.max(200, Math.floor(wrap.clientWidth || 360)),
      height,
    });

    const renderSec = getRenderTimeMs() / 1000;
    xRangeRef.current = [renderSec - CHART_WINDOW_SEC, renderSec];
    const initData = syncChartBuffers(bufRef.current, historyRef.current);
    yMaxRef.current = calcVisibleYMax(initData[0], initData[1], xRangeRef.current[0], xRangeRef.current[1]);
    yInitRef.current = initData[0].length > 0;

    const initSize = getSize();
    const splinePaths = uPlot.paths?.spline ? uPlot.paths.spline() : undefined;
    const opts = {
      width: initSize.width,
      height: initSize.height,
      padding: [4, 0, 2, 0],
      cursor: {
        drag: { x: false, y: false },
        points: { size: 7, fill: colors.line, stroke: colors.pointStroke, width: 2 },
      },
      scales: {
        x: {
          time: true,
          auto: false,
          range: (_u, min, max) => (Number.isFinite(min) && Number.isFinite(max) && max > min ? [min, max] : xRangeRef.current),
        },
        y: {
          auto: false,
          range: () => [0, yMaxRef.current],
        },
      },
      axes: [
        { show: false },
        { show: false },
      ],
      series: [
        {},
        {
          label: 'Mbps',
          stroke: colors.line,
          width: 2,
          paths: splinePaths,
          fill: (u) => {
            const top = u.bbox?.top;
            const h = u.bbox?.height;
            if (!Number.isFinite(top) || !Number.isFinite(h) || h <= 0) {
              return colors.fillTop;
            }
            const g = u.ctx.createLinearGradient(0, top, 0, top + h);
            g.addColorStop(0, colors.fillTop);
            g.addColorStop(1, colors.fillBot);
            return g;
          },
        },
      ],
      hooks: {
        setCursor: [
          (u) => {
            const idx = u.cursor.idx;
            if (idx == null || !u.data[0]?.length) {
              if (hoverRef.current !== null) {
                hoverRef.current = null;
                setHover(null);
              }
              return;
            }
            const t = u.data[0][idx];
            const v = u.data[1][idx];
            if (t == null || v == null) {
              if (hoverRef.current !== null) {
                hoverRef.current = null;
                setHover(null);
              }
              return;
            }
            const d = new Date(t * 1000);
            const ts = d.toLocaleTimeString();
            const dpr = window.devicePixelRatio || 1;
            const bboxLeft = u.bbox.left / dpr;
            const bboxTop = u.bbox.top / dpr;
            const left = Math.min(Math.max(8, bboxLeft + u.cursor.left + 12), (wrap.clientWidth || 300) - 135);
            const top = Math.max(4, bboxTop + u.cursor.top - 28);
            const text = `${v.toFixed(1)} Mbps · ${ts}`;
            const prev = hoverRef.current;
            if (prev && prev.left === left && prev.top === top && prev.text === text) {
              return;
            }
            const nextHover = { left, top, text };
            hoverRef.current = nextHover;
            setHover(nextHover);
          },
        ],
      },
    };

    const u = new uPlot(opts, initData, wrap);
    uRef.current = u;

    const syncSize = () => {
      if (!pageVisible.value || !uRef.current || !wrap) return;
      const sz = getSize();
      if (sz.width !== uRef.current.width || sz.height !== uRef.current.height) {
        uRef.current.setSize(sz);
      }
      const [xMin, xMax] = xRangeRef.current;
      drawShieldStrip(shieldRef.current, eventsRef.current, xMin * 1000, xMax * 1000);
    };

    const ro = new ResizeObserver(syncSize);
    ro.observe(wrap);
    const rafId = requestAnimationFrame(syncSize);

    if (pageVisible.value) {
      drawShieldStrip(shieldRef.current, eventsRef.current, xRangeRef.current[0] * 1000, xRangeRef.current[1] * 1000);
    }

    const unsubFrame = subscribeFrame((renderMs, dtSec) => {
      if (!uRef.current) return;
      const xMax = renderMs / 1000;
      const xMin = xMax - CHART_WINDOW_SEC;
      xRangeRef.current = [xMin, xMax];

      const targetY = calcVisibleYMax(bufRef.current.xs, bufRef.current.ys, xMin, xMax);
      if (!yInitRef.current && bufRef.current.xs.length > 0) {
        yMaxRef.current = targetY;
        yInitRef.current = true;
      } else {
        const k = 1 - Math.exp(-dtSec * 6);
        yMaxRef.current += (targetY - yMaxRef.current) * k;
      }

      uRef.current.batch(() => {
        uRef.current.setScale('x', { min: xMin, max: xMax });
        uRef.current.setScale('y', { min: 0, max: yMaxRef.current });
      });

      drawShieldStrip(shieldRef.current, eventsRef.current, xMin * 1000, xMax * 1000);
    });

    return () => {
      unsubFrame();
      cancelAnimationFrame(rafId);
      ro.disconnect();
      u.destroy();
      uRef.current = null;
    };
  }, [curTheme, height]);

  useEffect(() => {
    historyRef.current = history;
    eventsRef.current = events;
    const data = syncChartBuffers(bufRef.current, history);
    if (!isVisible) return;
    if (uRef.current) {
      const wrap = wrapRef.current;
      if (wrap) {
        const w = Math.max(200, Math.floor(wrap.clientWidth || 360));
        if (w !== uRef.current.width || height !== uRef.current.height) {
          uRef.current.setSize({ width: w, height });
        }
      }
      uRef.current.setData(data, false);
    }
    const [xMin, xMax] = xRangeRef.current;
    drawShieldStrip(shieldRef.current, events, xMin * 1000, xMax * 1000);
  }, [history, events, curTheme, isVisible]);

  return html`
    <div style=${{ position: 'relative', width: '100%', display: 'flex', flexDirection: 'column', minHeight: `${height + 14}px` }}>
      <div ref=${wrapRef} style=${{ width: '100%', height: `${height}px`, minHeight: `${height}px` }}></div>
      ${hover && html`<div class="chart-tip mono" style=${{ left: `${hover.left}px`, top: `${hover.top}px` }}>${hover.text}</div>`}
      <div class="bar-track" style="margin-top:6px;flex-shrink:0">
        <canvas ref=${shieldRef} style="width:100%;height:100%;display:block"></canvas>
      </div>
    </div>
  `;
}

function drawShieldStrip(canvas, events, tMinMs, tMaxMs) {
  if (!canvas) return;
  const W = canvas.clientWidth || canvas.parentElement?.clientWidth || 300;
  const H = Math.max(4, Math.round(canvas.clientHeight || 6));
  if (canvas.width !== W) canvas.width = W;
  if (canvas.height !== H) canvas.height = H;
  const ctx = canvas.getContext('2d');
  ctx.clearRect(0, 0, W, H);

  if (!events || !events.length || tMaxMs <= tMinMs) return;

  const toX = (t) => Math.round(((t - tMinMs) / (tMaxMs - tMinMs)) * W);
  const sorted = [...events].sort((a, b) => a.t - b.t);

  const drawSpan = (x1, x2, alpha) => {
    const w = Math.max(6, x2 - x1);
    ctx.fillStyle = `rgba(234, 179, 8, ${alpha})`;
    ctx.fillRect(x1, 0, w, H);
  };

  let strictAt = null;
  for (const ev of sorted) {
    if (ev.type === 'strict') strictAt = ev.t;
    else if (ev.type === 'restore' && strictAt !== null) {
      const x1 = toX(strictAt);
      const x2 = toX(ev.t);
      if (x2 > 0 && x1 < W) {
        drawSpan(Math.max(0, x1), Math.min(W, x2), 0.5);
      }
      strictAt = null;
    }
  }
  if (strictAt !== null) {
    const x1 = toX(strictAt);
    if (x1 < W) {
      drawSpan(Math.max(0, x1), W, 0.55);
    }
  }

  const r = Math.max(2.5, H / 2 - 0.5);
  for (const ev of sorted) {
    if (ev.type === 'corruption' || ev.type === 'strict') {
      const x = toX(ev.t);
      if (x < 0 || x > W) continue;
      ctx.beginPath();
      ctx.arc(x, H / 2, r, 0, Math.PI * 2);
      ctx.fillStyle = '#f97316';
      ctx.fill();
    }
  }
}
