export const PLAYOUT_DELAY_MS = 1250;
export const CHART_WINDOW_SEC = 90;
const FRAME_INTERVAL_MS = 1000 / 30;
const MAX_TIMELINE_SAMPLES = 24;

let clockInitialized = false;
let clockOffsetMs = 0;       // serverMs ≈ performance.now() + clockOffsetMs
let latestServerMs = 0;      // upper bound so the chart does not drift into empty space on pause or WS disconnect
let lastRenderMs = 0;        // guarantees monotonic renderTimeMs

export function syncServerClock(serverMs) {
  if (!Number.isFinite(serverMs) || serverMs <= 0) return;
  const perfNow = performance.now();
  const sampleOffset = serverMs - perfNow;
  if (!clockInitialized || Math.abs(sampleOffset - clockOffsetMs) > 3000) {
    clockOffsetMs = sampleOffset;
    clockInitialized = true;
    lastRenderMs = serverMs - PLAYOUT_DELAY_MS;
  } else {
    clockOffsetMs += (sampleOffset - clockOffsetMs) * 0.12;
  }
  if (serverMs > latestServerMs) {
    latestServerMs = serverMs;
  }
}

export function getRenderTimeMs(perfNow = performance.now()) {
  if (!clockInitialized) {
    return Date.now() - PLAYOUT_DELAY_MS;
  }
  let raw = perfNow + clockOffsetMs - PLAYOUT_DELAY_MS;
  if (latestServerMs > 0 && raw > latestServerMs) {
    raw = latestServerMs;
  }
  if (raw < lastRenderMs) {
    if (lastRenderMs - raw > 3000) {
      lastRenderMs = raw;
    } else {
      raw = lastRenderMs;
    }
  }
  lastRenderMs = raw;
  return raw;
}

const globalTimeline = [];
const streamTimelines = new Map();

const GLOBAL_KEYS = ['totalMbps', 'cpu'];
const STREAM_KEYS = ['mbps', 'l1Active', 'l1Rewind', 'l1Stale', 'l2Filled', 'l2Budget'];

function pushSample(arr, sample) {
  if (!sample || !Number.isFinite(sample.t)) return;
  if (arr.length > 0 && sample.t <= arr[arr.length - 1].t) {
    arr[arr.length - 1] = sample;
  } else {
    arr.push(sample);
    if (arr.length > MAX_TIMELINE_SAMPLES) {
      arr.shift();
    }
  }
}

function lerpSample(arr, renderMs, keys) {
  if (!arr || arr.length === 0) return null;
  if (arr.length === 1 || renderMs <= arr[0].t) return arr[0];
  const last = arr[arr.length - 1];
  if (renderMs >= last.t) return last;

  let a = arr[0];
  let b = last;
  for (let i = arr.length - 2; i >= 0; i--) {
    if (arr[i].t <= renderMs) {
      a = arr[i];
      b = arr[i + 1];
      break;
    }
  }

  const span = b.t - a.t;
  const u = span > 0 ? Math.min(1, Math.max(0, (renderMs - a.t) / span)) : 1;
  const out = {};
  for (let i = 0; i < keys.length; i++) {
    const k = keys[i];
    const av = a[k];
    const bv = b[k];
    if (av == null || bv == null) {
      out[k] = bv ?? av;
    } else {
      out[k] = av + (bv - av) * u;
    }
  }
  return out;
}

export function pushGlobalSample(t, { totalMbps, cpu }) {
  pushSample(globalTimeline, { t, totalMbps, cpu: cpu ?? null });
}

export function sampleGlobalMetrics(renderMs = getRenderTimeMs()) {
  return lerpSample(globalTimeline, renderMs, GLOBAL_KEYS);
}

export function pushStreamSample(key, sample) {
  if (!key) return;
  let arr = streamTimelines.get(key);
  if (!arr) {
    arr = [];
    streamTimelines.set(key, arr);
  }
  pushSample(arr, sample);
}

export function sampleStreamMetrics(key, renderMs = getRenderTimeMs()) {
  return lerpSample(streamTimelines.get(key), renderMs, STREAM_KEYS);
}

export function deleteStreamTimeline(key) {
  streamTimelines.delete(key);
}

const frameListeners = new Set();
let rafId = 0;
let lastFramePerf = 0;
let visible = typeof document === 'undefined' ? true : !document.hidden;

function loop(perfNow) {
  rafId = 0;
  if (!visible || frameListeners.size === 0) return;
  rafId = requestAnimationFrame(loop);
  if (lastFramePerf > 0 && perfNow - lastFramePerf < FRAME_INTERVAL_MS - 1.5) return;
  const dtSec = lastFramePerf > 0 ? Math.min(0.25, (perfNow - lastFramePerf) / 1000) : (1 / 30);
  lastFramePerf = perfNow;
  const renderMs = getRenderTimeMs(perfNow);
  for (const fn of frameListeners) {
    try {
      fn(renderMs, dtSec);
    } catch (err) {
      console.error('Playout frame listener error:', err);
    }
  }
}

function ensureLoop() {
  if (visible && frameListeners.size > 0 && !rafId) {
    rafId = requestAnimationFrame(loop);
  }
}

function stopLoop() {
  if (rafId) {
    cancelAnimationFrame(rafId);
    rafId = 0;
  }
  lastFramePerf = 0;
}

export function setPlayoutVisible(isVisible) {
  visible = !!isVisible;
  if (!visible) {
    stopLoop();
    return;
  }
  if (clockInitialized) {
    let target = performance.now() + clockOffsetMs - PLAYOUT_DELAY_MS;
    if (latestServerMs > 0 && target > latestServerMs) {
      target = latestServerMs;
    }
    lastRenderMs = Math.max(lastRenderMs, target);
  }
  lastFramePerf = 0;
  ensureLoop();
}

export function subscribeFrame(fn) {
  frameListeners.add(fn);
  ensureLoop();
  return () => {
    frameListeners.delete(fn);
    if (frameListeners.size === 0) {
      stopLoop();
    }
  };
}
