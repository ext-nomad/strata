import { html } from 'htm/preact';
import { useEffect, useRef, useState } from 'preact/hooks';
import { logFile, wsURL } from './store.js';
import { Dropdown } from './Dropdown.js';

const MAX_LOG_LINES = 200;

export function LogsPanel() {
  const file = logFile.value;
  const [lines, setLines] = useState([]);
  const [loading, setLoading] = useState(true);
  const boxRef = useRef(null);
  const stickBottomRef = useRef(true);

  useEffect(() => {
    let closedByCleanup = false;
    let sock = null;
    let retryTimer = null;
    let retryMs = 600;

    setLines([]);
    setLoading(true);

    const connect = () => {
      if (closedByCleanup) return;
      sock = new WebSocket(wsURL(`/api/ws/logs?file=${encodeURIComponent(file)}&lines=80`));
      sock.onopen = () => {
        if (closedByCleanup) return;
        retryMs = 600;
      };
      sock.onmessage = (ev) => {
        if (closedByCleanup) return;
        try {
          const msg = JSON.parse(ev.data);
          if (msg.type === 'init') {
            stickBottomRef.current = true;
            setLoading(false);
            setLines(msg.lines || []);
          } else if (msg.type === 'append' && Array.isArray(msg.lines) && msg.lines.length) {
            const box = boxRef.current;
            if (box) {
              stickBottomRef.current = (box.scrollHeight - box.scrollTop - box.clientHeight) < 32;
            }
            setLines((prev) => prev.concat(msg.lines).slice(-MAX_LOG_LINES));
          }
        } catch (err) {
          console.error('Logs WS parse error:', err);
        }
      };
      sock.onclose = () => {
        if (closedByCleanup) return;
        retryTimer = setTimeout(() => {
          retryMs = Math.min(5000, Math.round(retryMs * 1.5));
          connect();
        }, retryMs);
      };
      sock.onerror = () => {
        if (!closedByCleanup) sock?.close();
      };
    };

    connect();
    return () => {
      closedByCleanup = true;
      clearTimeout(retryTimer);
      sock?.close();
    };
  }, [file]);

  useEffect(() => {
    const el = boxRef.current;
    if (el && stickBottomRef.current) el.scrollTop = el.scrollHeight;
  }, [lines]);

  return html`
    <article class="round strata-card" style="height:100%">
      <div class="row middle-align" style="margin-bottom:10px">
        <h6 class="small upper max">Logs</h6>
        <${Dropdown}
          compact=${true}
          width="168px"
          value=${file}
          options=${[['strata', 'strata'], ['movies-sync', 'movies-sync'], ['tv-sync', 'tv-sync'], ['watchlist-sync', 'watchlist-sync']]}
          onChange=${(v) => { logFile.value = v; }}
        />
      </div>
      <div ref=${boxRef} class="log-box mono">
        ${!lines.length
          ? html`<div style="color:var(--tone-muted)">${loading ? 'Loading...' : 'No logs'}</div>`
          : lines.map((line) => {
              let cls = 'log-line';
              if (/\bERROR\b/i.test(line)) cls = 'log-line err';
              else if (/\bWARN/i.test(line)) cls = 'log-line warn';
              else if (/\bSUCCESS|Created|✅/i.test(line)) cls = 'log-line ok';
              return html`<div class=${cls}>${line}</div>`;
            })}
      </div>
    </article>
  `;
}
