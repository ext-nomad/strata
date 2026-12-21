import { render } from 'preact';
import { html } from 'htm/preact';
import { useEffect } from 'preact/hooks';
import {
  view, switchView, theme, toggleTheme,
  wsState, updateInfo, toast, connectTelemetryWS, checkUpdate, api
} from './store.js';
import { Dashboard } from './Dashboard.js';
import { Settings } from './Settings.js';

async function doRestart() {
  if (!confirm('Restart Strata? Active streams will be interrupted.')) return;
  try {
    await api('/api/restart', { method: 'POST' });
    document.body.innerHTML = '<div class="center-align middle-align" style="height:100vh;display:flex;justify-content:center;align-items:center"><h5>Restarting... please wait</h5></div>';
    setTimeout(() => location.reload(), 8000);
  } catch (_) {}
}

function App() {
  useEffect(() => {
    connectTelemetryWS();
    checkUpdate();
    const t = setInterval(checkUpdate, 300000);
    return () => clearInterval(t);
  }, []);

  const st = wsState.value;
  const upd = updateInfo.value;
  const isDev = upd && (!upd.version || upd.version === 'dev');
  const activeToast = toast.value;
  const isDark = theme.value === 'dark';
  const isSettings = view.value === 'settings';

  return html`
    <main class="responsive" style="max-width:1280px;margin:0 auto;padding:16px">
      <header class="transparent no-padding" style="margin-bottom:16px">
        <nav class="wrap" style="gap:12px">
          <div class="row middle-align brand-group" style="gap:10px">
            <h5 class="bold no-margin">Strata</h5>
            <svg class="brand-logo" viewBox="0 0 28 28" width="22" height="22" fill="none" aria-hidden="true">
              <path d="M 0 3 A 25 25 0 0 1 25 28" stroke="currentColor" stroke-width="2.8" stroke-linecap="butt" />
              <path d="M 0 8.5 A 19.5 19.5 0 0 1 19.5 28" stroke="currentColor" stroke-width="2.8" stroke-linecap="butt" />
              <path d="M 0 14 A 14 14 0 0 1 14 28" stroke="currentColor" stroke-width="2.8" stroke-linecap="butt" />
              <path d="M 0 19.5 A 8.5 8.5 0 0 1 8.5 28" stroke="currentColor" stroke-width="2.8" stroke-linecap="butt" />
            </svg>
            ${upd && html`
              <a href="https://github.com/ext-nomad/strata/releases/latest" target="_blank" rel="noopener"
                class=${`chip small ${isDev ? 'border' : 'fill'}`}
                style=${isDev ? '' : 'background:#d97706;color:#fff'}>
                ${isDev ? `Stable: ${upd.latest}` : `Update ${upd.latest}`}
              </a>
            `}
            ${st === 'disconnected' && html`<span class="tag-pill strict reconnect-badge">Reconnecting…</span>`}
          </div>

          <div class="max"></div>

          <button type="button"
            class="nav-toggle"
            role="switch"
            aria-checked=${isSettings}
            aria-label="Switch between Dashboard and Settings"
            title=${isSettings ? 'Switch to Dashboard' : 'Switch to Settings'}
            onClick=${() => switchView(isSettings ? 'dashboard' : 'settings')}>
            <span class=${isSettings ? '' : 'active'}>Dashboard</span>
            <span class=${isSettings ? 'active' : ''}>Settings</span>
          </button>

          <div class="max"></div>

          <div class="row" style="gap:6px">
            <button class="circle small border"
              title=${isDark ? 'Switch to light mode' : 'Switch to dark mode'}
              aria-label="Toggle color mode"
              onClick=${toggleTheme}>
              <i>${isDark ? 'light_mode' : 'dark_mode'}</i>
            </button>
            <button class="small border" title="Restart Strata service" onClick=${doRestart}>Restart</button>
          </div>
        </nav>
      </header>

      <div key=${view.value} class="view-stage">
        ${isSettings ? html`<${Settings} />` : html`<${Dashboard} />`}
      </div>

      ${activeToast && html`
        <div class=${`snackbar active ${activeToast.kind === 'err' ? 'error' : (activeToast.kind === 'warn' ? 'orange' : 'green')}`}>
          ${activeToast.text}
        </div>
      `}
    </main>
  `;
}

render(html`<${App} />`, document.getElementById('app'));
