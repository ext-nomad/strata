import { html } from 'htm/preact';
import { useEffect, useRef, useState } from 'preact/hooks';

export function Dropdown({
  label = '',
  value = '',
  options = [], // [[val, text], ...]
  onChange,
  disabled = false,
  hint = '',
  compact = false,
  width = '',
}) {
  const [open, setOpen] = useState(false);
  const [placement, setPlacement] = useState({ openUp: false, maxHeight: 240 });
  const wrapRef = useRef(null);

  const computePlacement = () => {
    const el = wrapRef.current;
    if (!el) return { openUp: false, maxHeight: 240 };
    const rect = el.getBoundingClientRect();
    const gap = 12;
    const spaceBelow = Math.max(0, window.innerHeight - rect.bottom - gap);
    const spaceAbove = Math.max(0, rect.top - gap);
    const desired = Math.min(240, Math.max(64, options.length * 32 + 12));
    const openUp = spaceBelow < desired && spaceAbove > spaceBelow;
    const avail = openUp ? spaceAbove : spaceBelow;
    const maxHeight = Math.max(72, Math.min(240, Math.floor(avail)));
    return { openUp, maxHeight };
  };

  useEffect(() => {
    if (disabled) setOpen(false);
  }, [disabled]);

  useEffect(() => {
    if (!open) return;
    const onDocClick = (e) => {
      if (wrapRef.current && !wrapRef.current.contains(e.target)) {
        setOpen(false);
      }
    };
    const onKeyDown = (e) => {
      if (e.key === 'Escape') setOpen(false);
    };
    const update = () => setPlacement(computePlacement());
    document.addEventListener('click', onDocClick);
    document.addEventListener('keydown', onKeyDown);
    window.addEventListener('resize', update);
    window.addEventListener('scroll', update, true);
    return () => {
      document.removeEventListener('click', onDocClick);
      document.removeEventListener('keydown', onKeyDown);
      window.removeEventListener('resize', update);
      window.removeEventListener('scroll', update, true);
    };
  }, [open, options.length]);

  const selected = options.find(([v]) => String(v) === String(value));
  const displayText = selected ? selected[1] : (value ?? '');

  const control = html`
    <div
      ref=${wrapRef}
      class="strata-select-wrap"
      style=${{
        ...(width ? { width } : {}),
        ...(disabled ? { opacity: 0.45 } : {}),
      }}
    >
      ${!compact && label && html`<span class="strata-select-label">${label}</span>`}
      <button
        type="button"
        class=${`strata-select-btn${compact ? ' compact' : ''}`}
        disabled=${disabled}
        aria-haspopup="listbox"
        aria-expanded=${open}
        style=${disabled ? 'cursor:default' : undefined}
        onClick=${() => {
          if (disabled) return;
          if (!open) {
            setPlacement(computePlacement());
            setOpen(true);
          } else {
            setOpen(false);
          }
        }}
      >
        <span class="truncate">${displayText}</span>
        <svg
          class=${`strata-select-chevron${open ? ' open' : ''}`}
          width="14"
          height="14"
          viewBox="0 0 24 24"
          fill="none"
          stroke="currentColor"
          stroke-width="2"
          stroke-linecap="round"
          stroke-linejoin="round"
          aria-hidden="true"
        >
          <polyline points="6 9 12 15 18 9"></polyline>
        </svg>
      </button>

      ${open && !disabled && html`
        <div
          class=${`strata-card strata-select-menu${placement.openUp ? ' open-up' : ''}`}
          role="listbox"
          style=${{ maxHeight: `${placement.maxHeight}px` }}
        >
          ${options.map(([val, text]) => {
            const isActive = String(val) === String(value);
            return html`
              <button
                type="button"
                role="option"
                aria-selected=${isActive}
                class=${`strata-select-opt${isActive ? ' active' : ''}`}
                onClick=${() => {
                  setOpen(false);
                  if (onChange) onChange(val);
                }}
              >
                <span class="truncate">${text}</span>
                ${isActive && html`
                  <svg
                    class="strata-select-check"
                    width="13"
                    height="13"
                    viewBox="0 0 24 24"
                    fill="none"
                    stroke="currentColor"
                    stroke-width="2.5"
                    stroke-linecap="round"
                    stroke-linejoin="round"
                    style="flex-shrink:0"
                    aria-hidden="true"
                  >
                    <polyline points="20 6 9 17 4 12"></polyline>
                  </svg>
                `}
              </button>
            `;
          })}
        </div>
      `}
    </div>
  `;

  if (compact) return control;

  return html`
    <div style="margin-bottom:10px">
      ${control}
      ${hint && html`<div class="small-text" style="opacity:.6;margin:4px 0 4px 2px">${hint}</div>`}
    </div>
  `;
}
