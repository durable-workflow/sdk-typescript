// Durable Workflow TypeScript SDK portal: the shared header's theme toggle
// and SDK switcher, and the landing page's copy buttons. Light is the
// default; dark is an explicit choice, persisted as `dw-theme`.
(function () {
  'use strict';
  const root = document.documentElement;
  if (!root || !document.querySelectorAll || !document.body) return;

  const themeButtons = document.querySelectorAll('[data-dw-theme-toggle]');
  // TypeDoc reads its own `tsd-theme` key before this script runs, so keeping
  // it in step with the shared `dw-theme` choice avoids a flash on API pages.
  function applyTheme(theme) {
    root.dataset.theme = theme;
    try { window.localStorage.setItem('tsd-theme', theme); } catch { /* Storage is optional. */ }
    for (const button of themeButtons) {
      const dark = theme === 'dark';
      button.setAttribute('aria-pressed', String(dark));
      button.setAttribute('aria-label', `Switch to ${dark ? 'light' : 'dark'} theme`);
      button.querySelector('[data-dw-theme-label]').textContent = dark ? 'Light' : 'Dark';
    }
  }
  let theme = 'light';
  try {
    if (window.localStorage.getItem('dw-theme') === 'dark') theme = 'dark';
  } catch { /* Theme selection also works when browser storage is unavailable. */ }
  applyTheme(theme);
  for (const button of themeButtons) {
    button.addEventListener('click', function () {
      const next = root.dataset.theme === 'dark' ? 'light' : 'dark';
      applyTheme(next);
      try { window.localStorage.setItem('dw-theme', next); } catch { /* Keep this visit's selection. */ }
    });
  }

  const header = document.querySelector('.dw-site-header');
  if (header) {
    const resize = () => root.style.setProperty('--dw-header-height', `${header.getBoundingClientRect().height}px`);
    resize();
    if (typeof ResizeObserver === 'function') new ResizeObserver(resize).observe(header);
    else window.addEventListener('resize', resize);
  }
  // On a phone, the header is one row, and "Menu" opens the rest of it.
  const navToggle = document.querySelector('[data-dw-nav-toggle]');
  if (header && navToggle) {
    const openMenu = (open) => {
      header.classList.toggle('is-open', open);
      navToggle.setAttribute('aria-expanded', String(open));
    };
    navToggle.addEventListener('click', () => openMenu(!header.classList.contains('is-open')));
    header.addEventListener('keydown', function (event) {
      if (event.key === 'Escape' && !event.defaultPrevented && header.classList.contains('is-open')) {
        openMenu(false);
        navToggle.focus();
      }
    });
    header.addEventListener('click', function (event) {
      if (event.target.closest('a')) openMenu(false);
    });
  }
  for (const menu of document.querySelectorAll('.dw-sdk-switcher')) {
    menu.addEventListener('keydown', function (event) {
      if (event.key === 'Escape' && menu.open) {
        event.preventDefault();
        menu.open = false;
        menu.querySelector('summary').focus();
      }
    });
    document.addEventListener('pointerdown', function (event) {
      if (menu.open && !menu.contains(event.target)) menu.open = false;
    });
  }

  async function copyCommand(text) {
    if (navigator.clipboard?.writeText) {
      await navigator.clipboard.writeText(text);
      return;
    }
    throw new Error('Clipboard unavailable');
  }
  for (const button of document.querySelectorAll('[data-dw-copy]')) {
    button.addEventListener('click', async function () {
      const command = document.getElementById(button.dataset.dwCopy);
      const feedback = document.querySelector('[data-dw-copy-feedback]');
      if (!command) return;
      try {
        await copyCommand(command.textContent.trim());
        button.textContent = 'Copied';
        if (feedback) feedback.textContent = 'Command copied to clipboard.';
      } catch {
        if (feedback) feedback.textContent = 'Clipboard unavailable. Select and copy the command.';
      } finally {
        button.focus();
        window.setTimeout(() => { button.textContent = 'Copy'; }, 1800);
      }
    });
  }
}());
