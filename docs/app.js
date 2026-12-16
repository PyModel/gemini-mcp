// Gemini-mcp GitHub Pages interactive documentation controller (zero dependencies).
const SCREENSHOTS = [
  {
    src: './assets/admin-accounts.png',
    label: 'Accounts',
    title: 'Accounts',
    desc: 'Connected Google accounts, plan tiers, live usage windows, and quick model health checks.',
  },
  {
    src: './assets/admin-accounts-dark.png',
    label: 'Dark mode',
    title: 'Dark mode',
    desc: 'Accounts view in dark mode with the sticky header active while scrolling.',
  },
  {
    src: './assets/admin-account-drawer.png',
    label: 'Account details',
    title: 'Account details',
    desc: 'Quota windows, plan tier, routing status, and per-account controls.',
  },
  {
    src: './assets/admin-overview.png',
    label: 'Overview',
    title: 'Overview',
    desc: 'Gateway health summary with per-model request volume, success rate, and retry stats.',
  },
  {
    src: './assets/admin-requests.png',
    label: 'Requests',
    title: 'Requests',
    desc: 'Recent request metadata and error log with status, model, and account filters.',
  },
  {
    src: './assets/admin-sessions.png',
    label: 'Sessions',
    title: 'Sessions',
    desc: 'Active sessions, turn counts, live concurrency, and account failover history.',
  },
  {
    src: './assets/admin-keys.png',
    label: 'API keys',
    title: 'API keys',
    desc: 'Create, reveal, and revoke caller gsk_ keys next to copyable /v1 and /mcp URLs.',
  },
  {
    src: './assets/admin-clients.png',
    label: 'Client setup',
    title: 'Client setup',
    desc: 'Ready-to-copy snippets for cURL, Python, JavaScript, HTTP MCP, and stdio MCP.',
  },
  {
    src: './assets/admin-playground.png',
    label: 'Test request',
    title: 'Test request',
    desc: 'Send a quick test prompt and inspect model routing and latency.',
  },
  {
    src: './assets/admin-settings.png',
    label: 'Settings',
    title: 'Settings',
    desc: 'Concurrency caps, body limits, burst queues, downgrade backoff, and feature toggles.',
  },
];

const $ = (id) => document.getElementById(id);

let activeShot = 0;
let toastTimer = null;

function showToast(message) {
  const el = $('toast');
  if (!el) return;
  el.textContent = message;
  el.hidden = false;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => { el.hidden = true; }, 2200);
}

// 1. Theme toggle matching Admin UI tokens
function applyTheme(theme) {
  document.documentElement.dataset.theme = theme;
  const meta = document.querySelector('meta[name="theme-color"]');
  if (meta) meta.setAttribute('content', theme === 'dark' ? '#111114' : '#f5f5f7');
  const sun = $('theme-icon-sun');
  const moon = $('theme-icon-moon');
  if (sun && moon) {
    sun.toggleAttribute('hidden', theme !== 'dark');
    moon.toggleAttribute('hidden', theme === 'dark');
  }
  if (theme === 'dark' && activeShot === 0) renderShot(1);
  if (theme === 'light' && activeShot === 1) renderShot(0);
}

function initTheme() {
  let saved = null;
  try { saved = localStorage.getItem('gemini-mcp-docs-theme'); } catch { /* ignore */ }
  const preferred = window.matchMedia('(prefers-color-scheme: dark)').matches ? 'dark' : 'light';
  applyTheme(saved === 'dark' || saved === 'light' ? saved : preferred);

  $('theme-toggle')?.addEventListener('click', () => {
    const next = document.documentElement.dataset.theme === 'dark' ? 'light' : 'dark';
    applyTheme(next);
    try { localStorage.setItem('gemini-mcp-docs-theme', next); } catch { /* ignore */ }
  });
}

// 2. Sticky frosted-glass header state
function initScrollHeader() {
  const sync = () => {
    document.documentElement.dataset.scrolled = window.scrollY > 14 ? 'true' : 'false';
  };
  sync();
  window.addEventListener('scroll', sync, { passive: true });
}

// 3. Mobile navigation drawer
function initMobileDrawer() {
  const toggle = $('nav-toggle');
  const backdrop = $('drawer-backdrop');
  const close = () => {
    document.body.classList.remove('nav-open');
    if (toggle) toggle.setAttribute('aria-expanded', 'false');
    if (backdrop) backdrop.hidden = true;
  };
  toggle?.addEventListener('click', () => {
    const open = !document.body.classList.contains('nav-open');
    document.body.classList.toggle('nav-open', open);
    toggle.setAttribute('aria-expanded', String(open));
    if (backdrop) backdrop.hidden = !open;
  });
  backdrop?.addEventListener('click', close);
  document.querySelectorAll('.toc-link').forEach((link) => {
    link.addEventListener('click', close);
  });
  window.addEventListener('keydown', (ev) => {
    if (ev.key === 'Escape' && document.body.classList.contains('nav-open')) close();
  });
}

// 4. TOC Scrollspy + live breadcrumb title
function initScrollspy() {
  const sections = [...document.querySelectorAll('main > section[id]')];
  const links = [...document.querySelectorAll('.toc-link')];
  const crumb = $('active-section-label');
  if (!sections.length) return;

  const setActive = (id) => {
    links.forEach((a) => {
      if (a.getAttribute('href') === `#${id}`) {
        a.setAttribute('aria-current', 'location');
      } else {
        a.removeAttribute('aria-current');
      }
    });
    const sec = document.getElementById(id);
    if (crumb && sec?.dataset.title) crumb.textContent = sec.dataset.title;
  };

  const sync = () => {
    const threshold = 150;
    let current = sections[0].id;
    for (const sec of sections) {
      if (sec.getBoundingClientRect().top <= threshold) {
        current = sec.id;
      } else {
        break;
      }
    }
    setActive(current);
  };

  sync();
  window.addEventListener('scroll', sync, { passive: true });
  window.addEventListener('hashchange', sync);
}

// 5. Segmented tab groups (Install OS & Protocols)
function initTabs() {
  document.querySelectorAll('.tab-btn[data-tab-group]').forEach((btn) => {
    btn.addEventListener('click', () => {
      const group = btn.dataset.tabGroup;
      const targetId = btn.getAttribute('aria-controls');
      document.querySelectorAll(`.tab-btn[data-tab-group="${group}"]`).forEach((b) => {
        b.setAttribute('aria-selected', String(b === btn));
      });
      document.querySelectorAll(`.tab-panel[data-tab-group="${group}"]`).forEach((p) => {
        p.hidden = p.id !== targetId;
      });
    });
  });
}

// 6. Copy buttons
function initCopyButtons() {
  document.querySelectorAll('.copy-btn[data-copy]').forEach((btn) => {
    btn.addEventListener('click', async () => {
      const text = btn.dataset.copy || '';
      try {
        await navigator.clipboard.writeText(text);
        showToast('Copied to clipboard');
      } catch {
        const ta = document.createElement('textarea');
        ta.value = text;
        ta.style.position = 'fixed';
        ta.style.opacity = '0';
        document.body.appendChild(ta);
        ta.select();
        document.execCommand('copy');
        ta.remove();
        showToast('Copied to clipboard');
      }
    });
  });
}

// 7. Interactive 10-view Operations Console gallery + lightbox
function renderShot(index) {
  activeShot = (index + SCREENSHOTS.length) % SCREENSHOTS.length;
  const item = SCREENSHOTS[activeShot];
  const img = $('gallery-main-img');
  if (img) {
    img.src = item.src;
    img.alt = `Gemini-mcp Operations Console — ${item.title}`;
  }
  const title = $('gallery-title');
  const desc = $('gallery-desc');
  if (title) title.textContent = item.title;
  if (desc) desc.textContent = item.desc;

  document.querySelectorAll('#gallery-thumbs .thumb-btn').forEach((b, idx) => {
    b.setAttribute('aria-pressed', String(idx === activeShot));
  });

  const lb = $('lightbox');
  if (lb?.open) {
    $('lb-img').src = item.src;
    $('lb-img').alt = `Gemini-mcp Operations Console — ${item.title}`;
    $('lightbox-title').textContent = `${item.title} (${activeShot + 1} / ${SCREENSHOTS.length})`;
  }
}

function initGallery() {
  const container = $('gallery-thumbs');
  if (!container) return;

  SCREENSHOTS.forEach((shot, idx) => {
    const btn = document.createElement('button');
    btn.type = 'button';
    btn.className = 'thumb-btn';
    btn.setAttribute('aria-pressed', String(idx === 0));

    const img = document.createElement('img');
    img.src = shot.src;
    img.alt = '';
    img.loading = 'lazy';

    const label = document.createElement('span');
    label.textContent = shot.label;

    btn.append(img, label);
    btn.addEventListener('click', () => renderShot(idx));
    container.appendChild(btn);
  });

  const lb = $('lightbox');
  const openLightbox = () => {
    if (!lb) return;
    renderShot(activeShot);
    lb.showModal();
    document.body.classList.add('modal-open');
  };
  const closeLightbox = () => {
    if (lb?.open) lb.close();
    document.body.classList.remove('modal-open');
  };

  $('gallery-zoom-btn')?.addEventListener('click', openLightbox);
  $('gallery-open-lightbox')?.addEventListener('click', openLightbox);
  $('lb-close')?.addEventListener('click', closeLightbox);
  $('lb-prev')?.addEventListener('click', () => renderShot(activeShot - 1));
  $('lb-next')?.addEventListener('click', () => renderShot(activeShot + 1));
  lb?.addEventListener('close', () => document.body.classList.remove('modal-open'));
  lb?.addEventListener('click', (ev) => {
    if (ev.target === lb) closeLightbox();
  });
  window.addEventListener('keydown', (ev) => {
    if (!lb?.open) return;
    if (ev.key === 'ArrowLeft') renderShot(activeShot - 1);
    if (ev.key === 'ArrowRight') renderShot(activeShot + 1);
  });

  renderShot(document.documentElement.dataset.theme === 'dark' ? 1 : 0);
}

// 8. Instant CLI table filter
function initCliFilter() {
  const input = $('cli-filter');
  const tbody = $('cli-tbody');
  const count = $('cli-count');
  if (!input || !tbody) return;
  const rows = [...tbody.querySelectorAll('tr')];
  input.addEventListener('input', () => {
    const q = input.value.trim().toLowerCase();
    let shown = 0;
    rows.forEach((tr) => {
      const match = !q || tr.textContent.toLowerCase().includes(q);
      tr.hidden = !match;
      if (match) shown++;
    });
    if (count) count.textContent = `${shown} of ${rows.length} commands`;
  });
}

// 9. Live GitHub star count (cached in sessionStorage, silent fallback)
function formatStars(count) {
  if (count >= 1000) return `${(count / 1000).toFixed(count >= 10000 ? 0 : 1)}k`;
  return String(count);
}

async function initGithubStars() {
  const el = $('gh-star-count');
  if (!el) return;
  const cacheKey = 'gemini-mcp-gh-stars';
  try {
    const cached = JSON.parse(sessionStorage.getItem(cacheKey) || 'null');
    if (cached && typeof cached.count === 'number' && Date.now() - cached.at < 600000) {
      el.textContent = formatStars(cached.count);
      return;
    }
  } catch { /* ignore */ }
  try {
    const res = await fetch('https://api.github.com/repos/PyModel/gemini-mcp', {
      headers: { Accept: 'application/vnd.github+json' },
    });
    if (!res.ok) return;
    const data = await res.json();
    if (typeof data?.stargazers_count === 'number') {
      el.textContent = formatStars(data.stargazers_count);
      try {
        sessionStorage.setItem(cacheKey, JSON.stringify({ count: data.stargazers_count, at: Date.now() }));
      } catch { /* ignore */ }
    }
  } catch { /* offline or rate-limited: keep default "Star" label */ }
}

initTheme();
initScrollHeader();
initMobileDrawer();
initScrollspy();
initTabs();
initCopyButtons();
initGallery();
initCliFilter();
void initGithubStars();
