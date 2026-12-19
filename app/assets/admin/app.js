// MIT License
// Copyright (c) 2024 Elkaix — Org PyModel LLC
// SPDX-License-Identifier: MIT

/* Daily admin contract: Accounts first; adaptive sidebar and mobile tab navigation.
 * Clean rounded surfaces, semantic colors, spacious controls, and inset groups.
 * Identity, enable, Current usage then Weekly limit, Test, More. Never infer quota
 * identities from positions/paths; unknown stays unknown. Technical evidence is opt-in.
 * Visible-session read-only bulk refresh, never background generation or OAuth. */
'use strict';
const $ = id => document.getElementById(id);
const PREVIEW_ONLY = document.documentElement.dataset.preview === 'true';
const DEMO = PREVIEW_ONLY || new URLSearchParams(location.search).get('demo') === '1';
const pref = key => { try { return localStorage.getItem(key); } catch { return null; } };
const savePref = (key, value) => { try { localStorage.setItem(key, value); } catch { /* Storage is optional. */ } };
const S = {
  lang: 'en',
  theme: ['dark', 'light'].includes(pref('gemini_theme')) ? pref('gemini_theme') : (matchMedia('(prefers-color-scheme: dark)').matches ? 'dark' : 'light'),
  authenticated: false, authRequired: true, checkingSession: !DEMO, csrf: '', epoch: 0, routeEpoch: 0, overview: null, accounts: null, keys: null,
  demoScenario: 'sample', demoFault: false,
  settings: null, draft: null, diagnostics: null, lastLoaded: null, error: '', loading: false,
  route: 'accounts', auto: pref('gemini_quota_auto') !== 'false', timer: null, nextAuto: 0, bulkJob: null, bulkBusy: false, bulkError: '', bulkPoll: null, accountQuery: '', accountStatus: '', accountAttention: false, sessionQuery: '',
  filters: { query: '', status: '', model: '', account: '', key: '', path: '', sort: 'recent', page: 1, size: 10 },
  clientModel: '', testModel: '', snippet: 'curl', prompt: '', output: '', testBusy: false, testError: '', testResult: null,
  settingsBusy: false, settingsError: '', settingsSaved: false, loginError: '', setupClientsBusy: false,
  configCopied: false, lastInspectedRequestId: '', accountNotice: '', loginAcceptTerms: false,
  enterRoute: true, pendingRouteFocus: false, deepLink: {}, diagnosticsOpen: false, capabilitiesOpen: false, folds: {}, accountCategory: '',
  accountQuickFilter: '', selectedAccountId: '', pendingAccountLookup: '', preset: 'opencode', drawerReturnFocus: null,
  sidebarCollapsed: pref('gemini_sidebar_collapsed') === '1',
  starPromptDismissed: pref('gemini_star_prompt_dismissed') === '1',
};
const GITHUB_REPO_URL = '';
const revealedKeys = new Map();
const words = {
  overview: 'Overview', accounts: 'Accounts',
  sessions: 'Sessions & failovers', requests: 'Requests & errors',
  models: 'Client setup', playground: 'Test request', keys: 'API keys', settings: 'Settings',
  ready: 'Signed in', signed_in: 'Signed in', cooldown: 'Cooldown', auth_error: 'Authentication error',
  login_required: 'Login required', disabled: 'Disabled', unknown: 'Unknown',
  cancel: 'Cancel', close: 'Close', confirm: 'Confirm', loading: 'Loading…',
  refresh: 'Refresh', retry: 'Try again', account: 'Account',
  status: 'Status', model: 'Model', time: 'Time', latency: 'Latency',
  requestsCount: 'Requests', errors: 'Errors', label: 'Label',
  enable: 'Enable', disable: 'Disable', remove: 'Remove', rename: 'Rename',
  export: 'Export metadata', previous: 'Previous', next: 'Next',
  empty: 'Nothing here yet', noMatch: 'No matching records',
  copy: 'Copy', copied: 'Copied to clipboard.',
  copyFailed: 'Clipboard unavailable. Select the text and copy manually.',
  saved: 'Changes saved.', logout: 'Sign out', demo: 'Demo',
};
const failoverReasons = {
  quota: 'Quota exhausted',
  rate_limit: 'Rate limit',
  transient: 'Temporary upstream failure',
  network_error: 'Temporary network failure',
  auth: 'Authentication rejected',
  auth_error: 'Authentication rejected',
  precondition: 'Upstream precondition rejected',
  other: 'Upstream failure',
  account_unavailable: 'Account unavailable',
  requested_model_changed: 'Requested model changed',
  empty_response: 'Empty response recovered',
  short_output: 'Replaced a too-short fragment',
  transport: 'Transport interruption recovered',
  provider_soft_error: 'Provider soft-error recovered',
  tool_protocol: 'Tool format recovered',
  incomplete_response: 'Incomplete response recovered',
};
const I18N = { ...words, ...failoverReasons };
const t = key => I18N[key] || key;
const iconShapes = {
  overview: [
    ['rect', { x: 3, y: 3, width: 7, height: 7, rx: 2.2, fill: 'currentColor', 'fill-opacity': .14 }],
    ['rect', { x: 14, y: 3, width: 7, height: 7, rx: 2.2 }],
    ['rect', { x: 3, y: 14, width: 7, height: 7, rx: 2.2 }],
    ['rect', { x: 14, y: 14, width: 7, height: 7, rx: 2.2, fill: 'currentColor', 'fill-opacity': .14 }],
  ],
  accounts: [
    ['circle', { cx: 9, cy: 7.5, r: 3.3, fill: 'currentColor', 'fill-opacity': .16 }],
    ['path', { d: 'M2.5 19.5v-1.3A5.8 5.8 0 0 1 8.3 13h1.4a5.8 5.8 0 0 1 5.8 5.2v1.3', fill: 'currentColor', 'fill-opacity': .12 }],
    ['path', { d: 'M16 4.6a3.2 3.2 0 0 1 0 6.2M18 13.6a5.3 5.3 0 0 1 3.5 5v.9' }],
  ],
  sessions: [
    ['path', { d: 'M13.8 14.6H8l-4.5 3v-5.1A6.7 6.7 0 0 1 2.5 9c0-3.7 3.1-6 7-6s7 2.3 7 6a5.8 5.8 0 0 1-2.7 5.6Z', fill: 'currentColor', 'fill-opacity': .1 }],
    ['path', { d: 'M10 18.4c1 .4 2.1.6 3.4.6H16l4.5 2v-4a5.9 5.9 0 0 0 1-3.3c0-1.8-.7-3.3-2-4.4M6.5 8.5h6' }],
  ],
  requests: [
    ['rect', { x: 4.5, y: 2.5, width: 15, height: 19, rx: 4, fill: 'currentColor', 'fill-opacity': .1 }],
    ['path', { d: 'M8.5 7.5h7M8.5 11.8h7M8.5 16.2h4' }],
  ],
  models: [
    ['path', { d: 'm12 2.8 9 5.1-9 5.2-9-5.2 9-5.1Z', fill: 'currentColor', 'fill-opacity': .14 }],
    ['path', { d: 'm3 12.3 9 5.1 9-5.1M3 16.8l9 5.1 9-5.1' }],
  ],
  playground: [
    ['rect', { x: 3, y: 3, width: 18, height: 18, rx: 6, fill: 'currentColor', 'fill-opacity': .1 }],
    ['path', { d: 'm10 7.8 6.2 4.2-6.2 4.2V7.8Z', fill: 'currentColor', stroke: 'none' }],
  ],
  keys: [
    ['path', { d: 'M14.6 3.2a5.8 5.8 0 0 0-5.4 8L3 17.4v3.1h3.4v-2.4h2.5v-2.5l2.6-2.6a5.8 5.8 0 1 0 3.1-9.8Z', fill: 'currentColor', 'fill-opacity': .1 }],
    ['circle', { cx: 16, cy: 7.8, r: 1.2, fill: 'currentColor', stroke: 'none' }],
  ],
  settings: [
    ['path', { d: 'm9.8 3-.5 2.2-2 .9-2-.8-2.1 3.5 1.7 1.4-.1 2.3-1.6 1.4 2 3.6 2.2-.6 1.9 1.1.4 2.2h4.2l.5-2.2 2-.9 2 .8 2.1-3.5-1.7-1.5.1-2.2 1.6-1.4-2-3.6-2.2.6-1.9-1.1L14 3H9.8Z', fill: 'currentColor', 'fill-opacity': .1 }],
    ['circle', { cx: 12, cy: 11.6, r: 3.2 }],
  ],
  refresh: [['path', { d: 'M20.3 9a8.5 8.5 0 0 0-14.8-3L3 8.5M3 4v4.5h4.5M3.7 15a8.5 8.5 0 0 0 14.8 3l2.5-2.5M21 20v-4.5h-4.5' }]],
  plus: [['path', { d: 'M12 5v14M5 12h14', 'stroke-width': 2.1 }]],
  arrow: [['path', { d: 'M5 12h14m-5-5 5 5-5 5' }]],
  sun: [['circle', { cx: 12, cy: 12, r: 4, fill: 'currentColor', 'fill-opacity': .12 }], ['path', { d: 'M12 2v2M12 20v2M2 12h2M20 12h2M4.9 4.9l1.4 1.4m11.4 11.4 1.4 1.4M4.9 19.1l1.4-1.4M17.7 6.3l1.4-1.4' }]],
  moon: [['path', { d: 'M20.8 14.3A8.8 8.8 0 0 1 9.7 3.2 9 9 0 1 0 20.8 14.3Z', fill: 'currentColor', 'fill-opacity': .12 }]],
  lock: [['rect', { x: 5, y: 10, width: 14, height: 11, rx: 3.5, fill: 'currentColor', 'fill-opacity': .1 }], ['path', { d: 'M8 10V7a4 4 0 0 1 8 0v3M12 14.3v2.5' }]],
  logout: [['path', { d: 'M9 3.5H6a2.5 2.5 0 0 0-2.5 2.5v12A2.5 2.5 0 0 0 6 20.5h3M10 12h10m-4-4 4 4-4 4' }]],
  check: [['path', { d: 'm5 12.5 4.2 4.2L19 6.8', 'stroke-width': 2.3 }]],
  clock: [['circle', { cx: 12, cy: 12, r: 9, fill: 'currentColor', 'fill-opacity': .08 }], ['path', { d: 'M12 6.8v5.5l3.7 2' }]],
  download: [['path', { d: 'M12 3v12m-4-4 4 4 4-4M4 16v2.5A2.5 2.5 0 0 0 6.5 21h11a2.5 2.5 0 0 0 2.5-2.5V16' }]],
  copy: [['rect', { x: 8, y: 7, width: 13, height: 14, rx: 3.5, fill: 'currentColor', 'fill-opacity': .1 }], ['path', { d: 'M16 7V5.5A2.5 2.5 0 0 0 13.5 3h-8A2.5 2.5 0 0 0 3 5.5v9A2.5 2.5 0 0 0 5.5 17H8' }]],
  warning: [['path', { d: 'm10.2 3.7-8 13.8A2.3 2.3 0 0 0 4.2 21h15.6a2.3 2.3 0 0 0 2-3.5l-8-13.8a2.1 2.1 0 0 0-3.6 0Z', fill: 'currentColor', 'fill-opacity': .1 }], ['path', { d: 'M12 9v4.5' }], ['circle', { cx: 12, cy: 17, r: .9, fill: 'currentColor', stroke: 'none' }]],
  eye: [['path', { d: 'M2.5 12s3.3-6.5 9.5-6.5 9.5 6.5 9.5 6.5-3.3 6.5-9.5 6.5S2.5 12 2.5 12Z' }], ['circle', { cx: 12, cy: 12, r: 3, fill: 'currentColor', 'fill-opacity': .13 }]],
  eyeOff: [['path', { d: 'M3 3l18 18M10.5 10.5a2.2 2.2 0 0 0 3 3M9.5 5.8a10 10 0 0 1 2.5-.3c6.2 0 9.5 6.5 9.5 6.5a16 16 0 0 1-3 3.7M6 7C3.7 9 2.5 12 2.5 12s3.3 6.5 9.5 6.5a10.8 10.8 0 0 0 4.5-1' }]],
  search: [['circle', { cx: 10.5, cy: 10.5, r: 6.7 }], ['path', { d: 'm15.5 15.5 5 5', 'stroke-width': 2.1 }]],
  shield: [['path', { d: 'm12 2.8 7.5 3v6.4c0 4.1-3 7.5-7.5 9-4.5-1.5-7.5-4.9-7.5-9V5.8l7.5-3Z', fill: 'currentColor', 'fill-opacity': .1 }], ['path', { d: 'm8.5 12 2.3 2.3 4.7-4.7' }]],
  star: [['path', { d: 'm12 3 2.9 5.8 6.4.9-4.6 4.5 1.1 6.3-5.8-3-5.8 3 1.1-6.3-4.6-4.5 6.4-.9L12 3Z', fill: 'currentColor', 'fill-opacity': .15 }]],
  github: [['path', { d: 'M9 20v-3c-4 .9-4-2-5-2m11 5v-4a4 4 0 0 0-1-2.7c3-.4 5-1.5 5-5.1a4.7 4.7 0 0 0-1.2-3.2c.1-.8.1-1.7-.2-2.5-1.3 0-2.5.8-3 1.3a12 12 0 0 0-5.2 0C8.8 3.3 7.6 2.5 6.3 2.5c-.3.8-.3 1.7-.2 2.5A4.7 4.7 0 0 0 5 8.2c0 3.6 2 4.7 5 5.1A4 4 0 0 0 9 16' }]],
  close: [['path', { d: 'm7 7 10 10M17 7 7 17', 'stroke-width': 2 }]],
  more: [4.5, 12, 19.5].map(cx => ['circle', { cx, cy: 12, r: 1.7, fill: 'currentColor', stroke: 'none' }]),
  chevron: [['path', { d: 'm9 5.5 6.5 6.5L9 18.5', 'stroke-width': 2 }]],
  sidebar: [
    ['rect', { x: 3.5, y: 4.5, width: 17, height: 15, rx: 3.2, fill: 'currentColor', 'fill-opacity': .08 }],
    ['path', { d: 'M9 4.5v15' }],
  ],
};
function el(tag, attrs = {}, ...children) {
  const node = document.createElement(tag);
  for (const [key, value] of Object.entries(attrs)) {
    if (value === null || value === undefined || value === false) continue;
    if (key.startsWith('on')) node.addEventListener(key.slice(2).toLowerCase(), value);
    else if (['value', 'checked', 'disabled', 'hidden'].includes(key)) node[key] = value;
    else if (key === 'class') node.className = value;
    else node.setAttribute(key, value === true ? '' : String(value));
  }
  for (const child of children.flat(Infinity)) {
    if (child !== false && child !== null && child !== undefined) node.append(child instanceof Node ? child : document.createTextNode(String(child)));
  }
  return node;
}
function svg(tag, attrs = {}, ...children) {
  const node = document.createElementNS('http://www.w3.org/2000/svg', tag);
  Object.entries(attrs).forEach(([k, v]) => node.setAttribute(k, String(v)));
  children.forEach(child => node.append(child)); return node;
}
function icon(name) { return svg('svg', { class: `ui-icon icon-${name}`, viewBox: '0 0 24 24', fill: 'none', stroke: 'currentColor', 'stroke-width': 1.7, 'stroke-linecap': 'round', 'stroke-linejoin': 'round', 'aria-hidden': true, focusable: 'false' }, ...(iconShapes[name] || iconShapes.overview).map(([tag, attrs]) => svg(tag, attrs))); }
const btn = (text, action, attrs = {}) => el('button', { type: 'button', onClick: action, ...attrs }, text);
const link = (route, text, attrs = {}) => el('a', { href: `#${route}`, ...attrs }, text);
const badge = (text, tone = '', dot = false, attrs = {}) => el('span', { class: `badge ${tone}`, ...attrs }, dot && el('span', { class: 'dot', 'aria-hidden': true }), text);
const notice = (text, tone = '', attrs = {}) => el('div', { class: `notice ${tone}`, ...attrs }, text);
const mono = text => el('span', { class: 'mono' }, text ?? '—');
const finite = value => typeof value === 'number' && Number.isFinite(value);
const num = value => finite(value) ? new Intl.NumberFormat(S.lang, { maximumFractionDigits: 1 }).format(value) : '—';
function date(value, timeOnly = false) { if (!value) return '—'; const d = new Date(value); return Number.isNaN(+d) ? '—' : new Intl.DateTimeFormat(S.lang, timeOnly ? { hour: '2-digit', minute: '2-digit', second: '2-digit' } : { dateStyle: 'medium', timeStyle: 'short' }).format(d); }
const duration = ms => finite(ms) ? `${num(ms)} ms` : '—';
function empty(title = t('empty'), description = 'New activity will appear here after the gateway reports it.') { return el('div', { class: 'empty' }, icon('requests'), el('strong', {}, title), el('p', {}, description)); }
function table(headers, rows, caption, colClasses = []) {
  if (!rows.length) return empty();
  return el('div', { class: 'table-wrap', tabindex: '0', role: 'region', 'aria-label': caption }, el('table', {}, el('caption', { class: 'sr-only' }, caption), el('thead', {}, el('tr', {}, headers.map((h, index) => el('th', { scope: 'col', class: colClasses[index] || null }, h)))), el('tbody', {}, rows.map(row => el('tr', {}, row.map((cell, index) => el('td', { 'data-label': String(headers[index] ?? ''), class: colClasses[index] || null }, cell)))))));
}
function panel(title, sub, body, action = null, attrs = {}) { return el('section', { class: 'panel', ...attrs }, el('header', { class: 'panel-head' }, el('div', {}, el('h2', {}, title), sub && el('p', {}, sub)), action), body); }
const body = (...nodes) => el('div', { class: 'panel-body' }, nodes);
const definition = pairs => el('dl', { class: 'definition' }, pairs.map(([key, value]) => [el('dt', {}, key), el('dd', {}, value ?? '—')]));
const accountName = id => (S.accounts || S.overview?.accounts || []).find(a => a.id === id)?.label || id || '—';
const accountDisplayName = a => a.label || a.id || 'Unnamed account';
const keyDisplayName = id => !id ? 'Admin / unkeyed' : (S.overview?.keyLabels?.[id] || (S.keys || []).find(k => k.id === id)?.label || id);
const accountDeadlineActive = value => { const until = typeof value === 'number' ? value : value ? Date.parse(value) : NaN; return Number.isFinite(until) && until > Date.now(); };
function accountCoolingDown(a) {
  if (!a || a.enabled === false) return false;
  if (a.status === 'cooldown') return true;
  return accountDeadlineActive(a.cooldownUntil);
}
const accountModelCoolingDown = a => Object.values(a?.modelStates || {}).some(state => accountDeadlineActive(state?.cooldownUntil));
const accountCanClearCooldown = a => a?.enabled !== false && (accountCoolingDown(a) || accountModelCoolingDown(a));
const accountAuthBroken = a => ['login_required', 'auth_error'].includes(a?.authenticationStatus) || ['login_required', 'auth_error'].includes(a?.status);
const accountNeedsSignIn = a => Boolean(a?.enabled) && accountAuthBroken(a);
function accountTermsRequired(a) {
  return Boolean(a?.enabled && a.authenticationStatus === 'signed_in' && a.terms?.status === 'error');
}
function accountTermsUnconfirmed(a) {
  return Boolean(a?.enabled && a.authenticationStatus === 'signed_in' && a.terms?.status !== 'accepted' && a.terms?.status !== 'error');
}
function accountHasVerifiedModel(a) {
  return Object.values(a?.modelStates || {}).some(s => s?.state === 'verified');
}
const accountMaxInFlight = a => finite(a?.maxInFlight) && a.maxInFlight > 0 ? a.maxInFlight : 6;
const accountAtCapacity = a => Boolean(a?.enabled) && a.routingAllowed !== false && a.status === 'ready' && !accountCoolingDown(a) && !accountNeedsSignIn(a) && !accountTermsRequired(a) && (a.routingExclusionReason === 'account_busy' || (finite(a.inFlight) && a.inFlight >= accountMaxInFlight(a)));
const accountRoutingEligible = a => a?.routingEligible === true ? !accountCoolingDown(a) && !accountTermsRequired(a) : (a?.routingEligible === undefined && a.routingAllowed !== false && Boolean(a?.enabled) && a.status === 'ready' && !accountCoolingDown(a) && !accountNeedsSignIn(a) && !accountTermsRequired(a) && (!finite(a.inFlight) || a.inFlight < accountMaxInFlight(a)));
const accountHealthyRoutable = a => accountRoutingEligible(a) || accountAtCapacity(a);
function accountRoutingLabel(a) {
  if (!a) return t('unknown');
  if (a.routingAllowed === false) return 'Excluded by routing policy (not used for requests)';
  if (!a.enabled) return 'Disabled locally';
  if (accountNeedsSignIn(a)) return 'Unavailable until signed in';
  if (accountTermsRequired(a)) return 'Deprioritized (Gemini terms required; fallback only if no healthy account)';
  if (accountCoolingDown(a)) return 'Paused (cooldown)';
  if (accountRoutingEligible(a)) return 'Eligible for requests';
  if (accountAtCapacity(a)) return `Busy (${num(a.inFlight)}/${num(accountMaxInFlight(a))} active slots)`;
  if (a.routingEligible === false) return 'Not currently eligible for new requests';
  return t('unknown');
}
const accountStatus = a => {
  if (!a.enabled) return badge(t('disabled'));
  if (accountAuthBroken(a)) {
    const authState = a.status === 'auth_error' || a.authenticationStatus === 'auth_error' ? 'auth_error' : 'login_required';
    return badge(t(authState), authState === 'auth_error' ? 'rose' : 'amber', true);
  }
  if (accountTermsRequired(a)) return badge('Terms required', 'rose', true);
  const status = a.status === 'ready' && accountCoolingDown(a) ? 'cooldown' : (a.status || 'unknown');
  return badge(t(status), ({ ready: 'teal', cooldown: 'amber', login_required: 'amber', auth_error: 'rose' })[status] || '', true);
};
const isNormalRequest = r => ['/v1/chat/completions', '/v1/responses', '/v1/messages', '/v1/images/generations', '/v1/music/generations', '/v1/videos/generations', '/mcp'].includes(r?.path);
function modelEvidence(accounts = []) {
  const result = { verified: 0, rejected: 0, unverified: 0, latestVerifiedAt: null };
  let latest = 0;
  for (const account of accounts) for (const state of Object.values(account.modelStates || {})) {
    if (state.state === 'verified') {
      result.verified++;
      const checked = typeof state.checkedAt === 'number' ? state.checkedAt : Date.parse(state.checkedAt);
      if (Number.isFinite(checked) && checked > latest) { latest = checked; result.latestVerifiedAt = state.checkedAt; }
    } else if (['rejected', 'blocked'].includes(state.state)) result.rejected++;
    else if (state.state === 'unverified') result.unverified++;
  }
  return result;
}
function modelEvidenceLabel(evidence, compact = false) {
  if (evidence.verified) return `Prior model success · ${evidence.verified}`;
  if (evidence.rejected) return `No verified success · ${evidence.rejected} previous upstream rejections`;
  return compact ? 'No successful model evidence' : 'No successful model response observed';
}
function localRoutingState() {
  const ready = typeof S.overview?.ready === 'boolean' ? S.overview.ready : null, availability = S.overview?.availability;
  return { ready, label: ready === null ? 'Local routing not supplied' : ready ? 'Local routing available' : 'Local routing unavailable', detail: availability ? `${num(availability.eligibleAccounts)} eligible · ${availability.defaultModel || 'default model'}` : 'Recorded local state; not a live Google check' };
}
function routeHash(route, params = {}) { const query = new URLSearchParams(); for (const [key, value] of Object.entries(params)) if (typeof value === 'string' && value) query.set(key, value.slice(0, 180)); return `#${route}${query.size ? `?${query}` : ''}`; }
function readRouteHash() { const [name, query = ''] = location.hash.slice(1).split('?'); return { route: Object.hasOwn(descriptions, name) ? name : 'accounts', params: new URLSearchParams(query) }; }
function toast(message) { const target = $('toast'); target.textContent = message; target.hidden = false; target.onclick = () => { target.hidden = true; clearTimeout(toast.timer); }; clearTimeout(toast.timer); toast.timer = setTimeout(() => { target.hidden = true; }, 5000); }
async function copy(value, message = t('copied')) { try { await navigator.clipboard.writeText(value); toast(message); return true; } catch { toast(t('copyFailed')); return false; } }
function download(name, data) {
  const blob = new Blob([JSON.stringify(data, null, 2)], { type: 'application/json' });
  const url = URL.createObjectURL(blob); const a = el('a', { href: url, download: `admin-${DEMO ? 'demo-' : ''}${name}.json` });
  document.body.append(a); a.click(); a.remove(); setTimeout(() => URL.revokeObjectURL(url), 1000);
  toast('JSON exported locally. No secrets or model content included.');
}
function applyPreferences() { document.documentElement.lang = S.lang; document.documentElement.dataset.theme = S.theme; document.title = `Gemini-mcp · ${t(S.route)}`; $('skip-link').textContent = 'Skip to content'; document.querySelector('meta[name="theme-color"]')?.setAttribute('content', S.theme === 'dark' ? '#111114' : '#f5f5f7'); }
function themeToggle() {
  const themeIcon = () => icon(S.theme === 'dark' ? 'sun' : 'moon');
  return btn(themeIcon(), event => {
    S.theme = S.theme === 'dark' ? 'light' : 'dark';
    savePref('gemini_theme', S.theme);
    applyPreferences();
    event.currentTarget.replaceChildren(themeIcon());
    event.currentTarget.setAttribute('aria-label', `Switch to ${S.theme === 'dark' ? 'light' : 'dark'} appearance`);
  }, { id: 'theme-toggle', class: 'icon-button quiet', 'aria-label': `Switch to ${S.theme === 'dark' ? 'light' : 'dark'} appearance`, title: 'Change appearance' });
}
function safeError(error) {
  const code = typeof error?.code === 'string' && /^[A-Z0-9_]{1,64}$/.test(error.code) ? error.code : 'REQUEST_FAILED';
  const messages = {
    OAUTH_PROFILE_REQUIRED: 'The gateway has no usable OAuth client profile.',
    ADMIN_LOGIN_REQUIRED: 'Your session has expired. Sign in again.',
    UNAUTHORIZED: 'Your session has expired. Sign in again.',
    INVALID_ADMIN_LOGIN: 'The password was not accepted. Please try again.',
    INVALID_PASSWORD: 'The password was not accepted. Please try again.',
    NETWORK_ERROR: 'Cannot reach the admin API. Check the gateway connection and retry.',
    INVALID_RESPONSE: 'The server returned an unexpected response. No success was assumed.',
    KEY_SECRET_UNAVAILABLE: 'This key was created in an earlier version that stored only a hash. Create a new key to enable copying.',
    KEY_NOT_FOUND: 'This API key is no longer active.',
    KEY_EXPIRY_CONFLICT: 'Set an expiry date or a duration for this key, not both.',
    INVALID_KEY_POLICY: 'One of the key limits is out of range or names an unknown model. Check the form and retry.',
    INVALID_KEY_COUNT: 'Create from 1 to 50 keys at a time.',
    UNKNOWN_ACCOUNT_ID: 'A bound account is no longer connected to this gateway. Refresh and choose again.',
    KEY_LIMIT: 'This gateway holds at most 256 active API keys. Revoke unused keys first.',
    INVALID_MODEL_ALIAS: 'An alias is 1 to 128 printable ASCII characters and may not end in @think=.',
    MODEL_ALIAS_RESERVED: 'That alias is a model name this gateway already serves. Choose another alias.',
    INVALID_MODEL_TARGET: 'The target must be a model this gateway serves, optionally with @think=low, medium or high.',
    MODEL_MAPPING_LIMIT: 'This gateway holds at most 256 model mappings. Delete unused mappings first.',
    MODEL_MAPPING_NOT_FOUND: 'This model mapping no longer exists. Refresh to see the current list.',
    MCP_DISABLED: 'The MCP endpoint (POST /mcp) is disabled in Settings.',
    NATIVE_YOUTUBE_DISABLED: 'Native YouTube analysis (native_youtube) is disabled in Settings.',
    OAUTH_ACCOUNT_MISMATCH: 'Signed into a different Google account than the one selected. No account was modified; try again with the matching Google account.',
    INVALID_CALLBACK_URL: 'Paste the full http://localhost/... redirect URL (or query string) from the browser address bar after Google sign-in.',
    INVALID_LOGIN_STATE: 'This callback URL does not match the current sign-in flow. Copy the redirect URL from the latest Google sign-in tab and try again.',
    INVALID_OAUTH_STATE: 'This callback URL does not match the current sign-in flow. Copy the redirect URL from the latest Google sign-in tab and try again.',
    LOGIN_ALREADY_PENDING: 'Another Google sign-in is already waiting on the gateway (from an earlier tab, page refresh, or CLI login). Finish it there, or cancel it and start fresh.',
    OAUTH_LISTENER_UNAVAILABLE: 'The local OAuth callback port could not be opened. Check whether another process is using port 18765, then try again.',
    DUPLICATE_GOOGLE_ACCOUNT: 'That Google account is already connected to this gateway.',
    LOGIN_ALREADY_USED: 'This sign-in flow has already received a callback. Checking completion status now.',
    LOGIN_DECLINED: 'Google sign-in was declined or cancelled in the authorization tab.',
    OAUTH_FLOW_EXPIRED: 'This sign-in flow has expired. Start Google sign-in again.',
    OAUTH_EXPIRED: 'This sign-in flow has expired. Start Google sign-in again.',
    OAUTH_CANCELLED: 'Google sign-in was cancelled.',
    OAUTH_FLOW_NOT_PENDING: 'This sign-in flow is no longer waiting for a callback. Checking latest status.',
    ACCOUNT_LIMIT: 'Maximum of 64 accounts reached. Remove an unused account before adding a new one.',
    SUBSCRIPTION_REFRESH_THROTTLED: 'Checked within the last 30s — please wait briefly before checking again.',
    QUOTA_REFRESH_THROTTLED: 'Refreshed within the last 30s — please wait briefly before refreshing again.',
    SUBSCRIPTION_RATE_LIMITED: 'Google temporarily rate-limited subscription lookups. Wait briefly and retry.',
    QUOTA_RATE_LIMITED: 'Google temporarily rate-limited usage lookups. Wait briefly and retry.',
    LOOPBACK_ONLY: 'Automatic client setup is only available when the gateway binds to localhost. Run `gemini-gateway setup-clients` locally instead.',
    NATIVE_TERMS_REQUIRED: 'Google requires Gemini Terms of Service acceptance for this account before serving requests. Click Accept terms on the account card or accept in the official Gemini App.',
    CLIENT_DISCONNECTED: 'The client closed the connection before the stream finished (for example due to a client timeout or manual cancel).',
    TOS_TIMEOUT: 'Google Terms of Service acceptance timed out. Retry, or accept terms directly in the official Gemini App.',
    TOS_AUTH_REJECTED: 'Google rejected credentials during Terms acceptance. Sign in again for this account, then retry.',
    TOS_RATE_LIMITED: 'Google temporarily rate-limited Terms acceptance. Wait briefly and retry, or accept in the official Gemini App.',
    TOS_PRECONDITION_REQUIRED: 'Google rejected Terms acceptance with a precondition error. Open the official Gemini App to complete any required prompt.',
    TOS_STREAM_RESET: 'Google reset the HTTP/2 stream during Terms acceptance. Retry, or accept in the official Gemini App.',
    TOS_STREAM_CLOSED_EARLY: 'The connection closed before Google confirmed Terms acceptance. Retry, or accept in the official Gemini App.',
    TOS_VERSION_MISSING: 'Google did not return a Terms version number. Retry, or accept in the official Gemini App.',
    TOS_COMPLETION_FAILED: 'Gemini Terms acceptance did not complete. Retry, or accept in the official Gemini App.',
    DEMO_ONLY: 'Demo only: this action did not contact a provider.',
  };
  return `${messages[code] || 'The operation failed. Your current view and input have been retained. Check sanitized server diagnostics.'} (${code}${error?.status ? ` · HTTP ${error.status}` : ''})`;
}
async function api(path, { method = 'GET', data, signal, onResponse } = {}) {
  if (DEMO) return demoApi(path, method, data);
  const headers = { Accept: 'application/json' };
  if (data !== undefined) headers['Content-Type'] = 'application/json';
  if (method !== 'GET' && path !== '/login') {
    if (!S.authenticated || !S.csrf) throw { code: 'UNAUTHORIZED', status: 401 };
    headers['X-CSRF-Token'] = S.csrf;
  }
  let response;
  try { response = await fetch(`/admin/api${path}`, { method, headers, credentials: 'same-origin', body: data === undefined ? undefined : JSON.stringify(data), signal, cache: 'no-store', redirect: 'error' }); }
  catch (error) { if (error.name === 'AbortError') throw error; throw { code: 'NETWORK_ERROR' }; }
  onResponse?.(response);
  let result = null;
  try { if (response.status !== 204) result = await response.json(); } catch { if (response.ok) throw { code: 'INVALID_RESPONSE', status: response.status }; }
  if (!response.ok) {
    const payloadCode = result?.error?.code;
    const error = {
      code: payloadCode || (response.status === 401 ? (path === '/login' ? 'INVALID_PASSWORD' : 'UNAUTHORIZED') : 'REQUEST_FAILED'),
      status: response.status,
      ...(result?.error?.termsEvidence ? { termsEvidence: result.error.termsEvidence } : {}),
    };
    if (response.status === 401 && path !== '/login' && payloadCode === 'ADMIN_LOGIN_REQUIRED') expireSession();
    throw error;
  }
  return result || {};
}
function resetBulkRefresh() {
  clearTimeout(S.bulkPoll);
  S.bulkPoll = null;
  S.bulkJob = null;
  S.bulkBusy = false;
  S.bulkError = '';
  S.nextAuto = 0;
}
function expireSession() {
  modelTests.clear(); revealedKeys.clear();
  quotaRefreshErrors.clear(); subscriptionRefreshErrors.clear(); accountDisclosures.clear();
  S.epoch++; S.routeEpoch++; S.authenticated = false; S.csrf = ''; S.overview = null; S.accounts = null; S.keys = null; S.modelMappings = null; S.settings = null; S.draft = null; S.diagnostics = null; S.configCopied = false; S.lastInspectedRequestId = ''; S.folds = {}; S.deepLink = {}; S.accountNotice = '';
  S.accountQuery = ''; S.accountStatus = ''; S.accountAttention = false; S.accountCategory = ''; S.accountQuickFilter = ''; S.selectedAccountId = ''; S.pendingAccountLookup = ''; closeAccountDrawer(false);
  S.loginAcceptTerms = false;
  S.lastLoaded = null; S.error = ''; S.settingsError = ''; S.settingsSaved = false; S.diagnosticsError = ''; S.testError = '';
  S.prompt = ''; S.output = ''; S.testResult = null; S.loginError = 'Your session has expired. Sign in again.';
  clearInterval(S.timer); S.timer = null; resetBulkRefresh(); S.loading = false;
  if (S.testController) S.testController.abort(); closeDialog();
  if (!S.authRequired && !S.checkingSession) { S.checkingSession = true; void boot(); } else render();
}
function brandMark() {
  return el('span', { class: 'brand-mark', 'aria-hidden': true },
    el('img', { src: './icon.svg', alt: '', width: '28', height: '28' }));
}
function versionTag() {
  const raw = String(S.overview?.version || '').trim();
  if (!raw) return '';
  return raw.startsWith('v') ? raw : `v${raw}`;
}
function brand() {
  const version = !DEMO && versionTag();
  return el('div', { class: 'brand' }, brandMark(), el('div', { class: 'brand-copy' }, el('strong', {}, 'Gemini-mcp'), el('span', {}, 'Your AI workspace')), version && el('span', { class: 'version-pill' }, version));
}
function renderLogin() {
  if (S.checkingSession) { $('app').replaceChildren(el('main', { id: 'main', class: 'login-area', 'aria-busy': 'true' }, el('p', { role: 'status' }, 'Opening workspace…'))); return; }
  const password = el('input', { id: 'admin-password', type: 'password', name: 'password', 'aria-describedby': 'login-error', required: true, autocomplete: 'current-password', maxlength: '1024', disabled: S.checkingSession });
  const error = notice(S.loginError, 'rose', { id: 'login-error', role: 'alert', hidden: !S.loginError });
  const submit = el('button', { type: 'submit', class: 'primary', id: 'login-submit', disabled: S.checkingSession }, S.checkingSession ? 'Checking session…' : 'Sign in', icon('lock'));
  const form = el('form', { id: 'login-form', onSubmit: async event => {
    event.preventDefault(); if (submit.disabled) return; submit.disabled = true; password.readOnly = true; submit.textContent = t('loading'); error.hidden = true;
    try {
      const result = await api('/login', { method: 'POST', data: { password: password.value } });
      if (!result.csrf) throw { code: 'INVALID_RESPONSE' };
      password.value = ''; S.csrf = result.csrf; S.authRequired = result.authRequired !== false; S.authenticated = true; S.loginError = ''; applyRouteFromHash(); render(); await refresh();
    } catch (err) { S.loginError = safeError(err); error.textContent = S.loginError; error.hidden = false; password.focus(); }
    finally { submit.disabled = false; password.readOnly = false; submit.replaceChildren('Sign in', icon('lock')); }
  } }, el('label', { for: 'admin-password' }, 'Admin password', password), submit);
  const demoUrl = new URL(location.href); demoUrl.searchParams.set('demo', '1'); demoUrl.hash = 'accounts';
  $('app').replaceChildren(el('main', { class: 'login-area', id: 'main', tabindex: '-1' },
    themeToggle(),
    el('div', { class: 'login-form' }, brandMark(),
      el('h1', {}, DEMO ? 'Gemini-mcp demo' : 'Sign in to Gemini-mcp'),
      el('p', { class: 'muted' }, DEMO ? 'Explore the admin console with sample data.' : 'Use the admin password for this gateway. Keep your Google password private.'),
      error,
      DEMO ? btn('Return to demo', () => { S.authenticated = true; applyRouteFromHash(); render(); refresh(); }, { id: 'demo-enter', class: 'primary' }) : [
        form,
        el('p', { class: 'login-security' }, icon('lock'), 'Use HTTPS for remote access.'),
        el('a', { href: demoUrl.href, id: 'demo-link' }, 'Explore with sample data', icon('playground')),
      ])));
}
const descriptions = {
  accounts: 'Your connected accounts. Everything in one place.',
  overview: 'A clear view of your gateway and recent activity.',
  requests: 'Review request metadata and errors without exposing prompts or replies.',
  sessions: 'See which account handles each session and when it changes.',
  keys: 'Manage API client keys separately from admin access.',
  models: 'Connect a client to the OpenAI-compatible API.',
  playground: 'Send a message and check the response.',
  settings: 'Manage resource limits and check gateway diagnostics.',
};
function routeActions() {
  if (S.route === 'accounts') return signInControls();
  if (S.route === 'keys') return btn([icon('plus'), 'Create key'], createKey, { id: 'create-key', class: 'primary' });
  if (S.route === 'requests') return btn([icon('download'), t('export')], () => exportRequests(), { id: 'export-requests', disabled: !S.overview });
  return null;
}
function captureFocus() {
  const node = document.activeElement;
  const drawer = $('account-drawer'), inDrawer = Boolean(drawer?.contains(node));
  if (!$('app')?.contains(node) && !inDrawer) return null;
  const inAccountsResults = !inDrawer && Boolean($('accounts-results')?.contains(node) || $('terms-action-banner')?.contains(node));
  const accountId = node.dataset?.id || node.dataset?.accountCard || node.closest?.('[data-account-card]')?.dataset?.accountCard || '';
  const selector = node.id ? `#${CSS.escape(node.id)}` : node.dataset?.action && node.dataset?.id ? `[data-action="${CSS.escape(node.dataset.action)}"][data-id="${CSS.escape(node.dataset.id)}"]${node.dataset.model ? `[data-model="${CSS.escape(node.dataset.model)}"]` : ''}` : node.dataset?.snippet ? `[data-snippet="${CSS.escape(node.dataset.snippet)}"]` : node.dataset?.requestId ? `[data-request-id="${CSS.escape(node.dataset.requestId)}"]` : node.dataset?.route ? `[data-route="${CSS.escape(node.dataset.route)}"]` : null;
  return (selector || inAccountsResults) ? { selector, inDrawer, inAccountsResults, accountId, action: node.dataset?.action || '', start: node.selectionStart, end: node.selectionEnd } : null;
}
function ensureVisibleInDrawer(target) {
  const body = $('drawer-body');
  if (!body || !target || typeof body.contains !== 'function' || !body.contains(target) || typeof body.getBoundingClientRect !== 'function' || typeof target.getBoundingClientRect !== 'function') return;
  const bodyRect = body.getBoundingClientRect(), targetRect = target.getBoundingClientRect();
  if (!bodyRect.height || !targetRect.height) return;
  const pad = 12;
  if (targetRect.top < bodyRect.top + pad) {
    body.scrollTop -= (bodyRect.top + pad) - targetRect.top;
  } else if (targetRect.bottom > bodyRect.bottom - pad) {
    body.scrollTop += targetRect.bottom - (bodyRect.bottom - pad);
  }
}
function restoreFocus(saved) {
  if (!saved || !saved.selector || $('action-dialog').open) return;
  const drawer = $('account-drawer');
  const candidates = [...document.querySelectorAll(saved.selector)].filter(node => saved.inDrawer ? Boolean(drawer?.contains(node)) : !drawer?.contains(node));
  const target = candidates.find(node => node.getClientRects().length);
  if (!target || target.disabled) return;
  target.focus({ preventScroll: true });
  if (saved.inDrawer) ensureVisibleInDrawer(target);
  if (typeof saved.start === 'number' && typeof target.setSelectionRange === 'function') try { target.setSelectionRange(saved.start, saved.end); } catch { /* Number inputs do not support text selection. */ }
}
function restoreDisplacedAccountFocus(saved) {
  if (!saved?.inAccountsResults || saved.inDrawer || S.route !== 'accounts' || S.selectedAccountId || $('action-dialog')?.open) return;
  if (document.activeElement && document.activeElement !== document.body && document.activeElement.isConnected) return;
  const visible = node => Boolean(node && !node.disabled && node.getClientRects().length);
  const card = saved.accountId ? document.querySelector(`[data-account-card="${CSS.escape(saved.accountId)}"]`) : null;
  if (card) {
    const cardTarget = card.querySelector('[data-action="open-drawer"]:not([disabled])') || card.querySelector('[data-action="open-drawer-title"]:not([disabled])');
    if (visible(cardTarget)) cardTarget.focus({ preventScroll: true });
    return;
  }
  const candidates = [
    saved.action && document.querySelector(`#accounts-results [data-action="${CSS.escape(saved.action)}"]:not([disabled])`),
    document.querySelector('#accounts-results [data-action="open-drawer"]:not([disabled])'),
    S.accountCategory && $('clear-account-category'),
    S.accountStatus && $('account-status'),
    S.accountQuery && $('account-search'),
    document.querySelector('#account-quick-filters .filter-pill[aria-pressed="true"]'),
    $('account-search'),
    $('page-title'),
    $('main'),
  ];
  candidates.find(visible)?.focus({ preventScroll: true });
}
function keepDrawerFocus(saved) {
  if (!saved?.inDrawer || !S.selectedAccountId || $('action-dialog')?.open) return;
  const drawer = $('account-drawer');
  if (drawer && !drawer.hidden && !drawer.contains(document.activeElement)) {
    drawer.focus({ preventScroll: true });
  }
}
function fold(id, title, content, initiallyOpen = false, attrs = {}) {
  const existing = $(id), open = existing ? existing.open : S.folds[id] ?? initiallyOpen;
  return el('details', { id, ...attrs, open, onToggle: event => { if (event.currentTarget.isConnected) S.folds[id] = event.currentTarget.open; } }, el('summary', { id: `${id}-toggle`, onClick: event => { S.folds[id] = !event.currentTarget.parentElement.open; } }, title), content);
}
function navigation() {
  const accounts = S.accounts || S.overview?.accounts || [];
  const hasAccountAlert = accounts.some(a => accountTermsRequired(a) || accountNeedsSignIn(a));
  const group = (label, routes) => el('div', { class: 'nav-group' }, el('span', { class: 'nav-group-label' }, label),
    routes.map(route => {
      const text = ({ requests: 'Requests', sessions: 'Sessions' })[route] || t(route);
      const alert = route === 'accounts' && hasAccountAlert;
      return link(route, [
        el('span', { class: `nav-icon nav-icon-${route}` }, icon(route)),
        el('span', { class: 'nav-label' }, text),
        alert && el('span', { class: 'nav-alert-dot', 'aria-hidden': true }),
      ], {
        'data-route': route,
        'data-rail-tip': text,
        'aria-current': S.route === route ? 'page' : null,
        'aria-label': alert ? `${text} (action required)` : text,
      });
    }));
  return el('nav', { class: 'daily-nav', 'aria-label': 'Main navigation' }, group('Workspace', ['accounts', 'overview', 'requests', 'sessions']), group('Tools', ['keys', 'models', 'playground', 'settings']));
}
function openMoreNavigation() {
  const routes = ['sessions', 'models', 'playground', 'settings'];
  openDialog('More from your workspace', 'Tools and preferences for your gateway.', el('nav', { class: 'more-menu', 'aria-label': 'More destinations' },
    routes.map(route => link(route, [el('span', { class: `nav-icon nav-icon-${route}` }, icon(route)), el('span', {}, t(route)), icon(S.route === route ? 'check' : 'chevron')], {
      'data-route': route, 'aria-current': S.route === route ? 'page' : null,
      onClick: event => { event.preventDefault(); closeDialog(); goto(route); },
    }))), null);
}
function mobileNavigation() {
  const routes = ['accounts', 'overview', 'requests', 'keys'];
  return el('nav', { class: 'mobile-tabs', 'aria-label': 'Mobile navigation' },
    routes.map(route => link(route, [icon(route), el('span', {}, ({requests: 'Activity', keys: 'API keys'})[route] || t(route))], { 'data-route': route, 'aria-current': S.route === route ? 'page' : null })),
    btn([icon('more'), el('span', {}, 'More')], openMoreNavigation, { id: 'mobile-more', 'aria-label': 'More destinations', 'aria-haspopup': 'dialog', 'aria-current': routes.includes(S.route) ? null : 'page' }));
}
function autoRefreshControl() {
  return el('label', { class: 'check-label auto-refresh' }, el('input', { id: 'auto-refresh', type: 'checkbox', role: 'switch', checked: S.auto, onChange: event => { S.auto = event.target.checked; savePref('gemini_quota_auto', String(S.auto)); if (S.auto) S.nextAuto = 0; scheduleRefresh(); maybeAutoRefresh(); } }), 'Auto every 5 min');
}
function gatewayBaseUrl() { return DEMO || location.protocol === 'file:' ? 'http://127.0.0.1:47821/v1' : `${location.origin}/v1`; }
function gatewayMcpUrl() { return DEMO || location.protocol === 'file:' ? 'http://127.0.0.1:47821/mcp' : `${location.origin}/mcp`; }
function mcpEndpointEnabled() { return (S.settings?.mcpEnabled ?? S.overview?.settings?.mcpEnabled) !== false; }
function hasSignedInAccountOrActivity() {
  const accounts = Array.isArray(S.accounts) ? S.accounts : Array.isArray(S.overview?.accounts) ? S.overview.accounts : [];
  const hasSignedIn = accounts.some(a => a && (a.status === 'ready' || a.authenticationStatus === 'ready' || a.authenticationStatus === 'signed_in'));
  const totalReq = S.overview?.metrics?.totalRequests;
  const hasActivity = (typeof totalReq === 'number' && totalReq > 0) || (Array.isArray(S.overview?.requests) && S.overview.requests.length > 0);
  return hasSignedIn || hasActivity;
}
function shouldShowStarPrompt() {
  return !DEMO && !S.starPromptDismissed && Boolean(S.overview) && hasSignedInAccountOrActivity();
}
function dismissStarPrompt() {
  if (S.starPromptDismissed) return;
  S.starPromptDismissed = true;
  savePref('gemini_star_prompt_dismissed', '1');
  render();
}
function githubMark() {
  return svg('svg', { class: 'topbar-github-mark', viewBox: '0 0 24 24', fill: 'currentColor', 'aria-hidden': true },
    svg('path', { d: 'M12 .5C5.65.5.5 5.65.5 12c0 5.08 3.29 9.39 7.86 10.91.57.1.78-.25.78-.55 0-.27-.01-1.15-.02-2.09-3.2.7-3.88-1.36-3.88-1.36-.52-1.33-1.28-1.69-1.28-1.69-1.05-.72.08-.7.08-.7 1.16.08 1.77 1.19 1.77 1.19 1.03 1.76 2.7 1.25 3.36.96.1-.75.4-1.25.73-1.54-2.55-.29-5.24-1.28-5.24-5.68 0-1.26.45-2.28 1.19-3.09-.12-.29-.52-1.46.11-3.05 0 0 .97-.31 3.18 1.18a11.04 11.04 0 0 1 5.79 0c2.2-1.49 3.17-1.18 3.17-1.18.63 1.59.23 2.76.11 3.05.74.81 1.19 1.83 1.19 3.09 0 4.41-2.69 5.39-5.26 5.67.42.36.79 1.07.79 2.16 0 1.56-.01 2.82-.01 3.2 0 .31.21.66.79.55A11.51 11.51 0 0 0 23.5 12C23.5 5.65 18.35.5 12 .5Z' }));
}
function topbarStarControl() {
  if (!GITHUB_REPO_URL) return null;
  return el('a', {
    id: 'topbar-github-star',
    class: 'button topbar-github',
    href: GITHUB_REPO_URL,
    target: '_blank',
    rel: 'noopener noreferrer',
    title: 'GitHub repository · Star Gemini-mcp',
    'aria-label': 'GitHub repository · Star Gemini-mcp',
    onClick: () => { if (!S.starPromptDismissed) dismissStarPrompt(); },
  }, githubMark(), el('span', { class: 'topbar-github-label' }, 'GitHub'), el('span', { class: 'topbar-github-star', 'aria-hidden': true }, icon('star')));
}
function starPromptBanner() {
  if (!GITHUB_REPO_URL || !shouldShowStarPrompt()) return null;
  return el('aside', {
    id: 'star-prompt-banner',
    class: 'star-prompt-banner',
    'aria-label': 'Support Gemini-mcp on GitHub',
  },
    el('div', { class: 'star-prompt-copy' },
      el('span', { class: 'star-prompt-icon', 'aria-hidden': true }, icon('star')),
      el('span', {}, 'Finding Gemini-mcp useful? A GitHub star helps more developers discover the project.'),
    ),
    el('div', { class: 'star-prompt-actions' },
      el('a', {
        id: 'star-prompt-cta',
        class: 'button compact star-prompt-cta',
        href: GITHUB_REPO_URL,
        target: '_blank',
        rel: 'noopener noreferrer',
        onClick: dismissStarPrompt,
      }, icon('star'), el('span', {}, 'Star on GitHub')),
      btn(icon('close'), dismissStarPrompt, {
        id: 'star-prompt-dismiss',
        class: 'icon-button compact quiet',
        'aria-label': 'Dismiss GitHub star reminder',
        title: t('close'),
      }),
    ),
  );
}
function hideRailTooltip() {
  const tip = $('rail-tooltip');
  if (tip) tip.dataset.visible = 'false';
}
function showRailTooltip(target) {
  const tip = $('rail-tooltip');
  if (!tip || !S.sidebarCollapsed || !target?.dataset?.railTip) { hideRailTooltip(); return; }
  const rect = target.getBoundingClientRect();
  const railRect = target.closest('.topbar')?.getBoundingClientRect() || rect;
  tip.textContent = target.dataset.railTip;
  tip.style.insetInlineStart = `${Math.round(railRect.right + 12)}px`;
  tip.style.insetBlockStart = `${Math.round(rect.top + rect.height / 2)}px`;
  tip.dataset.visible = 'true';
}
function setSidebarCollapsed(collapsed) {
  const next = Boolean(collapsed);
  S.sidebarCollapsed = next;
  savePref('gemini_sidebar_collapsed', next ? '1' : '0');
  hideRailTooltip();
  const shell = document.querySelector('.shell');
  if (shell) shell.dataset.sidebarCollapsed = next ? 'true' : 'false';
  const toggle = $('sidebar-toggle');
  if (toggle) {
    toggle.setAttribute('aria-expanded', String(!next));
    toggle.setAttribute('aria-label', next ? 'Expand navigation sidebar' : 'Collapse navigation sidebar to icons');
    toggle.setAttribute('title', next ? 'Expand sidebar' : 'Collapse sidebar to icons');
  }
}
function render() {
  const savedFocus = captureFocus(); applyPreferences();
  if (!S.authenticated) { closeAccountDrawer(false); renderLogin(); restoreFocus(savedFocus); return; }
  const exitDemo = new URL(location.href); exitDemo.searchParams.delete('demo');
  const base = gatewayBaseUrl();
  const topbar = el('aside', {
    class: 'topbar',
    'aria-label': 'Workspace sidebar',
    onPointerOver: event => { const item = event.target.closest?.('[data-rail-tip]'); if (item) showRailTooltip(item); },
    onPointerOut: event => { if (!event.relatedTarget || !event.currentTarget.contains(event.relatedTarget) || !event.relatedTarget.closest?.('[data-rail-tip]')) hideRailTooltip(); },
    onFocusIn: event => { const item = event.target.closest?.('[data-rail-tip]'); if (item) showRailTooltip(item); },
    onFocusOut: () => hideRailTooltip(),
    onScroll: () => hideRailTooltip(),
  }, brand(), navigation(),
    el('div', { class: 'sidebar-bottom' },
      el('div', { class: 'sidebar-connection' }, el('div', { class: 'sidebar-connection-label' }, icon('lock'), 'Gateway endpoint'),
        btn([el('span', { class: 'mono', title: base }, base), icon('copy')], () => copy(base), { id: 'topbar-endpoint', class: 'endpoint-pill quiet', 'data-rail-tip': 'Copy gateway endpoint', 'aria-label': 'Copy gateway base URL', title: `Copy ${base}` })),
      el('div', { class: 'workspace-profile', title: 'Local workspace' }, el('span', { class: 'workspace-avatar', 'aria-hidden': true }, 'G'), el('div', { class: 'workspace-profile-copy' }, el('strong', {}, 'Local workspace'), el('span', {}, DEMO ? 'Preview environment' : 'Gateway operations')))));
  const sidebarDock = el('div', { class: 'sidebar-dock' }, topbar, el('div', { id: 'rail-tooltip', class: 'nav-tooltip', 'aria-hidden': 'true', 'data-visible': 'false' }));
  const sidebarToggle = btn(icon('sidebar'), () => setSidebarCollapsed(!S.sidebarCollapsed), {
    id: 'sidebar-toggle',
    class: 'icon-button quiet sidebar-toggle',
    'aria-label': S.sidebarCollapsed ? 'Expand navigation sidebar' : 'Collapse navigation sidebar to icons',
    'aria-expanded': String(!S.sidebarCollapsed),
    title: S.sidebarCollapsed ? 'Expand sidebar' : 'Collapse sidebar to icons',
  });
  const workspaceTop = el('header', { class: 'workspace-top' },
    el('div', { class: 'workspace-leading' },
      sidebarToggle,
      el('div', { class: 'breadcrumb', 'aria-label': 'Current location' }, el('span', {}, 'Workspace'), el('span', { 'aria-hidden': true }, '/'), el('strong', {}, t(S.route)))),
    el('div', { class: 'mobile-brand' }, brand(),
      el('div', { class: 'mobile-crumb', 'aria-label': 'Current location' }, el('span', {}, 'Workspace'), el('span', { 'aria-hidden': true }, '/'), el('strong', {}, t(S.route)))),
    el('div', { class: 'toolbar' },
    settingsDirty() && S.route !== 'settings' && link('settings', 'Unsaved draft', { class: 'draft-indicator', id: 'settings-draft-indicator', 'aria-label': 'Return to unsaved settings draft' }),
    el('span', { class: 'workspace-mode' }, DEMO ? 'Preview' : 'Operations'),
    topbarStarControl(),
    themeToggle(),
    S.authRequired && btn(icon('logout'), logout, { id: 'logout', class: 'icon-button quiet', 'aria-label': t('logout') })));
  const demoBanner = DEMO && el('div', { class: 'demo-banner', id: 'demo-banner' },
    el('div', { class: 'demo-copy' }, icon('eye'), el('strong', {}, 'Interactive preview'), el('span', {}, 'Sample data. Changes reset on reload.')),
    el('label', { class: 'demo-scenario' }, el('span', {}, 'Scenario'),
      select('demo-scenario', [['sample', 'Sample data'], ['terms', 'Terms required'], ['empty', 'No accounts'], ['auth', 'Sign-in errors'], ['quota', 'Usage data'], ['failure', 'API error']], S.demoScenario, setDemoScenario)),
    !PREVIEW_ONLY && el('a', { href: exitDemo.href }, 'Exit demo'));
  const main = el('main', { id: 'main', class: 'main', tabindex: '-1' }, el('div', { class: 'page-heading' }, el('div', {}, el('h1', { id: 'page-title', tabindex: '-1' }, t(S.route)), descriptions[S.route] && el('p', {}, descriptions[S.route])), el('div', { class: 'actions' }, routeActions())),
    el('div', { id: 'page-error', hidden: !S.error, role: 'alert', class: 'notice rose page-error' }, el('span', {}, S.error), btn(t('retry'), () => refresh())),
    starPromptBanner(),
    el('div', { id: 'page-content', 'data-page': S.route, 'aria-busy': String(S.loading) }, renderPage()));
  $('app').replaceChildren(el('div', { class: 'shell', 'data-sidebar-collapsed': S.sidebarCollapsed ? 'true' : 'false' }, sidebarDock, el('div', { class: 'workspace' }, workspaceTop, demoBanner, main), mobileNavigation()));
  renderAccountDrawer();
  restoreFocus(savedFocus);
  restoreDisplacedAccountFocus(savedFocus);
  keepDrawerFocus(savedFocus);
}
function select(id, options, value, action) {
  return createSelectControl(id, options, value, action);
}
function renderPage() {
  if (!S.overview) return S.loading ? el('div', { class: 'panel loading' }, brandMark(), t('loading')) : el('div', { class: 'panel' }, empty('No gateway snapshot', 'Refresh to load the admin API. No demo data is shown in real mode.'));
  const pages = { overview: overviewPage, accounts: accountsPage, sessions: sessionsPage, requests: requestsPage, models: modelsPage, playground: playgroundPage, keys: keysPage, settings: settingsPage };
  const animate = S.enterRoute; S.enterRoute = false;
  return el('div', { class: `stack${animate ? ' content-enter' : ''}` }, pages[S.route]());
}
function updateContent() { const saved = captureFocus(); const container = $('page-content'); if (container) container.replaceChildren(renderPage()); renderAccountDrawer(); restoreFocus(saved); restoreDisplacedAccountFocus(saved); keepDrawerFocus(saved); }
function scheduleRefresh() { clearInterval(S.timer); S.timer = S.authenticated ? setInterval(maybeAutoRefresh, 15000) : null; }
function canAutoRefresh() {
  return S.auto && S.authenticated && S.accounts?.length > 0 && !document.hidden && !S.bulkBusy && !S.loading && !S.actionBusy && !S.settingsBusy && !settingsDirty() && !$('action-dialog').open && !selectMenuIsOpen() && !S.testBusy && ![...modelTests.values()].some(r => r.status === 'busy') && !quotaPending.size && !subscriptionPending.size && !document.activeElement?.matches('textarea,input:not([type="checkbox"]):not([type="radio"]),select:not(#account-status):not(#account-test-model),[role="combobox"]:not(#account-status):not(#account-test-model)');
}
function maybeAutoRefresh() { if (canAutoRefresh() && Date.now() >= S.nextAuto) void startBulkRefresh('auto'); }
document.addEventListener('visibilitychange', () => { if (!document.hidden) maybeAutoRefresh(); });
function bulkStatusText() {
  const j = S.bulkJob;
  if (S.bulkError) return 'Update failed. Showing previous values. Try again.';
  if (S.bulkBusy && j?.status !== 'running') return 'Checking usage…';
  if (!j) return 'Refresh checks usage without a model request.';
  const counts = ['updated', 'missing', 'failed', 'skipped'].filter(key => j[key]).map(key => `${j[key]} ${key}`);
  if (j.status === 'running') counts.unshift(`Checking ${j.completed} of ${j.total}`);
  if (j.status === 'cancelled') counts.push('Cancelled');
  if (j.failed) counts.push('Previous values shown for failed checks');
  return counts.join(' · ') || 'No accounts to refresh';
}
function updateBulkUI() {
  const status = $('bulk-status'); if (status) { status.textContent = bulkStatusText(); status.dataset.state = S.bulkError || S.bulkJob?.failed ? 'error' : S.bulkBusy ? 'running' : 'idle'; }
  const button = $('refresh-all'); if (button) button.disabled = S.bulkBusy || S.loading;
}
function applyBulkJob(job) {
  if (!job || !Array.isArray(job.results) || !['running', 'completed', 'cancelled'].includes(job.status)) throw { code: 'INVALID_RESPONSE' };
  S.bulkJob = job;
  let terminalCount = 0;
  for (const result of job.results) {
    if ((['updated', 'missing'].includes(result.status) || result.status === 'skipped' && result.reason === 'QUOTA_SNAPSHOT_NEWER') && result.quota) {
      for (const list of [S.accounts, S.overview?.accounts]) {
        const account = list?.find(a => a.id === result.accountId);
        if (!account) continue;
        account.quota = result.quota;
        if (result.subscription) account.subscription = result.subscription;
        if (result.email) account.email = result.email;
      }
      quotaRefreshErrors.delete(result.accountId);
    } else if (result.status === 'failed' || result.status === 'error') {
      const code = result.reason || result.code || 'QUOTA_FETCH_FAILED';
      quotaRefreshErrors.set(result.accountId, { code, message: safeError({ code }) });
    }
    if (['updated', 'missing', 'failed', 'error', 'skipped'].includes(result.status)) terminalCount++;
  }
  const saved = captureFocus();
  if (S.route === 'overview' && terminalCount > 0) {
    updateContent();
  } else {
    const resultsHost = $('accounts-results');
    if (resultsHost && terminalCount > 0) {
      const renderedIds = [...resultsHost.querySelectorAll('[data-account-card]')].map(n => n.dataset.accountCard);
      const nextIds = filteredAccounts(S.accounts || []).map(a => a.id);
      const sameCards = renderedIds.length === nextIds.length && renderedIds.every((id, idx) => id === nextIds[idx]);
      if (!sameCards) {
        resultsHost.replaceChildren(accountResults());
      } else {
        for (const result of job.results) {
          if (!['updated', 'missing', 'failed', 'skipped'].includes(result.status)) continue;
          const account = S.accounts?.find(a => a.id === result.accountId);
          const target = document.querySelector(`[data-daily-quota="${CSS.escape(result.accountId)}"]`);
          if (account && target) target.replaceWith(dailyQuota(account));
        }
      }
    }
    for (const result of job.results) {
      if (!['queued', 'running', 'updated', 'missing', 'failed', 'skipped'].includes(result.status)) continue;
      const account = S.accounts?.find(a => a.id === result.accountId);
      if (!account) continue;
      for (const detailed of document.querySelectorAll(`.account-quota[data-quota="${CSS.escape(result.accountId)}"]`)) {
        detailed.replaceWith(accountQuotaView(account));
      }
      const rawPaths = $(`drawer-raw-paths-${result.accountId}`);
      if (rawPaths) {
        const rawPathsNode = accountRawRowIdentities(account);
        rawPaths.replaceChildren(...(rawPathsNode ? [rawPathsNode] : []));
      }
    }
    if (terminalCount > 0) {
      const filters = $('account-quick-filters');
      if (filters) filters.replaceWith(quickFilterPills());
      const pulse = $('pool-pulse');
      if (pulse) pulse.replaceWith(poolPulseGrid());
    }
    if (!$('action-dialog')?.open) {
      if (saved && (!document.activeElement || document.activeElement === document.body || !document.activeElement.isConnected)) {
        restoreFocus(saved);
        restoreDisplacedAccountFocus(saved);
      }
      if (S.selectedAccountId && !$('account-drawer')?.hidden && (!document.activeElement || document.activeElement === document.body || !$('account-drawer')?.contains(document.activeElement))) {
        $('account-drawer')?.focus({ preventScroll: true });
      }
    }
  }
  updateBulkUI();
}
async function requestBulkJob(trigger, epoch) {
  if (S.bulkJob?.status === 'running') {
    try { return await api(`/accounts/quota-refresh/${encodeURIComponent(S.bulkJob.id)}`); }
    catch (error) { if (epoch !== S.epoch || !S.authenticated || error.code !== 'QUOTA_REFRESH_JOB_NOT_FOUND') throw error; S.bulkJob = null; }
  }
  if (epoch !== S.epoch || !S.authenticated || document.hidden) throw { code: 'REQUEST_CANCELLED' };
  return api('/accounts/quota-refresh', { method: 'POST', data: { trigger } });
}
async function startBulkRefresh(trigger = 'manual') {
  if (!S.authenticated || S.bulkBusy || document.hidden) return;
  S.bulkBusy = true; S.bulkError = ''; S.nextAuto = Date.now() + 300000; updateBulkUI();
  const epoch = S.epoch;
  try {
    const result = await requestBulkJob(trigger, epoch);
    if (epoch !== S.epoch || !S.authenticated) return;
    applyBulkJob(result.job);
    if (result.job.status === 'running') { scheduleBulkPoll(epoch); return; }
  } catch (error) { if (epoch === S.epoch && S.authenticated) S.bulkError = safeError(error); }
  if (epoch === S.epoch) { S.bulkBusy = false; updateBulkUI(); }
}
function scheduleBulkPoll(epoch) {
  clearTimeout(S.bulkPoll);
  S.bulkPoll = setTimeout(async () => {
    if (epoch !== S.epoch || !S.authenticated) return;
    if (document.hidden) { scheduleBulkPoll(epoch); return; }
    try {
      const { job } = await api(`/accounts/quota-refresh/${encodeURIComponent(S.bulkJob.id)}`);
      if (epoch !== S.epoch || !S.authenticated) return;
      applyBulkJob(job);
      if (job.status === 'running') { scheduleBulkPoll(epoch); return; }
      await refresh();
    } catch (error) {
      if (epoch !== S.epoch) return;
      if (error.code === 'QUOTA_REFRESH_JOB_NOT_FOUND') {
        S.bulkJob = null; S.bulkBusy = false; S.bulkError = ''; S.nextAuto = 0;
        await refresh(); return;
      }
      S.bulkError = safeError(error);
    }
    if (epoch === S.epoch) { S.bulkBusy = false; updateBulkUI(); }
  }, 700);
}
async function refresh() {
  if (!S.authenticated) return;
  if (S.loading) { S.refreshQueued = true; return; }
  S.refreshQueued = false;
  const epoch = S.epoch; const route = S.route; const lookupEpoch = S.routeEpoch; S.loading = true; S.error = ''; render();
  try {
    const overview = await api('/overview');
    if (!overview || !Array.isArray(overview.accounts) || !Array.isArray(overview.requests) || !overview.metrics) throw { code: 'INVALID_RESPONSE' };
    if (epoch !== S.epoch || !S.authenticated) return;
    S.overview = overview; S.accounts = overview.accounts; S.lastLoaded = new Date().toISOString();
    if (!S.settings) S.settings = overview.settings;
    if (route === 'accounts') { const result = await api('/accounts'); if (!Array.isArray(result.accounts)) throw { code: 'INVALID_RESPONSE' }; if (epoch === S.epoch) S.accounts = result.accounts; }
    if (route === 'keys') { const result = await api('/keys'); if (!Array.isArray(result.keys)) throw { code: 'INVALID_RESPONSE' }; if (epoch === S.epoch) S.keys = result.keys; }
    if (route === 'models') { const result = await api('/model-mappings'); if (!Array.isArray(result.mappings)) throw { code: 'INVALID_RESPONSE' }; if (epoch === S.epoch) S.modelMappings = result.mappings; }
    if (route === 'settings') { const result = await api('/settings'); if (!editableSettings.every(key => key in result)) throw { code: 'INVALID_RESPONSE' }; if (epoch === S.epoch) S.settings = result; }
  } catch (error) { if (epoch === S.epoch && S.authenticated) S.error = safeError(error); }
  finally {
    if (epoch === S.epoch) {
      S.loading = false;
      const queued = S.refreshQueued || route !== S.route || lookupEpoch !== S.routeEpoch;
      if (!queued && route === 'accounts' && !S.error) S.pendingAccountLookup = '';
      render();
      focusRouteTarget();
      scheduleRefresh();
      if (queued) refresh(); else maybeAutoRefresh();
    }
  }
}
async function logout() {
  confirmDialog('Sign out of this workspace?', 'Your admin session will end. Gateway requests and API keys are unaffected.', 'Admin session', async () => {
    await api('/logout', { method: 'POST' }); expireSession(); S.loginError = ''; render();
  }, t('logout'));
}
function applyRouteFromHash() {
  S.routeEpoch++;
  const { route, params } = readRouteHash(), clean = key => (params.get(key) || '').slice(0, 180);
  const account = route === 'accounts' ? clean('account') : '';
  const model = account ? clean('model') : '';
  if (route !== 'keys') revealedKeys.clear();
  if (route !== 'accounts' || !account) closeAccountDrawer(false);
  S.route = route; S.pendingAccountLookup = account; S.deepLink = { account, model, session: clean('session'), diagnostics: clean('diagnostics'), capabilities: clean('capabilities') };
  if (S.deepLink.account) {
    S.accountQuery = ''; S.accountStatus = ''; S.accountAttention = false; S.accountCategory = ''; S.accountQuickFilter = '';
    S.selectedAccountId = S.deepLink.account;
    S.drawerReturnFocus = { selector: `[data-action="open-drawer"][data-id="${CSS.escape(S.deepLink.account)}"]`, inDrawer: false };
  }
  if (route === 'requests') {
    const reqKeys = ['status', 'model', 'account', 'key', 'path', 'sort'];
    let touched = false;
    for (const k of reqKeys) {
      const val = clean(k);
      if (val) { S.filters[k] = val; touched = true; }
    }
    if (touched) S.filters.page = 1;
  }
  if (S.deepLink.session) S.sessionQuery = S.deepLink.session;
  if (S.deepLink.capabilities === '1') { S.capabilitiesOpen = true; S.folds['capabilities-details'] = true; }
  if (S.deepLink.diagnostics === '1') { S.folds.advanced = true; $('advanced')?.setAttribute('open', ''); if (S.diagnostics) S.diagnosticsOpen = true; }
  S.enterRoute = true; S.pendingRouteFocus = true;
}
function focusRouteTarget() {
  if (!S.pendingRouteFocus || $('action-dialog')?.open) return;
  if (S.route === 'accounts' && S.deepLink.account && !(S.accounts || []).some(a => a.id === S.deepLink.account) && (S.accounts === null || S.loading || S.pendingAccountLookup === S.deepLink.account)) {
    if (S.error && !S.loading && (!document.activeElement || document.activeElement === document.body)) {
      ($('page-title') || $('main'))?.focus({ preventScroll: true });
    }
    return;
  }
  let target = $('page-title');
  if (S.route === 'accounts' && S.deepLink.account) {
    const account = (S.accounts || []).find(a => a.id === S.deepLink.account);
    if (account) {
      S.selectedAccountId = account.id;
      clearAccountCardSelection();
      document.querySelector(`[data-account-card="${CSS.escape(account.id)}"]`)?.classList?.add('is-selected');
      document.querySelector(`.account-drawer-trigger[data-id="${CSS.escape(account.id)}"]`)?.setAttribute('aria-expanded', 'true');
      renderAccountDrawer();
      target = S.deepLink.model && (S.overview?.models || []).includes(S.deepLink.model)
        ? $(`account-models-${account.id}`)
        : $('account-drawer');
    }
  } else if (S.route === 'sessions' && S.deepLink.session) target = $('session-results');
  else if (S.route === 'settings' && S.deepLink.diagnostics === '1') target = $('load-diagnostics');
  else if (S.route === 'models' && S.deepLink.capabilities === '1') target = document.querySelector('#capabilities-details > summary');
  if (!target) target = $('page-title');
  if (!target) return;
  S.pendingRouteFocus = false; target.focus({ preventScroll: true }); target.scrollIntoView({ block: 'nearest', behavior: 'auto' }); ensureVisibleInDrawer(target);
}
function goto(route, params = {}) { const next = routeHash(route, params); if (location.hash === next) { applyRouteFromHash(); render(); focusRouteTarget(); refresh(); } else location.hash = next.slice(1); }
window.addEventListener('hashchange', () => { if (!S.authenticated) return; applyRouteFromHash(); render(); focusRouteTarget(); refresh(); });
function syncScrollHeader() {
  document.documentElement.dataset.scrolled = window.scrollY > 12 ? 'true' : 'false';
}
window.addEventListener('scroll', syncScrollHeader, { passive: true });
syncScrollHeader();
// A-042: keep Skip to content from mutating location.hash and kicking keyboard users back to Accounts.
$('skip-link')?.addEventListener('click', event => {
  event.preventDefault();
  const main = $('main');
  if (main) { main.focus({ preventScroll: true }); main.scrollIntoView({ block: 'start', behavior: 'auto' }); }
});
// Adapt persistent navigation when the user increases the browser's text size.
const textSizeProbe = el('span', { class: 'text-size-probe', 'aria-hidden': 'true' });
document.body.append(textSizeProbe);
new ResizeObserver(entries => {
  document.documentElement.classList.toggle('large-type', entries[0].contentRect.width > 20);
}).observe(textSizeProbe);
