
function metric(label, value, note, symbol, unit = '') { return el('article', { class: 'metric' }, el('div', { class: 'metric-label' }, label, icon(symbol)), el('div', { class: 'metric-value' }, value, unit && el('span', { class: 'unit' }, unit)), el('div', { class: 'metric-note' }, note)); }
function latencyChart(requests, compact = false) {
  const sample = requests.filter(r => finite(r.durationMs) && r.durationMs >= 0).slice(0, compact ? 18 : 48).reverse();
  if (!sample.length) return compact ? mono('—') : empty('No measured requests', 'The chart uses only measured durations in the returned sample.');
  const width = compact ? 76 : 640, height = compact ? 24 : 180, top = compact ? 2 : 16, bottom = compact ? 2 : 12;
  const max = Math.max(1, ...sample.map(r => r.durationMs));
  const chart = svg('svg', { viewBox: `0 0 ${width} ${height}`, class: compact ? 'spark' : 'chart', preserveAspectRatio: 'none', role: 'img', 'aria-label': `Recent measured request durations, maximum ${max} milliseconds` });
  chart.append(svg('title', {}, document.createTextNode(`${sample.length} measured requests · maximum ${max} ms`)));
  if (!compact) for (let i = 0; i < 4; i++) chart.append(svg('line', { x1: 0, y1: top + i * (height - top - bottom) / 3, x2: width, y2: top + i * (height - top - bottom) / 3, stroke: 'var(--border)', 'stroke-dasharray': '3 5', 'stroke-width': 1 }));
  const step = width / sample.length;
  sample.forEach((r, index) => { const h = Math.max(2, r.durationMs / max * (height - top - bottom)); chart.append(svg('rect', { x: index * step + step * .18, y: height - bottom - h, width: Math.max(1, step * .64), height: h, rx: compact ? 1 : 2, fill: Number(r.status) >= 400 ? 'var(--rose)' : 'var(--violet)', opacity: compact ? .8 : .85 })); });
  return compact ? chart : el('div', { class: 'chart-wrap' }, chart, el('div', { class: 'chart-axis' }, el('span', {}, date(sample[0].at, true)), el('span', {}, 'Each bar = one request'), el('span', {}, date(sample.at(-1).at, true))), el('p', { class: 'chart-note' }, `Latest ${sample.length} measured requests · relative height · max ${num(max)} ms. Not a full historical timeseries.`));
}
const quotaPending = new Set();
const quotaPercentLabel = (q, row) => q.source === 'official' && q.provider === 'google-robin' && row.percentMeaning === 'used' ? 'Used' : 'Provider percentage (meaning unspecified)';
const quotaTimestampLabel = (q, row) => q.source === 'official' && q.provider === 'google-robin' && row.timestampMeaning === 'window_refresh' ? 'Usage window refreshes: ' : 'Google quota time: ';
const isQuotaRefreshError = id => quotaRefreshErrors.has(id) && quotaRefreshErrors.get(id)?.code !== 'QUOTA_REFRESH_THROTTLED';
function quotaView(account, detailed = false) {
  if (detailed) return accountQuotaView(account);
  const q = account.quota || {}, rows = (q.usageRows || []).slice(0, 2), budgets = (q.budgets || []).slice(0, 1), known = q.source === 'official';
  const failed = q.status === 'error' || isQuotaRefreshError(account.id);
  const hasSnapshot = rows.length > 0 || budgets.length > 0;
  return el('div', { class: 'overview-quota', 'data-quota': account.id },
    failed && el('div', { class: 'overview-quota-head' }, badge('Update failed', 'amber')),
    rows.map(row => el('div', { class: 'overview-quota-item' },
      el('div', { class: 'overview-quota-row' },
        el('span', { class: 'overview-quota-label' }, row.label),
        el('strong', { class: 'number' }, finite(row.providerPercent) ? `${num(row.providerPercent)}% used` : 'Not supplied')),
      finite(row.providerPercent) && el('div', { class: 'mini-bar', 'aria-hidden': 'true' }, el('span', { style: `width:${Math.max(0, Math.min(100, row.providerPercent))}%` })),
      row.providerTimestamp && el('small', { class: 'quota-time' }, 'Resets ', el('time', { datetime: row.providerTimestamp, title: row.providerTimestamp }, date(row.providerTimestamp))))),
    budgets.map((budget, index) => el('div', { class: 'overview-quota-item' },
      el('div', { class: 'overview-quota-row' },
        el('span', { class: 'overview-quota-label' }, `Budget ${index + 1}`),
        el('strong', { class: 'number' }, finite(budget.available) || finite(budget.max) ? `${finite(budget.available) ? num(budget.available) : '—'} / ${finite(budget.max) ? num(budget.max) : '—'}` : 'Not supplied')),
      finite(budget.remainingPercent) && el('small', { class: 'quota-time' }, `${num(budget.remainingPercent)}% remaining`))),
    !hasSnapshot && el('p', { class: 'help' }, known ? 'No usage values returned.' : 'No provider quota snapshot yet.'),
    el('small', { class: 'quota-time overview-quota-updated' }, q.updatedAt ? `Updated ${date(q.updatedAt)}` : 'Not yet updated', failed ? ' · showing previous values' : ''));
}
// Account-page contract: provider values lead; local activity and technical evidence stay separate.
const accountDisclosures = new Set(), quotaRefreshErrors = new Map();
function accountDisclosure(kind, id, title, content) {
  const key = `${kind}-${id}`;
  const existing = document.querySelector(`[data-${kind}-details="${CSS.escape(id)}"]`);
  const open = existing ? existing.open : accountDisclosures.has(key);
  if (open) accountDisclosures.add(key); else accountDisclosures.delete(key);
  return el('details', { class: 'account-disclosure', [`data-${kind}-details`]: id, open, onToggle: event => {
    if (!event.currentTarget.isConnected) return;
    if (event.currentTarget.open) accountDisclosures.add(key); else accountDisclosures.delete(key);
  } }, el('summary', { id: `account-disclosure-${key}`, onClick: event => {
    // Native toggle events are deferred; record the imminent state before a quick refresh.
    if (event.currentTarget.parentElement.open) accountDisclosures.delete(key); else accountDisclosures.add(key);
  } }, title), content);
}
function quotaRefreshBlockReason(a) {
  if (!a.enabled) return 'Enable this account to refresh.';
  if (a.authenticationStatus === 'login_required' || a.status === 'login_required') return 'Sign in again to refresh.';
  if (a.authenticationStatus === 'auth_error' || a.status === 'auth_error') return 'Reconnect this account to refresh.';
  return '';
}
function bulkResultView(a) {
  const result = S.bulkJob?.results?.find(r => r.accountId === a.id);
  if (!result) return null;
  const status = { queued: 'Waiting', running: 'Checking', updated: 'Usage updated', missing: 'No new usage values supplied', failed: 'Lookup failed; saved values kept where available', skipped: 'Skipped' }[result.status] || t('unknown');
  const reason = { ACCOUNT_DISABLED: 'account disabled', ACCOUNT_LOGIN_REQUIRED: 'sign-in needed', ACCOUNT_BUSY: 'account busy', QUOTA_REFRESH_THROTTLED: 'checked less than 30 seconds ago', QUOTA_SNAPSHOT_NEWER: 'newer saved usage kept' }[result.reason];
  return el('p', { class: 'help', 'data-bulk-account-result': a.id }, 'Last Refresh all: ', status, reason ? ` · ${reason}` : '', result.reason && !reason && /^[A-Z0-9_]{1,64}$/.test(result.reason) ? ` · ${result.reason}` : '');
}
function accountRawRowIdentities(a) {
  return (a.quota?.usageRows || []).some(r => r.sourcePath)
    ? fold(`quota-paths-${a.id}`, 'Raw row identities', definition((a.quota.usageRows || []).map(r => [r.label || t('unknown'), mono(r.sourcePath || 'Not supplied')])))
    : null;
}
function accountQuotaView(a) {
  const q = a.quota || {}, known = q.source === 'official', pending = quotaPending.has(a.id);
  const rows = (q.usageRows || []).slice(0, 32), budgets = (q.budgets || []).slice(0, 32), refills = (q.refills || []).slice(0, 32);
  const stamp = (label, value, attrs = {}) => el('span', { class: 'quota-time', ...attrs }, label, value ? el('time', { datetime: value, title: value }, date(value)) : '—');
  const blocked = quotaRefreshBlockReason(a), hasData = rows.length > 0 || budgets.length > 0 || refills.length > 0;
  const quotaErr = quotaRefreshErrors.get(a.id);
  const throttled = quotaErr?.code === 'QUOTA_REFRESH_THROTTLED';
  const failed = q.status === 'error' || (Boolean(quotaErr) && !throttled);
  const observedAt = r => r.observedAt || r.updatedAt || q.usageUpdatedAt || q.updatedAt;
  const commonObservation = rows.length > 0 && rows.every(r => observedAt(r) === observedAt(rows[0]));
  const feedback = pending
    ? 'Updating usage…'
    : throttled ? quotaErr.message
    : failed ? 'Update failed. ' + (hasData ? 'Showing previous values. ' : 'No usage data yet. ') + (quotaErr?.message || q.errorCode || 'QUOTA_ERROR')
    : q.status === 'missing' ? hasData ? 'No new values returned. Showing previous values.' : 'No usage data returned.'
    : hasData ? '' : 'No usage data yet.';
  return el('section', { class: 'account-quota', 'data-quota': a.id, 'aria-label': 'Provider usage' },
    bulkResultView(a),
    el('div', { class: 'account-section-head' }, el('h3', {}, 'Usage')),
    rows.length > 0 && el('p', { class: 'quota-value-note', 'data-quota-value-note': '' }, 'Google raw percentages — not a remaining balance or a local request count.'),
    el('div', { class: 'quota-tiles', 'aria-busy': String(pending) }, rows.map(r => el('div', { class: 'quota-tile', 'data-quota-usage': '' },
      el('h4', {}, r.label), el('span', { class: 'quota-time', 'data-quota-percent-meaning': '' }, quotaPercentLabel(q, r)), el('strong', { class: 'quota-value number', 'data-quota-percent': '' }, finite(r.providerPercent) ? `${num(r.providerPercent)}%` : 'Not supplied'),
      finite(r.providerPercent) && el('div', { class: 'quota-bar', 'aria-hidden': true }, el('span', { style: `width:${Math.max(0, Math.min(100, r.providerPercent))}%` })),
      stamp(quotaTimestampLabel(q, r), r.providerTimestamp, { 'data-quota-provider-time': '' }),
      !commonObservation && stamp('Display observed: ', observedAt(r), { 'data-quota-observed': '' }))),
    budgets.map((b, i) => el('div', { class: 'quota-tile quota-budget', 'data-quota-budget': '' },
      el('h4', {}, `Budget ${i + 1} · scope not supplied`),
      (finite(b.available) || finite(b.max)) && el('div', {}, el('span', { class: 'quota-time' }, 'Available / maximum'), el('strong', { class: 'quota-value number' }, `${finite(b.available) ? num(b.available) : '—'} / ${finite(b.max) ? num(b.max) : '—'}`)),
      finite(b.remainingPercent) && el('span', {}, 'Remaining: ' + `${num(b.remainingPercent)}%`),
      finite(b.providerPercent) && el('span', {}, 'Provider percentage (meaning unspecified): ' + `${num(b.providerPercent)}%`),
      b.unit != null && el('span', { class: 'quota-time' }, 'Provider unit code: ' + b.unit),
      b.refillAt && stamp('Next refill: ', b.refillAt), stamp('Budget observed: ', q.budgetsUpdatedAt || q.budgetUpdatedAt || q.updatedAt))),
    !rows.length && !budgets.length && el('div', { class: 'quota-unavailable' }, el('strong', {}, 'Quota not supplied'), el('p', {}, known ? 'Google returned no usage values.' : 'No provider quota snapshot. Local activity is shown separately.'), !refills.length && el('span', { class: 'quota-time' }, 'Refill / reset time not supplied'))),
    el('div', { class: 'quota-feedback', 'data-quota-feedback': '', 'data-state': pending ? 'pending' : failed ? 'error' : 'snapshot', id: `quota-feedback-${a.id}`, tabindex: '-1', role: 'status', 'aria-live': 'polite', 'aria-atomic': 'true' },
      el('p', {}, feedback), commonObservation && stamp('Display observed: ', observedAt(rows[0]), { 'data-quota-observed': '' })),
    el('div', { class: 'quota-controls' }, btn([icon('refresh'), pending ? 'Refreshing…' : 'Refresh quota'], () => refreshAccountQuota(a), { 'data-action': 'refresh-quota', 'data-id': a.id, disabled: pending || Boolean(blocked), 'aria-label': 'Refresh quota for ' + accountDisplayName(a) }), el('span', { class: 'help', 'data-quota-block-reason': '' }, blocked || 'Read-only · this account only')),
    accountDisclosure('quota', a.id, 'Source, timing & limit details', el('div', { class: 'disclosure-body' },
      el('p', {}, 'Verified GetUsageInfo rows show used percentages and usage-window refresh times. A window refresh is not a guarantee that all quota refills to maximum. Unidentified rows keep unspecified meanings. Next refill is not necessarily a full reset. No remaining balance is inferred.'),
      el('p', {}, 'Missing values stay unknown. Refresh only queries this account; no model response is generated.'),
      stamp('Last attempt: ', q.lastAttemptAt), el('span', { class: 'quota-time' }, 'Source: ' + (q.source || 'unknown')),
      !refills.length && !budgets.some(b => b.refillAt) && !rows.some(r => r.providerTimestamp) && el('p', {}, 'Refill / reset time not supplied'),
      refills.map(r => el('div', {}, stamp('Next refill: ', r.refillAt), (r.action != null || r.featureMode != null) && mono(`action ${r.action ?? '—'} · feature ${r.featureMode ?? '—'}`))),
      rows.filter(r => r.helpItems?.length).map(r => el('div', {}, el('strong', {}, r.helpTitle || r.label), r.helpItems.map(h => el('p', {}, el('strong', {}, h.label + ': '), h.description)))))));
}
async function refreshAccountQuota(account) {
  if (quotaPending.has(account.id)) return;
  if (DEMO) { toast('Synthetic preview only. No Google request sent.'); return; }
  const epoch = S.epoch, returnFocus = document.activeElement?.dataset.action === 'refresh-quota', inDrawer = Boolean($('account-drawer')?.contains(document.activeElement));
  quotaRefreshErrors.delete(account.id); quotaPending.add(account.id); render();
  try { await api(`/accounts/${encodeURIComponent(account.id)}/quota`, { method: 'POST', data: {} }); if (S.epoch === epoch) await refresh(); }
  catch (error) { if (S.epoch === epoch && S.authenticated) { quotaRefreshErrors.set(account.id, { code: error?.code || '', message: safeError(error) }); await refresh(); } }
  finally {
    quotaPending.delete(account.id); render();
    if (returnFocus && S.epoch === epoch && S.authenticated && S.route === 'accounts' && !$('action-dialog')?.open && (!document.activeElement || document.activeElement === document.body || (inDrawer && document.activeElement === $('account-drawer')) || document.activeElement?.dataset.action === 'refresh-quota')) {
      const drawer = $('account-drawer');
      const target = [...document.querySelectorAll(`[data-action="refresh-quota"][data-id="${CSS.escape(account.id)}"]`)].find(n => inDrawer ? Boolean(drawer?.contains(n)) : !drawer?.contains(n));
      if (target && !target.disabled) { target.focus({ preventScroll: true }); if (inDrawer) ensureVisibleInDrawer(target); }
    }
  }
}
const subscriptionPending = new Set(), subscriptionRefreshErrors = new Map();
const subscriptionTierLabel = tier => ({ free: 'Free', plus: 'Google AI Plus', pro: 'Google AI Pro', ultra: 'Google AI Ultra', ultra_neon: 'Google AI Ultra · Neon tier' }[tier] || t('unknown'));
function accountSubscriptionView(a) {
  const s = a.subscription || {}, pending = subscriptionPending.has(a.id);
  const refreshErr = subscriptionRefreshErrors.get(a.id);
  const throttled = refreshErr?.code === 'SUBSCRIPTION_REFRESH_THROTTLED';
  const failed = s.status === 'error' || (Boolean(refreshErr) && !throttled);
  const known = s.source === 'official' && s.status === 'ok' && s.tier && s.tier !== 'unknown' && !failed;
  const hasPrevious = !known && s.source === 'official' && s.updatedAt && s.tier && s.tier !== 'unknown';
  const blocked = quotaRefreshBlockReason(a);
  return el('section', { class: 'account-subscription', 'data-subscription': a.id, 'aria-label': 'Subscription tier' },
    el('div', { class: 'subscription-summary' }, el('h3', { class: 'help', style: 'font-size:inherit;font-weight:inherit' }, 'Subscription'), badge(known ? subscriptionTierLabel(s.tier) : t('unknown'), known ? 'teal' : failed ? 'amber' : '', false, { 'data-subscription-tier': '' }),
      btn(pending ? 'Checking…' : 'Check subscription', () => refreshAccountSubscription(a), { class: 'compact quiet', 'data-action': 'refresh-subscription', 'data-id': a.id, disabled: pending || Boolean(blocked), title: blocked || 'Read-only GetUserStatus tier; no generation or quota changes' })),
    el('div', { class: 'subscription-meta help', role: 'status', 'aria-live': 'polite', 'data-subscription-feedback': '' },
      pending ? 'Checking Google subscription tier…' : throttled ? refreshErr.message : failed ? 'Current tier unknown — ' + (refreshErr?.message || s.errorCode || 'SUBSCRIPTION_FETCH_FAILED') : known ? 'Google GetUserStatus access tier, not billing-owner proof.' : 'Not checked or no recognized tier returned.',
      hasPrevious && el('span', {}, 'Last confirmed: ' + subscriptionTierLabel(s.tier)),
      s.updatedAt && el('time', { datetime: s.updatedAt, title: s.updatedAt, 'data-subscription-observed': '' }, 'Last checked ' + date(s.updatedAt))));
}
async function refreshAccountSubscription(account) {
  if (subscriptionPending.has(account.id)) return;
  if (DEMO) { toast('Synthetic preview only. No Google request sent.'); return; }
  const epoch = S.epoch, returnFocus = document.activeElement?.dataset.action === 'refresh-subscription', inDrawer = Boolean($('account-drawer')?.contains(document.activeElement));
  subscriptionRefreshErrors.delete(account.id); subscriptionPending.add(account.id); render();
  try { await api(`/accounts/${encodeURIComponent(account.id)}/subscription`, { method: 'POST', data: {} }); if (S.epoch === epoch) await refresh(); }
  catch (error) { if (S.epoch === epoch && S.authenticated) { subscriptionRefreshErrors.set(account.id, { code: error?.code || '', message: safeError(error) }); await refresh(); } }
  finally {
    subscriptionPending.delete(account.id); render();
    if (returnFocus && S.epoch === epoch && S.authenticated && S.route === 'accounts' && !$('action-dialog')?.open && (!document.activeElement || document.activeElement === document.body || (inDrawer && document.activeElement === $('account-drawer')) || document.activeElement?.dataset.action === 'refresh-subscription')) {
      const drawer = $('account-drawer');
      const target = [...document.querySelectorAll(`[data-action="refresh-subscription"][data-id="${CSS.escape(account.id)}"]`)].find(n => inDrawer ? Boolean(drawer?.contains(n)) : !drawer?.contains(n));
      if (target && !target.disabled) { target.focus({ preventScroll: true }); if (inDrawer) ensureVisibleInDrawer(target); }
    }
  }
}
function accountIdentity(a) { return el('div', { class: 'account-name' }, el('span', { class: 'avatar', 'aria-hidden': true }, (a.label || a.id || '?').slice(0, 2).toUpperCase()), el('div', {}, el('strong', {}, a.label || a.id), el('span', { class: 'subline mono' }, a.id))); }
function setupJourney() {
  const accounts = S.accounts || S.overview.accounts || [], signedIn = accounts.some(a => a.enabled && (a.authenticationStatus === 'signed_in' || a.status === 'ready'));
  const termsBlocked = accounts.filter(accountTermsRequired);
  const allSignedInNeedTerms = signedIn && !accounts.some(accountRoutingEligible) && termsBlocked.length > 0;
  const keyCount = Number.isInteger(S.overview.keyCount) ? S.overview.keyCount : null;
  const success = (S.overview.requests || []).find(r => isNormalRequest(r) && r.status >= 200 && r.status < 300 && !r.errorCode);
  const inspected = Boolean(success && S.lastInspectedRequestId === success.id);
  const steps = [
    ['Connect an account', signedIn, 'Signed in; model access is verified separately.'],
    ['Create a client key', keyCount !== null && keyCount > 0, keyCount === null ? 'Key count not supplied.' : `${keyCount} active keys reported.`],
    ['Copy client configuration', S.configCopied, 'Local clipboard action only; not a connection check.'],
    ['Observe a normal request', Boolean(success), 'Based on the current process request sample, not durable history.'],
    ['Inspect the result', inspected, 'Check the recorded outcome and evidence.'],
  ];
  let title, note, action;
  if (!accounts.length) { title = 'Connect your first account'; note = 'Sign in with Google, then create a separate key for your client. No generation starts automatically.'; action = signInControls(); }
  else if (!signedIn) { title = 'Review account access'; note = 'No enabled, signed-in account is reported. Review the account evidence before connecting a client.'; action = link('accounts', 'Review accounts', { class: 'button primary' }); }
  else if (allSignedInNeedTerms) { title = 'Accept Gemini terms'; note = 'Google requires Gemini Terms of Service acceptance before your connected account can serve requests.'; action = termsBlocked.length === 1 ? btn([icon('shield'), 'Accept terms'], () => acceptAccountTerms(termsBlocked[0]), { class: 'primary' }) : link('accounts', 'Review accounts', { class: 'button primary' }); }
  else if (keyCount === null || keyCount === 0) { title = 'Create a key for your client'; note = 'Account sign-in is recorded. A caller key is separate from your admin session and Google credentials.'; action = link('keys', 'Create an API key', { class: 'button primary' }); }
  else if (!S.configCopied) { title = 'Connect your client'; note = 'Copy a supported example with the actual base URL. Supply your key through an environment variable.'; action = link('models', 'Open client setup', { class: 'button primary', id: 'connect-client' }); }
  else if (!success) { title = 'Make your first normal request'; note = 'The example was copied in this view; no successful caller response is observed in this process sample yet. Run it in your client, then refresh here.'; action = link('models', 'Review client configuration', { class: 'button primary' }); }
  else if (!inspected) { title = 'Inspect the observed result'; note = 'A successful normal request is present in the current sample. Review its metadata; this is not a future availability guarantee.'; action = btn('Inspect request', () => inspectRequest(requestMetadata(success)), { class: 'primary' }); }
  else { title = 'Your next operation, without the noise'; note = 'Review current routing and failures below. Observations are historical evidence, not a live upstream health probe.'; action = link('requests', 'Explore requests', { class: 'button primary' }); }
  return el('section', { class: 'panel setup-journey', id: 'setup-journey' }, el('div', { class: 'journey-main' }, el('div', {}, el('p', { class: 'eyebrow' }, 'NEXT SAFE STEP'), el('h2', {}, title), el('p', {}, note)), action), fold('setup-progress', 'Connection journey & evidence', el('ol', { class: 'journey-steps' }, steps.map(([label, done, detail]) => el('li', { 'data-observed': String(done) }, el('span', { class: 'journey-marker', 'aria-hidden': 'true' }, done ? icon('check') : '—'), el('div', {}, el('strong', {}, label), el('p', {}, detail)), badge(done ? 'Observed' : 'Not observed here', done ? 'teal' : ''))))));
}
const TELEMETRY_ERROR_CATEGORIES = ['quota', 'auth', 'precondition', 'transient', 'soft_error', 'protocol', 'other'];
function formatBytes(bytes) {
  if (!finite(bytes) || bytes < 0) return '—';
  if (bytes === 0) return '0 B';
  if (bytes < 1024) return `${num(bytes)} B`;
  const units = ['KB', 'MB', 'GB'];
  let value = bytes / 1024;
  let idx = 0;
  while (value >= 1024 && idx < units.length - 1) { value /= 1024; idx++; }
  return `${num(Math.round(value * 10) / 10)} ${units[idx]}`;
}
function telemetryErrorLabel(category) {
  return ({
    quota: 'Quota',
    auth: 'Auth',
    precondition: 'Precondition',
    transient: 'Transient',
    soft_error: 'Soft error',
    protocol: 'Protocol',
    other: 'Other',
  })[category] || category;
}
function telemetryErrorChips(stats = {}) {
  const ec = stats.errorCounts || {};
  const nonzero = TELEMETRY_ERROR_CATEGORIES.filter(cat => (ec[cat] || 0) > 0);
  if (!nonzero.length) {
    return el('div', { class: 'telemetry-errors' },
      el('span', { class: 'telemetry-error-none' }, 'No errors recorded'));
  }
  return el('div', { class: 'telemetry-errors', 'aria-label': 'Error breakdown' },
    nonzero.map(cat => el('span', { class: `telemetry-error-chip ${cat === 'quota' || cat === 'soft_error' ? 'warn' : cat === 'auth' || cat === 'protocol' ? 'err' : ''}`.trim(), 'data-error-category': cat },
      el('span', {}, telemetryErrorLabel(cat)),
      el('strong', { class: 'number' }, num(ec[cat])))));
}
function overviewModelTelemetry() {
  const o = S.overview || {};
  const models = o.models || ['gemini-neon', 'gemini-carbon', 'gemini-helium', 'gemini-flash-lite'];
  const byModel = o.modelTelemetry?.byModel || {};
  return panel(
    'Model traffic and reliability',
    'Metadata only. Prompts and replies are never recorded.',
    body(el('div', { class: 'telemetry-grid' }, models.map(model => {
      const s = byModel[model] || {};
      const reqs = s.requests ?? 0;
      const ok = s.successes ?? 0;
      const fail = s.failures ?? 0;
      const inFlight = s.inFlight ?? 0;
      const tone = fail > 0 && ok === 0 ? 'rose' : reqs > 0 ? 'teal' : '';
      const statusText = reqs > 0 ? `${num(ok)}/${num(reqs)} ok` : 'Idle';
      return el('article', { class: 'telemetry-card', 'data-telemetry-model': model },
        el('div', { class: 'telemetry-card-head' },
          el('div', { class: 'telemetry-model-title' },
            mono(model),
            inFlight > 0 && badge(`${num(inFlight)} active`, 'amber')),
          badge(statusText, tone)),
        el('dl', { class: 'telemetry-stats' },
          el('div', { class: 'telemetry-stat' }, el('dt', {}, 'Requests'), el('dd', { class: 'number' }, num(reqs))),
          el('div', { class: 'telemetry-stat' }, el('dt', {}, 'Output'), el('dd', { class: 'number' }, formatBytes(s.outputBytes ?? 0))),
          el('div', { class: 'telemetry-stat' }, el('dt', {}, 'Retries'), el('dd', { class: 'number' }, num(s.retries ?? 0))),
          el('div', { class: 'telemetry-stat' }, el('dt', {}, 'Soft errors'), el('dd', { class: 'number' }, num(s.softErrors ?? 0))),
          el('div', { class: 'telemetry-stat' }, el('dt', {}, 'Quota'), el('dd', { class: 'number' }, num(s.quotaErrors ?? 0))),
          el('div', { class: 'telemetry-stat' }, el('dt', {}, 'Failures'), el('dd', { class: 'number' }, num(fail)))),
        telemetryErrorChips(s));
    }))),
    null,
    { id: 'overview-model-telemetry' },
  );
}
function accountModelTelemetryView(a) {
  const models = S.overview?.models || Object.keys(a.modelTelemetry || {}) || ['gemini-neon', 'gemini-carbon', 'gemini-helium', 'gemini-flash-lite'];
  const matrix = a.modelTelemetry || {};
  return el('section', { class: 'drawer-section drawer-model-telemetry', 'data-account-model-telemetry': a.id },
    el('h3', { class: 'drawer-section-title' }, 'Model traffic and errors'),
    el('div', { class: 'drawer-telemetry-list' }, models.map(model => {
      const s = matrix[model] || {};
      return el('article', { class: 'drawer-telemetry-item', 'data-account-telemetry-model': model },
        el('div', { class: 'drawer-telemetry-head' },
          el('div', { class: 'telemetry-model-title' },
            mono(model),
            (s.inFlight ?? 0) > 0 && badge(`${num(s.inFlight)} active`, 'amber')),
          el('span', { class: 'telemetry-last-used' },
            s.lastUsedAt ? relativeTime(s.lastUsedAt) : 'Not used yet')),
        el('div', { class: 'drawer-telemetry-metrics number' },
          el('span', {}, `${num(s.requests ?? 0)} reqs`),
          el('span', { class: 'mono' }, formatBytes(s.outputBytes ?? 0)),
          el('span', {}, `${num(s.retries ?? 0)} retries`),
          el('span', {}, `${num(s.softErrors ?? 0)} soft`),
          el('span', {}, `${num(s.failures ?? 0)} fail`)),
        telemetryErrorChips(s));
    })));
}
function overviewPage() {
  const o = S.overview, m = o.metrics, accounts = S.accounts || o.accounts, routing = localRoutingState(), evidence = modelEvidence(accounts);
  const tally = (value, noun) => `${num(value)} ${noun}${value === 1 ? '' : 's'}`;
  const samples = o.requests.some(r => finite(r.durationMs));
  const count = category => accounts.filter(a => accountAttentionReasons(a).some(r => r.category === category)).length;
  const attention = (label, category, tone) => btn([el('span', {}, label), el('strong', { class: 'number' }, num(count(category)))], () => { S.accountCategory = category; S.accountAttention = category === 'action'; S.accountStatus = ''; S.accountQuickFilter = ''; goto('accounts'); }, { class: `attention-tile ${tone}`, 'data-overview-category': category });
  const setupNeeded = !accounts.some(a => a.enabled && (a.authenticationStatus === 'signed_in' || a.status === 'ready')) || !o.keyCount;
  return [
    termsActionBanner(accounts),
    panel('Gateway', null, body(el('div', { class: 'overview-status', id: 'overview-status' },
      badge(routing.label, routing.ready ? 'teal' : 'amber', true),
      el('span', {}, `${tally(accounts.filter(accountHealthyRoutable).length, 'account')} ready${accounts.some(accountAtCapacity) ? ` (${num(accounts.filter(accountAtCapacity).length)} busy)` : ''}`),
      el('span', { class: 'overview-status-sep', 'aria-hidden': true }, '·'),
      el('span', {}, `${tally(m.requests, 'request')} · ${tally(m.errors, 'error')} since restart`))),
      el('div', { class: 'actions' },
        link('playground', [icon('playground'), 'Test request'], { id: 'open-test-request', class: 'button primary' }),
        link('models', 'Client setup', { class: 'button' })),
      { id: 'overview-quickstart' }),
    overviewModelTelemetry(),
    setupNeeded ? setupJourney() : fold('overview-setup', 'Client connection guide', setupJourney(), false, { class: 'panel section-fold' }),
    panel('Recent requests', null, o.requests.length ? requestsTable(o.requests.slice(0, 5)) : empty('No requests yet', 'Send a test request to check the gateway.'), link('requests', 'All requests', { class: 'button quiet' })),
    fold('overview-accounts', 'Account usage snapshots', el('div', {},
      table([t('account'), t('status'), 'Quota snapshot'], accounts.slice(0, 5).map(a => [accountIdentity(a), accountStatus(a), quotaView(a)]), 'Account routing snapshots', ['', 'cell-nowrap', '']),
      el('div', { class: 'table-foot' },
        el('span', {}, `Showing ${Math.min(accounts.length, 5)} of ${accounts.length} accounts`),
        link('accounts', 'Manage accounts', { class: 'button quiet' }))), false, { class: 'panel section-fold' }),
    fold('overview-details', 'Status details & monitoring', el('div', { class: 'stack' },
      el('div', { class: 'evidence-grid', id: 'overview-evidence' }, panel('Local routing', null, body(el('p', { class: 'help' }, routing.detail))), panel('Observed model evidence', 'Historical observations, not a live Google check.', body(badge(modelEvidenceLabel(evidence), evidence.verified ? 'teal' : evidence.rejected ? 'rose' : ''), el('p', { class: 'help' }, evidence.latestVerifiedAt ? 'Last verified: ' + date(evidence.latestVerifiedAt) : 'No successful model evidence supplied.')))),
      el('div', { class: 'attention-grid' }, attention('Action needed', 'action', 'rose'), attention('Routing paused', 'pause', 'amber'), attention('Data freshness', 'freshness', 'neutral')),
      fold('overview-monitoring', 'Process metrics, latency & audit', el('div', { class: 'stack' }, el('div', { class: 'metrics', id: 'overview-metrics' }, metric(t('requestsCount'), num(m.requests), 'Since process start', 'requests'), metric('Success rate', m.requests > 0 && finite(m.successRate) ? num(m.successRate) : 'No samples', `${num(m.errors)} recorded errors`, 'check', m.requests > 0 && finite(m.successRate) ? '%' : ''), metric('P50 latency', samples && finite(m.p50Ms) ? num(m.p50Ms) : 'No samples', samples ? `P95 ${duration(m.p95Ms)}` : 'Measured durations only', 'clock', samples && finite(m.p50Ms) ? ' ms' : ''), metric('Active requests', num(m.active), 'Current process', 'sessions')), panel('Request latency', null, latencyChart(o.requests)), panel('Audit trail', null, body((o.audit || []).length ? o.audit.slice(0, 5).map(a => el('div', { class: 'audit-item' }, mono(a.action), el('p', {}, a.target || '—'), el('time', { datetime: a.at }, date(a.at)))) : empty()))), false, { class: 'panel section-fold' })), false, { class: 'panel section-fold' })];
}
function upstreamErrorView(evidence, status) {
  if (!evidence || (evidence.upstreamHttpStatus == null && evidence.grpcStatus == null && evidence.http2ResetCode == null && !evidence.upstreamMessage)) return null;
  return el('div', { class: 'form-stack', 'data-upstream-error': '' },
    el('div', { class: 'row' }, mono(`Gateway HTTP ${status ?? '—'} · Google HTTP ${evidence.upstreamHttpStatus ?? '—'} · gRPC ${evidence.grpcStatus ?? '—'}`)),
    Number.isSafeInteger(evidence.http2ResetCode) && el('div', { class: 'row', 'data-http2-reset': '' }, mono(`HTTP/2 RST_STREAM ${evidence.http2ResetCode}`), el('span', { class: 'help' }, 'Transport reset code, not gRPC status.')),
    definition([['Native completion flag (not task completion)', typeof evidence.modelCompleted === 'boolean' ? String(evidence.modelCompleted) : 'Not supplied'], ['Resolved native mode', evidence.observedMode ?? 'Not supplied'], ['Resolved thinking level', evidence.observedThinking ?? 'Not supplied'], ...(Number.isSafeInteger(evidence.nativeCompletenessState) ? [['Model field19 (raw enum)', evidence.nativeCompletenessState]] : [])]),
    evidence.outputFailureSource === 'exact_text_signature' && notice('Gateway output check: known whole-answer error text. This is a gateway text-signature rule, not a Google error status.', 'amber', { 'data-output-failure-source': evidence.outputFailureSource }),
    (Number(status) >= 400 || evidence.upstreamMessage) && el('strong', {}, 'Google error message (original)'),
    (Number(status) >= 400 || evidence.upstreamMessage) ? el('pre', { tabindex: '0', 'data-upstream-message': '', style: 'white-space:pre-wrap;overflow-wrap:anywhere;max-width:40rem' }, evidence.upstreamMessage || 'Google did not return an error message.') : el('p', { class: 'help', 'data-native-verification': '' }, 'Native protocol verification recorded. This does not certify that the requested task was completed.'));
}
const modelTests = new Map();
async function testAccountModel(a, model) {
  const key = `${a.id}:${model}`;
  if (modelTests.get(key)?.status === 'busy') return;
  const epoch = S.epoch;
  const active = document.activeElement;
  const returnFocus = active?.dataset?.action === 'test-model' && active?.dataset?.id === a.id && active?.dataset?.model === model;
  const inDrawer = Boolean($('account-drawer')?.contains(active));
  modelTests.set(key, { status: 'busy' }); updateContent();
  try {
    if (a.routingAllowed === false) throw { code: 'ACCOUNT_ROUTING_EXCLUDED' };
    const result = DEMO ? { model, choices: [{ message: { content: 'Synthetic OK' } }] } : await api(`/accounts/${encodeURIComponent(a.id)}/test`, { method: 'POST', data: { model } });
    if (result.model !== model || typeof result.choices?.[0]?.message?.content !== 'string' || !result.choices[0].message.content.trim()) throw { code: 'INVALID_RESPONSE' };
    if (epoch !== S.epoch || !S.authenticated) return;
    modelTests.set(key, { status: 'ok', at: Date.now() });
    // A-026: reload account snapshots so persisted `verified` badge and `checkedAt` render immediately.
    if (!DEMO) await refresh();
  } catch (error) {
    if (epoch !== S.epoch || !S.authenticated) return;
    const errCode = /^[A-Z0-9_]{1,64}$/.test(error?.code || '') ? error.code : 'REQUEST_FAILED';
    modelTests.set(key, { status: 'fail', at: Date.now(), error: errCode });
    if (!DEMO && ['NATIVE_TERMS_REQUIRED', 'NATIVE_PERMISSION_OR_AUTH', 'NATIVE_QUOTA_EXHAUSTED', 'NATIVE_QUOTA_INSUFFICIENT', 'MODEL_DOWNGRADE_REJECTED', 'NATIVE_UPSTREAM_UNAVAILABLE', 'OAUTH_TOKEN_REVOKED'].includes(errCode)) {
      await refresh();
    }
  }
  updateContent();
  if (returnFocus && epoch === S.epoch && S.authenticated && S.route === 'accounts' && !$('action-dialog')?.open && (!document.activeElement || document.activeElement === document.body || (inDrawer && document.activeElement === $('account-drawer')) || (document.activeElement?.dataset?.action === 'test-model' && document.activeElement?.dataset?.id === a.id && document.activeElement?.dataset?.model === model))) {
    const drawer = $('account-drawer');
    const target = [...document.querySelectorAll(`[data-action="test-model"][data-id="${CSS.escape(a.id)}"][data-model="${CSS.escape(model)}"]`)].find(n => inDrawer ? Boolean(drawer?.contains(n)) : !drawer?.contains(n));
    if (target && !target.disabled) { target.focus({ preventScroll: true }); if (inDrawer) ensureVisibleInDrawer(target); }
  }
}
const modelExcludedByPlan = (a, model) =>
  Array.isArray(a.planExcludedModels) && a.planExcludedModels.includes(model);
// Both Neon and Carbon require Pro / Ultra (excluded on confirmed Free and Plus plans).
const planExcludedLabel = () =>
  'Requires Pro / Ultra · not routed';
function modelStateLabel(state) {
  return ({ unverified: 'Not verified', verified: 'Last verified', rejected: 'Previous upstream rejection', blocked: 'Previous account rejection (historical)' })[state] || 'Not verified';
}
function accountModelStates(a) {
  // A-040: always merge recorded modelStates with the full catalog and respect disabled accounts.
  const recorded = a.modelStates || {};
  const ordered = [...new Set([...(S.overview?.models || []), ...Object.keys(recorded)])];
  const models = ordered.map(m => [m, recorded[m] || { state: 'unverified' }]);
  return el('div', { class: 'compact-models', 'data-account-model-states': a.id }, models.map(([model, state]) => {
    const currentState = state?.state || 'unverified';
    const planExcluded = currentState !== 'verified' && modelExcludedByPlan(a, model);
    const result = modelTests.get(`${a.id}:${model}`), blocked = !a.enabled || a.routingAllowed === false || a.authenticationStatus !== 'signed_in';
    return el('div', { class: 'compact-model-row', 'data-provider-model': model, 'data-provider-state': currentState, ...(planExcluded ? { 'data-plan-excluded': 'true' } : {}) },
      mono(model),
      el('div', { class: 'model-row-controls' },
        badge(planExcluded ? planExcludedLabel(model) : modelStateLabel(currentState), currentState === 'verified' ? 'teal' : ['rejected', 'blocked'].includes(currentState) ? 'rose' : ''),
        el('span', { role: 'status', class: `model-test-result ${result?.status || ''}`, title: result?.error || (result?.at ? date(result.at) : ''), 'data-model-test-result': '' }, result?.status === 'busy' ? '…' : result?.status === 'ok' ? 'OK' : result?.status === 'fail' ? 'Fail' : '—'),
        btn('Test', () => testAccountModel(a, model), { class: 'compact', 'data-action': 'test-model', 'data-id': a.id, 'data-model': model, disabled: blocked || result?.status === 'busy', title: blocked ? 'Account unavailable or excluded by routing policy' : 'Test this account and model' })),
      result?.status === 'fail' && el('small', { class: 'model-test-error' }, result.error),
      Boolean(state?.checkedAt) && el('span', { class: 'help', 'data-model-checked-at': '' }, (currentState === 'verified' ? 'Last verified: ' : currentState === 'rejected' ? 'Last rejected: ' : 'Last checked: ') + date(state.checkedAt)));
  }));
}
function accountAttentionReasons(a) {
  const reasons = [];
  if (a.status === 'auth_error' || a.authenticationStatus === 'auth_error') reasons.push({ key: 'auth', label: 'Authentication error', tone: 'rose' });
  else if (a.status === 'login_required' || a.authenticationStatus === 'login_required') reasons.push({ key: 'auth', label: 'Sign-in required', tone: 'amber' });
  if (accountTermsRequired(a)) reasons.push({ key: 'terms', label: 'Gemini terms required', tone: 'rose' });
  if (accountCoolingDown(a)) reasons.push({ key: 'cooldown', label: 'Routing cooldown', tone: 'amber' });
  const hasQuotaError = a.quota?.status === 'error' || isQuotaRefreshError(a.id);
  if (hasQuotaError) reasons.push({ key: 'quota', label: 'Quota refresh failed', tone: 'amber' });
  const rejected = Object.values(a.modelStates || {}).filter(s => ['rejected', 'blocked'].includes(s.state)).length;
  if (rejected) reasons.push({ key: 'models', label: `${rejected} previous upstream rejection${rejected === 1 ? '' : 's'}`, tone: 'rose' });
  return reasons.map(reason => ({ ...reason, category: reason.key === 'quota' ? 'freshness' : reason.key === 'cooldown' ? 'pause' : 'action' }));
}
const accountHasAttention = a => accountAttentionReasons(a).length > 0;
function accountCategoryLabel(category) {
  return ({ action: 'Action needed', pause: 'Routing paused', freshness: 'Data freshness' })[category] || category;
}
function clearAccountCategory() {
  S.accountCategory = ''; S.accountAttention = false; S.accountQuickFilter = '';
  updateContent();
  $('account-search')?.focus({ preventScroll: true });
}
function filteredAccounts(all = S.accounts || []) {
  return all.filter(a => `${a.id} ${a.label || ''}`.toLowerCase().includes(S.accountQuery.toLowerCase()) && (!S.accountStatus || (S.accountStatus === 'disabled' ? !a.enabled : S.accountStatus === 'ready' ? a.enabled : S.accountStatus === 'login_required' ? accountNeedsSignIn(a) : S.accountStatus === 'terms_required' ? accountTermsRequired(a) : a.enabled && a.status === S.accountStatus)) && (!S.accountQuickFilter || (S.accountQuickFilter === 'ready' ? accountHealthyRoutable(a) : accountHasAttention(a))) && (!S.accountCategory || accountAttentionReasons(a).some(r => r.category === S.accountCategory)));
}
// Label identity, never row position, group number or sourcePath, determines the slots.
function quotaRowIdentity(row) {
  const label = typeof row?.label === 'string' ? row.label.normalize('NFKC').trim().toLowerCase().replace(/[\s_-]+/g, ' ') : '';
  return label === 'current usage' ? 'current' : label === 'weekly limit' ? 'weekly' : null;
}
function dailyQuota(a) {
  const q = a.quota || {}, rows = q.usageRows || [], dataAt = q.usageUpdatedAt || (rows.length ? q.updatedAt : null);
  return el('div', { class: 'daily-quota', 'data-daily-quota': a.id }, ['current', 'weekly'].map(identity => {
    const matches = rows.filter(row => quotaRowIdentity(row) === identity), row = matches.length === 1 ? matches[0] : null;
    const used = row && q.source === 'official' && q.provider === 'google-robin' && row.percentMeaning === 'used';
    const pct = row && used && finite(row.providerPercent) ? Math.max(0, Math.min(100, row.providerPercent)) : null;
    const barTone = pct === null ? '' : pct >= 92 ? 'rose' : pct >= 75 ? 'amber' : '';
    return el('section', { class: 'daily-slot', 'data-slot': identity }, el('h3', {}, identity === 'current' ? 'Current usage' : 'Weekly limit'),
      el('strong', { class: 'daily-value number' }, pct !== null ? `${num(row.providerPercent)}%` : t('unknown'), el('small', {}, pct !== null ? ' used' : '')),
      pct !== null && el('div', { class: 'daily-bar', 'aria-hidden': true }, el('span', { class: barTone || null, style: `width:${pct}%` })),
      row?.providerTimestamp && row.timestampMeaning === 'window_refresh' && el('small', { class: 'daily-window' }, 'Updates ', el('time', { datetime: row.providerTimestamp, title: 'Update time does not guarantee a full refill.' }, new Intl.DateTimeFormat(S.lang, { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit' }).format(new Date(row.providerTimestamp)))));
  }), el('small', { class: 'daily-data-time', 'data-usage-observed-at': dataAt || '' }, (isQuotaRefreshError(a.id) || q.status === 'error') ? rows.length ? 'Update failed · showing saved data' : 'Update failed · no saved usage' : q.status === 'missing' && rows.length ? 'No newer usage · showing saved data' : dataAt ? 'Data ' + date(dataAt) : 'No usage data yet'));
}
function relativeTime(value) {
  if (!value) return '—';
  const diff = Math.max(0, Math.round((Date.now() - new Date(value).getTime()) / 1000));
  if (!Number.isFinite(diff)) return '—';
  if (diff < 60) return `${diff}s ago`;
  if (diff < 3600) return `${Math.floor(diff / 60)}m ago`;
  if (diff < 86400) return `${Math.floor(diff / 3600)}h ago`;
  return `${Math.floor(diff / 86400)}d ago`;
}
function accountInitials(a) {
  const parts = String(a.label || a.id || '?').trim().split(/[\s._-]+/).filter(Boolean);
  return (parts.length >= 2 ? parts[0][0] + parts[1][0] : (parts[0] || '?').slice(0, 2)).toUpperCase();
}
function accountModelChips(a) {
  const models = S.overview?.models || ['gemini-helium', 'gemini-neon', 'gemini-carbon', 'gemini-flash-lite'];
  const states = a.modelStates || {};
  return el('div', { class: 'model-chips', 'aria-label': 'Model verification summary' }, models.map(m => {
    const st = states[m]?.state || 'unverified';
    const planExcluded = st !== 'verified' && modelExcludedByPlan(a, m);
    const short = m === 'gemini-helium' ? 'helium' : m === 'gemini-hydrogen' ? 'hydrogen' : m === 'gemini-neon' ? 'neon' : m === 'gemini-carbon' ? 'carbon' : m === 'gemini-flash-lite' ? 'lite' : m;
    const cls = st === 'verified' ? 'ok' : ['rejected', 'blocked'].includes(st) ? 'rejected' : planExcluded ? 'unavailable' : '';
    const title = planExcluded ? `${m}: ${planExcludedLabel(m)}` : `${m}: ${modelStateLabel(st)}`;
    return el('span', { class: `m-chip ${cls}`.trim(), title, 'data-model-chip': m, ...(planExcluded ? { 'data-plan-excluded': 'true' } : {}) }, el('i', { 'aria-hidden': true }), short);
  }));
}
function poolCurrentWindowSummary(all = S.accounts || []) {
  const active = all.filter(a => a.enabled && !accountNeedsSignIn(a));
  const source = active.length ? active : all;
  const usages = [];
  let nextRefresh = null;
  for (const a of source) {
    const q = a.quota || {};
    const matches = (q.usageRows || []).filter(r => quotaRowIdentity(r) === 'current');
    if (matches.length === 1) {
      const row = matches[0];
      if (q.source === 'official' && q.provider === 'google-robin' && row.percentMeaning === 'used' && finite(row.providerPercent)) {
        usages.push(Math.max(0, Math.min(100, row.providerPercent)));
      }
      if (row.providerTimestamp && row.timestampMeaning === 'window_refresh') {
        const ts = Date.parse(row.providerTimestamp);
        if (Number.isFinite(ts) && (!nextRefresh || ts < nextRefresh)) nextRefresh = ts;
      }
    }
  }
  return {
    usages,
    avgUsed: usages.length ? usages.reduce((sum, v) => sum + v, 0) / usages.length : null,
    nextRefresh,
  };
}
function poolPulseGrid() {
  const all = S.accounts || [];
  const routable = all.filter(accountHealthyRoutable).length;
  const busy = all.filter(accountAtCapacity).length;
  const attention = all.filter(accountHasAttention).length;
  const { usages, avgUsed, nextRefresh } = poolCurrentWindowSummary(all);
  const m = S.overview?.metrics || {};
  const metric = (symbol, label, value, note) => el('div', { class: 'pulse-card' },
    el('dt', {}, icon(symbol), label),
    el('dd', { class: 'number' }, value),
    el('dd', { class: 'pulse-note' }, note));
  const readyNote = busy && attention
    ? el('span', { class: 'amber' }, `${num(busy)} busy · ${num(attention)} ${attention === 1 ? 'needs' : 'need'} attention`)
    : busy
      ? el('span', { class: 'amber' }, `${num(busy)} at slot cap`)
      : attention
        ? el('span', { class: 'amber' }, `${num(attention)} ${attention === 1 ? 'needs' : 'need'} attention`)
        : 'No alerts';
  return el('dl', { class: 'pulse-grid', id: 'pool-pulse', 'aria-label': 'Account and request summary' },
    metric('accounts', 'Ready accounts', [num(routable), el('small', {}, ` / ${num(all.length)}`)], readyNote),
    metric('clock', 'Average usage', avgUsed === null ? '—' : `${num(avgUsed)}%`,
      nextRefresh && usages.length ? 'Updates ' + date(nextRefresh, true) : usages.length ? 'Current window' : 'No usage data'),
    metric('requests', 'Requests', num(m.requests ?? 0),
      m.requests > 0 && finite(m.successRate) ? `${num(m.successRate)}% successful` : 'No samples'),
    metric('overview', 'Median latency', duration(m.p50Ms),
      finite(m.p95Ms) ? 'P95 ' + duration(m.p95Ms) : 'No samples'));
}
function presetSnippetText(preset = S.preset) {
  const base = gatewayBaseUrl();
  const mcpUrl = gatewayMcpUrl();
  if (preset === 'opencode') {
    return JSON.stringify({
      mcp: {
        servers: {
          'gemini-mcp': {
            type: 'remote',
            url: mcpUrl,
            headers: { Authorization: 'Bearer {env:GEMINI_GATEWAY_API_KEY}' },
          },
        },
      },
      providers: {
        'gemini-mcp': {
          name: 'Gemini-mcp (local Rust)',
          package: '@opencode/ai/providers/openai-compatible',
          settings: { baseURL: base, apiKey: '{env:GEMINI_GATEWAY_API_KEY}' },
          models: { 'gemini-neon': { modelID: 'gemini-neon', name: 'Gemini Neon' } },
        },
      },
    }, null, 2);
  }
  if (preset === 'pi') {
    return JSON.stringify({
      providers: {
        'gemini-mcp': {
          name: 'Gemini-mcp (local Rust)',
          baseUrl: base,
          api: 'openai-completions',
          apiKey: '${GEMINI_GATEWAY_API_KEY}',
          models: [{ id: 'gemini-neon', name: 'Gemini Neon', reasoning: true, contextWindow: 512000 }],
        },
      },
    }, null, 2);
  }
  if (preset === 'mcp') {
    return JSON.stringify({
      mcpServers: {
        'gemini-mcp': {
          type: 'http',
          url: mcpUrl,
          headers: {
            Authorization: 'Bearer ${GEMINI_GATEWAY_API_KEY}',
          },
        },
      },
    }, null, 2);
  }
  return `curl ${JSON.stringify(`${base}/chat/completions`)} \\\n  -H "Authorization: Bearer $GEMINI_GATEWAY_API_KEY" \\\n  -H "Content-Type: application/json" \\\n  -d '{"model":"gemini-neon","messages":[{"role":"user","content":"Hi"}]}'`;
}
async function runAutoSetupClients(opts = { pi: true, opencode: true }) {
  if (!S.authenticated || S.setupClientsBusy) return;
  S.setupClientsBusy = true;
  const epoch = S.epoch;
  updateContent();
  try {
    await api('/setup-clients', { method: 'POST', data: opts });
    if (epoch !== S.epoch) return;
    toast('Configured Pi & OpenCode (~/.pi/agent & ~/.config/opencode/opencode.json).');
    await refresh();
  } catch (error) {
    if (epoch === S.epoch) toast(safeError(error));
  } finally {
    S.setupClientsBusy = false;
    if (epoch === S.epoch && S.authenticated) updateContent();
  }
}
function bottomDeck() {
  const o = S.overview || {};
  const latestFailover = (o.failovers || [])[0];
  const recent = (o.requests || []).slice(0, 5).map(requestMetadata);
  const hasQuotaHits = (o.requests || []).some(isQuotaRequest);
  const keyCount = Number.isInteger(o.keyCount) ? o.keyCount : (S.keys ? S.keys.filter(k => !k.revokedAt).length : 0);
  return el('section', { class: 'bottom-deck', id: 'mission-bottom-deck', 'aria-label': 'Recent traffic and quick connect' },
    el('div', { class: 'panel' },
      el('div', { class: 'panel-head' },
        el('div', {}, el('h2', {}, 'Recent requests'), el('p', {}, 'Latest traffic and automatic failovers.')),
        el('div', { class: 'actions' },
          btn([icon('download'), 'Export'], () => exportRequests(), { class: 'compact' }),
          hasQuotaHits && link('requests', 'Quota / 429', { class: 'button compact quiet', href: routeHash('requests', { status: 'quota' }) }),
          link('requests', 'All requests', { class: 'button compact quiet' }))),
      latestFailover && el('div', { class: 'failover-banner' },
        el('div', { class: 'failover-banner-copy' },
          el('div', {}, el('strong', {}, 'Auto-failover recorded'), ' · ', mono(latestFailover.sessionId)),
          el('div', { class: 'failover-banner-route' }, mono(`${accountName(latestFailover.from)} → ${accountName(latestFailover.to)}`), el('span', {}, `(${reasonLabel(latestFailover.reason)})`))),
        el('span', { class: 'mono failover-banner-time' }, relativeTime(latestFailover.at))),
      recent.length ? el('div', { class: 'feed-list' }, recent.map(r => {
        const code = Number(r.status);
        const tone = code >= 200 && code < 300 ? 'ok' : code === 429 ? 'warn' : code >= 400 ? 'err' : '';
        return el('div', { class: 'feed-row' },
          el('div', { class: 'feed-left' },
            el('span', { class: `status-code ${tone}` }, r.status ?? '—'),
            mono(r.model || '—'),
            el('span', { class: 'mono subtle' }, r.errorCode || r.path || '—'),
            badge(accountName(r.accountId)),
            r.keyId && badge(keyDisplayName(r.keyId), 'violet')),
          el('div', { class: 'feed-right' },
            el('span', { class: 'mono number muted' }, duration(r.durationMs)),
            el('span', { class: 'subtle', style: 'font-size:11px' }, relativeTime(r.at)),
            btn('Inspect', () => inspectRequest(r), { class: 'compact quiet' })));
      })) : body(empty('No requests yet', 'Send a request from your client or the Test request page.'))),
    el('div', { class: 'panel' },
      el('div', { class: 'panel-head' },
        el('div', {}, el('h2', {}, 'Client connection'), el('p', {}, 'Set GEMINI_GATEWAY_API_KEY in your environment.')),
        btn([icon('plus'), 'Create key'], createKey, { class: 'compact' })),
      el('div', { class: 'connect-body' },
        el('div', { class: 'key-mini-row' },
          el('div', {}, el('strong', {}, 'API keys'), el('span', { class: 'muted', style: 'margin-left:8px' }, `${keyCount} active`)),
          link('keys', 'Manage keys', { class: 'button compact' })),
        el('div', { class: 'row' },
          el('span', { class: 'muted', style: 'font-size:11.5px;font-weight:560' }, 'Client preset'),
          el('div', { class: 'preset-tabs', role: 'group', 'aria-label': 'Client preset' },
            [['opencode', 'OpenCode'], ['pi', 'Pi Agent'], ['mcp', 'MCP'], ['curl', 'cURL']].map(([key, label]) => btn(label, () => { S.preset = key; updateContent(); }, { class: 'preset-tab', 'data-preset': key, 'aria-pressed': String(S.preset === key) })))),
        S.preset === 'mcp' && !mcpEndpointEnabled() && el('p', { class: 'help' }, badge('MCP disabled', 'amber'), ' ', 'Enable POST /mcp in ', link('settings', 'Settings')),
        el('pre', { class: 'deck-snippet', tabindex: '0', 'aria-label': 'Quick connect configuration' }, presetSnippetText()),
        el('div', { class: 'row' },
          el('div', { class: 'actions' },
            btn([icon('copy'), 'Copy preset'], () => copy(presetSnippetText()), { class: 'compact' }),
            S.overview?.capabilities?.setupClients !== false
              ? btn(S.setupClientsBusy ? 'Configuring…' : 'Auto-setup Pi & OpenCode', () => runAutoSetupClients({ pi: true, opencode: true }), { id: 'auto-setup-clients', class: 'compact primary', disabled: S.setupClientsBusy })
              : el('span', { class: 'help', id: 'auto-setup-local-note' }, 'Local loopback only · run `gemini-gateway setup-clients` on your workstation.')),
          link('models', 'Full client setup', { class: 'button compact quiet' })))));
}
function setBackgroundInert(inert) {
  for (const id of ['app', 'skip-link']) {
    const node = $(id);
    if (node) node.inert = Boolean(inert);
  }
}
function clearAccountCardSelection() {
  document.querySelectorAll('.daily-account.is-selected').forEach(n => n.classList?.remove('is-selected'));
  document.querySelectorAll('.account-drawer-trigger[aria-expanded="true"]').forEach(n => n.setAttribute('aria-expanded', 'false'));
}
function syncAccountRouteHash(accountId = '', model = '') {
  if (S.route !== 'accounts') return;
  const nextHash = accountId
    ? routeHash('accounts', { account: accountId, ...(model ? { model } : {}) })
    : (location.hash ? '#accounts' : '');
  if (location.hash === nextHash) return;
  const nextUrl = new URL(location.href);
  nextUrl.hash = nextHash;
  if (typeof history !== 'undefined' && typeof history.replaceState === 'function') {
    history.replaceState(null, '', `${nextUrl.pathname}${nextUrl.search}${nextUrl.hash}`);
  } else {
    location.hash = nextHash;
    location.href = nextUrl.href;
  }
}
function openAccountDrawer(id) {
  if (S.route !== 'accounts' || !(S.accounts || []).some(a => a.id === id)) return;
  const captured = !S.selectedAccountId ? captureFocus() : null;
  S.drawerReturnFocus = captured && !captured.inDrawer
    ? captured
    : { selector: `[data-action="open-drawer"][data-id="${CSS.escape(id)}"]`, inDrawer: false };
  S.selectedAccountId = id;
  S.pendingAccountLookup = '';
  S.pendingRouteFocus = false;
  S.deepLink = { ...S.deepLink, account: id, model: '' };
  syncAccountRouteHash(id);
  updateContent();
  $('account-drawer')?.focus({ preventScroll: true });
}
function closeAccountDrawer(restore = true) {
  const closedId = S.selectedAccountId;
  const saved = S.drawerReturnFocus;
  S.selectedAccountId = '';
  S.drawerReturnFocus = null;
  if (restore) {
    S.pendingAccountLookup = '';
    S.pendingRouteFocus = false;
    if (S.deepLink?.account) {
      S.deepLink.account = '';
      S.deepLink.model = '';
    }
    syncAccountRouteHash('');
  }
  setBackgroundInert(false);
  const backdrop = $('drawer-backdrop'), drawer = $('account-drawer');
  if (backdrop) backdrop.hidden = true;
  if (drawer) { drawer.hidden = true; delete drawer.dataset.accountId; drawer.removeAttribute('role'); drawer.removeAttribute('aria-modal'); drawer.replaceChildren(); }
  if (closedId) {
    clearAccountCardSelection();
    if (restore && S.authenticated && !$('action-dialog')?.open) {
      restoreFocus(saved);
      if (!document.activeElement || document.activeElement === document.body || drawer?.contains(document.activeElement)) {
        const fallback = document.querySelector(`[data-action="open-drawer"][data-id="${CSS.escape(closedId)}"]`)
          || $('account-search')
          || $('page-title')
          || $('main');
        fallback?.focus({ preventScroll: true });
      }
    }
  }
}
document.addEventListener('keydown', event => {
  if (!S.selectedAccountId || $('action-dialog')?.open) return;
  if (event.key === 'Escape') {
    event.preventDefault();
    closeAccountDrawer(true);
    return;
  }
  if (event.key === 'Tab') {
    const drawer = $('account-drawer');
    if (!drawer || drawer.hidden) return;
    const focusables = [...document.querySelectorAll('#account-drawer a[href], #account-drawer button:not([disabled]), #account-drawer input:not([disabled]), #account-drawer select:not([disabled]), #account-drawer textarea:not([disabled]), #account-drawer summary, #account-drawer [tabindex]:not([tabindex="-1"])')]
      .filter(node => node.getClientRects().length);
    if (!focusables.length) {
      event.preventDefault();
      drawer.focus({ preventScroll: true });
      return;
    }
    const first = focusables[0], last = focusables[focusables.length - 1];
    if (!drawer.contains(document.activeElement)) {
      event.preventDefault();
      (event.shiftKey ? last : first).focus({ preventScroll: true });
    } else if (event.shiftKey && (document.activeElement === first || document.activeElement === drawer)) {
      event.preventDefault();
      last.focus({ preventScroll: true });
    } else if (!event.shiftKey && document.activeElement === last) {
      event.preventDefault();
      first.focus({ preventScroll: true });
    }
  }
});
function renderAccountDrawer() {
  const backdrop = $('drawer-backdrop'), drawer = $('account-drawer');
  if (!backdrop || !drawer) return;
  if (!S.authenticated || S.route !== 'accounts' || !S.selectedAccountId || S.accounts === null) {
    if (!S.authenticated || S.route !== 'accounts' || !S.selectedAccountId) {
      S.selectedAccountId = '';
      S.pendingAccountLookup = '';
      S.drawerReturnFocus = null;
      clearAccountCardSelection();
    }
    setBackgroundInert(false);
    backdrop.hidden = true; drawer.hidden = true; delete drawer.dataset.accountId; drawer.removeAttribute('role'); drawer.removeAttribute('aria-modal'); drawer.replaceChildren();
    return;
  }
  const a = S.accounts.find(item => item.id === S.selectedAccountId);
  if (!a) {
    if ((S.loading || S.pendingAccountLookup === S.selectedAccountId) && S.deepLink?.account === S.selectedAccountId) {
      setBackgroundInert(false);
      backdrop.hidden = true; drawer.hidden = true; delete drawer.dataset.accountId; drawer.removeAttribute('role'); drawer.removeAttribute('aria-modal'); drawer.replaceChildren();
      return;
    }
    const vanishedId = S.selectedAccountId;
    S.selectedAccountId = '';
    S.pendingAccountLookup = '';
    S.drawerReturnFocus = null;
    if (S.deepLink?.account === vanishedId) {
      S.deepLink.account = '';
      S.deepLink.model = '';
    }
    syncAccountRouteHash('');
    clearAccountCardSelection();
    setBackgroundInert(false);
    backdrop.hidden = true; drawer.hidden = true; delete drawer.dataset.accountId; drawer.removeAttribute('role'); drawer.removeAttribute('aria-modal'); drawer.replaceChildren();
    if (S.authenticated && !$('action-dialog')?.open && (!document.activeElement || document.activeElement === document.body || drawer.contains(document.activeElement))) {
      ($('account-search') || $('page-title') || $('main'))?.focus({ preventScroll: true });
    }
    return;
  }
  if (S.pendingAccountLookup === a.id) S.pendingAccountLookup = '';
  const prevBody = !drawer.hidden && drawer.dataset.accountId === a.id ? $('drawer-body') : null;
  const prevScrollTop = prevBody?.scrollTop || 0;
  drawer.dataset.accountId = a.id;
  setBackgroundInert(true);
  backdrop.hidden = false;
  backdrop.onclick = () => closeAccountDrawer(true);
  drawer.hidden = false;
  drawer.setAttribute('role', 'dialog');
  drawer.setAttribute('aria-modal', 'true');
  drawer.setAttribute('tabindex', '-1');
  const plan = a.subscription?.source === 'official' && a.subscription?.tier && a.subscription.tier !== 'unknown' ? subscriptionTierLabel(a.subscription.tier) : '';
  const routingLabel = accountRoutingLabel(a);
  const termsSection = el('section', { class: `drawer-section${accountTermsRequired(a) ? ' drawer-terms-urgent' : ''}` },
    el('h3', { class: 'drawer-section-title' }, 'Gemini terms'),
    accountTermsView(a),
    a.terms?.status === 'error' && termsEvidenceView(a.terms.evidence));
  const termsFirst = accountTermsRequired(a);
  const drawerBody = el('div', { class: 'drawer-body', id: 'drawer-body' },
    termsFirst && termsSection,
    el('section', { class: 'drawer-section' },
      el('h3', { class: 'drawer-section-title' }, 'Account and routing'),
      definition([
        ['Account ID', mono(a.id)],
        ['Authentication', t(a.authenticationStatus || 'unknown')],
        [t('status'), accountStatus(a)],
        ['Request routing', routingLabel],
        ['Requests / failures / in flight', `${a.requests ?? '—'} / ${a.failures ?? '—'} / ${a.inFlight ?? 0}/${accountMaxInFlight(a)}`],
        ['Last used', date(a.lastUsedAt)],
      ]),
      el('div', { id: `drawer-raw-paths-${a.id}` }, accountRawRowIdentities(a))),
    accountQuotaView(a),
    accountSubscriptionView(a),
    el('section', { class: 'account-models', id: `account-models-${a.id}`, tabindex: '-1' }, el('h3', {}, 'Model Access & Verification'), accountModelStates(a)),
    accountModelTelemetryView(a),
    !termsFirst && termsSection,
    a.lastError && el('div', { 'data-account-upstream-error': a.id }, upstreamErrorView(a.lastError.nativeEvidence, a.lastError.status)));
  drawer.replaceChildren(
    el('div', { class: 'drawer-head' },
      el('div', {},
        el('div', { style: 'display:flex;align-items:center;gap:8px;flex-wrap:wrap' }, el('h2', { id: 'drawer-title', style: 'margin:0;font-size:15.5px' }, accountDisplayName(a)), plan && el('span', { class: 'plan-pill' }, plan), accountStatus(a)),
        el('div', { class: 'mono muted', style: 'font-size:11px;margin-top:4px' }, `${a.id} · ${a.requests ?? '—'} reqs · ${a.failures ?? '—'} errors · ${a.inFlight ?? 0}/${accountMaxInFlight(a)} in flight`)),
      btn([icon('close'), t('close')], () => closeAccountDrawer(true), { id: 'drawer-close', class: 'compact' })),
    drawerBody,
    el('div', { class: 'drawer-foot' },
      el('div', { class: 'row' },
        btn('Sign in again', addAccount, { id: 'drawer-reconnect', class: `compact${accountAuthBroken(a) ? ' reconnect-btn' : ''}`, 'data-action': 'reconnect-account', 'data-id': a.id, disabled: Boolean(OAuth.attempt) }),
        accountCanClearCooldown(a) && btn('Clear cooldown', async () => { try { const result = await api(`/accounts/${encodeURIComponent(a.id)}/cooldown/clear`, { method: 'POST', data: {} }); const remaining = Array.isArray(result?.remainingSignals) ? result.remainingSignals : []; const detail = remaining.map(s => s?.model ? `${String(s.reason).replaceAll('_', ' ')} (${s.model})` : String(s?.reason || '').replaceAll('_', ' ')).filter(Boolean).join(', '); toast(detail ? `Account cooldown cleared, but routing is still limited by ${detail}.` : 'Cooldown cleared.'); await refresh(); } catch (err) { toast(safeError(err)); } }, { id: 'drawer-clear-cooldown', class: 'compact', 'data-action': 'clear-cooldown', 'data-id': a.id }),
        btn(t('rename'), () => renameAccount(a), { id: 'drawer-rename', class: 'compact', 'data-action': 'rename-account', 'data-id': a.id })),
      btn('Remove local secrets', () => removeAccount(a), { id: 'drawer-remove', class: 'compact danger', 'data-action': 'remove-account', 'data-id': a.id })));
  if (prevScrollTop > 0) drawerBody.scrollTop = prevScrollTop;
}
function quickFilterPills() {
  const all = S.accounts || [];
  const readyCount = all.filter(accountHealthyRoutable).length;
  const attnCount = all.filter(accountHasAttention).length;
  const setQuickFilter = mode => {
    S.accountQuickFilter = mode === 'all' ? '' : mode;
    S.accountStatus = ''; S.accountCategory = ''; S.accountAttention = false;
    updateContent();
  };
  const activePill = S.accountQuickFilter || (!S.accountStatus && !S.accountCategory && !S.accountAttention ? 'all' : '');
  return el('div', { class: 'filter-pills', id: 'account-quick-filters', role: 'group', 'aria-label': 'Quick account filters' },
    btn(`${'All'} (${all.length})`, () => setQuickFilter('all'), { id: 'quick-filter-all', class: `filter-pill${activePill === 'all' ? ' active' : ''}`, 'aria-pressed': String(activePill === 'all') }),
    btn(`${'Ready'} (${readyCount})`, () => setQuickFilter('ready'), { id: 'quick-filter-ready', class: `filter-pill${activePill === 'ready' ? ' active' : ''}`, 'aria-pressed': String(activePill === 'ready') }),
    btn(`${'Attention'} (${attnCount})`, () => setQuickFilter('attention'), { id: 'quick-filter-attention', class: `filter-pill${activePill === 'attention' ? ' active' : ''}`, 'aria-pressed': String(activePill === 'attention') }));
}
function accountsPage() {
  const models = S.overview?.models || [];
  if (!models.includes(S.testModel)) S.testModel = models.includes('gemini-helium') ? 'gemini-helium' : (models[0] || '');
  return [termsActionBanner(S.accounts || []),
    S.accountNotice && notice(S.accountNotice, '', { id: 'account-onboarding-note' }), S.accountNotice && link('keys', 'Next: create a caller key', { class: 'button' }),
    S.accounts?.length || S.overview.metrics?.requests ? poolPulseGrid() : null,
    S.accounts?.length > 0 && el('section', { class: 'accounts-command', 'aria-label': 'Account controls' },
      el('div', { class: 'refresh-strip' }, el('p', { id: 'bulk-status', class: 'help', role: 'status', 'aria-live': 'polite', 'data-state': S.bulkError || S.bulkJob?.failed ? 'error' : S.bulkBusy ? 'running' : 'idle' }, bulkStatusText()),
        autoRefreshControl(),
        btn([icon('refresh'), 'Refresh all'], () => startBulkRefresh('manual'), {
          id: 'refresh-all', disabled: S.bulkBusy || S.loading, title: 'Check usage for all eligible accounts without generating a response.',
        })),
      el('div', { class: 'daily-filters' },
        el('label', { class: 'search' }, 'Search accounts', el('span', { class: 'search-input-wrap' }, icon('search'), el('input', { id: 'account-search', type: 'search', value: S.accountQuery, placeholder: 'Name or ID', onInput: event => { S.accountQuery = event.target.value; $('accounts-results').replaceChildren(accountResults()); } }))),
        quickFilterPills(),
        el('label', {}, t('status'), select('account-status', [['', 'All accounts'], ['ready', 'Enabled'], ['terms_required', 'Terms required'], ['disabled', t('disabled')], ['login_required', 'Sign-in needed']], S.accountStatus, value => { S.accountQuickFilter = ''; S.accountStatus = value; updateContent(); })),
        el('label', {}, 'Gemini test model', select('account-test-model', models.map(m => [m, m.replace(/^gemini-/, '')]), S.testModel, value => { S.testModel = value; $('accounts-results').replaceChildren(accountResults()); })))),
    el('div', { id: 'accounts-results' }, accountResults()),
    bottomDeck()];
}
function accountResults() {
  const all = S.accounts || [], filtered = filteredAccounts(all);
  const categoryChip = S.accountCategory && el('div', { class: 'filter-chips account-category-bar', id: 'account-category-filter', 'data-account-category': S.accountCategory, role: 'region', 'aria-label': 'Active category filter' },
    badge(`${'Category'}: ${accountCategoryLabel(S.accountCategory)}`, ({ action: 'rose', pause: 'amber', freshness: 'violet' })[S.accountCategory] || '', true),
    btn(['Clear category filter', icon('close')], clearAccountCategory, { id: 'clear-account-category', class: 'compact', 'data-action': 'clear-account-category' }));
  return el('div', { class: 'account-list' }, categoryChip, filtered.length !== all.length && el('p', { class: 'account-count', role: 'status' }, `${filtered.length} of ${all.length} accounts`),
    !filtered.length ? el('div', { class: 'panel' }, empty(all.length ? t('noMatch') : 'No accounts connected', all.length ? 'Try another search or clear filters.' : 'Choose Add account to connect your first account.'), all.length > 0 && btn('Clear filters', () => { S.accountQuery = ''; S.accountStatus = ''; S.accountCategory = ''; S.accountAttention = false; S.accountQuickFilter = ''; updateContent(); }, { id: 'clear-account-filters', class: 'account-clear' })) : filtered.map((a, i) => {
      const model = S.testModel, result = modelTests.get(`${a.id}:${model}`), blocked = !a.enabled || a.routingAllowed === false || a.authenticationStatus !== 'signed_in';
      const plan = a.subscription?.source === 'official' && a.subscription?.tier && a.subscription.tier !== 'unknown' ? subscriptionTierLabel(a.subscription.tier) : '';
      return el('article', { class: `account-card panel daily-account${S.selectedAccountId === a.id ? ' is-selected' : ''}${accountTermsRequired(a) ? ' is-terms-required' : ''}`, id: `account-card-${a.id}`, tabindex: '-1', 'data-account-card': a.id, style: `--account-stagger:${Math.min(i, 5) * 24}ms`, 'aria-label': accountDisplayName(a) },
        el('div', { class: 'daily-account-main' },
          el('div', { class: 'daily-identity' },
            el('div', { class: 'identity-row' },
              el('span', { class: 'avatar', 'aria-hidden': true }, accountInitials(a)),
              el('div', { class: 'identity-copy' },
                el('h2', {}, btn(accountDisplayName(a), () => openAccountDrawer(a.id), {
                  class: 'identity-title-btn', 'data-action': 'open-drawer-title', 'data-id': a.id, 'aria-haspopup': 'dialog',
                })),
                el('div', { class: 'daily-identity-meta' },
                  accountTermsRequired(a) ? accountStatus(a) : accountAtCapacity(a) ? badge(`Busy · ${num(a.inFlight)}/${num(accountMaxInFlight(a))}`, 'amber', true) : accountRoutingEligible(a) ? badge(a.inFlight > 0 ? `Ready · ${num(a.inFlight)}/${num(accountMaxInFlight(a))}` : 'Ready', 'teal', true) : accountStatus(a),
                  plan && el('span', { class: 'plan-pill' }, plan),
                  a.routingAllowed === false && el('small', { class: 'identity-flag muted', 'data-routing-excluded': '' }, 'Excluded from routing'),
                  accountModelChips(a))))),
          btn(t(a.enabled ? 'disable' : 'enable'), () => toggleAccount(a), { class: 'enabled-switch', role: 'switch', 'aria-checked': String(a.enabled), 'data-action': 'toggle-account', 'data-id': a.id, 'aria-label': `${t(a.enabled ? 'disable' : 'enable')} ${accountDisplayName(a)}` }),
          dailyQuota(a)),
        accountReconnectView(a),
        accountCardTermsView(a),
        el('div', { class: 'account-footer' },
          btn([icon('playground'), result?.status === 'busy' ? 'Testing…' : 'Test'], () => testAccountModel(a, model), { class: 'compact account-test-btn', 'data-action': 'test-model', 'data-id': a.id, 'data-model': model, disabled: blocked || !model || result?.status === 'busy', title: blocked ? 'Sign in to test. Routing exclusions still apply.' : 'Sends one model request; may use quota.' }),
          el('span', { class: `account-activity-note${result?.status === 'ok' ? ' ok' : result?.status === 'fail' ? ' fail' : ''}`, role: 'status', 'data-model-test-result': '', title: result?.error || '' },
            result?.status === 'ok' ? [icon('check'), 'Test OK'] : result?.status === 'fail' ? [icon('warning'), 'Test failed'] : [icon('clock'), a.lastUsedAt ? `Active ${relativeTime(a.lastUsedAt)}` : 'No activity yet']),
          btn(['Details', icon('chevron')], () => openAccountDrawer(a.id), {
            class: 'account-drawer-trigger quiet',
            'data-action': 'open-drawer',
            'data-id': a.id,
            'aria-haspopup': 'dialog',
            'aria-controls': 'account-drawer',
            'aria-expanded': String(S.selectedAccountId === a.id),
            'aria-label': 'Details for ' + accountDisplayName(a),
          })));
    }));
}
