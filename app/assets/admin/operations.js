
function sessionsPage() {
  return [el('div', { class: 'panel' }, el('div', { class: 'filterbar' }, el('label', { class: 'search' }, 'Find session, account or reason', el('input', { id: 'session-search', type: 'search', value: S.sessionQuery, placeholder: 'Filter routing activity…', onInput: event => { S.sessionQuery = event.target.value; $('session-results').replaceChildren(sessionResults()); } })))), el('div', { id: 'session-results', class: 'stack', tabindex: '-1' }, sessionResults())];
}
function reasonLabel(reason) { return reason ? I18N[reason] || reason : '—'; }
function sessionResults() {
  const query = S.sessionQuery.toLowerCase();
  const sessions = (S.overview.sessions || []).filter(s => `${s.id} ${s.accountId} ${accountName(s.accountId)}`.toLowerCase().includes(query));
  const failovers = (S.overview.failovers || []).filter(f => `${f.sessionId} ${f.from} ${f.to} ${f.reason} ${reasonLabel(f.reason)} ${accountName(f.from)} ${accountName(f.to)}`.toLowerCase().includes(query));
  return el('div', { class: 'stack' }, panel('Session routing preferences', 'Account preferences and activity, not session admission locks or conversation content.', table(['Session ID', t('account'), 'Turns', 'In flight', 'Last used'], sessions.map(s => [mono(s.id), accountName(s.accountId), mono(num(s.turns)), badge(num(s.inFlightCount ?? Number(s.inFlight)), s.inFlight ? 'violet' : ''), date(s.lastUsedAt)]), t('sessions')), badge(num(sessions.length))),
    panel('Failover history', 'Recorded account changes, not a claim that interrupted output was replayed.', table([t('time'), 'Session', 'From → to', 'Reason'], failovers.map(f => [date(f.at), mono(f.sessionId), el('span', {}, accountName(f.from), el('span', { class: 'muted' }, ' → '), accountName(f.to)), el('div', {}, reasonLabel(f.reason), f.reason && reasonLabel(f.reason) !== f.reason && el('span', { class: 'subline mono' }, f.reason))]), 'Failover history'), badge(num(failovers.length), failovers.length ? 'amber' : '')));
}
const QUOTA_ERROR_CODES = new Set(['NATIVE_QUOTA_EXHAUSTED', 'NATIVE_QUOTA_INSUFFICIENT', 'MODEL_DOWNGRADE_REJECTED', 'RATE_LIMITED', 'KEY_REQUEST_LIMIT_REACHED']);
const isQuotaRequest = r => Number(r?.status) === 429 || QUOTA_ERROR_CODES.has(r?.errorCode);
const requestTotalTokens = r => (finite(r?.inputTokens) ? r.inputTokens : 0) + (finite(r?.outputTokens) ? r.outputTokens : 0);
function requestMetadata(r) {
  const result = {}; // Explicit allowlist: never include messages, URLs, payloads or arbitrary error text.
  for (const key of ['id', 'at', 'path', 'model', 'accountId', 'keyId', 'status', 'durationMs', 'errorCode', 'toolCalls', 'continued', 'inputTokens', 'outputTokens', 'estimatedCostUsd', 'stream', 'ttfbMs']) {
    const value = r[key];
    if (['number', 'boolean'].includes(typeof value) || value === null) result[key] = value;
    else if (typeof value === 'string') {
      if (key === 'path') {
        const known = ['/v1/models', '/v1/chat/completions', '/v1/responses', '/v1/messages', '/v1/images/generations', '/v1/music/generations', '/v1/videos/generations', '/mcp', '/admin/api/playground'];
        if (known.includes(value)) result[key] = value;
        else if (/^\/admin\/api\/accounts\/[^/]+\/test$/.test(value)) result[key] = '/admin/api/accounts/test';
        else if (value.startsWith('/v1beta/models')) result[key] = '/v1beta/models';
        else result[key] = 'Other endpoint';
      }
      else if (key === 'errorCode') result[key] = /^[A-Z0-9_]{1,64}$/.test(value) ? value : '[redacted]';
      else if (key === 'keyId') result[key] = /^[a-zA-Z0-9_-]{1,64}$/.test(value) ? value : '[redacted]';
      else result[key] = /https?:|@|Bearer\s|sk-|gsk_/i.test(value) ? '[redacted]' : value.slice(0, 160);
    }
  }
  return result;
}
function filteredRequests() {
  const f = S.filters, q = (f.query || '').toLowerCase();
  const rows = (S.overview?.requests || []).map(requestMetadata).filter(r =>
    (!q || `${r.id} ${r.path} ${r.model} ${r.accountId} ${accountName(r.accountId)} ${r.keyId || ''} ${keyDisplayName(r.keyId)} ${r.errorCode || ''}`.toLowerCase().includes(q))
    && (!f.status || (f.status === 'quota' ? isQuotaRequest(r) : f.status === 'errors' ? Number(r.status) >= 400 : Number(r.status) >= 200 && Number(r.status) < 400))
    && (!f.model || r.model === f.model)
    && (!f.account || r.accountId === f.account)
    && (!f.key || (f.key === '__none__' ? !r.keyId : r.keyId === f.key))
    && (!f.path || r.path === f.path));
  if (f.sort === 'tokens') rows.sort((a, b) => requestTotalTokens(b) - requestTotalTokens(a) || (Number(b.durationMs) || 0) - (Number(a.durationMs) || 0));
  else if (f.sort === 'latency') rows.sort((a, b) => (Number(b.durationMs) || 0) - (Number(a.durationMs) || 0));
  return rows;
}
function requestsTable(requests) {
  return table(['Request / time', t('model'), 'Account / caller', t('status'), 'Latency / tokens', 'Details'], requests.map(raw => {
    const r = requestMetadata(raw);
    const acct = accountName(r.accountId);
    const totalTok = requestTotalTokens(r);
    return [
      el('div', {}, el('span', { class: 'mono cell-ellipsis', title: r.id || '' }, r.id ?? '—'), el('span', { class: 'subline' }, date(r.at, true))),
      el('div', {}, el('span', { class: 'mono cell-nowrap' }, r.model ?? '—'), el('span', { class: 'subline mono cell-ellipsis', title: r.path || '' }, r.path ?? '—')),
      el('div', {}, el('span', { class: 'cell-ellipsis', title: acct }, acct), el('span', { class: 'subline' }, badge(keyDisplayName(r.keyId), r.keyId ? 'violet' : ''))),
      el('div', { class: 'status-cell' }, badge(r.status ?? '—', Number(r.status) === 429 ? 'amber' : Number(r.status) >= 400 ? 'rose' : Number(r.status) >= 200 && Number(r.status) < 400 ? 'teal' : ''), r.continued === true && el('span', { class: 'subline' }, badge('Prefix hit', 'teal')), r.errorCode && el('span', { class: 'subline mono request-error-code' }, r.errorCode)),
      el('div', {}, el('span', { class: 'mono cell-nowrap' }, duration(r.durationMs)), totalTok > 0 && el('span', { class: 'subline mono cell-nowrap', title: 'Gateway estimated input/output tokens' }, `≈ ${num(r.inputTokens || 0)} in · ${num(r.outputTokens || 0)} out`)),
      btn('Inspect', () => inspectRequest(r), { class: 'compact quiet', 'data-request-id': r.id }),
    ];
  }), 'Request metadata', ['', '', '', 'cell-nowrap', 'cell-num', 'cell-action']);
}
function applyRequestFilter(key, value) {
  const ids = { query: 'request-search', status: 'request-status', key: 'request-key', model: 'request-model', account: 'request-account', path: 'request-path', sort: 'request-sort' };
  const next = S.filters[key] === value && key !== 'sort' ? '' : value;
  S.filters[key] = next;
  S.filters.page = 1;
  if (ids[key] && $(ids[key])) $(ids[key]).value = next;
  repaintRequests();
}
function quotaBreakdownGroup(title, rows, filterKey, keyFn, labelFn) {
  const map = new Map();
  for (const r of rows) {
    const id = keyFn(r);
    const entry = map.get(id) || { id, label: labelFn(id), count: 0, quota: 0, tokens: 0 };
    entry.count += 1;
    if (isQuotaRequest(r)) entry.quota += 1;
    entry.tokens += requestTotalTokens(r);
    map.set(id, entry);
  }
  const items = [...map.values()].sort((a, b) => b.count - a.count || b.tokens - a.tokens).slice(0, 5);
  const total = rows.length || 1;
  return el('div', { class: 'quota-group' },
    el('h3', {}, title),
    items.length ? items.map(item => {
      const share = Math.round((item.count / total) * 100);
      const active = S.filters[filterKey] === item.id;
      return btn([
        el('div', { class: 'quota-bar-meta' },
          el('span', { class: 'quota-bar-label', title: item.label }, item.label),
          el('span', { class: 'quota-bar-nums mono' }, `${num(item.count)} (${share}%)${item.tokens > 0 ? ` · ≈${num(item.tokens)} tok` : ''}`, item.quota > 0 && badge(`${num(item.quota)} 429`, 'amber'))),
        el('div', { class: 'quota-bar-track', 'aria-hidden': true }, el('span', { class: `quota-bar-fill${item.quota > 0 ? ' is-warn' : ''}`, style: `width:${Math.max(4, share)}%` })),
      ], () => applyRequestFilter(filterKey, item.id), { class: `quota-bar-btn${active ? ' is-active' : ''}`, 'aria-pressed': String(active) });
    }) : el('p', { class: 'help' }, 'No matching requests.'));
}
function quotaConsumptionSummary(rows) {
  if (!S.overview?.requests?.length) return null;
  const quotaHits = rows.filter(isQuotaRequest).length;
  const totalIn = rows.reduce((n, r) => n + (finite(r.inputTokens) ? r.inputTokens : 0), 0);
  const totalOut = rows.reduce((n, r) => n + (finite(r.outputTokens) ? r.outputTokens : 0), 0);
  const quotaOnly = S.filters.status === 'quota';
  return el('section', { class: 'quota-summary', 'aria-label': 'Quota consumption breakdown' },
    el('div', { class: 'quota-summary-head' },
      el('div', { class: 'quota-summary-stats' },
        el('strong', {}, 'Quota consumption breakdown'),
        badge(`${num(rows.length)} reqs`),
        quotaHits > 0 && badge(`${num(quotaHits)} quota / 429`, 'amber'),
        (totalIn + totalOut) > 0 && badge(`≈ ${num(totalIn)} in · ${num(totalOut)} out tokens`, 'violet')),
      btn(quotaOnly ? 'Show all outcomes' : 'Quota / 429 only', () => applyRequestFilter('status', quotaOnly ? '' : 'quota'), { id: 'toggle-quota-only', class: `compact${quotaOnly ? ' primary' : ''}`, 'aria-pressed': String(quotaOnly) })),
    rows.length > 0 && el('div', { class: 'quota-breakdown-grid' },
      quotaBreakdownGroup('By API key / caller', rows, 'key', r => r.keyId || '__none__', id => id === '__none__' ? 'Admin / unkeyed' : keyDisplayName(id)),
      quotaBreakdownGroup('By model', rows, 'model', r => r.model || '—', id => id),
      quotaBreakdownGroup('By endpoint', rows, 'path', r => r.path || '—', id => id)));
}
function requestsPage() {
  const f = S.filters, o = S.overview;
  const changed = (key, value) => { f[key] = value; f.page = 1; $('request-results').replaceChildren(requestResults()); };
  const keyIds = [...new Set([...Object.keys(o.keyLabels || {}), ...(o.requests || []).map(r => r.keyId).filter(Boolean)])];
  keyIds.sort((a, b) => keyDisplayName(a).localeCompare(keyDisplayName(b)));
  const paths = [...new Set((o.requests || []).map(r => requestMetadata(r).path).filter(Boolean))].sort();
  return [panel('Request explorer', 'Filter by caller key, model, account, endpoint, or quota errors to see what is consuming quota. Export includes all matching rows.', [el('div', { class: 'filterbar' },
    el('label', { class: 'search' }, 'Search metadata', el('input', { type: 'search', id: 'request-search', value: f.query, placeholder: 'ID, key, model, path, error…', onInput: e => changed('query', e.target.value) })),
    el('label', {}, t('status'), select('request-status', [['', 'All outcomes'], ['quota', 'Quota / rate limit (429)'], ['errors', 'Errors (4xx / 5xx)'], ['success', 'Success (2xx / 3xx)']], f.status, value => changed('status', value))),
    el('label', {}, 'API key', select('request-key', [['', 'All callers'], ['__none__', 'Admin / unkeyed'], ...keyIds.map(id => [id, keyDisplayName(id)])], f.key, value => changed('key', value))),
    el('label', {}, t('model'), select('request-model', [['', 'All models'], ...[...new Set([...(o.models || []), ...o.requests.map(r => r.model).filter(Boolean)])].map(m => [m, m])], f.model, value => changed('model', value))),
    el('label', {}, t('account'), select('request-account', [['', 'All accounts'], ...(S.accounts || []).map(a => [a.id, accountDisplayName(a)])], f.account, value => changed('account', value))),
    el('label', {}, 'Endpoint', select('request-path', [['', 'All endpoints'], ...paths.map(p => [p, p])], f.path, value => changed('path', value))),
    el('label', {}, 'Sort', select('request-sort', [['recent', 'Newest first'], ['tokens', 'Most tokens'], ['latency', 'Slowest first']], f.sort || 'recent', value => changed('sort', value)))),
    el('div', { id: 'request-results', tabindex: '-1' }, requestResults())]), notice('Privacy by design: no prompts, replies, tool arguments, tokens or OAuth links are included in this view or its export.')];
}
function repaintRequests(focusId) { const saved = captureFocus(); $('request-results')?.replaceChildren(requestResults()); if (focusId) $(focusId)?.focus({ preventScroll: true }); else restoreFocus(saved); }
function clearRequestFilter(key) {
  const ids = { query: 'request-search', status: 'request-status', key: 'request-key', model: 'request-model', account: 'request-account', path: 'request-path', sort: 'request-sort' };
  for (const name of Object.keys(ids)) if (!key || key === name) {
    const def = name === 'sort' ? 'recent' : '';
    S.filters[name] = def;
    if ($(ids[name])) $(ids[name]).value = def;
  }
  S.filters.page = 1; repaintRequests(key ? ids[key] : 'request-search');
}
function requestResults() {
  const rows = filteredRequests(), f = S.filters, pages = Math.max(1, Math.ceil(rows.length / f.size)); f.page = Math.min(f.page, pages);
  const active = ['query', 'status', 'key', 'model', 'account', 'path', 'sort'].filter(key => key === 'sort' ? Boolean(f.sort && f.sort !== 'recent') : Boolean(f[key]));
  const labels = { query: 'Search', status: t('status'), key: 'API key', model: t('model'), account: t('account'), path: 'Endpoint', sort: 'Sort' };
  const displayVal = key => key === 'key' ? (f.key === '__none__' ? 'Admin / unkeyed' : keyDisplayName(f.key)) : key === 'account' ? accountName(f.account) : key === 'status' && f.status === 'quota' ? 'Quota / 429' : f[key];
  const chips = active.length > 0 && el('div', { class: 'filter-chips', 'aria-label': 'Active filters' }, active.map(key => btn(`${labels[key]}: ${displayVal(key)} ×`, () => clearRequestFilter(key), { id: `clear-request-${key}`, 'aria-label': 'Clear ' + labels[key] })), btn('Clear all filters', () => clearRequestFilter(), { id: 'clear-request-filters' }));
  return el('div', {}, chips, quotaConsumptionSummary(rows), rows.length ? requestsTable(rows.slice((f.page - 1) * f.size, f.page * f.size)) : el('div', {}, empty(S.overview.requests.length ? t('noMatch') : 'No requests observed yet', S.overview.requests.length ? 'Clear a filter to see the returned sample.' : 'Run a normal request from your configured client, then refresh. This page does not generate requests.'), active.length > 0 && btn('Clear filters', () => clearRequestFilter(), { class: 'empty-clear' })),
    el('div', { class: 'table-foot' }, el('span', { id: 'request-count', role: 'status' }, `${rows.length} matching / ${S.overview.requests.length} returned · page ${f.page} of ${pages}`), el('div', { class: 'actions' }, el('label', { class: 'row' }, 'Rows', select('request-page-size', [10, 25, 50].map(n => [n, n]), f.size, value => { f.size = Number(value); f.page = 1; repaintRequests('request-page-size'); })), btn(t('previous'), () => { f.page--; repaintRequests('request-prev'); }, { id: 'request-prev', disabled: f.page <= 1 }), btn(t('next'), () => { f.page++; repaintRequests('request-next'); }, { id: 'request-next', disabled: f.page >= pages }))));
}
function exportRequests() { download('requests', { schema: 'admin-request-metadata-v1', demo: DEMO, exportedAt: new Date().toISOString(), snapshotAt: S.lastLoaded, sampleCount: S.overview.requests.length, requests: filteredRequests() }); }
function requestRecovery(r) {
  const account = (S.accounts || []).find(a => a.id === r.accountId);
  let message = 'No verified recovery guidance for this code. Inspect the sanitized diagnostics without assuming a provider cause.';
  let label = 'Open diagnostics', route = 'settings', params = { diagnostics: '1' };
  let customAction = null;
  if (r.errorCode === 'NATIVE_TERMS_REQUIRED' || (typeof r.errorCode === 'string' && r.errorCode.startsWith('TOS_'))) {
    message = 'Google rejected this request because Gemini Terms of Service have not been accepted for the account. Accept terms directly on the account card or in the official Gemini App, then retry.';
    if (account && account.authenticationStatus === 'signed_in') {
      label = `Accept terms for ${accountDisplayName(account)}`;
      customAction = () => { closeDialog(); acceptAccountTerms(account); };
    } else if (account) {
      route = 'accounts'; params = { account: account.id }; label = 'Review affected account';
    } else {
      route = 'accounts'; params = {}; label = 'Review accounts';
    }
  } else if (r.errorCode === 'CLIENT_DISCONNECTED') {
    message = 'The caller closed the connection before the stream finished (for example due to a client read timeout or manual cancel during long reasoning or tool generation). Check client timeout settings or review request latency.';
    route = 'settings'; params = {}; label = 'Review gateway limits';
  } else if (r.errorCode === 'NATIVE_PRECONDITION_REQUIRED') { message = 'The upstream rejected this request. This observation does not block later requests locally; no retry allowance is required. Only a later complete validated response verifies access.'; if (account) { route = 'accounts'; params = { account: account.id, model: r.model }; label = 'Review affected account / model'; } }
  else if (['ACCOUNT_LOGIN_REQUIRED', 'NATIVE_PERMISSION_OR_AUTH', 'OAUTH_REFRESH_FAILED', 'NATIVE_AUTH_REJECTED'].includes(r.errorCode) && account) { route = 'accounts'; params = { account: account.id }; label = 'Review account evidence'; message = 'Review the reported authentication state and original evidence. No sign-in or retry will be started automatically.'; }
  else if (r.errorCode === 'INVALID_API_KEY') { route = 'keys'; params = {}; label = 'Manage API keys'; message = 'The caller key was rejected. Copy an active key or create a new one in API keys.'; }
  else if (['SESSION_BUSY', 'SESSION_CAPACITY', 'INVALID_SESSION_ID'].includes(r.errorCode)) { route = 'sessions'; params = {}; label = 'Review routing sessions'; message = 'Review the reported routing sessions and caller session usage. This action only navigates; it does not retry the request.'; }
  else if (['NATIVE_STREAM_CLOSED_EARLY', 'NATIVE_STREAM_RESET', 'NATIVE_CONNECTION_FAILED', 'NATIVE_STREAM_FAILED', 'NATIVE_UPSTREAM_UNAVAILABLE'].includes(r.errorCode)) { route = 'settings'; params = {}; label = 'Review timeout settings'; message = 'The upstream HTTP/2 stream closed or reset before completing. The gateway automatically evicts the stale socket and retries on a fresh connection when budget permits. If this persists during long reasoning turns, increase the request timeout in Settings or retry the request.'; }
  else if (r.errorCode === 'NATIVE_TURN_TIMEOUT') { route = 'settings'; params = {}; label = 'Review timeout settings'; message = 'The request exceeded the configured timeout budget. A family-specific GATEWAY_GENERATE_TIMEOUTS override takes precedence over the Settings "Request timeout (ms)" value: increase that family override when one applies, or raise Request timeout (ms) in Settings when no override applies.'; }
  else if (['MODEL_DOWNGRADE_REJECTED', 'NATIVE_QUOTA_INSUFFICIENT'].includes(r.errorCode)) { message = 'Google attempted to downgrade or rate-limit the requested model on this account. The gateway paces this model and automatically retries single-account downgrades when downgrade backoff is enabled in Settings; wait for the window to reset, enable another eligible account, or try another model tier.'; if (account) { route = 'accounts'; params = { account: account.id, model: r.model }; label = 'Review affected account'; } }
  else if (['NATIVE_RESPONSE_REFUSED', 'NATIVE_ASYNC_RESPONSE_UNSUPPORTED', 'UPSTREAM_GENERIC_FAILURE', 'EMPTY_NATIVE_RESPONSE'].includes(r.errorCode)) { message = 'Google returned a refusal, async placeholder, empty reply, or transient upstream error instead of a valid answer. Inspect the sanitized diagnostics or retry the request.'; }
  else if (['MALFORMED_TOOL_CALL', 'TOOL_PROTOCOL_DRIFT', 'TOOL_CHOICE_VIOLATION', 'TOOL_SIZE_LIMIT'].includes(r.errorCode)) { message = 'The model emitted a malformed, oversized, or disallowed tool call after automatic repair retries. Simplify tool schemas, reduce tool count, or retry the turn.'; }
  return el('section', { class: 'recovery-guide', 'data-request-recovery': '' }, el('h3', {}, 'Safe next step'), el('p', {}, message), btn(label, customAction || (() => { closeDialog(); goto(route, params); }), { id: 'request-recovery-link', class: customAction ? 'primary' : '' }));
}
function inspectRequest(raw) {
  const r = requestMetadata(raw), original = S.overview?.requests?.find(item => item.id === r.id) || r;
  S.lastInspectedRequestId = r.id;
  const failed = Number(r.status) >= 400, succeeded = Number(r.status) >= 200 && Number(r.status) < 300;
  openDialog('Request details', 'Recorded outcome first. Original evidence and safe metadata are available below; unknown causes are not inferred.', el('div', { class: 'form-stack' },
    el('div', { class: 'request-outcome' }, badge(r.status ?? t('unknown'), failed ? 'rose' : succeeded ? 'teal' : ''), mono(r.errorCode || (succeeded ? 'Recorded success' : 'No error code supplied'))),
    definition([['Endpoint', mono(r.path)], [t('model'), mono(r.model)], [t('account'), accountName(r.accountId)], ['Caller key', keyDisplayName(r.keyId)], ...(requestTotalTokens(r) > 0 ? [['Estimated tokens', mono(`≈ ${num(r.inputTokens || 0)} in · ${num(r.outputTokens || 0)} out`)]] : []), [t('time'), date(r.at)], [t('latency'), duration(r.durationMs)]]),
    failed && requestRecovery(r),
    fold('request-metadata-details', 'Safe request metadata', el('pre', { tabindex: '0' }, JSON.stringify(r, null, 2))),
    original.nativeEvidence && fold('request-provider-details', 'Native verification & output diagnostics', upstreamErrorView(original.nativeEvidence, r.status)),
    btn([icon('download'), 'Export this request'], () => download('request', { schema: 'admin-request-metadata-v1', request: r }), { id: 'export-one-request' })), null);
}
function modelOptions() { return (S.overview.models || []).map(model => [model, model]); }
function snippet() {
  const base = gatewayBaseUrl();
  const origin = base.replace(/\/v1$/, '');
  const mcpUrl = gatewayMcpUrl();
  const model = S.clientModel || '<MODEL_ID>';
  if (S.snippet === 'python') return `import os\nfrom openai import OpenAI\n\nclient = OpenAI(\n    base_url=${JSON.stringify(base)},\n    api_key=os.environ["GEMINI_GATEWAY_API_KEY"],\n)\nresponse = client.chat.completions.create(\n    model=${JSON.stringify(model)},\n    messages=[{"role": "user", "content": "Hello"}],\n    extra_body={"thinking_level": 2},\n)\nprint(response.choices[0].message.content)`;
  if (S.snippet === 'javascript') return `import OpenAI from "openai";\n\nconst client = new OpenAI({\n  baseURL: ${JSON.stringify(base)},\n  apiKey: process.env.GEMINI_GATEWAY_API_KEY,\n});\nconst response = await client.chat.completions.create({\n  model: ${JSON.stringify(model)},\n  messages: [{ role: "user", content: "Hello" }],\n  thinking_level: 2,\n});\nconsole.log(response.choices[0].message.content);`;
  if (S.snippet === 'mcp-http') return JSON.stringify({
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
  if (S.snippet === 'mcp-stdio') return JSON.stringify({
    mcpServers: {
      'gemini-mcp': {
        command: '/path/to/gemini-mcp/target/release/gemini-gateway',
        args: ['mcp'],
        env: {
          GEMINI_GATEWAY_URL: origin,
          GEMINI_GATEWAY_API_KEY: '${GEMINI_GATEWAY_API_KEY}',
        },
      },
    },
  }, null, 2);
  return `curl ${JSON.stringify(`${base}/chat/completions`)} \\\n  -H "Authorization: Bearer $GEMINI_GATEWAY_API_KEY" \\\n  -H "Content-Type: application/json" \\\n  -d '${JSON.stringify({ model, messages: [{ role: 'user', content: 'Hello' }], thinking_level: 2 }, null, 2).replace(/'/g, "'\\''")}'`;
}
async function copyClientExample() {
  if (await copy(snippet(), 'Example copied. Run it in your client; no connection was tested.')) { S.configCopied = true; updateContent(); }
}
function modelsPage() {
  const options = modelOptions(); if (!options.some(([m]) => m === S.clientModel)) S.clientModel = options[0]?.[0] || '';
  const base = gatewayBaseUrl();
  const mcpUrl = gatewayMcpUrl();
  const mcpOn = mcpEndpointEnabled();
  const isMcpSnippet = S.snippet === 'mcp-http' || S.snippet === 'mcp-stdio';
  const modelSelect = select('client-model', options.length ? options : [['', 'No models reported']], S.clientModel, value => { S.clientModel = value; $('client-snippet').textContent = snippet(); });
  modelSelect.disabled = !options.length || S.testBusy;
  const snippetHelp = S.snippet === 'mcp-http'
    ? 'Streamable HTTP MCP JSON (OpenCode / Pi / Claude Code / Cursor; MCP 2025-11-25) · exposes ask_gemini, gemini_search, gemini_generate_image, gemini_generate_music, gemini_generate_video, and gemini_quota via Bearer API keys; replace ${GEMINI_GATEWAY_API_KEY} if your client does not expand env vars.'
    : S.snippet === 'mcp-stdio'
      ? 'stdio MCP bridge (e.g. Claude Desktop / Pi / OpenCode) · point command to your local gemini-gateway binary. Forwards JSON-RPC over stdin/stdout to POST /mcp using GEMINI_GATEWAY_URL + GEMINI_GATEWAY_API_KEY.'
      : 'Chat Completions example · requested thinking level 2. The resolved level must be read from the actual response, not assumed.';
  const clients = panel('Client setup', 'Use a caller API key, never your admin password or Google credentials.', body(el('div', { class: 'form-stack' },
    el('div', { class: 'connection-facts' }, el('label', {}, 'Base URL', el('input', { id: 'client-base', value: base, readonly: true })), btn([icon('copy'), 'Copy URL'], () => copy(base), { id: 'copy-client-base' }), el('label', {}, 'Model', modelSelect)),
    el('div', { class: 'connection-mcp-row' },
      el('label', {}, 'MCP Endpoint (Streamable HTTP)', el('input', { id: 'client-mcp-url', value: mcpUrl, readonly: true })),
      btn([icon('copy'), 'Copy MCP URL'], () => copy(mcpUrl), { id: 'copy-client-mcp' }),
      el('div', { class: 'mcp-status-cell' },
        badge(mcpOn ? 'MCP enabled' : 'MCP disabled', mcpOn ? 'teal' : 'amber', false, { id: 'client-mcp-status' }),
        link('settings', mcpOn ? 'Settings' : 'Enable in Settings', { class: 'button compact quiet' }))),
    el('p', { class: 'help' }, 'Key environment variable: ', mono('GEMINI_GATEWAY_API_KEY'), ' · Supply it privately in your client environment. This console never inserts a key into examples.'),
    el('div', { class: 'segmented', 'aria-label': 'Example language' }, [['curl', 'cURL'], ['python', 'Python'], ['javascript', 'JavaScript'], ['mcp-http', 'MCP (HTTP)'], ['mcp-stdio', 'MCP (stdio)']].map(([key, name]) => btn(name, () => { S.snippet = key; updateContent(); }, { id: `snippet-${key}`, 'aria-pressed': String(S.snippet === key), 'data-snippet': key }))),
    el('p', { class: 'help', id: 'client-snippet-help' }, snippetHelp),
    isMcpSnippet && !mcpOn && notice('POST /mcp is currently disabled in Settings. Enable it before connecting an MCP client.', 'amber', { id: 'client-mcp-disabled-notice' }),
    el('pre', { id: 'client-snippet', tabindex: '0', 'aria-label': 'Client connection example' }, snippet()), el('div', { class: 'row' }, btn([icon('copy'), 'Copy example'], copyClientExample, { id: 'copy-snippet', disabled: !isMcpSnippet && !options.length }), link('keys', 'Manage API keys')),
    el('p', { class: 'help', id: 'client-copy-state', role: 'status' }, S.configCopied ? 'Copied in this view, not verified as connected. Run a normal request, then inspect Requests.' : 'Examples are not executed here. No model request is sent automatically.'))));
  const catalogue = panel('Advertised models', 'Reported IDs, not a live access or quota check.', options.length ? options.map(([m]) => el('div', { class: 'model-row' }, el('h3', {}, m), btn([icon('copy'), 'Copy ID'], () => copy(m), { id: `copy-model-${m}`, class: 'quiet' }))) : empty());
  const capabilities = fold('capabilities-details', 'Supported API, prompt tools & limits', body(el('div', { class: 'form-stack' }, notice('Tool calling uses the disclosed prompt protocol, not native structured function calling. The caller executes tools; this console does not.'), el('p', {}, 'Chat Completions and Responses support an explicit text, structured-output, and function subset. Ordinary SSE streams incrementally after a 2,048-byte prefix hold, while structured-output and native_search turns buffer until terminal validation. Replay the complete linked history; opaque continuation is unsupported.'), el('p', {}, 'Token usage reports gateway heuristic estimates (estimated: true), never official Google billing counters. Native search (native_search: true) is a separate explicit opt-in, not OpenAI web_search. Unsupported options fail explicitly.'))), S.capabilitiesOpen, { class: 'panel section-fold' });
  return [clients, modelMappingsPanel(), fold('model-catalogue', 'Model IDs', catalogue, false, { class: 'panel section-fold' }), capabilities];
}
function playgroundPage() {
  const options = modelOptions();
  if (!options.some(([m]) => m === S.testModel)) S.testModel = options[0]?.[0] || '';
  const modelSelect = select('playground-model', options.length ? options : [['', 'No models reported']], S.testModel, value => { S.testModel = value; });
  modelSelect.disabled = !options.length || S.testBusy;
  const result = S.testResult;
  return [el('div', { class: 'test-layout' },
    panel('Request', null, body(el('form', { class: 'form-stack', id: 'playground-form', onSubmit: event => { event.preventDefault(); reviewPlayground(); } },
      el('label', {}, t('model'), modelSelect),
      el('label', {}, 'Message', el('textarea', { id: 'playground-prompt', rows: '7', value: S.prompt, disabled: S.testBusy, maxlength: '32000', placeholder: 'e.g. Reply with OK', onInput: event => { S.prompt = event.target.value; const b = $('playground-review'); if (b) b.disabled = S.testBusy || !S.prompt.trim() || !S.testModel; } })),
      el('p', { class: 'help' }, DEMO ? 'Synthetic demo only; no provider request.' : 'Uses the current routing policy and provider quota. Nothing is sent until you confirm.'),
      el('div', { class: 'actions' }, el('button', { type: 'submit', id: 'playground-review', class: 'primary', disabled: S.testBusy || !S.prompt.trim() || !S.testModel }, icon('playground'), S.testBusy ? 'Sending…' : 'Send request'), S.testBusy && btn('Cancel', () => S.testController?.abort(), { id: 'playground-cancel' })),
      fold('test-request-details', 'Request details', el('p', { class: 'help' }, 'Admin-session request · thinking_level: 2 · non-streaming · no tools. Tests the gateway, not an external client API key. Content stays in this page memory, not exports or browser storage.'))))),
    panel('Response', null, body(el('div', { class: 'form-stack', 'aria-busy': String(S.testBusy) },
      el('p', { id: 'playground-state', role: 'status', class: 'help' }, S.testBusy ? 'Waiting for a response…' : S.testError ? 'Request did not complete successfully.' : S.output ? 'Response received.' : 'No request sent yet.'),
      result && el('div', { id: 'playground-result', class: 'test-result' }, badge(S.testError ? 'Failed / canceled' : S.output ? 'Completed' : 'Pending', S.testError ? 'rose' : S.output ? 'teal' : ''), mono(result.model), finite(result.status) && mono(`HTTP ${result.status}`), finite(result.durationMs) && mono(duration(result.durationMs)), fold('test-response-details', 'Response details', definition([['Requested thinking level', '2'], ['Resolved thinking level', result.thinking ?? 'Not supplied'], ['Resolved native mode', result.mode ?? 'Not supplied'], [t('time'), date(result.at)]]))),
      S.testError && notice(S.testError, 'rose', { id: 'playground-error', role: 'alert' }),
      S.output && el('pre', { id: 'playground-output', tabindex: '0', 'aria-label': 'Test response' }, S.output),
      !S.testBusy && (S.output || S.testError) && el('div', { class: 'actions' }, S.output && btn([icon('copy'), 'Copy response'], () => copy(S.output), { id: 'copy-test-response' }), btn('Clear result', () => { S.output = ''; S.testError = ''; S.testResult = null; updateContent(); }, { id: 'clear-test-result' }), link('requests', 'Request history'))))))];
}
const editableSettings = ['timeoutMs', 'maxConcurrent', 'maxConcurrentPerSession', 'maxRequestImages', 'queueWaitMs', 'queueMaxPending', 'downgradeBackoffRetries', 'prefixCacheEnabled', 'continuation', 'allowRemoteImages', 'mcpEnabled', 'nativeYoutubeEnabled', 'defaultThinkingLevel', 'extendedThinkingEnabled', 'sessionTtlMs', 'maxSessions'];
const thinkingLevelOptions = [['auto', 'Auto (model default)'], ['off', 'Off (level 0)'], ['low', 'Low (level 1)'], ['medium', 'Medium (level 2)'], ['high', 'High (level 2)']];
function readableMilliseconds(value) {
  if (!Number.isInteger(value) || value < 0) return 'Enter whole milliseconds.';
  if (value === 0) return 'Off';
  return value % 60000 === 0 ? `${value / 60000} min` : `${value / 1000} s`;
}
function settingsPage() {
  const settings = S.settings || {}, draft = { ...Object.fromEntries(editableSettings.map(k => [k, settings[k]])), ...(S.draft || {}) };
  const names = {
    timeoutMs: 'Request timeout (ms)',
    maxConcurrent: 'Max concurrent requests',
    maxConcurrentPerSession: 'Max concurrent per session (0 = off)',
    maxRequestImages: 'Max images per request (0 = 256)',
    queueWaitMs: 'Queue timeout (ms, 0 = off)',
    queueMaxPending: 'Max queued requests (1–32)',
    downgradeBackoffRetries: 'Retries for temporary quota limits (0–2)',
    sessionTtlMs: 'Sticky routing TTL (ms)',
    maxSessions: 'Max routing sessions',
  };
  const changed = (key, value) => { const next = { ...(S.draft || {}) }; if (value === S.settings?.[key]) delete next[key]; else next[key] = value; S.draft = Object.keys(next).length ? next : null; S.settingsSaved = false; $('save-settings').disabled = S.settingsBusy || !settingsDirty(); $('discard-settings').disabled = S.settingsBusy || !S.draft; $('settings-feedback').hidden = true; if ($(`conversion-${key}`)) $(`conversion-${key}`).textContent = readableMilliseconds(value); $('draft-state').textContent = settingsDirty() ? 'Your draft stays here when you change pages.' : 'No unsaved changes.'; };
  const field = (key, { min = 1, max, help, validate } = {}) => {
    const input = el('input', {
      id: `setting-${key}`, name: key, type: 'number', min, max, step: 1, required: true,
      value: draft[key] ?? '', disabled: S.settingsBusy,
      onInput: () => {
        const value = input.value === '' ? '' : input.valueAsNumber;
        if (validate) input.setCustomValidity(validate(value));
        changed(key, value);
      },
    });
    if (validate) input.setCustomValidity(validate(draft[key]));
    return el('label', {}, names[key], input,
      key.endsWith('Ms') && el('span', { class: 'help setting-conversion', id: `conversion-${key}` }, readableMilliseconds(draft[key])),
      help && el('span', { class: 'help' }, help));
  };
  const thinkingSelect = select('setting-defaultThinkingLevel', thinkingLevelOptions, draft.defaultThinkingLevel ?? 'auto', value => changed('defaultThinkingLevel', value));
  thinkingSelect.disabled = S.settingsBusy; thinkingSelect.setAttribute('aria-describedby', 'default-thinking-help');
  const form = el('form', { id: 'settings-form', class: 'form-stack', onSubmit: event => { event.preventDefault(); saveSettings(); } },
    el('fieldset', {}, el('legend', {}, 'Request limits'), el('div', { class: 'form-grid' }, field('timeoutMs', { min: 1000, max: 600000 }), field('maxConcurrent', { max: 64 }), field('maxConcurrentPerSession', { min: '0', max: '64', help: 'Caps one client session and its subagents so other sessions keep a slot. Requests group by x-opencode-parent-session-id, x-opencode-session-id or x-session-id. Set 0 to turn the cap off.' }), field('maxRequestImages', { min: '0', max: '256', help: 'The default limit is 24 images. Requests above the limit return HTTP 413. Set 0 to allow up to 256.' }))),
    el('fieldset', {}, el('legend', {}, 'Queue and retries'), el('div', { class: 'form-grid' },
      field('queueWaitMs', { min: '0', max: '90000', validate: v => (v !== '' && Number.isInteger(v) && v !== 0 && (v < 100 || v > 90000)) ? 'Use 0 (disabled) or 100–90000 ms.' : '', help: 'Set 100–90,000 ms to wait for an available slot. At 0, excess requests return HTTP 429 immediately.' }),
      field('queueMaxPending', { min: '1', max: '32', help: 'The queue holds up to 16 requests by default.' }),
      field('downgradeBackoffRetries', { min: '0', max: '2', help: 'If no other account is available, retry temporary HTTP 429 or model downgrade rejections on the same account after a short backoff (default 1). Exhausted quotas never retry. Set 0 to disable retries.' }))),
    el('fieldset', {}, el('legend', {}, 'Sticky routing sessions (unavailable in current build)'), el('div', { class: 'form-grid' }, field('sessionTtlMs', { min: 1000, max: 86400000 }), field('maxSessions', { max: 4096 })), el('p', { class: 'help' }, 'The gateway saves these limits and keeps active session affinity in memory only (not persisted across restarts). Auto/Flash-Lite turns use temporary chats; explicit-tier and YouTube turns run non-temporary chats with best-effort cleanup.')),
    el('fieldset', {}, el('legend', {}, 'Remote image URLs'), el('label', { class: 'check-label' }, el('input', { id: 'setting-allowRemoteImages', name: 'allowRemoteImages', type: 'checkbox', role: 'switch', checked: draft.allowRemoteImages === true, disabled: S.settingsBusy, 'aria-describedby': 'remote-images-help', onChange: event => changed('allowRemoteImages', event.target.checked) }), 'Allow remote image URLs'), el('p', { class: 'help', id: 'remote-images-help' }, 'Off by default. When enabled, remote HTTPS image URLs are fetched with DNS SSRF validation and uploaded via OAuth Scotty.')),
    el('fieldset', {}, el('legend', {}, 'MCP endpoint (POST /mcp)'), el('label', { class: 'check-label' }, el('input', { id: 'setting-mcpEnabled', name: 'mcpEnabled', type: 'checkbox', role: 'switch', checked: draft.mcpEnabled !== false, disabled: S.settingsBusy, 'aria-describedby': 'mcp-enabled-help', onChange: event => changed('mcpEnabled', event.target.checked) }), 'Enable MCP Streamable HTTP endpoint'), el('p', { class: 'help', id: 'mcp-enabled-help' }, 'On by default. Exposes ask_gemini, gemini_search, gemini_generate_image, gemini_generate_music, gemini_generate_video, and gemini_quota at POST /mcp using the same Bearer API keys, Origin allowlist, and multi-account pool. Save to apply to new requests.')),
    el('fieldset', {}, el('legend', {}, 'Native YouTube analysis (native_youtube)'), el('label', { class: 'check-label' }, el('input', { id: 'setting-nativeYoutubeEnabled', name: 'nativeYoutubeEnabled', type: 'checkbox', role: 'switch', checked: draft.nativeYoutubeEnabled === true, disabled: S.settingsBusy, 'aria-describedby': 'native-youtube-help native-youtube-risk', onChange: event => changed('nativeYoutubeEnabled', event.target.checked) }), 'Enable Native YouTube video analysis'), el('p', { class: 'help', id: 'native-youtube-help' }, 'Enables native_youtube on /v1/* and gemini_youtube on POST /mcp for new requests. Non-temporary turns automatically run best-effort server-side DeleteConversation cleanup.'), notice('Google enables all native tools for each native_youtube turn. Limit access to trusted callers or use a dedicated Google account.', 'amber', { id: 'native-youtube-risk' })),
    el('fieldset', {}, el('legend', {}, 'Thinking'), el('label', {}, 'Default thinking level', thinkingSelect), el('p', { class: 'help', id: 'default-thinking-help' }, 'Applies only to requests without a thinking control: reasoning_effort, reasoning.effort, thinking_level, Anthropic thinking, Vertex thinkingConfig, an effort model suffix such as -low, or @think=<level>. Auto keeps the model default.'),
      el('label', { class: 'check-label' }, el('input', { id: 'setting-extendedThinkingEnabled', name: 'extendedThinkingEnabled', type: 'checkbox', role: 'switch', checked: draft.extendedThinkingEnabled !== false, disabled: S.settingsBusy, 'aria-describedby': 'extended-thinking-help', onChange: event => changed('extendedThinkingEnabled', event.target.checked) }), 'Enable extended thinking'), el('p', { class: 'help', id: 'extended-thinking-help' }, 'On by default. When off, every chat turn runs at thinking level 0 and returns no reasoning or thinking text, whatever the request asks for.')),
    el('fieldset', {}, el('legend', {}, 'Prefix cache (unavailable in current build)'), el('label', { class: 'check-label' }, el('input', { id: 'setting-prefixCacheEnabled', name: 'prefixCacheEnabled', type: 'checkbox', role: 'switch', checked: draft.prefixCacheEnabled === true, disabled: true, 'aria-describedby': 'prefix-cache-help', onChange: event => changed('prefixCacheEnabled', event.target.checked) }), 'Enable stateless prefix-cache continuation'), el('p', { class: 'help', id: 'prefix-cache-help' }, 'This build sends the full context with each turn.')),
    el('div', { class: 'capability-fact', id: 'setting-continuation' }, el('strong', {}, 'Opaque continuation: unsupported'), el('p', { class: 'help' }, 'Clients must replay the conversation history. The gateway does not summarize it.')),
    el('p', { class: 'help', id: 'draft-state', role: 'status' }, settingsDirty() ? 'Your draft stays here when you change pages.' : 'No unsaved changes.'),
    el('div', { class: 'actions' }, el('button', { type: 'submit', id: 'save-settings', class: 'primary', disabled: S.settingsBusy || !settingsDirty() }, S.settingsBusy ? 'Saving…' : 'Save changes'), btn('Discard draft', () => { S.draft = null; S.settingsError = ''; S.settingsSaved = false; updateContent(); }, { id: 'discard-settings', disabled: S.settingsBusy || !S.draft })),
    notice(S.settingsError || (S.settingsSaved ? t('saved') : ''), S.settingsError ? 'rose' : 'teal', { id: 'settings-feedback', role: S.settingsError ? 'alert' : 'status', hidden: !S.settingsError && !S.settingsSaved }));
  const diagnostics = panel('Sanitized diagnostics', 'Load a snapshot without prompts, raw logs or credentials.', body(el('div', { class: 'form-stack' },
    el('p', { class: 'help', id: 'diagnostics-snapshot' }, S.diagnosticsAt ? 'Read at: ' + date(S.diagnosticsAt) : 'Not loaded. No background diagnostic request.'),
    el('div', { class: 'actions' }, btn(S.diagnostics ? 'Refresh diagnostics' : 'Load diagnostics', loadDiagnostics, { id: 'load-diagnostics', disabled: Boolean(S.diagnosticsBusy) }), btn([icon('download'), 'Export diagnostics'], () => download('diagnostics', { demo: DEMO, snapshotAt: S.diagnosticsAt, diagnostics: S.diagnostics }), { id: 'export-diagnostics', disabled: !S.diagnostics })),
    S.diagnostics && fold('diagnostics-details', 'Sanitized diagnostic JSON', el('pre', { id: 'diagnostics-output', tabindex: '0' }, JSON.stringify(S.diagnostics, null, 2)), S.diagnosticsOpen), S.diagnosticsError && notice(S.diagnosticsError, 'rose', { role: 'alert' }))));
  return [panel('Resource limits', 'Changes apply only when saved.', body(form)), fold('advanced', 'Advanced', el('div', { class: 'stack' }, btn('Reload saved admin data', () => refresh(), { id: 'refresh' }), el('p', { class: 'help' }, 'Reloads local records only; use Refresh all on Accounts to read Google usage.'), panel('Runtime facts', null, body(definition([['Version', S.overview.version], ['Transport', mono(S.overview.mode)], ['Tool protocol', mono(S.overview.toolProtocol)], ['MCP endpoint', settings.mcpEnabled === false ? 'Disabled' : mono(gatewayMcpUrl())], ['Native YouTube', settings.nativeYoutubeEnabled === true ? 'Enabled' : 'Disabled'], ['Thinking', settings.extendedThinkingEnabled === false ? 'Disabled (level 0)' : mono(`default ${settings.defaultThinkingLevel ?? 'auto'}`)], ['Prefix cache', settings.prefixCacheEnabled === true ? 'Enabled' : 'Disabled'], ['Burst queueing', settings.queueWaitMs > 0 ? mono(`${settings.queueWaitMs} ms · max ${settings.queueMaxPending ?? 16}`) : 'Disabled'], ['Downgrade backoff', settings.downgradeBackoffRetries > 0 ? mono(`${settings.downgradeBackoffRetries}x`) : 'Disabled'], ['Bind host', mono(settings.host)], ['Port', mono(settings.port)], ['Maximum body size', finite(settings.maxBodyBytes) ? `${num(settings.maxBodyBytes)} bytes` : 'Not supplied']]))), diagnostics), false, { class: 'panel advanced-area' })];
}
function settingsDirty() { return Boolean(S.draft && Object.keys(S.draft).some(key => editableSettings.includes(key) && S.draft[key] !== S.settings?.[key])); }
async function saveSettings() {
  if (S.settingsBusy || !settingsDirty() || !$('settings-form').reportValidity()) return;
  S.settingsBusy = true; S.settingsError = ''; S.settingsSaved = false; const epoch = S.epoch;
  const payload = Object.fromEntries(Object.keys(S.draft).filter(key => editableSettings.includes(key) && S.draft[key] !== S.settings?.[key]).map(key => [key, S.draft[key]])); updateContent();
  try { const updated = await api('/settings', { method: 'PATCH', data: payload }); if (epoch !== S.epoch) return; S.settings = updated && typeof updated === 'object' ? { ...S.settings, ...updated } : { ...S.settings, ...payload }; S.overview.settings = S.settings; S.draft = null; S.settingsSaved = true; toast(t('saved')); }
  catch (error) { if (epoch === S.epoch) S.settingsError = safeError(error); }
  finally { S.settingsBusy = false; if (epoch === S.epoch && S.authenticated) updateContent(); }
}
function sanitizeDiagnostics(value, depth = 0) {
  if (depth > 8) return '[omitted]';
  if (Array.isArray(value)) return value.slice(0, 100).map(v => sanitizeDiagnostics(v, depth + 1));
  if (value && typeof value === 'object') return Object.fromEntries(Object.entries(value).filter(([key]) => !/secret|token|password|email|authorization|cookie|csrf|prompt|message|content|reply|responsebody|raw|log|credential|url|link|code_verifier|handle/i.test(key)).map(([key, v]) => [key, sanitizeDiagnostics(v, depth + 1)]));
  if (typeof value === 'string') return /https?:|@|Bearer\s|sk-|gsk_|AIza/i.test(value) ? '[redacted]' : value.slice(0, 500);
  return value;
}
async function loadDiagnostics() {
  if (S.diagnosticsBusy) return; S.diagnosticsBusy = true; S.diagnosticsError = ''; const epoch = S.epoch; updateContent();
  try { const result = await api('/diagnostics'); if (epoch !== S.epoch) return; S.diagnostics = sanitizeDiagnostics(result); S.diagnosticsAt = new Date().toISOString(); S.diagnosticsOpen = true; S.folds['diagnostics-details'] = true; }
  catch (error) { if (epoch === S.epoch) S.diagnosticsError = safeError(error); }
  finally { S.diagnosticsBusy = false; if (epoch === S.epoch && S.authenticated) updateContent(); }
}

const D = { generation: 0, busy: false, returnFocus: null, cleanup: null };
function closeDialog() {
  const dialog = $('action-dialog'); const focus = D.returnFocus;
  D.generation++; D.busy = false; D.cleanup?.(); D.cleanup = null;
  if (dialog.open) dialog.close(); dialog.replaceChildren();
  if (focus && focus !== document.body && focus.isConnected && !focus.disabled && focus.getClientRects?.().length) focus.focus({ preventScroll: true }); else if (D.returnSelector && [...document.querySelectorAll(D.returnSelector.selector)].some(node => node.getClientRects().length)) restoreFocus(D.returnSelector); else (S.selectedAccountId && !$('account-drawer')?.hidden ? $('account-drawer') : $('main'))?.focus({ preventScroll: true });
}
$('action-dialog').addEventListener('cancel', event => { event.preventDefault(); if (!D.busy) closeDialog(); });
let dialogBackdropDown = false;
$('action-dialog').addEventListener('pointerdown', event => { dialogBackdropDown = event.target === $('action-dialog'); });
$('action-dialog').addEventListener('click', event => {
  if (dialogBackdropDown && event.target === $('action-dialog') && !D.busy) closeDialog();
  dialogBackdropDown = false;
});
function openDialog(title, description, content, onSubmit, submitText = t('confirm'), danger = false) {
  const dialog = $('action-dialog');
  if (!dialog.open) { D.returnFocus = document.activeElement; D.returnSelector = captureFocus(); }
  D.cleanup?.(); D.cleanup = null; D.busy = false; const generation = ++D.generation;
  const error = notice('', 'rose', { id: 'dialog-error', role: 'alert', hidden: true });
  const closeTop = btn(icon('close'), closeDialog, { id: 'dialog-close', class: 'quiet dialog-close', 'aria-label': t('close'), title: t('close') });
  const cancel = btn(onSubmit ? t('cancel') : t('close'), closeDialog, { id: 'dialog-cancel', autofocus: true });
  const submit = el('button', { type: 'submit', id: 'dialog-confirm', class: danger ? 'danger' : 'primary' }, submitText);
  const bodyNode = el('div', { class: 'dialog-body' },
    el('p', { id: 'dialog-description', hidden: !description }, description || ''),
    content,
    error);
  const form = el('form', { id: 'dialog-form', onSubmit: async event => {
    event.preventDefault(); if (!onSubmit || D.busy || generation !== D.generation) return;
    D.busy = true; error.hidden = true; closeTop.disabled = true; cancel.disabled = true; submit.disabled = true; submit.textContent = t('loading');
    const epoch = S.epoch;
    try { const result = await onSubmit(); if (generation === D.generation && epoch === S.epoch && result !== false) closeDialog(); }
    catch (err) { if (generation === D.generation && epoch === S.epoch && S.authenticated) { error.textContent = safeError(err); error.hidden = false; error.setAttribute('tabindex', '-1'); error.focus(); } }
    finally { if (generation === D.generation) { D.busy = false; closeTop.disabled = false; cancel.disabled = false; submit.disabled = false; submit.textContent = submitText; } }
  } },
    el('div', { class: 'dialog-header' }, el('h2', { id: 'dialog-title' }, title), closeTop),
    bodyNode,
    el('div', { class: 'dialog-actions' }, cancel, onSubmit && submit));
  dialog.replaceChildren(form); if (!dialog.open) dialog.showModal(); cancel.focus();
  return form;
}
function confirmDialog(title, description, context, action, submitText = t('confirm'), danger = false) {
  return openDialog(title, description, el('div', { class: 'dialog-context' }, context), action, submitText, danger);
}
function labelDialog(title, description, value, submitText, action) {
  const input = el('input', { id: 'dialog-label', name: 'label', required: true, maxlength: '120', value, autocomplete: 'off' });
  openDialog(title, description, el('label', {}, t('label'), input), async () => { const label = input.value.trim(); if (!label) { input.setCustomValidity('Enter a label.'); input.reportValidity(); return false; } return action(label); }, submitText);
  input.addEventListener('input', () => input.setCustomValidity('')); input.focus();
}
async function mutationDone(message = t('saved')) { closeDialog(); toast(DEMO ? `${t('demo')} · ${message}` : message); await refresh(); }
function toggleAccount(a) {
  if (S.actionBusy) return;
  S.actionBusy = true;
  return Promise.resolve().then(async () => {
    await api(`/accounts/${encodeURIComponent(a.id)}`, { method: 'PATCH', data: { enabled: !a.enabled } });
    await mutationDone();
  }).catch(error => toast(safeError(error))).finally(() => { S.actionBusy = false; });
}
function renameAccount(a) { labelDialog('Rename account', 'The verified email is used automatically. You can set a local display name instead; do not enter secrets.', a.label || '', 'Save label', async label => { await api(`/accounts/${encodeURIComponent(a.id)}`, { method: 'PATCH', data: { label } }); await mutationDone(); }); }
function removeAccount(a) {
  confirmDialog('Remove local account secrets?', 'This permanently removes this account from the local gateway. It does NOT revoke access at Google. To revoke provider access, manage your Google account personally. This cannot be undone here.', `${accountDisplayName(a)} · ${a.id}`, async () => { await api(`/accounts/${encodeURIComponent(a.id)}`, { method: 'DELETE' }); await mutationDone('Local account removed.'); }, 'Remove local account', true);
}
function signInControls() {
  const pending = Boolean(OAuth.attempt);
  return el('div', { class: 'sign-in-controls' },
    btn([icon('plus'), 'Add account'], openConnectAccount, { id: 'add-account', class: 'primary', disabled: pending }));
}
function openConnectAccount() {
  const content = el('div', { class: 'form-stack' },
    el('div', { class: 'connect-account-intro' }, el('span', { class: 'connect-account-icon', 'aria-hidden': true }, icon('accounts')), el('div', {}, el('h3', {}, 'Connect your Google account'), el('p', {}, 'Your account stays with Google. Gemini-mcp uses your authorization to route requests.'))),
    el('div', { class: 'connect-consent-group' },
      el('label', { class: 'check-label' }, el('span', {}, 'Accept Gemini terms during sign-in'), el('input', { id: 'login-accept-terms', type: 'checkbox', role: 'switch', checked: S.loginAcceptTerms, 'aria-describedby': 'login-terms-description', onChange: event => { S.loginAcceptTerms = event.target.checked; } })),
      el('p', { id: 'login-terms-description', class: 'help' }, 'Optional. Leave this off to sign in only. You can review and accept terms later in the official Gemini app.')),
    DEMO && notice('Preview only. Google sign-in is simulated here.', '', { class: 'notice preview-note' }),
    btn([icon('lock'), 'Continue with Google'], addAccount, { id: 'begin-google-sign-in', class: 'primary connect-account-submit' }));
  openDialog('Add an account', 'Connect an account to your workspace.', content, null);
}
function accountReconnectView(a) {
  if (!accountNeedsSignIn(a)) return null;
  return el('div', { class: 'account-reconnect', 'data-account-reconnect': a.id },
    el('span', { class: 'account-reconnect-copy' },
      badge('Sign-in needed', 'amber'),
      el('span', {}, 'Google authorization expired or was revoked. Reconnect this account to resume routing.')),
    btn('Sign in again', addAccount, { class: 'compact reconnect-btn', 'data-action': 'reconnect-account', 'data-id': a.id, disabled: Boolean(OAuth.attempt), 'aria-label': `${'Sign in again'} ${accountDisplayName(a)}` }));
}
function termsShortReason(a) {
  const msg = a.terms?.evidence?.upstreamMessage;
  if (typeof msg === 'string' && msg.trim()) return msg.trim().slice(0, 180);
  const code = a.terms?.errorCode;
  if (typeof code === 'string' && /^[A-Z0-9_]{1,64}$/.test(code)) return `Last error: ${code}`;
  return '';
}
function termsActionBanner(accounts = []) {
  const blocked = (accounts || []).filter(accountTermsRequired);
  if (!blocked.length) return null;
  const single = blocked.length === 1 ? blocked[0] : null;
  const title = single
    ? `Accept Gemini terms for ${accountDisplayName(single)}`
    : `Accept Gemini terms for ${num(blocked.length)} accounts`;
  const detail = single
    ? (termsShortReason(single) || 'Google rejected requests for this account until Gemini main-service terms are accepted.')
    : 'Google requires Gemini main-service Terms acceptance before routing resumes for these accounts.';
  return el('section', { class: 'panel terms-page-banner', id: 'terms-action-banner', role: 'alert', 'aria-labelledby': 'terms-banner-title' },
    el('div', { class: 'terms-banner-copy' },
      el('span', { class: 'terms-banner-icon', 'aria-hidden': true }, icon('warning')),
      el('div', { class: 'terms-banner-text' },
        el('div', { class: 'terms-banner-head' },
          badge('Action required', 'rose', true),
          el('h2', { id: 'terms-banner-title' }, title)),
        el('p', {}, detail))),
    el('div', { class: 'terms-banner-actions' },
      single
        ? [
          btn([icon('shield'), 'Accept terms'], () => acceptAccountTerms(single), {
            id: 'banner-accept-terms',
            class: 'primary terms-accept-btn',
            'data-action': 'accept-terms-banner',
            'data-id': single.id,
            'aria-label': `Accept terms for ${accountDisplayName(single)}`,
          }),
          el('a', { class: 'button compact', href: 'https://gemini.google.com/', target: '_blank', rel: 'noopener noreferrer', referrerpolicy: 'no-referrer' }, 'Open Gemini'),
          btn('Details', () => (S.route === 'accounts' ? openAccountDrawer(single.id) : goto('accounts', { account: single.id })), { class: 'compact quiet', 'data-action': 'banner-open-drawer', 'data-id': single.id }),
        ]
        : [
          ...blocked.slice(0, 3).map(acc => btn([icon('shield'), `Accept terms · ${accountDisplayName(acc)}`], () => acceptAccountTerms(acc), {
            class: 'primary compact terms-accept-btn',
            'data-action': 'accept-terms-banner',
            'data-id': acc.id,
            'aria-label': `Accept terms for ${accountDisplayName(acc)}`,
          })),
          btn('Show needing terms', () => {
            S.accountQuery = ''; S.accountQuickFilter = ''; S.accountCategory = ''; S.accountAttention = false; S.accountStatus = 'terms_required';
            if (S.route === 'accounts') updateContent(); else goto('accounts');
          }, { class: 'compact', id: 'banner-filter-terms' }),
        ]));
}
function accountCardTermsView(a) {
  if (!a?.enabled || accountNeedsSignIn(a) || a.terms?.status === 'accepted') return null;
  const isError = accountTermsRequired(a);
  const isLegacyVerified = !isError && accountHasVerifiedModel(a);
  const tone = isError ? 'error' : isLegacyVerified ? 'subtle' : 'unconfirmed';
  const badgeText = isError ? 'Terms required' : isLegacyVerified ? 'Terms not recorded locally' : 'Terms not confirmed';
  const badgeTone = isError ? 'rose' : isLegacyVerified ? '' : 'amber';
  const copy = isError
    ? 'Google requires Gemini Terms acceptance before this account can serve requests.'
    : isLegacyVerified
      ? 'Confirm once here to record acceptance locally.'
      : 'Accept Gemini terms here before first use, or confirm in the official Gemini App.';
  const reason = isError ? termsShortReason(a) : '';
  return el('div', {
    class: `account-terms-strip is-${tone}`,
    'data-account-terms-strip': a.id,
    'data-terms-tone': tone,
  },
    el('div', { class: 'account-terms-strip-copy' },
      el('div', { class: 'account-terms-strip-head' },
        isError && el('span', { class: 'terms-strip-icon', 'aria-hidden': true }, icon('warning')),
        badge(badgeText, badgeTone, isError),
        el('span', { class: 'account-terms-strip-msg' }, copy)),
      reason && el('small', { class: 'account-terms-strip-reason' }, reason)),
    el('div', { class: 'account-terms-strip-actions' },
      btn([icon('shield'), 'Accept terms'], () => acceptAccountTerms(a), {
        class: `compact ${isLegacyVerified ? '' : 'primary '}terms-accept-btn`.trim(),
        'data-action': 'accept-terms',
        'data-id': a.id,
        'aria-label': `Accept terms for ${accountDisplayName(a)}`,
      }),
      el('a', {
        class: 'terms-app-link',
        'data-action': 'open-terms-app',
        'data-id': a.id,
        href: 'https://gemini.google.com/',
        target: '_blank',
        rel: 'noopener noreferrer',
        referrerpolicy: 'no-referrer',
      }, 'Open Gemini')));
}
function accountTermsView(a) {
  const status = a.terms?.status, accepted = status === 'accepted';
  const localOnly = accepted && a.terms?.source === 'operator_confirmed';
  const verifiedByRequest = accepted && a.terms?.source === 'upstream_verified';
  const statusLabel = accepted
    ? (localOnly ? 'Confirmed locally' : verifiedByRequest ? 'Verified by request' : 'Acceptance recorded')
    : status === 'error' ? 'Acceptance required' : 'Not confirmed';
  const explanation = accepted ? (localOnly ? 'Confirmed locally in Gemini-mcp state; Google App terms status is not queried remotely.' : verifiedByRequest ? 'Verified automatically after a successful Gemini request.' : 'Acceptance recorded here; later changes in the official App are not checked.') : 'No acceptance confirmed here. Accept below or open the official Gemini App, then return and Test.';
  return el('div', { class: 'account-terms', 'data-account-terms': a.id },
    el('span', { class: 'account-terms-status', title: explanation }, 'Gemini terms', badge(statusLabel, accepted ? 'teal' : status === 'error' ? 'rose' : 'amber', status === 'error', { 'data-terms-status': status || 'unknown' })),
    !accepted && btn([icon('shield'), 'Accept terms'], () => acceptAccountTerms(a), { class: 'compact primary terms-accept-btn', 'data-action': 'accept-terms', 'data-id': a.id, disabled: a.authenticationStatus !== 'signed_in', 'aria-label': `Accept terms for ${accountDisplayName(a)}`, title: a.authenticationStatus !== 'signed_in' ? 'Sign in first.' : explanation }),
    !accepted && el('a', { class: 'terms-app-link', 'data-action': 'open-terms-app', 'data-id': a.id, href: 'https://gemini.google.com/', target: '_blank', rel: 'noopener noreferrer', referrerpolicy: 'no-referrer', title: explanation }, 'Open Gemini'),
    status === 'error' && el('small', { class: 'terms-error', role: 'status' }, 'Not recorded as accepted. Retry explicitly, or accept in the official App.'));
}
function acceptAccountTerms(a) {
  const evidenceSlot = el('div', { class: 'form-stack', id: 'terms-dialog-evidence', hidden: !(a.terms?.status === 'error' && a.terms?.evidence) },
    a.terms?.status === 'error' && termsEvidenceView(a.terms.evidence));
  openDialog('Accept Gemini terms for this account?', 'Confirm only if you agree to the Gemini main-service terms. This submits official Terms acceptance directly via Google native RPCs (no model request is sent).',
    el('div', { class: 'form-stack' },
      el('strong', {}, accountDisplayName(a)),
      evidenceSlot,
      el('a', { href: 'https://gemini.google.com/', target: '_blank', rel: 'noopener noreferrer', referrerpolicy: 'no-referrer' }, 'Open official Gemini App'),
      DEMO && notice('Synthetic demo only. No Google request.', 'amber')),
    async () => {
      const epoch = S.epoch;
      try {
        await api(`/accounts/${encodeURIComponent(a.id)}/terms/accept`, { method: 'POST', data: { confirmed: true } });
      } catch (error) {
        const evNode = error?.termsEvidence ? termsEvidenceView(error.termsEvidence) : null;
        evidenceSlot.replaceChildren(...(evNode ? [evNode] : []));
        evidenceSlot.hidden = !evNode;
        if (epoch === S.epoch && S.authenticated) await refresh();
        throw error;
      }
      if (epoch !== S.epoch) return false;
      await mutationDone('Gemini terms accepted. No model request sent.');
    }, 'I agree · accept terms');
}
// OAuth is user-initiated only. Never read a popup's Google page, URL or credentials.
const OAuth = { attempt: null, pendingDelete: null };
const OAUTH_MAX_WAIT_MS = 10 * 60 * 1000;
const OAUTH_POLL_MS = 1000;
function closeOAuthPopup(attempt) { try { if (attempt.popup && !attempt.popup.closed) attempt.popup.close(); } catch { /* Only our retained popup reference is touched. */ } }
function deleteOAuthFlow(attempt) {
  if (!attempt.flowId || attempt.deleted || !S.authenticated || attempt.epoch !== S.epoch) return Promise.resolve();
  attempt.deleted = true;
  const controller = new AbortController(); const timeout = setTimeout(() => controller.abort(), 10000);
  const req = api(`/accounts/login/${encodeURIComponent(attempt.flowId)}`, { method: 'DELETE', signal: controller.signal })
    .catch(error => { if (S.authenticated && attempt.epoch === S.epoch) toast('Could not confirm sign-in cancellation on the server. The flow will expire. ' + safeError(error)); })
    .finally(() => { clearTimeout(timeout); if (OAuth.pendingDelete === req) OAuth.pendingDelete = null; });
  OAuth.pendingDelete = req;
  return req;
}
window.addEventListener('pagehide', () => {
  const attempt = OAuth.attempt;
  if (DEMO || !attempt?.flowId || attempt.deleted || !S.authenticated || !S.csrf) return;
  attempt.deleted = true;
  try {
    void fetch(`/admin/api/accounts/login/${encodeURIComponent(attempt.flowId)}`, {
      method: 'DELETE',
      headers: { 'X-CSRF-Token': S.csrf },
      credentials: 'same-origin',
      keepalive: true,
    });
  } catch { /* Best-effort teardown when the Admin UI tab reloads or closes. */ }
});
function setOAuthControlsDisabled(disabled) {
  const button = $('add-account'); if (button) button.disabled = disabled;
  const consent = $('login-accept-terms'); if (consent) consent.disabled = disabled;
  document.querySelectorAll('[data-action="reconnect-account"]').forEach(node => { node.disabled = disabled; });
}
function stopOAuth(attempt, cancelRemote = true, closeTab = true) {
  if (!attempt.stopped) {
    attempt.stopped = true; clearTimeout(attempt.pollTimer); clearTimeout(attempt.deadlineTimer);
    attempt.pollController?.abort(); if (closeTab) closeOAuthPopup(attempt); attempt.fallback?.removeAttribute('href');
    attempt.callbackController?.abort(); disableOAuthCallbackControls(attempt, true);
    if (OAuth.attempt === attempt) OAuth.attempt = null;
    S.loginAcceptTerms = false; const consent = $('login-accept-terms'); if (consent) consent.checked = false;
    setOAuthControlsDisabled(false);
  }
  if (cancelRemote) void deleteOAuthFlow(attempt);
}
function termsEvidenceView(value) {
  if (!value || !['version', 'accept'].includes(value.operation)) return null;
  const http = Number.isSafeInteger(value.upstreamHttpStatus) ? value.upstreamHttpStatus : '—', grpc = Number.isSafeInteger(value.grpcStatus) ? value.grpcStatus : '—';
  const rst = Number.isSafeInteger(value.rstCode) ? ` · RST ${value.rstCode}` : '';
  return el('div', { class: 'form-stack', 'data-tos-evidence': '' }, el('strong', {}, value.operation === 'version' ? 'Failed step: read terms version' : 'Failed step: accept terms'), mono(`Google HTTP ${http} · gRPC ${grpc}${rst}`), typeof value.upstreamMessage === 'string' && value.upstreamMessage && el('pre', { tabindex: '0', 'data-tos-message': '' }, value.upstreamMessage.slice(0, 2048)));
}
function oauthFailure(attempt, code, detail = '', evidence = null) {
  if (attempt.stopped || attempt.epoch !== S.epoch || !S.authenticated) return;
  const isTerms = typeof code === 'string' && code.startsWith('TOS_');
  const isPendingConflict = code === 'LOGIN_ALREADY_PENDING';
  stopOAuth(attempt, true, !isTerms);
  if (code === 'OAUTH_PROFILE_REQUIRED') {
    openDialog('Configure Google sign-in on the gateway', 'Sign-in stopped before the gateway contacted Google.',
      el('div', { class: 'form-stack' },
        notice(detail || safeError({ code }), 'amber', { id: 'oauth-error', role: 'alert' }),
        el('p', {}, 'Set ', mono('GATEWAY_OAUTH_CLIENT_ID'), ' and ', mono('GATEWAY_OAUTH_CLIENT_SECRET'), ' in the gateway environment. For WSL, configure them inside the Linux distribution that runs the gateway.'),
        el('p', {}, 'Restart the gateway, reload this page and sign in again. Keep the client secret private.')), null);
    return;
  }
  const title = isTerms ? 'Google signed in · Gemini terms incomplete' : isPendingConflict ? 'Google sign-in already pending' : 'Google sign-in unsuccessful';
  const description = isTerms ? 'Google sign-in succeeded, but Gemini terms did not complete. The signed-in account is retained; the error below is not treated as acceptance.' : isPendingConflict ? 'Another Google sign-in is already waiting on the gateway (for example from an earlier tab, page refresh, or CLI login). Finish it there, or cancel it and start a fresh sign-in here.' : code === 'OAUTH_ACCOUNT_MISMATCH' ? 'The Google account you signed into did not match the selected account. No changes were saved.' : code === 'OAUTH_EXPIRED' ? 'Google sign-in expired before completion. Start again when you are ready.' : code === 'OAUTH_CANCELLED' ? 'Google sign-in was cancelled.' : 'Google sign-in did not complete.';
  const retryAttrs = {
    class: 'primary',
    'data-accept-terms': attempt.acceptTerms ? '1' : '0',
    ...(attempt.targetAccountId ? { 'data-target-account-id': attempt.targetAccountId } : {}),
  };
  const actionButton = isTerms
    ? btn('Return to accounts to accept terms or use the official App', () => { closeDialog(); goto('accounts'); }, { id: 'oauth-terms-accounts' })
    : isPendingConflict
      ? btn('Cancel previous & start fresh', addAccount, { id: 'oauth-retry-replace', 'data-replace': '1', ...retryAttrs })
      : btn('Try Google sign-in again', addAccount, { id: 'oauth-retry', ...retryAttrs });
  openDialog(title, description, el('div', { class: 'form-stack' }, notice(isTerms ? 'Gemini terms step failed; Google sign-in is retained. ' + `(${code})` : detail || safeError({ code }), 'rose', { id: 'oauth-error', role: 'alert' }), termsEvidenceView(evidence), actionButton), null);
}
function setOAuthCallbackFeedback(attempt, message = '', tone = 'rose') {
  if (!attempt.callbackFeedback) return;
  attempt.callbackFeedback.replaceChildren();
  if (!message) { attempt.callbackFeedback.hidden = true; return; }
  attempt.callbackFeedback.hidden = false;
  attempt.callbackFeedback.append(notice(message, tone, { role: tone === 'rose' ? 'alert' : 'status' }));
}
function disableOAuthCallbackControls(attempt, clearInput = false) {
  if (attempt.callbackInput) {
    if (clearInput) attempt.callbackInput.value = '';
    attempt.callbackInput.disabled = true;
  }
  if (attempt.callbackSubmit) attempt.callbackSubmit.disabled = true;
}
async function submitOAuthCallback(attempt) {
  if (attempt.stopped || attempt.epoch !== S.epoch || !S.authenticated || !attempt.flowId || attempt.callbackBusy) return;
  const raw = attempt.callbackInput?.value?.trim() || '';
  if (!raw || raw.length > 4096) {
    setOAuthCallbackFeedback(attempt, safeError({ code: 'INVALID_CALLBACK_URL' }), 'rose');
    attempt.callbackInput?.focus();
    return;
  }
  attempt.callbackBusy = true;
  disableOAuthCallbackControls(attempt, false);
  setOAuthCallbackFeedback(attempt, 'Submitting callback URL…', 'violet');
  const controller = new AbortController();
  attempt.callbackController = controller;
  const timeout = setTimeout(() => controller.abort(), 15000);
  try {
    await api(`/accounts/login/${encodeURIComponent(attempt.flowId)}/callback`, { method: 'POST', data: { callbackUrl: raw }, signal: controller.signal });
    if (attempt.stopped || attempt.epoch !== S.epoch) return;
    disableOAuthCallbackControls(attempt, true);
    setOAuthCallbackFeedback(attempt, 'Callback submitted. Verifying Google account…', 'teal');
    clearTimeout(attempt.pollTimer);
    if (!attempt.pollController) void pollOAuth(attempt);
  } catch (error) {
    if (attempt.stopped || attempt.epoch !== S.epoch) return;
    const code = error?.name === 'AbortError' ? 'OAUTH_CALLBACK_TIMEOUT' : (error?.code || 'REQUEST_FAILED');
    if (code === 'INVALID_CALLBACK_URL' || code === 'INVALID_LOGIN_STATE' || code === 'INVALID_OAUTH_STATE' || code === 'REQUEST_TOO_LARGE') {
      if (attempt.callbackInput) attempt.callbackInput.disabled = false;
      if (attempt.callbackSubmit) attempt.callbackSubmit.disabled = false;
      setOAuthCallbackFeedback(attempt, safeError(error), 'rose');
      attempt.callbackInput?.focus();
      return;
    }
    if (code === 'LOGIN_ALREADY_USED' || code === 'OAUTH_FLOW_NOT_PENDING' || code === 'OAUTH_CALLBACK_TIMEOUT' || code === 'NETWORK_ERROR') {
      const keepEditable = code === 'OAUTH_CALLBACK_TIMEOUT' || code === 'NETWORK_ERROR';
      if (keepEditable) {
        if (attempt.callbackInput) attempt.callbackInput.disabled = false;
        if (attempt.callbackSubmit) attempt.callbackSubmit.disabled = false;
      } else {
        disableOAuthCallbackControls(attempt, true);
      }
      const message = code === 'OAUTH_CALLBACK_TIMEOUT'
        ? 'Callback submission timed out. Waiting for status check; you may retry if sign-in is still pending.'
        : safeError({ code, status: error?.status });
      setOAuthCallbackFeedback(attempt, message, 'amber');
      if (!keepEditable) {
        clearTimeout(attempt.pollTimer);
        if (!attempt.pollController) void pollOAuth(attempt);
      }
      return;
    }
    disableOAuthCallbackControls(attempt, true);
    setOAuthCallbackFeedback(attempt, safeError({ code, status: error?.status }), 'rose');
    clearTimeout(attempt.pollTimer);
    if (!attempt.pollController) void pollOAuth(attempt);
  } finally {
    clearTimeout(timeout);
    if (attempt.callbackController === controller) attempt.callbackController = null;
    attempt.callbackBusy = false;
  }
}
function oauthWaiting(attempt) {
  const state = el('p', { id: 'oauth-state', role: 'status', 'aria-live': 'polite', class: 'help' }, 'Preparing Google sign-in…');
  const callbackInput = el('input', {
    id: 'oauth-callback-url',
    type: 'text',
    autocomplete: 'off',
    spellcheck: 'false',
    disabled: true,
    placeholder: 'http://localhost:18765/?state=...&code=...',
    'aria-label': 'OAuth callback URL',
    onkeydown: event => { if (event.key === 'Enter') { event.preventDefault(); void submitOAuthCallback(attempt); } },
  });
  const callbackSubmit = btn('Submit callback', () => { void submitOAuthCallback(attempt); }, { id: 'oauth-callback-submit', type: 'button', disabled: true });
  const callbackFeedback = el('div', { id: 'oauth-callback-feedback', hidden: true });
  const manualCallback = el('details', { id: 'oauth-manual-callback', class: 'oauth-manual-callback' },
    el('summary', {}, 'Remote browser? Paste callback URL manually'),
    el('div', { class: 'form-stack oauth-manual-body' },
      el('p', { class: 'help' }, 'If you opened Admin UI from another device, finish Google sign-in until the browser cannot reach localhost, then copy the full address bar URL (or ?state=...&code=...) and paste it here.'),
      el('div', { class: 'oauth-callback-row' }, callbackInput, callbackSubmit),
      callbackFeedback));
  const details = el('div', { id: 'oauth-waiting', class: 'form-stack' }, state, manualCallback);
  const targetLabel = attempt.targetAccountId ? accountName(attempt.targetAccountId) : '';
  const waitDesc = targetLabel
    ? `Complete Google sign-in with ${targetLabel} in the new tab to reconnect this account. Signing in with a different Google account will be rejected without changing any account.`
    : attempt.acceptTerms
      ? 'Complete Google sign-in and MFA in the new tab. You chose to accept Gemini main-service terms afterwards. No model request is sent.'
      : 'Complete Google sign-in and MFA in the new tab. Sign-in only: Gemini terms will not be accepted for you. Accept them from the account card or official Gemini App before use.';
  openDialog(targetLabel ? 'Waiting to reconnect account' : 'Waiting for Google sign-in', waitDesc, details, null);
  $('dialog-cancel').textContent = 'Cancel sign-in';
  D.cleanup = () => stopOAuth(attempt);
  attempt.state = state; attempt.details = details; attempt.callbackInput = callbackInput; attempt.callbackSubmit = callbackSubmit; attempt.callbackFeedback = callbackFeedback;
}
async function pollOAuth(attempt) {
  if (attempt.stopped || attempt.epoch !== S.epoch) return;
  if (Date.now() >= attempt.deadline || attempt.polls++ >= 600) { oauthFailure(attempt, 'OAUTH_EXPIRED'); return; }
  const controller = new AbortController(); attempt.pollController = controller;
  const timeout = setTimeout(() => controller.abort(), 10000);
  try {
    const result = await api(`/accounts/login/${encodeURIComponent(attempt.flowId)}`, { signal: controller.signal });
    if (attempt.stopped || attempt.epoch !== S.epoch) return;
    if (result.status === 'completed') {
      stopOAuth(attempt, false); D.cleanup = null; closeDialog();
      S.accountQuery = ''; S.accountStatus = ''; S.accountAttention = false; S.accountCategory = ''; S.accountQuickFilter = '';
      const accepted = attempt.acceptTerms && result.termsStatus === 'accepted';
      S.accountNotice = accepted ? 'Google sign-in and Gemini terms completed. Use Test to check a model.' : 'Google sign-in completed. No terms acceptance was requested. Check the account terms status before use.';
      toast(accepted ? 'Sign-in and Gemini terms completed.' : 'Google sign-in completed.'); await refresh(); if (S.route !== 'accounts') goto('accounts'); return;
    }
    if (result.status === 'failed') { if (result.errorCode?.startsWith('TOS_')) await refresh(); oauthFailure(attempt, result.errorCode || 'OAUTH_FAILED', '', result.termsEvidence); return; }
    if (result.status === 'declined') { oauthFailure(attempt, 'LOGIN_DECLINED'); return; }
    if (result.status === 'expired') { oauthFailure(attempt, 'OAUTH_EXPIRED'); return; }
    if (result.status === 'cancelled') { oauthFailure(attempt, 'OAUTH_CANCELLED'); return; }
    if (result.status !== 'pending') throw { code: 'INVALID_RESPONSE' };
    if (result.expiresAt) {
      const expires = new Date(result.expiresAt).getTime();
      if (!Number.isFinite(expires)) throw { code: 'INVALID_RESPONSE' };
      attempt.deadline = Math.min(attempt.deadline, expires);
    }
    if (Date.now() >= attempt.deadline) { oauthFailure(attempt, 'OAUTH_EXPIRED'); return; }
    if (result.phase === 'terms') disableOAuthCallbackControls(attempt, true);
    attempt.state.textContent = result.phase === 'terms' && attempt.acceptTerms ? 'Accepting Gemini terms with your consent…' : 'Waiting for Google sign-in…';
    attempt.pollTimer = setTimeout(() => pollOAuth(attempt), OAUTH_POLL_MS);
  } catch (error) { if (!attempt.stopped && attempt.epoch === S.epoch) oauthFailure(attempt, error.name === 'AbortError' ? 'OAUTH_STATUS_TIMEOUT' : error.code, safeError(error)); }
  finally { clearTimeout(timeout); if (attempt.pollController === controller) attempt.pollController = null; }
}
async function addAccount(event) {
  if (!event?.isTrusted || !S.authenticated || OAuth.attempt) return;
  if (DEMO) {
    openDialog('Demo Google sign-in', 'Demo only: no tab, network request or account login is started. In real mode Google sign-in opens in a new tab; the account list updates after verified completion.', notice('No account was added. No provider was contacted.', 'amber'), null); return;
  }
  // This synchronous call is intentionally before the first await, inside the trusted click handler.
  let popup = null;
  try { popup = window.open('about:blank', '_blank'); } catch { /* No popup/size features: use the browser's normal new-tab behavior. */ }
  const trigger = event.currentTarget;
  const targetAccountId = trigger?.dataset?.action === 'reconnect-account'
    ? (trigger.dataset.id || '')
    : (trigger?.id === 'oauth-retry' || trigger?.id === 'oauth-retry-replace' ? (trigger.dataset.targetAccountId || '') : '');
  const replacePending = trigger?.dataset?.replace === '1';
  const acceptTerms = !targetAccountId && (trigger?.dataset?.acceptTerms !== undefined ? trigger.dataset.acceptTerms === '1' : S.loginAcceptTerms === true);
  const attempt = { popup, targetAccountId, acceptTerms, epoch: S.epoch, flowId: '', stopped: false, deleted: false, polls: 0, deadline: Date.now() + OAUTH_MAX_WAIT_MS };
  OAuth.attempt = attempt;
  oauthWaiting(attempt);
  setOAuthControlsDisabled(true);
  attempt.deadlineTimer = setTimeout(() => oauthFailure(attempt, 'OAUTH_EXPIRED'), OAUTH_MAX_WAIT_MS);
  const controller = new AbortController(); const timeout = setTimeout(() => controller.abort(), 15000);
  try {
    if (OAuth.pendingDelete) {
      await OAuth.pendingDelete;
      if (attempt.stopped || attempt.epoch !== S.epoch) return;
    }
    const flow = await api('/accounts/login', { method: 'POST', data: { acceptTerms: attempt.acceptTerms, ...(attempt.targetAccountId ? { accountId: attempt.targetAccountId } : {}), ...(replacePending ? { replace: true } : {}) }, signal: controller.signal });
    if (typeof flow.flowId !== 'string' || !flow.flowId) throw { code: 'INVALID_RESPONSE' };
    attempt.flowId = flow.flowId;
    // Cancel may have happened while POST was in flight: retire the eventual flow without opening Google.
    if (attempt.stopped || attempt.epoch !== S.epoch) { void deleteOAuthFlow(attempt); return; }
    if (attempt.callbackInput) attempt.callbackInput.disabled = false;
    if (attempt.callbackSubmit) attempt.callbackSubmit.disabled = false;
    let url; try { url = new URL(flow.authorizationUrl); } catch { throw { code: 'INVALID_RESPONSE' }; }
    const expires = new Date(flow.expiresAt).getTime();
    if (url.origin !== 'https://accounts.google.com' || url.username || url.password || !Number.isFinite(expires)) throw { code: 'INVALID_RESPONSE' };
    attempt.deadline = Math.min(attempt.deadline, expires);
    if (Date.now() >= attempt.deadline) { oauthFailure(attempt, 'OAUTH_EXPIRED'); return; }
    clearTimeout(attempt.deadlineTimer); attempt.deadlineTimer = setTimeout(() => oauthFailure(attempt, 'OAUTH_EXPIRED'), attempt.deadline - Date.now());
    let navigated = false;
    try { if (popup && !popup.closed) { popup.location.replace(url.href); navigated = true; } } catch { /* Never inspect the Google window; expose a fallback only if navigation failed. */ }
    if (!navigated) {
      attempt.fallback = el('a', { id: 'oauth-open', class: 'button primary', href: url.href, target: '_blank', rel: 'noopener noreferrer', referrerpolicy: 'no-referrer' }, 'Open Google sign-in in a new tab');
      attempt.details.append(notice('The sign-in tab could not open. Use this link; completion will still be detected automatically.', 'amber'), attempt.fallback);
    }
    attempt.details.append(el('p', { class: 'help' }, 'Expires ' + date(attempt.deadline)));
    void pollOAuth(attempt);
  } catch (error) { if (!attempt.stopped && attempt.epoch === S.epoch) oauthFailure(attempt, error.name === 'AbortError' ? 'OAUTH_START_TIMEOUT' : error.code, safeError(error)); }
  finally { clearTimeout(timeout); }
}
function reviewPlayground() {
  if (S.testBusy || !S.prompt.trim() || !S.testModel || !modelOptions().some(([m]) => m === S.testModel)) return;
  const model = S.testModel, prompt = S.prompt;
  confirmDialog('Send a model request?', DEMO ? 'This demo returns a clearly labelled synthetic response. No network or provider request will occur.' : 'Your message will be sent to the selected model and may consume provider quota. This is a real non-streaming request. Canceling locally does not guarantee that usage is avoided.', el('div', {}, mono(model), el('p', { class: 'help' }, `${prompt.length} characters · thinking_level: 2 · no tools`)), () => { closeDialog(); runPlayground(model, prompt); }, DEMO ? 'Run synthetic demo' : 'Confirm & send request');
}
async function runPlayground(model, prompt) {
  if (S.testBusy) return; S.testBusy = true; S.output = ''; S.testError = ''; S.testResult = null; const epoch = S.epoch, started = Date.now();
  const metadata = { model, at: new Date().toISOString(), status: null, mode: null, thinking: null, durationMs: null };
  const controller = new AbortController(); S.testController = controller; updateContent();
  try {
    const result = await api('/playground', { method: 'POST', data: { model, messages: [{ role: 'user', content: prompt }], thinking_level: 2 }, signal: controller.signal, onResponse: response => {
      metadata.status = response.status;
      const integerHeader = (name, max) => { const value = response.headers.get(name); return /^(?:0|[1-9][0-9]?)$/.test(value || '') && Number(value) <= max ? Number(value) : null; };
      metadata.mode = integerHeader('X-Native-Mode', 32); metadata.thinking = integerHeader('X-Thinking-Level', 4);
    } });
    if (epoch !== S.epoch) return;
    if (controller.signal.aborted) throw new DOMException('Aborted', 'AbortError');
    const message = result.choices?.[0]?.message;
    if (typeof message?.content !== 'string' || !message.content.trim()) throw { code: 'INVALID_RESPONSE' };
    S.output = `${DEMO ? '[Synthetic demo response — no provider contacted]\n\n' : ''}${message.content}`;
    if (result.model && result.model !== model) S.testError = `Model mismatch: requested ${model}; response reports ${result.model}. Do not treat this as verification of the requested model.`;
  } catch (error) { if (epoch === S.epoch) S.testError = error.name === 'AbortError' ? 'Canceled locally. Provider usage may already have occurred.' : safeError(error); }
  finally { S.testBusy = false; S.testController = null; if (epoch === S.epoch && S.authenticated) { metadata.durationMs = Date.now() - started; S.testResult = metadata; updateContent(); } }
}
