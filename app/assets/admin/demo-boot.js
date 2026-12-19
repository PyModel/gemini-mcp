
/* Synthetic fixture exists only in memory, and is constructed only under ?demo=1. */
function syncDemoAccountRouting(a) {
  a.routingAllowed = a.routingAllowed !== false;
  a.maxInFlight = accountMaxInFlight(a);
  a.routingEligible = Boolean(a.routingAllowed && a.enabled && a.status === 'ready' && !accountCoolingDown(a) && !accountNeedsSignIn(a) && !accountTermsRequired(a) && (!finite(a.inFlight) || a.inFlight < a.maxInFlight));
  return a;
}
function emptyDemoTelemetryEntry() {
  return {
    requests: 0, successes: 0, failures: 0, inFlight: 0, outputBytes: 0, retries: 0, softErrors: 0, quotaErrors: 0,
    errorCounts: { quota: 0, auth: 0, precondition: 0, transient: 0, soft_error: 0, protocol: 0, other: 0 },
    lastUsedAt: null,
  };
}
function emptyDemoModelTelemetry(models = ['gemini-neon', 'gemini-carbon', 'gemini-helium', 'gemini-flash-lite']) {
  return { zeroPromptLogging: true, models: [...models], byModel: Object.fromEntries(models.map(m => [m, emptyDemoTelemetryEntry()])) };
}
function summarizeDemoModelTelemetry(accounts = [], models = ['gemini-neon', 'gemini-carbon', 'gemini-helium', 'gemini-flash-lite']) {
  const byModel = Object.fromEntries(models.map(m => [m, emptyDemoTelemetryEntry()]));
  for (const a of accounts) {
    for (const m of models) {
      const src = a.modelTelemetry?.[m];
      if (!src) continue;
      const dst = byModel[m];
      dst.requests += src.requests || 0;
      dst.successes += src.successes || 0;
      dst.failures += src.failures || 0;
      dst.inFlight += src.inFlight || 0;
      dst.outputBytes += src.outputBytes || 0;
      dst.retries += src.retries || 0;
      dst.softErrors += src.softErrors || 0;
      dst.quotaErrors += src.quotaErrors || 0;
      for (const cat of TELEMETRY_ERROR_CATEGORIES) dst.errorCounts[cat] += src.errorCounts?.[cat] || 0;
      if (src.lastUsedAt && (!dst.lastUsedAt || Date.parse(src.lastUsedAt) > Date.parse(dst.lastUsedAt))) dst.lastUsedAt = src.lastUsedAt;
    }
  }
  return { zeroPromptLogging: true, models: [...models], byModel };
}
function syncDemoState(target = demo) {
  if (!target) return target;
  target.accounts.forEach(syncDemoAccountRouting);
  target.ready = target.accounts.some(accountHealthyRoutable);
  return target;
}
function makeDemo() {
  const now = Date.now(), ago = seconds => new Date(now - seconds * 1000).toISOString();
  const models = ['gemini-neon', 'gemini-carbon', 'gemini-helium', 'gemini-flash-lite'];
  const entry = (requests, successes, failures, inFlight, outputBytes, retries, softErrors, quotaErrors, errorCounts, lastUsedAt) => ({
    requests, successes, failures, inFlight, outputBytes, retries, softErrors, quotaErrors,
    errorCounts: { quota: 0, auth: 0, precondition: 0, transient: 0, soft_error: 0, protocol: 0, other: 0, ...errorCounts },
    lastUsedAt,
  });
  const accounts = [
    {
      id: 'acct_primary', label: 'Primary workspace', enabled: true, status: 'ready', authenticationStatus: 'signed_in', cooldownUntil: null, lastUsedAt: ago(12), inFlight: 2, requests: 1842, failures: 8,
      terms: { status: 'accepted', accepted: true, source: 'google_robin', version: 9, acceptedAt: ago(3600) },
      quota: { source: 'unknown', remainingPercent: null, updatedAt: null },
      subscription: { source: 'official', status: 'ok', tier: 'pro', updatedAt: ago(600) },
      modelTelemetry: {
        'gemini-helium': entry(1120, 1114, 5, 1, 4820480, 4, 1, 2, { quota: 2, transient: 1, soft_error: 1, protocol: 1 }, ago(12)),
        'gemini-neon': entry(540, 537, 2, 1, 2359296, 2, 1, 1, { quota: 1, soft_error: 1 }, ago(45)),
        'gemini-flash-lite': entry(182, 181, 1, 0, 421888, 1, 0, 0, { transient: 1 }, ago(140)),
      },
    },
    {
      id: 'acct_secondary', label: 'Secondary workspace', enabled: true, status: 'ready', authenticationStatus: 'signed_in', cooldownUntil: null, lastUsedAt: ago(38), inFlight: 1, requests: 946, failures: 4,
      terms: { status: 'accepted', accepted: true, source: 'upstream_verified' },
      quota: { source: 'unknown', remainingPercent: null, updatedAt: null },
      subscription: { source: 'unknown', status: 'unknown', tier: 'unknown', updatedAt: null },
      modelTelemetry: {
        'gemini-helium': entry(580, 577, 2, 1, 2146304, 2, 1, 1, { quota: 1, soft_error: 1 }, ago(38)),
        'gemini-neon': entry(266, 265, 1, 0, 983040, 1, 0, 0, { precondition: 1 }, ago(120)),
        'gemini-flash-lite': entry(100, 99, 1, 0, 245760, 1, 0, 0, { protocol: 1 }, ago(310)),
      },
    },
    {
      id: 'acct_reserve', label: 'Reserve account', enabled: true, status: 'ready', authenticationStatus: 'signed_in', cooldownUntil: null, lastUsedAt: ago(280), inFlight: 0, requests: 218, failures: 6,
      terms: { status: 'unknown' },
      quota: { source: 'unknown', remainingPercent: null, updatedAt: null },
      subscription: { source: 'official', status: 'ok', tier: 'plus', updatedAt: ago(900) },
      planExcludedModels: ['gemini-neon', 'gemini-carbon'],
      modelTelemetry: {
        'gemini-helium': entry(132, 129, 3, 0, 512000, 3, 1, 1, { quota: 1, transient: 1, soft_error: 1 }, ago(280)),
        'gemini-neon': entry(62, 60, 2, 0, 229376, 1, 0, 1, { quota: 1, transient: 1 }, ago(640)),
        'gemini-flash-lite': entry(24, 23, 1, 0, 61440, 0, 0, 0, { other: 1 }, ago(1420)),
      },
    },
    {
      id: 'acct_reconnect', label: 'Reconnect needed', enabled: false, status: 'login_required', authenticationStatus: 'login_required', cooldownUntil: null, lastUsedAt: ago(86400), inFlight: 0, requests: 126, failures: 2,
      quota: { source: 'unknown', remainingPercent: null, updatedAt: null },
      subscription: { source: 'unknown', status: 'unknown', tier: 'unknown', updatedAt: null },
      modelTelemetry: {
        'gemini-helium': entry(72, 71, 1, 0, 262144, 0, 0, 0, { auth: 1 }, ago(86400)),
        'gemini-neon': entry(38, 37, 1, 0, 131072, 0, 0, 0, { auth: 1 }, ago(90200)),
        'gemini-flash-lite': entry(16, 16, 0, 0, 36864, 0, 0, 0, {}, ago(94800)),
      },
    },
  ];
  const demoKeyIds = ['key_demo_client', 'key_demo_client', 'key_demo_automation', 'key_demo_ci'];
  const requests = Array.from({ length: 64 }, (_, i) => ({ id: `req_demo_${String(6400 - i).padStart(5, '0')}`, at: ago(i * 22 + 12), path: i % 5 === 0 ? '/mcp' : i % 4 ? '/v1/chat/completions' : '/v1/responses', model: ['gemini-helium', 'gemini-neon', 'gemini-flash-lite'][i % 3], accountId: i % 5 === 0 ? 'acct_reserve' : i % 2 ? 'acct_primary' : 'acct_secondary', keyId: demoKeyIds[i % demoKeyIds.length], status: i % 17 === 5 ? 429 : i % 23 === 12 ? 502 : 200, durationMs: 360 + ((i * 237 + 103) % 1850) + (i % 9 === 0 ? 900 : 0), inputTokens: 420 + ((i * 317) % 3600), outputTokens: 140 + ((i * 193) % 1400), stream: i % 2 === 0, errorCode: i % 17 === 5 ? 'NATIVE_QUOTA_EXHAUSTED' : i % 23 === 12 ? 'UPSTREAM_UNAVAILABLE' : null, toolCalls: i % 6 === 0 ? 1 : 0, continued: false }));
  const sessions = Array.from({ length: 8 }, (_, i) => ({ id: `sess_demo_${String(i + 1).padStart(3, '0')}`, accountId: i % 2 ? 'acct_secondary' : 'acct_primary', turns: [12, 6, 3, 8, 2, 17, 4, 1][i], lastUsedAt: ago(i * 58 + 12), inFlight: i < 3 ? 1 : 0 }));
  const settings = { host: '127.0.0.1', port: 47821, timeoutMs: 120000, maxConcurrent: 6, maxConcurrentPerSession: 0, maxRequestImages: 24, queueWaitMs: 0, queueMaxPending: 16, downgradeBackoffRetries: 0, prefixCacheEnabled: false, maxBodyBytes: 4194304, continuation: false, allowRemoteImages: false, mcpEnabled: true, nativeYoutubeEnabled: false, defaultThinkingLevel: 'auto', extendedThinkingEnabled: true, sessionTtlMs: 1800000, maxSessions: 256 };
  return syncDemoState({
    version: 'demo', uptimeSeconds: 31384, mode: 'native-direct', toolProtocol: 'prompt', ready: true,
    metrics: { requests: 3132, errors: 20, active: 3, successRate: 99.36, p50Ms: 1248, p95Ms: 2840 },
    accounts, sessions,
    failovers: [{ at: ago(285), sessionId: 'sess_demo_003', from: 'acct_reserve', to: 'acct_primary', reason: 'rate_limit' }, { at: ago(2140), sessionId: 'sess_demo_006', from: 'acct_primary', to: 'acct_secondary', reason: 'network_error' }],
    requests,
    audit: [{ id: 'audit_demo_4', at: ago(340), action: 'account.disabled', target: 'acct_reconnect' }, { id: 'audit_demo_3', at: ago(1250), action: 'key.created', target: 'Development client' }, { id: 'audit_demo_2', at: ago(5400), action: 'settings.updated', target: 'runtime' }, { id: 'audit_demo_1', at: ago(7200), action: 'admin.login', target: 'admin-session' }],
    models, modelTelemetry: summarizeDemoModelTelemetry(accounts, models), settings, keyCount: 3,
    keys: [
      { id: 'key_demo_client', label: 'Development client', secret: 'DEMO_ONLY_CLIENT_KEY_9f2b', preview: 'DEMO_O••••••9f2b', copyable: true, createdAt: ago(1250), lastUsedAt: ago(12), revokedAt: null, requestCount: 1840, requestLimit: 5000, tokenUsage: { 'gemini-flash-lite': { input: 40200, output: 9800 }, 'gemini-neon': { input: 182400, output: 64100 } } },
      { id: 'key_demo_automation', label: 'Local automation', secret: 'DEMO_ONLY_AUTOMATION_KEY_4c8a', preview: 'DEMO_O••••••4c8a', copyable: true, createdAt: ago(86400), lastUsedAt: null, revokedAt: null, durationDays: 30, allowedModels: ['gemini-neon', 'gemini-flash-lite'], boundAccountIds: ['acct_primary'] },
      { id: 'key_demo_ci', label: 'CI runner', secret: 'DEMO_ONLY_CI_KEY_2d6e', preview: 'DEMO_O••••••2d6e', copyable: true, createdAt: ago(604800), lastUsedAt: ago(3600), revokedAt: null, requestCount: 500, requestLimit: 500, expiresAt: now + 14 * 86400000, tokenUsage: { 'gemini-carbon': { input: 52000, output: 9100 } } },
      { id: 'key_demo_retired', label: 'Retired test client', preview: null, copyable: false, createdAt: ago(172800), lastUsedAt: ago(86400), revokedAt: ago(7200) },
    ],
    modelMappings: [{ alias: 'gpt-4o', target: 'gemini-neon' }, { alias: 'my-coder', target: 'gemini-carbon@think=high' }],
  });
}
const demo = DEMO ? makeDemo() : null;
let demoBulkJob = null;
function demoUsage(index = 0) {
  return { source: 'official', provider: 'google-robin', status: 'ok', updatedAt: new Date().toISOString(), usageRows: [
    { label: 'Weekly limit', providerPercent: 48 + index * 6, percentMeaning: 'used', timestampMeaning: 'window_refresh', providerTimestamp: new Date(Date.now() + 2 * 86400000).toISOString() },
    { label: 'Current usage', providerPercent: 16 + index * 9, percentMeaning: 'used', timestampMeaning: 'window_refresh', providerTimestamp: new Date(Date.now() + 7200000).toISOString() },
  ] };
}
function setDemoScenario(value) {
  if (!DEMO) return;
  if (S.loading || S.settingsBusy || S.testBusy || S.actionBusy) {
    $('demo-scenario').value = S.demoScenario;
    return;
  }
  closeDialog();
  S.epoch++;
  resetBulkRefresh();
  demoBulkJob = null;
  S.demoScenario = value;
  S.demoFault = value === 'failure';
  if (S.demoFault) { refresh(); return; }
  revealedKeys.clear();
  modelTests.clear();
  quotaRefreshErrors.clear();
  subscriptionRefreshErrors.clear();
  const fixture = makeDemo();
  if (value === 'empty') { fixture.accounts = []; fixture.sessions = []; fixture.failovers = []; fixture.requests = []; fixture.audit = []; fixture.keys = []; fixture.keyCount = 0; fixture.metrics = { requests: 0, errors: 0, active: 0, successRate: null, p50Ms: null, p95Ms: null }; fixture.modelTelemetry = emptyDemoModelTelemetry(fixture.models); }
  if (value === 'terms') {
    fixture.accounts[0].terms = {
      status: 'error',
      accepted: false,
      errorCode: 'NATIVE_TERMS_REQUIRED',
      evidence: {
        operation: 'accept',
        upstreamHttpStatus: 200,
        grpcStatus: 9,
        upstreamMessage: 'BardStatusException: Before proceeding, please accept our terms of service.',
      },
      updatedAt: new Date().toISOString(),
    };
    fixture.accounts[0].cooldownUntil = null;
  }
  if (value === 'auth') { fixture.accounts[0].status = 'auth_error'; fixture.accounts[0].authenticationStatus = 'auth_error'; fixture.accounts[1].status = 'login_required'; fixture.accounts[1].authenticationStatus = 'login_required'; }
  if (value === 'quota') fixture.accounts.forEach((a, i) => { a.quota = demoUsage(i); });
  syncDemoState(fixture);
  Object.keys(demo).forEach(key => delete demo[key]); Object.assign(demo, fixture);
  S.keys = null; S.modelMappings = null; S.settings = null; S.draft = null; S.diagnostics = null; S.settingsError = ''; S.settingsSaved = false; S.output = ''; S.testError = ''; refresh();
}
/* Synthetic demo prices in USD per million tokens, not official rates. gemini-carbon has none, so its cost is null. */
const DEMO_TOKEN_PRICES = { 'gemini-neon': [1, 4], 'gemini-flash-lite': [0.1, 0.4] };
function demoTokenFields(usage = {}) {
  const rows = Object.entries(usage).filter(([, t]) => t.input || t.output);
  const priced = rows.every(([m]) => DEMO_TOKEN_PRICES[m]);
  const cost = rows.reduce((sum, [m, t]) => sum + (priced ? t.input * DEMO_TOKEN_PRICES[m][0] + t.output * DEMO_TOKEN_PRICES[m][1] : 0), 0) / 1e6;
  return { tokenUsage: usage, inputTokens: rows.reduce((n, [, t]) => n + t.input, 0), outputTokens: rows.reduce((n, [, t]) => n + t.output, 0), estimatedCostUsd: priced ? Math.round(cost * 1e6) / 1e6 : null };
}
/* Mirrors the gateway's key list entry: state order is disabled, expired, quota_exceeded, pending, valid. */
function demoKeyEntry({ secret: _secret, ...k }, now = Date.now()) {
  const finiteOr = value => (Number.isFinite(value) ? value : null);
  const effectiveExpiresAt = finiteOr(k.expiresAt) ?? (Number.isFinite(k.durationDays) && Number.isFinite(k.activatedAt) ? k.activatedAt + k.durationDays * 86400000 : null);
  const requestCount = k.requestCount || 0, enabled = k.enabled !== false;
  const state = !enabled ? 'disabled' : effectiveExpiresAt !== null && now >= effectiveExpiresAt ? 'expired' : Number.isFinite(k.requestLimit) && requestCount >= k.requestLimit ? 'quota_exceeded' : Number.isFinite(k.durationDays) && !Number.isFinite(k.activatedAt) ? 'pending' : 'valid';
  return { ...k, enabled, state, requestCount, effectiveExpiresAt, expiresAt: finiteOr(k.expiresAt), durationDays: finiteOr(k.durationDays), activatedAt: finiteOr(k.activatedAt), requestLimit: finiteOr(k.requestLimit), allowedModels: k.allowedModels ?? null, boundAccountIds: k.boundAccountIds ?? null, ...demoTokenFields(k.tokenUsage) };
}
function demoActiveKey(rawId) {
  const id = decodeURIComponent(rawId), key = demo.keys.find(k => k.id === id && !k.revokedAt);
  if (!key) throw { code: 'KEY_NOT_FOUND', status: 404 };
  return key;
}
async function demoApi(path, method, data) {
  const epoch = S.epoch;
  await new Promise(resolve => setTimeout(resolve, 180));
  if (epoch !== S.epoch) throw { code: 'REQUEST_CANCELLED' };
  const clone = value => JSON.parse(JSON.stringify(value));
  if (S.demoFault && path !== '/logout') throw { code: 'DEMO_SIMULATED_FAILURE', status: 503 };
  if (path === '/accounts/quota-refresh' && method === 'POST') {
    const results = demo.accounts.map(a => ({ accountId: a.id, status: a.enabled && a.authenticationStatus === 'signed_in' ? 'queued' : 'skipped', reason: a.enabled ? 'ACCOUNT_LOGIN_REQUIRED' : 'ACCOUNT_DISABLED' }));
    const skipped = results.filter(r => r.status === 'skipped').length;
    demoBulkJob = { id: 'demo-simulated-batch', status: 'running', trigger: data?.trigger || 'manual', total: results.length, completed: skipped, updated: 0, missing: 0, failed: 0, skipped, startedAt: new Date().toISOString(), finishedAt: null, results };
    return { job: clone(demoBulkJob), reused: false };
  }
  if (path === '/accounts/quota-refresh/demo-simulated-batch' && method === 'GET') {
    const next = demoBulkJob.results.find(r => r.status === 'queued');
    if (next) { const index = demo.accounts.findIndex(a => a.id === next.accountId); next.status = 'updated'; next.reason = null; next.quota = demoUsage(index); demo.accounts[index].quota = next.quota; demoBulkJob.updated++; demoBulkJob.completed++; }
    if (demoBulkJob.completed === demoBulkJob.total) { demoBulkJob.status = 'completed'; demoBulkJob.finishedAt = new Date().toISOString(); }
    return { job: clone(demoBulkJob) };
  }
  if (method === 'GET') {
    if (path === '/session') return { authenticated: true, csrf: 'demo-csrf-not-a-real-session' };
    if (path === '/overview') { syncDemoState(); const { keys, modelMappings, ...overview } = demo; overview.keyLabels = Object.fromEntries((keys || []).map(k => [k.id, k.label])); return clone(overview); }
    if (path === '/accounts') { syncDemoState(); return { accounts: clone(demo.accounts) }; }
    if (path === '/keys') return { keys: demo.keys.filter(k => !k.revokedAt).map(k => clone(demoKeyEntry(k))) };
    if (path === '/settings') return clone(demo.settings);
    if (path === '/model-mappings') return { mappings: clone(demo.modelMappings) };
    if (path === '/diagnostics') { syncDemoState(); return { demo: true, version: demo.version, mode: demo.mode, toolProtocol: demo.toolProtocol, ready: demo.ready, metrics: clone(demo.metrics), modelTelemetry: clone(demo.modelTelemetry), accountCounts: { total: demo.accounts.length, ready: demo.accounts.filter(accountHealthyRoutable).length }, settings: clone(demo.settings) }; }
  }
  const audit = (action, target) => demo.audit.unshift({ id: `audit_demo_${demo.audit.length + 1}`, at: new Date().toISOString(), action, target });
  if (path === '/logout') return {};
  if (path === '/accounts/login') return { flowId: 'demo-flow-no-authorization', authorizationUrl: null, expiresAt: null };
  const termsMatch = /^\/accounts\/([^/]+)\/terms\/accept$/.exec(path);
  if (termsMatch && method === 'POST') {
    const a = demo.accounts.find(a => a.id === decodeURIComponent(termsMatch[1]));
    if (!a) throw { code: 'ACCOUNT_NOT_FOUND', status: 404 };
    if (data?.confirmed !== true) throw { code: 'CONFIRMATION_REQUIRED', status: 400 };
    if (a.authenticationStatus !== 'signed_in') throw { code: 'ACCOUNT_LOGIN_REQUIRED', status: 409 };
    a.terms = { status: 'accepted', accepted: true, source: 'google_robin', acceptedAt: new Date().toISOString(), version: 9 }; a.cooldownUntil = null; syncDemoState(); audit('account.terms.accepted', a.id); return { terms: clone(a.terms), generationRequests: 0 };
  }
  if (path.startsWith('/accounts/')) {
    const id = decodeURIComponent(path.slice('/accounts/'.length));
    const a = demo.accounts.find(a => a.id === id);
    if (!a) throw { code: 'ACCOUNT_NOT_FOUND', status: 404 };
    if (method === 'PATCH') {
      Object.assign(a, data);
      if (typeof data?.enabled === 'boolean') a.status = data.enabled ? (a.authenticationStatus === 'auth_error' ? 'auth_error' : a.authenticationStatus === 'signed_in' ? 'ready' : 'login_required') : 'disabled';
      syncDemoState();
      audit('account.updated', id);
    } else if (method === 'DELETE') {
      demo.accounts = demo.accounts.filter(a => a.id !== id);
      syncDemoState();
      audit('account.removed', id);
    }
    return {};
  }
  if (path === '/keys' && method === 'POST') {
    const { label, count, ...limits } = data, total = count ?? 1, stamp = Date.now();
    const issued = Array.from({ length: total }, (_, i) => {
      const id = `key_demo_${stamp}_${i + 1}`, secret = 'DEMO_ONLY_NOT_A_REAL_KEY_7a4e9f2b', name = total > 1 ? `${label}-${i + 1}` : label;
      demo.keys.push({ id, label: name, secret, preview: 'DEMO_O••••••9f2b', copyable: true, createdAt: new Date().toISOString(), lastUsedAt: null, revokedAt: null, ...clone(limits) });
      return { id, label: name, key: secret, preview: 'DEMO_O••••••9f2b', copyable: true };
    });
    demo.keyCount += total; audit('key.created', label);
    return count === undefined ? issued[0] : { keys: issued };
  }
  const keyUsageReset = /^\/keys\/([^/]+)\/reset-usage$/.exec(path);
  if (keyUsageReset && method === 'POST') { const key = demoActiveKey(keyUsageReset[1]); key.requestCount = 0; key.tokenUsage = {}; audit('key.usage_reset', key.label); return clone(demoKeyEntry(key)); }
  const keyPatch = /^\/keys\/([^/]+)$/.exec(path);
  if (keyPatch && method === 'PATCH') {
    const key = demoActiveKey(keyPatch[1]), { clear = [], ...set } = data;
    for (const field of clear) { delete key[field]; if (field === 'durationDays') delete key.activatedAt; }
    for (const [field, value] of Object.entries(set)) if (value !== null) key[field] = clone(value);
    if (Number.isFinite(key.expiresAt) && Number.isFinite(key.durationDays)) throw { code: 'KEY_EXPIRY_CONFLICT', status: 400 };
    audit('key.updated', key.label); return clone(demoKeyEntry(key));
  }
  const mappingMatch = /^\/model-mappings\/([^/]+)$/.exec(path);
  if (mappingMatch) {
    const alias = decodeURIComponent(mappingMatch[1]).trim(), index = demo.modelMappings.findIndex(m => m.alias.toLowerCase() === alias.toLowerCase());
    if (method === 'DELETE') { if (index < 0) throw { code: 'MODEL_MAPPING_NOT_FOUND', status: 404 }; demo.modelMappings.splice(index, 1); audit('model_mapping.deleted', alias); return { ok: true }; }
    if (method === 'PUT') {
      if (demo.models.includes(alias.toLowerCase())) throw { code: 'MODEL_ALIAS_RESERVED', status: 400 };
      const target = String(data?.target || '').trim();
      if (!demo.models.includes(target.split('@')[0])) throw { code: 'INVALID_MODEL_TARGET', status: 400 };
      const mapping = { alias, target };
      if (index < 0) demo.modelMappings.push(mapping); else demo.modelMappings[index] = mapping;
      audit('model_mapping.saved', alias); return clone(mapping);
    }
  }
  const keyReveal = /^\/keys\/([^/]+)\/reveal$/.exec(path);
  if (keyReveal && method === 'POST') { const id = decodeURIComponent(keyReveal[1]), key = demo.keys.find(k => k.id === id && !k.revokedAt); if (!key) throw { code: 'KEY_NOT_FOUND', status: 404 }; if (!key.secret) throw { code: 'KEY_SECRET_UNAVAILABLE', status: 409 }; audit('key.revealed', key.label); return { id: key.id, label: key.label, key: key.secret }; }
  if (path.startsWith('/keys/') && method === 'DELETE') { const id = decodeURIComponent(path.slice('/keys/'.length)); const key = demo.keys.find(k => k.id === id); if (!key) throw { code: 'KEY_NOT_FOUND', status: 404 }; key.revokedAt = new Date().toISOString(); delete key.secret; demo.keyCount--; audit('key.revoked', key.label); return {}; }
  if (path === '/settings' && method === 'PATCH') { Object.assign(demo.settings, data); audit('settings.updated', 'runtime'); return clone(demo.settings); }
  if (path === '/playground' && method === 'POST') return { model: data.model, choices: [{ message: { role: 'assistant', content: 'The demo is working. This is a fixed synthetic response, not model output. Your message was not sent to a provider.' }, finish_reason: 'stop' }] };
  throw { code: 'DEMO_ONLY' };
}
async function boot() {
  applyPreferences(); applyRouteFromHash();
  if (DEMO) { S.authenticated = true; S.csrf = 'demo-csrf-not-a-real-session'; render(); await refresh(); return; }
  render();
  S.authRequired = true;
  try { const session = await api('/session'); if (session.authenticated === true && typeof session.csrf === 'string' && session.csrf) { S.authenticated = true; S.authRequired = session.authRequired !== false; S.csrf = session.csrf; S.loginError = ''; applyRouteFromHash(); render(); await refresh(); } }
  catch (error) { if (error.status !== 401) S.loginError = safeError(error); else S.loginError = ''; }
  finally { S.checkingSession = false; if (!S.authenticated) render(); }
}
boot();
