/* API keys view: list with per-key limits, reveal/copy, create, edit, reset usage, revoke. Shares the single admin script scope. */
const KEY_STATES = { valid: ['Active', 'teal'], pending: ['Waiting for first use', 'violet'], disabled: ['Disabled', ''], expired: ['Expired', 'rose'], quota_exceeded: ['Limit reached', 'amber'] };
const MAX_KEY_DURATION_DAYS = 36500, MAX_KEY_BATCH = 50, MAX_KEY_REQUEST_LIMIT = 9007199254740991;
async function fetchKeySecret(k) {
  if (revealedKeys.has(k.id)) return revealedKeys.get(k.id);
  const result = await api(`/keys/${encodeURIComponent(k.id)}/reveal`, { method: 'POST', data: {} });
  if (typeof result.key !== 'string' || !result.key) throw { code: 'INVALID_RESPONSE' };
  return result.key;
}
async function copyApiKey(k) {
  if (!S.authenticated) return;
  const epoch = S.epoch, routeEpoch = S.routeEpoch, startRoute = S.route;
  const stale = () => epoch !== S.epoch || routeEpoch !== S.routeEpoch || !S.authenticated || S.route !== startRoute || (Array.isArray(S.keys) && !S.keys.some(item => item.id === k.id && !item.revokedAt));
  try {
    if (!revealedKeys.has(k.id) && typeof ClipboardItem === 'function' && navigator.clipboard?.write) {
      let fetched = '';
      try {
        const itemPromise = fetchKeySecret(k).then(v => {
          if (stale()) throw { code: 'UNAUTHORIZED' };
          fetched = v;
          return new Blob([v], { type: 'text/plain' });
        });
        itemPromise.catch(() => {});
        await navigator.clipboard.write([new ClipboardItem({
          'text/plain': itemPromise,
        })]);
        if (!stale()) toast('API key copied to clipboard.');
        return;
      } catch (err) {
        if (stale()) return;
        if (err && typeof err.code === 'string' && !fetched) { toast(safeError(err)); return; }
      }
    }
    if (stale()) return;
    const secret = await fetchKeySecret(k);
    if (stale()) return;
    let copied = false;
    try { await navigator.clipboard.writeText(secret); copied = true; } catch { copied = false; }
    if (stale()) return;
    if (copied) { toast('API key copied to clipboard.'); return; }
    toast(t('copyFailed'));
    const node = el('pre', { tabindex: '0', class: 'key-fallback-secret' }, secret);
    openDialog('Copy API key', t('copyFailed'), el('div', { class: 'form-stack' }, el('strong', {}, k.label || '—'), node), null);
    D.cleanup = () => { node.textContent = ''; };
  } catch (error) { if (!stale()) toast(safeError(error)); }
}
async function toggleRevealKey(k) {
  if (revealedKeys.has(k.id)) { revealedKeys.delete(k.id); updateContent(); return; }
  if (!S.authenticated) return;
  const epoch = S.epoch, routeEpoch = S.routeEpoch, startRoute = S.route;
  const stale = () => epoch !== S.epoch || routeEpoch !== S.routeEpoch || !S.authenticated || S.route !== startRoute || startRoute !== 'keys' || (Array.isArray(S.keys) && !S.keys.some(item => item.id === k.id && !item.revokedAt));
  try {
    const secret = await fetchKeySecret(k);
    if (stale()) return;
    revealedKeys.set(k.id, secret); updateContent();
  } catch (error) { if (!stale()) toast(safeError(error)); }
}
function keyStateBadge(k) { const [text, tone] = KEY_STATES[k.state] || [k.state || t('unknown'), '']; return badge(text, tone, true, { 'data-key-state': k.state || '' }); }
const requestCountText = n => `${num(n)} ${n === 1 ? 'request' : 'requests'}`;
const usdEstimate = v => `≈ $${v > 0 && v < 0.01 ? v.toPrecision(2) : v.toFixed(2)}`;
const keyTokenTotal = k => (finite(k.inputTokens) ? k.inputTokens : 0) + (finite(k.outputTokens) ? k.outputTokens : 0);
/* Token counts are gateway estimates and the cost uses operator prices (GATEWAY_TOKEN_PRICES): an estimate, never a bill. */
function keyTokenLines(k) {
  if (!keyTokenTotal(k)) return [];
  const perModel = k.tokenUsage && typeof k.tokenUsage === 'object' ? Object.entries(k.tokenUsage) : [];
  const cost = finite(k.estimatedCostUsd) ? `${usdEstimate(k.estimatedCostUsd)} estimated` : 'No cost estimate: a model has no price';
  return el('div', { class: 'key-token-usage', 'data-key-tokens': k.id, title: 'Estimated token counts, priced with GATEWAY_TOKEN_PRICES. Not a bill.' },
    el('span', { class: 'subline' }, `≈ ${num(k.inputTokens || 0)} in · ${num(k.outputTokens || 0)} out tokens`),
    perModel.map(([model, t]) => el('span', { class: 'subline' }, `${model}: ${num(t?.input || 0)} in · ${num(t?.output || 0)} out`)),
    el('span', { class: 'subline' }, cost));
}
function keyStatusCell(k) {
  const count = finite(k.requestCount) ? k.requestCount : 0;
  const usage = finite(k.requestLimit) ? `${num(count)} / ${num(k.requestLimit)} requests` : `${requestCountText(count)} · no limit`;
  return el('div', { class: 'key-meta-cell' }, keyStateBadge(k), el('span', { class: 'subline', 'data-key-usage': k.id }, usage), keyTokenLines(k));
}
function keyExpiryText(k) {
  if (finite(k.durationDays) && !finite(k.activatedAt)) return `Expires ${num(k.durationDays)} days after first use`;
  if (finite(k.effectiveExpiresAt)) return `Expires ${date(k.effectiveExpiresAt)}${finite(k.durationDays) ? ` · ${num(k.durationDays)} days from first use` : ''}`;
  return 'Never expires';
}
function keyLimitsCell(k) {
  return el('div', { class: 'key-meta-cell key-limits-cell' }, el('span', {}, keyExpiryText(k)),
    el('span', { class: 'subline' }, `Models: ${Array.isArray(k.allowedModels) ? k.allowedModels.join(', ') : 'all'}`),
    el('span', { class: 'subline' }, `Accounts: ${Array.isArray(k.boundAccountIds) ? k.boundAccountIds.map(accountName).join(', ') : 'all'}`));
}
function keysPage() {
  const keys = S.keys === null ? null : S.keys.filter(k => !k.revokedAt);
  const base = gatewayBaseUrl();
  const mcpUrl = gatewayMcpUrl();
  const mcpOn = mcpEndpointEnabled();
  const endpointStrip = el('section', { class: 'panel endpoint-strip' }, el('div', { class: 'endpoint-strip-main' },
    el('div', { class: 'endpoint-strip-group' },
      el('div', { class: 'endpoint-strip-copy' }, el('span', { class: 'eyebrow' }, 'OPENAI-COMPATIBLE ENDPOINT'), el('div', { class: 'endpoint-url-row' }, mono(base), btn([icon('copy'), 'Copy Base URL'], () => copy(base), { id: 'copy-keys-base', class: 'compact' }))),
      el('div', { class: 'endpoint-strip-copy' }, el('span', { class: 'eyebrow' }, 'MCP STREAMABLE HTTP ENDPOINT'), el('div', { class: 'endpoint-url-row' }, mono(mcpUrl), btn([icon('copy'), 'Copy MCP URL'], () => copy(mcpUrl), { id: 'copy-keys-mcp', class: 'compact' }), badge(mcpOn ? 'Enabled' : 'Disabled', mcpOn ? 'teal' : 'amber', false, { id: 'keys-mcp-status' })))),
    el('div', { class: 'endpoint-strip-aside' }, el('span', { class: 'help' }, 'Use the same API key for /v1/* and /mcp.'), link('models', 'Client setup', { class: 'button compact quiet' }))));
  return [endpointStrip,
    panel('Gateway API keys', 'Limits apply to every API and MCP route. Revoking a key stops access immediately and removes it from this list.', keys === null ? (S.loading ? el('div', { class: 'loading' }, t('loading')) : empty('Keys not loaded', 'Refresh to retry. No credentials are assumed.')) : keys.length ? el('div', { class: 'keys-table' }, table([t('label'), 'API key', 'Status and usage', 'Limits', 'Last used', 'Actions'], keys.map(k => {
      const shown = revealedKeys.get(k.id);
      const secretCell = k.copyable === false
        ? el('div', { class: 'key-secret-cell' }, badge('Legacy hashed key'), el('span', { class: 'subline' }, 'Create a new key to enable copying'))
        : el('div', { class: 'key-secret-cell' }, el('code', { class: `mono key-preview${shown ? ' is-revealed' : ''}`, 'data-key-preview': k.id }, shown || k.preview || 'gsk_••••••••••••'), btn([icon(shown ? 'eyeOff' : 'eye'), shown ? 'Hide' : 'Show'], () => toggleRevealKey(k), { class: 'compact quiet', 'data-action': 'reveal-key', 'data-id': k.id, 'aria-pressed': String(Boolean(shown)), 'aria-label': `${shown ? 'Hide' : 'Show'} ${k.label || ''}`.trim() }));
      const actionCell = el('div', { class: 'row key-actions' },
        btn([icon('copy'), 'Copy key'], () => copyApiKey(k), { class: 'compact', 'data-action': 'copy-key', 'data-id': k.id, disabled: k.copyable === false, title: k.copyable === false ? 'Legacy key stored as hash only; create a new key to copy.' : 'Copy full API key to clipboard' }),
        btn('Edit limits', () => editKey(k), { class: 'compact', 'data-action': 'edit-key', 'data-id': k.id, 'aria-label': `Edit limits for ${k.label || k.id}` }),
        btn('Reset usage', () => resetKeyUsage(k), { class: 'compact', 'data-action': 'reset-key-usage', 'data-id': k.id, disabled: !(k.requestCount > 0 || keyTokenTotal(k) > 0), 'aria-label': `Reset usage for ${k.label || k.id}` }),
        btn('Revoke', () => revokeKey(k), { class: 'compact danger', 'data-action': 'revoke-key', 'data-id': k.id }));
      const labelCell = el('div', { class: 'key-label-cell' }, el('strong', {}, k.label || '—'), el('span', { class: 'subline' }, `Created ${date(k.createdAt)}`));
      return [labelCell, secretCell, keyStatusCell(k), keyLimitsCell(k), date(k.lastUsedAt), actionCell];
    }), t('keys'))) : empty('No active API keys', 'Create a separate key for each client so you can copy or revoke it independently.'))];
}
function keyLocalInput(ms) { return finite(ms) ? new Date(ms - new Date(ms).getTimezoneOffset() * 60000).toISOString().slice(0, 16) : ''; }
function keyChecklist(name, legend, help, options, selected) {
  const chosen = new Set(Array.isArray(selected) ? selected : []);
  const inputs = options.map(([value]) => el('input', { type: 'checkbox', name, value, checked: chosen.has(value) }));
  const node = el('fieldset', { class: 'key-checklist', id: `key-${name}` }, el('legend', {}, legend), el('p', { class: 'help' }, help),
    options.length ? el('div', { class: 'key-check-grid' }, options.map(([, text], index) => el('label', { class: 'check-label' }, inputs[index], text))) : el('p', { class: 'help' }, 'None available.'));
  return { node, values: () => inputs.filter(input => input.checked).map(input => input.value) };
}
/* One form for create and edit; an empty field means "no limit". */
function keyPolicyForm(k = null) {
  const enabled = el('input', { id: 'key-enabled', type: 'checkbox', role: 'switch', checked: k ? k.enabled !== false : true });
  const requestLimit = el('input', { id: 'key-requestLimit', type: 'number', min: 1, max: MAX_KEY_REQUEST_LIMIT, step: 1, inputmode: 'numeric', placeholder: 'No limit', value: finite(k?.requestLimit) ? String(k.requestLimit) : '' });
  const expiresAt = el('input', { id: 'key-expiresAt', type: 'datetime-local', value: keyLocalInput(k?.expiresAt) });
  const durationDays = el('input', { id: 'key-durationDays', type: 'number', min: 1, max: MAX_KEY_DURATION_DAYS, step: 1, inputmode: 'numeric', placeholder: 'No duration', value: finite(k?.durationDays) ? String(k.durationDays) : '' });
  for (const input of [expiresAt, durationDays]) input.addEventListener('input', () => { expiresAt.setCustomValidity(''); durationDays.setCustomValidity(''); });
  const models = keyChecklist('allowedModels', 'Allowed models', 'Leave every box clear to allow all models. Aliases and effort suffixes of a model are allowed with it.', (S.overview?.models || []).map(m => [m, m]), k?.allowedModels);
  const accounts = keyChecklist('boundAccountIds', 'Bound accounts', 'Leave every box clear to route through all accounts. A bound key never uses other accounts.', (S.accounts || S.overview?.accounts || []).map(a => [a.id, accountDisplayName(a)]), k?.boundAccountIds);
  const node = el('div', { class: 'form-stack key-policy-form' },
    el('label', { class: 'check-label' }, enabled, 'Key enabled'),
    el('div', { class: 'form-grid' },
      el('label', {}, 'Request limit', requestLimit, el('span', { class: 'help' }, 'Counts every authenticated request, including model lists.')),
      el('label', {}, 'Expires at', expiresAt),
      el('label', {}, 'Days valid after first use', durationDays)),
    el('p', { class: 'help' }, 'Set an expiry date or a duration, not both.'), models.node, accounts.node);
  const read = () => {
    const expiry = expiresAt.value ? new Date(expiresAt.value).getTime() : null;
    if (expiresAt.value && durationDays.value) durationDays.setCustomValidity('Set an expiry date or a duration, not both.');
    if (expiry !== null && expiresAt.value !== keyLocalInput(k?.expiresAt) && !(expiry > Date.now())) expiresAt.setCustomValidity('Choose a future date and time.');
    if (![requestLimit, expiresAt, durationDays].every(input => input.reportValidity())) return null;
    return { enabled: enabled.checked, requestLimit: requestLimit.value === '' ? null : requestLimit.valueAsNumber, expiresAt: expiry, expiresAtText: expiresAt.value, durationDays: durationDays.value === '' ? null : durationDays.valueAsNumber, allowedModels: models.values(), boundAccountIds: accounts.values() };
  };
  return { node, read };
}
/* Patch body for the fields the form changed: emptied limits go to `clear`, untouched fields are omitted. */
function keyPatchBody(k, v) {
  const data = {}, clear = [];
  if (v.enabled !== (k.enabled !== false)) data.enabled = v.enabled;
  const scalar = (name, next, unchanged) => { if (next === null) { if (finite(k[name])) clear.push(name); } else if (!unchanged) data[name] = next; };
  scalar('requestLimit', v.requestLimit, v.requestLimit === k.requestLimit);
  scalar('expiresAt', v.expiresAt, v.expiresAtText === keyLocalInput(k.expiresAt));
  scalar('durationDays', v.durationDays, v.durationDays === k.durationDays);
  for (const name of ['allowedModels', 'boundAccountIds']) {
    const prev = Array.isArray(k[name]) ? k[name] : [], next = v[name];
    if (!next.length) { if (prev.length) clear.push(name); } else if (next.length !== prev.length || next.some(item => !prev.includes(item))) data[name] = next;
  }
  if (clear.length) data.clear = clear;
  return data;
}
function showIssuedKeys(issued) {
  const batch = issued.length > 1;
  const text = issued.map(k => batch ? `${k.label}\t${k.key}` : k.key).join('\n');
  const secretNode = el('pre', { id: 'created-key-secret', tabindex: '0', 'aria-label': batch ? 'API key labels and secrets' : 'API key secret' }, text);
  openDialog(batch ? 'API keys ready' : 'API key ready', 'Copy each key into its client. You can also copy or reveal a key anytime from API keys on this gateway; keys are not written to browser storage, diagnostics, URLs or examples.', el('div', { class: 'form-stack' }, DEMO && badge('SYNTHETIC DEMO KEY · NOT VALID', 'amber'), el('div', { class: 'dialog-context' }, el('strong', {}, batch ? `${issued.length} keys · ${issued[0].label} to ${issued.at(-1).label}` : issued[0].label)), secretNode, btn([icon('copy'), batch ? 'Copy all keys' : 'Copy API key'], () => copy(text), { id: 'copy-created-key' }), btn('Continue to client setup', () => { closeDialog(); goto('models'); }, { id: 'continue-key-setup', class: 'primary' })), null);
  D.cleanup = () => { secretNode.textContent = ''; };
}
function createKey() {
  const label = el('input', { id: 'dialog-label', name: 'label', required: true, maxlength: '120', autocomplete: 'off' });
  const count = el('input', { id: 'key-count', name: 'count', type: 'number', min: 1, max: MAX_KEY_BATCH, step: 1, required: true, value: '1', inputmode: 'numeric' });
  const policy = keyPolicyForm();
  openDialog('Create an API key', 'Name the client or tool that will use this key (for example: OpenCode, Pi Agent, or Cursor). Limits are optional.', el('div', { class: 'form-stack' },
    el('div', { class: 'form-grid' }, el('label', {}, t('label'), label), el('label', {}, 'Number of keys', count, el('span', { class: 'help' }, 'Several keys get numbered labels, such as CI-1 and CI-2.'))), policy.node), async () => {
    const name = label.value.trim(); if (!name) { label.setCustomValidity('Enter a label.'); label.reportValidity(); return false; }
    const v = policy.read(); if (!v) return false;
    const data = { label: name };
    if (count.valueAsNumber > 1) data.count = count.valueAsNumber;
    if (!v.enabled) data.enabled = false;
    for (const field of ['requestLimit', 'expiresAt', 'durationDays']) if (v[field] !== null) data[field] = v[field];
    for (const field of ['allowedModels', 'boundAccountIds']) if (v[field].length) data[field] = v[field];
    const epoch = S.epoch; const result = await api('/keys', { method: 'POST', data }); if (epoch !== S.epoch || !S.authenticated) return false;
    const issued = Array.isArray(result.keys) ? result.keys : [result];
    if (!issued.length || issued.some(k => !k || typeof k.key !== 'string' || !k.key || !k.id)) throw { code: 'INVALID_RESPONSE' };
    showIssuedKeys(issued); toast(issued.length > 1 ? `${issued.length} API keys created.` : 'API key created.');
    await refresh(); return false;
  }, 'Create key');
  label.addEventListener('input', () => label.setCustomValidity('')); label.focus();
}
function editKey(k) {
  const policy = keyPolicyForm(k);
  openDialog('Edit API key limits', 'Changes apply from the next request. Empty a field to remove its limit. Usage counts are kept.', el('div', { class: 'form-stack' }, el('div', { class: 'dialog-context' }, k.preview ? `${k.label} · ${k.preview}` : k.label), policy.node), async () => {
    const v = policy.read(); if (!v) return false;
    const data = keyPatchBody(k, v);
    if (!Object.keys(data).length) { toast('No changes to save.'); return undefined; }
    await api(`/keys/${encodeURIComponent(k.id)}`, { method: 'PATCH', data }); await mutationDone('API key updated.');
    return undefined;
  }, 'Save changes');
}
function resetKeyUsage(k) {
  confirmDialog('Reset usage for this API key?', 'The request count and token usage return to 0, so a key at its request limit works again. Expiry and the other limits do not change.', `${k.label} · ${requestCountText(k.requestCount ?? 0)} · ≈ ${num(keyTokenTotal(k))} tokens`, async () => { await api(`/keys/${encodeURIComponent(k.id)}/reset-usage`, { method: 'POST', data: {} }); await mutationDone('API key usage reset.'); }, 'Reset usage');
}
function revokeKey(key) {
  confirmDialog('Revoke this API key?', 'Clients using this key will lose access. This cannot be undone. Create a replacement first if uninterrupted access is needed.', key.preview ? `${key.label} · ${key.preview}` : key.label, async () => { revealedKeys.delete(key.id); await api(`/keys/${encodeURIComponent(key.id)}`, { method: 'DELETE' }); await mutationDone('API key revoked.'); }, 'Revoke key', true);
}
