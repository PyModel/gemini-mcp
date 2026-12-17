/* API keys view: list, reveal/copy, create, revoke. Shares the single admin script scope. */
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
    panel('Gateway API keys', 'Revoking a key stops access immediately and removes it from this list.', keys === null ? (S.loading ? el('div', { class: 'loading' }, t('loading')) : empty('Keys not loaded', 'Refresh to retry. No credentials are assumed.')) : keys.length ? table([t('label'), 'API key', 'Created', 'Last used', 'Actions'], keys.map(k => {
      const shown = revealedKeys.get(k.id);
      const secretCell = k.copyable === false
        ? el('div', { class: 'key-secret-cell' }, badge('Legacy hashed key'), el('span', { class: 'subline' }, 'Create a new key to enable copying'))
        : el('div', { class: 'key-secret-cell' }, el('code', { class: `mono key-preview${shown ? ' is-revealed' : ''}`, 'data-key-preview': k.id }, shown || k.preview || 'gsk_••••••••••••'), btn([icon(shown ? 'eyeOff' : 'eye'), shown ? 'Hide' : 'Show'], () => toggleRevealKey(k), { class: 'compact quiet', 'data-action': 'reveal-key', 'data-id': k.id, 'aria-pressed': String(Boolean(shown)), 'aria-label': `${shown ? 'Hide' : 'Show'} ${k.label || ''}`.trim() }));
      const actionCell = el('div', { class: 'row key-actions' },
        btn([icon('copy'), 'Copy key'], () => copyApiKey(k), { class: 'compact', 'data-action': 'copy-key', 'data-id': k.id, disabled: k.copyable === false, title: k.copyable === false ? 'Legacy key stored as hash only; create a new key to copy.' : 'Copy full API key to clipboard' }),
        btn('Revoke', () => revokeKey(k), { class: 'compact danger', 'data-action': 'revoke-key', 'data-id': k.id }));
      return [k.label || '—', secretCell, date(k.createdAt), date(k.lastUsedAt), actionCell];
    }), t('keys')) : empty('No active API keys', 'Create a separate key for each client so you can copy or revoke it independently.'))];
}
function createKey() {
  labelDialog('Create an API key', 'Name the client or tool that will use this key (for example: OpenCode, Pi Agent, or Cursor).', '', 'Create key', async label => {
    const epoch = S.epoch; const result = await api('/keys', { method: 'POST', data: { label } }); if (epoch !== S.epoch || !S.authenticated) return false;
    if (!result.key || !result.id) throw { code: 'INVALID_RESPONSE' };
    const secret = String(result.key);
    const secretNode = el('pre', { id: 'created-key-secret', tabindex: '0', 'aria-label': 'API key secret' }, secret);
    openDialog('API key ready', 'Copy this key into your client. You can also copy or reveal it anytime from API keys on this gateway; it is not written to browser storage, diagnostics, URLs or examples.', el('div', { class: 'form-stack' }, DEMO && badge('SYNTHETIC DEMO KEY · NOT VALID', 'amber'), el('div', { class: 'dialog-context' }, el('strong', {}, label)), secretNode, btn([icon('copy'), 'Copy API key'], () => copy(secret), { id: 'copy-created-key' }), btn('Continue to client setup', () => { closeDialog(); goto('models'); }, { id: 'continue-key-setup', class: 'primary' })), null);
    D.cleanup = () => { secretNode.textContent = ''; }; toast('API key created.');
    await refresh(); return false;
  });
}
function revokeKey(key) {
  confirmDialog('Revoke this API key?', 'Clients using this key will lose access. This cannot be undone. Create a replacement first if uninterrupted access is needed.', key.preview ? `${key.label} · ${key.preview}` : key.label, async () => { revealedKeys.delete(key.id); await api(`/keys/${encodeURIComponent(key.id)}`, { method: 'DELETE' }); await mutationDone('API key revoked.'); }, 'Revoke key', true);
}
