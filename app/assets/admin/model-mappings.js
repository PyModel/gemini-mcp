/* Model mapping on the Models view: aliases that every API rewrites to a served model before routing. Shares the single admin script scope. */
const MAX_MODEL_ALIAS_LENGTH = 128;
const mappingPath = alias => `/model-mappings/${encodeURIComponent(alias)}`;
function modelMappingsPanel() {
  const list = S.modelMappings;
  const add = btn([icon('plus'), 'Add mapping'], () => editModelMapping(), { id: 'add-model-mapping', class: 'compact', disabled: !Array.isArray(list) });
  const content = !Array.isArray(list)
    ? (S.loading ? el('div', { class: 'loading' }, t('loading')) : empty('Mappings not loaded', 'Refresh to retry.'))
    : list.length
      ? table(['Alias', 'Target model', 'Actions'], list.map(m => [mono(m.alias), mono(m.target), el('div', { class: 'row key-actions' },
        btn('Edit', () => editModelMapping(m), { class: 'compact', 'data-action': 'edit-model-mapping', 'data-alias': m.alias, 'aria-label': `Edit mapping ${m.alias}` }),
        btn('Delete', () => deleteModelMapping(m), { class: 'compact danger', 'data-action': 'delete-model-mapping', 'data-alias': m.alias, 'aria-label': `Delete mapping ${m.alias}` }))]), 'Model mappings')
      : empty('No model mappings', 'Map a model name your clients already send, such as gpt-4o, to a model this gateway serves.');
  return panel('Model mapping', 'A request that names an alias runs on its target model. A @think= suffix on the request still applies, and key model limits check the target.', content, add, { id: 'model-mappings' });
}
function editModelMapping(m = null) {
  const alias = el('input', { id: 'mapping-alias', required: true, maxlength: String(MAX_MODEL_ALIAS_LENGTH), autocomplete: 'off', spellcheck: 'false', value: m?.alias || '', readonly: Boolean(m), placeholder: 'gpt-4o' });
  const target = el('input', { id: 'mapping-target', required: true, autocomplete: 'off', spellcheck: 'false', value: m?.target || '', list: 'mapping-target-models', placeholder: 'gemini-carbon@think=high' });
  const models = el('datalist', { id: 'mapping-target-models' }, (S.overview?.models || []).map(id => el('option', { value: id })));
  openDialog(m ? 'Edit model mapping' : 'Add a model mapping', 'The target must be a model this gateway serves. Add @think=low, medium or high to set its thinking level.', el('div', { class: 'form-stack' },
    el('label', {}, 'Alias', alias, el('span', { class: 'help' }, m ? 'To rename an alias, delete it and add a new mapping.' : 'Up to 128 printable ASCII characters, matched without regard to case. Native model names are reserved.')),
    el('label', {}, 'Target model', target, models)), async () => {
    const name = alias.value.trim(), to = target.value.trim();
    if (!name) { alias.setCustomValidity('Enter an alias.'); alias.reportValidity(); return false; }
    if (!to) { target.setCustomValidity('Enter a target model.'); target.reportValidity(); return false; }
    if (m && to === m.target) { toast('No changes to save.'); return undefined; }
    await api(mappingPath(name), { method: 'PUT', data: { target: to } });
    await mutationDone(m ? 'Model mapping updated.' : 'Model mapping added.');
    return undefined;
  }, m ? 'Save mapping' : 'Add mapping');
  for (const input of [alias, target]) input.addEventListener('input', () => input.setCustomValidity(''));
  (m ? target : alias).focus();
}
function deleteModelMapping(m) {
  confirmDialog('Delete this model mapping?', 'Clients that send this alias will get an unsupported model error.', `${m.alias} → ${m.target}`, async () => { await api(mappingPath(m.alias), { method: 'DELETE' }); await mutationDone('Model mapping deleted.'); }, 'Delete mapping', true);
}
