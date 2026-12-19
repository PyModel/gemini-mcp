// Shared select-only combobox. Focus stays on the trigger while its listbox is open.
const selectNames = {
  'demo-scenario': 'Preview scenario',
  'account-status': 'Account status',
  'account-test-model': 'Gemini test model',
  'request-status': 'Request status',
  'request-key': 'Request caller key',
  'request-model': 'Request model',
  'request-account': 'Request account',
  'request-path': 'Request endpoint',
  'request-sort': 'Sort requests',
  'request-page-size': 'Rows per page',
  'client-model': 'Client model',
  'playground-model': 'Request model',
};
const selectListbox = el('div', { id: 'ui-select-listbox', class: 'ui-select-menu', role: 'listbox', hidden: true });
document.body.append(selectListbox);
let activeSelect = null;

function closeSelectMenu(restoreFocus = false) {
  const session = activeSelect;
  if (!session) return;
  activeSelect = null;
  session.listeners.abort();
  session.observer.disconnect();
  cancelAnimationFrame(session.frame);
  session.control.button.setAttribute('aria-expanded', 'false');
  session.control.button.removeAttribute('aria-activedescendant');
  if (typeof selectListbox.hidePopover === 'function' && selectListbox.hasAttribute('popover')) {
    try { selectListbox.hidePopover(); } catch { /* A removed or already closed layer needs no further dismissal. */ }
  }
  selectListbox.hidden = true;
  selectListbox.replaceChildren();
  selectListbox.removeAttribute('popover');
  delete selectListbox.dataset.layer;
  if (selectListbox.parentElement !== document.body) document.body.append(selectListbox);
  if (restoreFocus && session.control.button.isConnected && !session.control.button.disabled) session.control.button.focus({ preventScroll: true });
}

function selectMenuIsOpen() { return activeSelect !== null; }

function updateSelectHighlight(session, scroll = false) {
  if (session !== activeSelect) return;
  session.rows.forEach((row, index) => {
    row.setAttribute('aria-selected', String(index === session.control.selectedIndex));
    row.dataset.active = String(index === session.activeIndex);
  });
  const row = session.rows[session.activeIndex];
  if (!row) { session.control.button.removeAttribute('aria-activedescendant'); return; }
  session.control.button.setAttribute('aria-activedescendant', row.id);
  if (!scroll) return;
  const top = row.offsetTop, bottom = top + row.offsetHeight;
  if (top < selectListbox.scrollTop + 8) selectListbox.scrollTop = Math.max(0, top - 8);
  else if (bottom > selectListbox.scrollTop + selectListbox.clientHeight - 8) selectListbox.scrollTop = bottom - selectListbox.clientHeight + 8;
}

function positionSelectMenu(session) {
  if (session !== activeSelect) return;
  const trigger = session.control.button;
  if (!trigger.isConnected || trigger.disabled || !trigger.getClientRects().length) { closeSelectMenu(); return; }
  const rect = trigger.getBoundingClientRect(), viewport = window.visualViewport;
  const leftEdge = viewport?.offsetLeft || 0, topEdge = viewport?.offsetTop || 0;
  const width = viewport?.width || window.innerWidth, height = viewport?.height || window.innerHeight;
  const padding = 12, gap = 8;
  if (rect.bottom < topEdge || rect.top > topEdge + height) { closeSelectMenu(); return; }
  const rootSize = parseFloat(getComputedStyle(document.documentElement).fontSize);
  const menuWidth = Math.max(0, Math.min(Math.max(rect.width, rootSize * 15.25), 440, width - padding * 2));
  selectListbox.style.width = `${menuWidth}px`;
  selectListbox.style.maxHeight = `${Math.max(0, height - padding * 2)}px`;
  const menuStyle = getComputedStyle(selectListbox);
  const borderHeight = parseFloat(menuStyle.borderTopWidth) + parseFloat(menuStyle.borderBottomWidth);
  const desired = Math.min(selectListbox.scrollHeight + borderHeight, rootSize * 23);
  const below = topEdge + height - rect.bottom - padding - gap;
  const above = rect.top - topEdge - padding - gap;
  const opensAbove = below < Math.min(desired, 180) && above > below;
  const menuHeight = Math.max(0, Math.min(desired, opensAbove ? above : below, height - padding * 2));
  const aligned = getComputedStyle(trigger).direction === 'rtl' ? rect.right - menuWidth : rect.left;
  const left = Math.max(leftEdge + padding, Math.min(aligned, leftEdge + width - menuWidth - padding));
  const top = Math.max(topEdge + padding, Math.min(opensAbove ? rect.top - gap - menuHeight : rect.bottom + gap, topEdge + height - menuHeight - padding));
  selectListbox.style.left = `${Math.round(left)}px`;
  selectListbox.style.top = `${Math.round(top)}px`;
  selectListbox.style.maxHeight = `${Math.floor(menuHeight)}px`;
  selectListbox.dataset.placement = opensAbove ? 'above' : 'below';
  selectListbox.style.visibility = 'visible';
}

function commitSelectOption(session, index) {
  if (session !== activeSelect || !session.control.options[index] || session.control.button.disabled) return;
  const control = session.control, next = control.options[index].value;
  const changed = control.button.value !== next || control.selectedIndex < 0;
  control.button.value = next;
  closeSelectMenu(true);
  if (!changed) return;
  control.button.dispatchEvent(new Event('input', { bubbles: true }));
  control.button.dispatchEvent(new Event('change', { bubbles: true }));
}

function openSelectMenu(control, initialIndex = control.selectedIndex) {
  if (control.button.disabled || !control.button.isConnected || !control.options.length) return;
  closeSelectMenu();
  const listeners = new AbortController();
  const session = {
    control, listeners, rows: [], activeIndex: initialIndex < 0 ? 0 : initialIndex,
    buffer: '', typedAt: 0, frame: 0, observer: null,
  };
  session.observer = new MutationObserver(() => {
    const modal = document.querySelector('dialog[open]');
    if (!control.button.isConnected || control.button.disabled || !selectListbox.isConnected || control.button.closest('[inert]') || (modal && !modal.contains(control.button))) closeSelectMenu();
  });
  activeSelect = session;
  selectListbox.setAttribute('aria-label', control.button.getAttribute('aria-label') || 'Options');
  session.rows = control.options.map((option, index) => el('div', {
    id: `ui-select-option-${index}`, class: 'ui-select-option', role: 'option',
    'aria-selected': String(index === control.selectedIndex), 'data-index': index,
  }, el('span', { class: 'ui-select-option-label' }, option.label), el('span', { class: 'ui-select-check', 'aria-hidden': 'true' }, icon('check'))));
  selectListbox.replaceChildren(...session.rows);
  (control.button.closest('dialog[open]') || document.body).append(selectListbox);
  selectListbox.hidden = false;
  selectListbox.style.visibility = 'hidden';
  selectListbox.scrollTop = 0;
  selectListbox.dataset.layer = 'fallback';
  if (typeof selectListbox.showPopover === 'function') {
    selectListbox.setAttribute('popover', 'manual');
    try { selectListbox.showPopover(); selectListbox.dataset.layer = 'native'; }
    catch { selectListbox.removeAttribute('popover'); }
  }
  control.button.setAttribute('aria-expanded', 'true');
  control.button.focus({ preventScroll: true });
  positionSelectMenu(session);
  if (activeSelect !== session) return;
  updateSelectHighlight(session, true);
  const on = (target, type, handler, options = {}) => target.addEventListener(type, handler, { ...options, signal: listeners.signal });
  on(selectListbox, 'pointerdown', event => { if (event.pointerType !== 'touch' && event.button === 0) event.preventDefault(); });
  on(selectListbox, 'pointermove', event => {
    if (event.pointerType === 'touch') return;
    const row = event.target.closest('[role="option"]');
    if (!row || !selectListbox.contains(row)) return;
    session.activeIndex = Number(row.dataset.index); updateSelectHighlight(session);
  });
  on(selectListbox, 'click', event => {
    const row = event.target.closest('[role="option"]');
    if (row && selectListbox.contains(row)) commitSelectOption(session, Number(row.dataset.index));
  });
  on(document, 'pointerdown', event => {
    if (!control.button.contains(event.target) && !selectListbox.contains(event.target)) closeSelectMenu();
  }, { capture: true });
  on(document, 'focusin', event => {
    if (!control.button.contains(event.target) && !selectListbox.contains(event.target)) closeSelectMenu();
  });
  on(selectListbox, 'toggle', event => {
    if (event.newState === 'closed' && activeSelect === session && !selectListbox.matches(':popover-open')) closeSelectMenu();
  });
  const reposition = event => {
    if (event?.target === selectListbox) return;
    cancelAnimationFrame(session.frame);
    session.frame = requestAnimationFrame(() => positionSelectMenu(session));
  };
  on(window, 'resize', reposition);
  on(window, 'scroll', reposition, { capture: true, passive: true });
  if (window.visualViewport) {
    on(window.visualViewport, 'resize', reposition);
    on(window.visualViewport, 'scroll', reposition, { passive: true });
  }
  on(window, 'hashchange', () => closeSelectMenu());
  on(window, 'pagehide', () => closeSelectMenu());
  on(document, 'visibilitychange', () => { if (document.hidden) closeSelectMenu(); });
  session.observer.observe(document.body, { subtree: true, childList: true, attributes: true, attributeFilter: ['disabled', 'open', 'inert'] });
}

function selectTypeahead(session, key) {
  const now = performance.now();
  session.buffer = now - session.typedAt > 700 ? key : session.buffer + key;
  session.typedAt = now;
  const repeated = [...session.buffer].every(character => character === session.buffer[0]);
  const query = (repeated ? key : session.buffer).toLocaleLowerCase();
  const start = repeated ? session.activeIndex + 1 : session.activeIndex;
  for (let offset = 0; offset < session.control.options.length; offset++) {
    const index = (start + offset) % session.control.options.length;
    if (session.control.options[index].label.toLocaleLowerCase().startsWith(query)) {
      session.activeIndex = index; updateSelectHighlight(session, true); return;
    }
  }
}

function selectKeydown(control, event) {
  if (control.button.disabled || event.isComposing) return;
  let session = activeSelect?.control === control ? activeSelect : null;
  const key = event.key;
  if (key === 'Tab') { if (session) closeSelectMenu(); return; }
  if (key === 'Escape') {
    if (session) { event.preventDefault(); event.stopPropagation(); closeSelectMenu(true); }
    return;
  }
  if (event.metaKey || event.ctrlKey) return;
  if (event.altKey && key === 'ArrowUp') {
    if (session) { event.preventDefault(); closeSelectMenu(true); }
    return;
  }
  if (event.altKey && key !== 'ArrowDown') return;
  const printable = key.length === 1 && key !== ' ' && !event.altKey;
  if (!['ArrowDown', 'ArrowUp', 'Home', 'End', 'Enter', ' ', 'PageDown', 'PageUp'].includes(key) && !printable) return;
  event.preventDefault();
  if (!session) {
    const index = key === 'Home' ? 0 : key === 'End' ? control.options.length - 1 : control.selectedIndex < 0 && key === 'ArrowUp' ? control.options.length - 1 : control.selectedIndex;
    openSelectMenu(control, index);
    session = activeSelect;
    if (printable && session) selectTypeahead(session, key);
    return;
  }
  if (key === 'Enter' || key === ' ') { commitSelectOption(session, session.activeIndex); return; }
  if (printable) { selectTypeahead(session, key); return; }
  if (key === 'Home') session.activeIndex = 0;
  else if (key === 'End') session.activeIndex = control.options.length - 1;
  else if (key === 'ArrowDown' || key === 'PageDown') session.activeIndex = Math.min(control.options.length - 1, session.activeIndex + (key === 'PageDown' ? 5 : 1));
  else if (key === 'ArrowUp' || key === 'PageUp') session.activeIndex = Math.max(0, session.activeIndex - (key === 'PageUp' ? 5 : 1));
  updateSelectHighlight(session, true);
}

function createSelectControl(id, options, value, action) {
  const label = el('span', { class: 'ui-select-value' });
  const chevron = svg('svg', { class: 'ui-select-chevron', viewBox: '0 0 20 20', fill: 'none', 'aria-hidden': 'true' }, svg('path', { d: 'm6 8 4 4 4-4', stroke: 'currentColor', 'stroke-width': '1.7', 'stroke-linecap': 'round', 'stroke-linejoin': 'round' }));
  const button = el('button', {
    id, type: 'button', class: 'ui-select', role: 'combobox', 'aria-haspopup': 'listbox',
    'aria-expanded': 'false', 'aria-controls': selectListbox.id,
    ...(selectNames[id] ? { 'aria-label': selectNames[id] } : {}),
  }, label, chevron);
  const control = { button, options: options.map(([option, text]) => ({ value: String(option), label: String(text) })), selectedIndex: -1 };
  Object.defineProperty(button, 'value', {
    configurable: true,
    get: () => control.options[control.selectedIndex]?.value || '',
    set: next => {
      control.selectedIndex = control.options.findIndex(option => option.value === String(next ?? ''));
      label.textContent = control.options[control.selectedIndex]?.label || 'Choose an option';
      button.dataset.placeholder = String(control.selectedIndex < 0);
      if (activeSelect?.control === control) {
        activeSelect.activeIndex = Math.max(0, control.selectedIndex);
        updateSelectHighlight(activeSelect, true);
      }
    },
  });
  button.value = value;
  if (!control.options.length) button.disabled = true;
  button.addEventListener('click', () => { if (activeSelect?.control === control) closeSelectMenu(true); else openSelectMenu(control); });
  button.addEventListener('keydown', event => selectKeydown(control, event));
  button.addEventListener('change', () => action(button.value));
  if (!selectNames[id]) queueMicrotask(() => {
    const parent = button.closest('label');
    if (!parent || button.hasAttribute('aria-label')) return;
    const copy = parent.cloneNode(true); copy.querySelector('.ui-select')?.remove();
    const name = copy.textContent.trim();
    if (name) button.setAttribute('aria-label', name);
  });
  return button;
}
