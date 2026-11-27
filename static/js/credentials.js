(() => {
  const dialog = document.querySelector('#credential-dialog');
  if (!dialog || typeof dialog.showModal !== 'function') return;

  const form = document.querySelector('#credential-form');
  const master = document.querySelector('#reveal-master');
  const submit = form.querySelector('button');
  const close = document.querySelector('#credential-close');
  const error = document.querySelector('#credential-error');
  const result = document.querySelector('#credential-result');
  const value = document.querySelector('#credential-value');
  const label = document.querySelector('#credential-label');
  let trigger, pending, expiry;

  function clear() {
    if (pending) pending.abort();
    pending = null;
    clearTimeout(expiry);
    form.reset();
    form.hidden = false;
    submit.disabled = false;
    result.hidden = true;
    value.textContent = '';
    error.hidden = true;
    error.textContent = '';
  }

  document.querySelectorAll('[data-reveal]').forEach((button) => {
    button.hidden = false;
    button.addEventListener('click', () => {
      clear();
      trigger = button;
      label.textContent = button.dataset.label;
      dialog.showModal();
      master.focus();
    });
  });

  close.addEventListener('click', () => dialog.close());
  dialog.addEventListener('close', () => {
    clear();
    if (trigger) trigger.focus();
  });
  window.addEventListener('pagehide', () => {
    if (dialog.open) dialog.close();
    clear();
  });

  form.addEventListener('submit', async (event) => {
    event.preventDefault();
    if (!trigger || pending) return;
    const body = new URLSearchParams(new FormData(form));
    body.set('kind', trigger.dataset.kind);
    body.set('name', trigger.dataset.name);
    master.value = '';
    submit.disabled = true;
    error.hidden = true;
    const request = new AbortController();
    pending = request;
    try {
      const response = await fetch(form.action, {
        method: 'POST', body, cache: 'no-store', credentials: 'same-origin', signal: request.signal,
      });
      const data = await response.json();
      if (pending !== request || !dialog.open) return;
      if (!response.ok) throw new Error(data.error);
      form.hidden = true;
      value.textContent = data.password;
      result.hidden = false;
      value.focus();
      expiry = setTimeout(() => dialog.close(), 30000);
    } catch (failure) {
      if (pending !== request || !dialog.open) return;
      error.textContent = failure instanceof SyntaxError || failure instanceof TypeError ? dialog.dataset.networkError : failure.message;
      error.hidden = false;
      master.focus();
    } finally {
      if (pending === request) {
        pending = null;
        submit.disabled = false;
      }
    }
  });
})();
