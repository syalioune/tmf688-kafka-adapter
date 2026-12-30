// TMF688 console. Talks only to the public API of the adapter that serves it, and to the identity provider (oidc.js).
// All values coming from the server are inserted as text, never as HTML.

import { createSession } from './oidc.js';

const API = new URL('../tmf-api/event/v4', location.href).href;
const PAGE = 50;

const view = document.getElementById('view');
let settings = { securityEnabled: false, defaultEventLimit: 50, maxEventLimit: 500 };
let session = null; // set when users sign in; otherwise the token, if any, is pasted
let generation = 0; // lets a slow response of a page that was left be dropped

// ---------------------------------------------------------------- helpers

function el(tag, attributes = {}, ...children) {
  const node = document.createElement(tag);
  for (const [name, value] of Object.entries(attributes)) {
    if (name.startsWith('on')) {
      node.addEventListener(name.slice(2), value);
    } else if (value !== false && value !== undefined && value !== null) {
      node.setAttribute(name, value === true ? '' : value);
    }
  }
  node.append(...children.filter(c => c !== undefined && c !== null && c !== false));
  return node;
}

function field(label, attributes, grow = false) {
  const input = el('input', attributes);
  return { input, node: el('label', grow ? { class: 'grow' } : {}, label, input) };
}

function table(headings, rows, empty) {
  if (rows.length === 0) {
    return el('p', { class: 'muted' }, empty);
  }
  return el('div', { class: 'table' }, el('table', {},
    el('thead', {}, el('tr', {}, ...headings.map(h => el('th', {}, h)))),
    el('tbody', {}, ...rows.map(cells => el('tr', {}, ...cells.map(c => el('td', {}, c)))))));
}

function say(text, isError = false) {
  const box = document.getElementById('message');
  box.textContent = text;
  box.className = isError ? 'error' : '';
  box.hidden = !text;
}

/** Runs a user action: one at a time per control, errors shown in the message bar. */
async function run(control, action) {
  say('');
  if (control) control.disabled = true;
  try {
    await action();
  } catch (e) {
    say(e.message, true);
  } finally {
    if (control) control.disabled = false;
  }
}

function onSubmit(form, action) {
  form.addEventListener('submit', event => {
    event.preventDefault();
    run(form.querySelector('button[type=submit]'), action);
  });
}

function confirmDelete(text) {
  const dialog = document.getElementById('confirm');
  document.getElementById('confirm-text').textContent = text;
  dialog.returnValue = 'cancel';
  dialog.showModal();
  return new Promise(resolve =>
    dialog.addEventListener('close', () => resolve(dialog.returnValue === 'ok'), { once: true }));
}

// ---------------------------------------------------------------- API

function stored(key) {
  try { return sessionStorage.getItem(key) || ''; } catch { return ''; }
}

function store(key, value) {
  try { sessionStorage.setItem(key, value); } catch { /* the value then lasts until reload */ }
}

function forget(key) {
  try { sessionStorage.removeItem(key); } catch { /* nothing was stored */ }
}

const credentials = { token: stored('tmf688.token'), tenant: stored('tmf688.tenant') };

async function call(method, path, { body, key } = {}) {
  const headers = { Accept: 'application/json' };
  if (settings.tenantHeader && credentials.tenant) headers[settings.tenantHeader] = credentials.tenant;
  if (body !== undefined) headers['Content-Type'] = 'application/json';
  if (key) headers['Idempotency-Key'] = key;

  const send = async token => {
    if (token) headers.Authorization = `Bearer ${token}`;
    try {
      return await fetch(API + path, { method, headers, body, cache: 'no-store' });
    } catch {
      throw new Error('The adapter could not be reached');
    }
  };
  const token = session ? await session.accessToken() : settings.securityEnabled && credentials.token;
  let response = await send(token);
  if (response.status === 401 && session) {
    // Nothing was executed, so sending the request again is safe. Once: a new token may be refused too.
    const other = await session.replace(token);
    if (other) response = await send(other);
  }
  const text = await response.text();
  let data = null;
  try { data = text ? JSON.parse(text) : null; } catch { /* a gateway may answer something else */ }
  if (!response.ok) {
    const detail = data && (data.message || data.reason) || response.statusText;
    const code = data && data.code ? ` ${data.code}` : '';
    throw new Error(`${response.status}${code}: ${detail}`);
  }
  return { data, headers: response.headers };
}

function randomKey() {
  // crypto.randomUUID needs a secure context, getRandomValues does not.
  return Array.from(crypto.getRandomValues(new Uint8Array(16)), b => b.toString(16).padStart(2, '0')).join('');
}

/**
 * POST with an Idempotency-Key. The key is kept while the same body fails, so that pressing the button again is a safe
 * retry, and dropped after a success, so that the next press is a new operation.
 */
function creator(path) {
  let pending = null;
  return async value => {
    const body = JSON.stringify(value);
    if (!pending || pending.body !== body) pending = { body, key: randomKey() };
    const result = await call('POST', path, pending);
    pending = null;
    return result.data;
  };
}

const topicPath = id => `/topic/${encodeURIComponent(id)}`;

/** Turns the hub query grammar into a request query string, keeping '&', '=' and '!=' as operators. */
function eventQuery(query) {
  return query.split('&').map(c => c.trim()).filter(Boolean).map(criterion => {
    const parts = /^([^!=]+)(!?=)(.*)$/.exec(criterion);
    return parts
      ? encodeURIComponent(parts[1]) + parts[2] + encodeURIComponent(parts[3])
      : encodeURIComponent(criterion); // the server explains what is wrong with it
  });
}

// ---------------------------------------------------------------- topics

function topicsPage() {
  const current = generation;
  let offset = 0;
  let filter = '';
  const list = el('div');
  const previous = el('button', { type: 'button' }, 'Previous');
  const next = el('button', { type: 'button' }, 'Next');
  const range = el('span', { class: 'muted' });

  async function load() {
    const query = new URLSearchParams({ offset, limit: PAGE });
    if (filter) query.set('name', filter);
    const { data, headers } = await call('GET', `/topic?${query}`);
    if (current !== generation) return;
    const total = Number(headers.get('X-Total-Count') ?? data.length);
    list.replaceChildren(table(['Name', 'Id'], data.map(topic => [
      el('a', { href: `#/topics/${encodeURIComponent(topic.id)}` }, topic.name),
      el('code', {}, topic.id)
    ]), filter ? 'No topic has this name.' : 'No topic yet. Create one above.'));
    range.textContent = data.length ? `${offset + 1}-${offset + data.length} of ${total}` : '';
    previous.disabled = offset === 0;
    next.disabled = offset + data.length >= total;
  }

  previous.addEventListener('click', () => run(null, () => { offset = Math.max(0, offset - PAGE); return load(); }));
  next.addEventListener('click', () => run(null, () => { offset += PAGE; return load(); }));

  const name = field('Name', { required: true, maxlength: 180, pattern: '[A-Za-z0-9._\\- ]+',
    title: "Letters, digits, '.', '_', '-' and spaces" }, true);
  const create = el('form', {}, name.node, el('button', { type: 'submit', class: 'primary' }, 'Create topic'));
  const post = creator('/topic');
  onSubmit(create, async () => {
    const topic = await post({ name: name.input.value });
    location.hash = `#/topics/${encodeURIComponent(topic.id)}`;
  });

  const search = field('Exact name', {}, true);
  const find = el('form', {}, search.node, el('button', { type: 'submit' }, 'Find'));
  onSubmit(find, () => { filter = search.input.value; offset = 0; return load(); });

  view.replaceChildren(
    el('h1', {}, 'Topics'),
    el('section', {}, el('h2', {}, 'New topic'), create),
    el('section', {}, find, list, el('div', { class: 'row' }, previous, next, range)));
  run(null, load);
}

// ---------------------------------------------------------------- one topic

async function topicPage(id, tab) {
  const current = generation;
  view.replaceChildren(el('p', { class: 'muted' }, 'Loading...'));
  let topic;
  try {
    topic = (await call('GET', topicPath(id))).data;
  } catch (e) {
    if (current !== generation) return;
    view.replaceChildren(el('p', {}, el('a', { href: '#/' }, 'Back to topics')));
    say(e.message, true);
    return;
  }
  if (current !== generation) return;

  const remove = el('button', { type: 'button', class: 'danger' }, 'Delete topic');
  remove.addEventListener('click', async () => {
    if (!await confirmDelete(`Delete topic "${topic.name}"?`)) return;
    run(remove, async () => {
      await call('DELETE', topicPath(id));
      location.hash = '#/';
    });
  });

  const tabs = { events: ['Events', eventsTab], publish: ['Publish', publishTab], hubs: ['Subscriptions', hubsTab] };
  const selected = Object.hasOwn(tabs, tab) ? tab : 'events';
  const body = el('div');
  view.replaceChildren(
    el('p', {}, el('a', { href: '#/' }, 'Topics')),
    el('h1', {}, topic.name),
    el('div', { class: 'row' }, el('code', {}, topic.id), remove),
    el('nav', { class: 'tabs' }, ...Object.entries(tabs).map(([name, [label]]) => el('a', {
      href: `#/topics/${encodeURIComponent(id)}/${name}`, 'aria-current': name === selected ? 'page' : null
    }, label))),
    body);
  tabs[selected][1](body, id, current);
}

function eventsTab(body, id, current) {
  const query = field('Filter', { placeholder: 'eventType=ProductCreateEvent&domain!=Internal' }, true);
  const limit = field('Limit', { type: 'number', min: 1, max: settings.maxEventLimit,
    value: settings.defaultEventLimit, required: true });
  const form = el('form', {}, query.node, limit.node, el('button', { type: 'submit', class: 'primary' }, 'Load'));
  const eventId = field('Event id', { required: true }, true);
  const byId = el('form', {}, eventId.node, el('button', { type: 'submit' }, 'Get event'));
  const results = el('div');

  const show = events => results.replaceChildren(table(
    ['Time', 'Type', 'Domain', 'Priority', 'Correlation id', 'Event'],
    events.map(e => [e.eventTime, e.eventType, e.domain, e.priority, e.correlationId,
      el('details', {}, el('summary', {}, String(e.id ?? e.eventId ?? 'show')),
        el('pre', {}, JSON.stringify(e, null, 2)))]
      .map(cell => cell instanceof Node ? cell : String(cell ?? ''))),
    'No recent event matches.'));

  async function load() {
    const params = [`limit=${encodeURIComponent(limit.input.value)}`, ...eventQuery(query.input.value)];
    const { data } = await call('GET', `${topicPath(id)}/event?${params.join('&')}`);
    if (current === generation) show(data);
  }

  onSubmit(form, load);
  onSubmit(byId, async () => {
    const { data } = await call('GET', `${topicPath(id)}/event/${encodeURIComponent(eventId.input.value.trim())}`);
    if (current === generation) show([data]);
  });

  body.replaceChildren(el('section', {}, form, byId,
    el('p', { class: 'muted' }, 'Newest first. Only the recent tail of the topic is searched.'), results));
  run(null, load);
}

function publishTab(body, id) {
  const editor = el('textarea', { spellcheck: 'false', 'aria-label': 'Event JSON' });
  editor.value = JSON.stringify({
    eventType: 'ProductCreateEvent', domain: 'Commercial', priority: '1',
    event: { product: { id: 'P-42' } }
  }, null, 2);
  const result = el('div');
  const form = el('form', {}, editor, el('button', { type: 'submit', class: 'primary' }, 'Publish event'));
  const post = creator(`${topicPath(id)}/event`);
  onSubmit(form, async () => {
    let event;
    try {
      event = JSON.parse(editor.value);
    } catch (e) {
      throw new Error(`Not valid JSON: ${e.message}`);
    }
    result.replaceChildren();
    const stored = await post(event);
    say(`Event ${stored.id} stored`);
    result.replaceChildren(el('pre', {}, JSON.stringify(stored, null, 2)));
  });
  body.replaceChildren(el('section', {},
    el('p', { class: 'muted' }, 'eventType and event are mandatory. Missing id and times are filled by the server.'),
    form, result));
}

function hubsTab(body, id, current) {
  const path = `${topicPath(id)}/hub`;
  const list = el('div');

  async function load() {
    const { data } = await call('GET', path);
    if (current !== generation) return;
    const cells = new Map(data.map(hub => [hub.id, el('span', { class: 'muted' }, '...')]));
    list.replaceChildren(table(['Callback', 'Filter', 'Status', 'Id', ''], data.map(hub => {
      const remove = el('button', { type: 'button', class: 'danger' }, 'Delete');
      remove.addEventListener('click', async () => {
        if (!await confirmDelete(`Delete the subscription of ${hub.callback}?`)) return;
        run(remove, async () => {
          await call('DELETE', `${path}/${encodeURIComponent(hub.id)}`);
          await load();
        });
      });
      return [el('span', { class: 'long' }, hub.callback), el('span', { class: 'long' }, hub.query || '(everything)'), cells.get(hub.id), el('code', {}, hub.id), remove];
    }), 'No subscription on this topic.'));

    // The status is only returned by single hub reads; a few at a time.
    for (let i = 0; i < data.length && current === generation; i += 4) {
      await Promise.all(data.slice(i, i + 4).map(async hub => {
        let status;
        try {
          status = (await call('GET', `${path}/${encodeURIComponent(hub.id)}`)).data.status || 'UNKNOWN';
        } catch {
          status = 'UNKNOWN';
        }
        const cell = cells.get(hub.id);
        cell.textContent = status;
        cell.className = `status-${status}`;
      }));
    }
  }

  const callback = field('Callback URL', { type: 'url', required: true, maxlength: 2048,
    placeholder: 'https://listener.example.com/events' }, true);
  const query = field('Filter (optional)', { maxlength: 2048, placeholder: 'eventType=A,B&domain!=Internal' }, true);
  const form = el('form', {}, callback.node, query.node,
    el('button', { type: 'submit', class: 'primary' }, 'Subscribe'));
  const post = creator(path);
  onSubmit(form, async () => {
    const request = { callback: callback.input.value };
    if (query.input.value.trim()) request.query = query.input.value.trim();
    await post(request);
    form.reset();
    await load();
  });

  const refresh = el('button', { type: 'button' }, 'Refresh');
  refresh.addEventListener('click', () => run(refresh, load));

  body.replaceChildren(
    el('section', {}, el('h2', {}, 'New subscription'), form),
    el('section', {}, refresh, list));
  run(null, load);
}

// ---------------------------------------------------------------- sign-in

function signInPage() {
  const button = el('button', { type: 'button', class: 'primary' }, 'Sign in');
  button.addEventListener('click', () => run(button, () => session.signIn(location.hash)));
  view.replaceChildren(el('h1', {}, 'Sign in'), el('section', {},
    el('p', {}, 'You will be sent to your identity provider and come back to this page.'), button));
}

function showSession() {
  document.getElementById('user').textContent = session.user;
  document.getElementById('sign-in').hidden = session.signedIn;
  document.getElementById('sign-out').hidden = !session.signedIn;
}

/** @return the error of a sign-in that just failed, to be shown once the page is drawn */
async function startSession() {
  const page = location.origin + location.pathname;
  session = createSession({
    provider: settings.signIn,
    redirectUri: page,
    storage: { get: stored, set: store, remove: forget },
    navigate: url => location.assign(url),
    onChange: () => showSession()
  });
  const signIn = document.getElementById('sign-in');
  const signOut = document.getElementById('sign-out');
  signIn.addEventListener('click', () => run(signIn, () => session.signIn(location.hash)));
  signOut.addEventListener('click', () => run(signOut, async () => {
    const leaving = session.signOut();
    route(); // what the user could see goes away at once
    await leaving;
  }));
  document.getElementById('session').hidden = false;
  showSession();

  const answer = new URLSearchParams(location.search);
  if (!answer.has('code') && !answer.has('error')) return null;
  history.replaceState(null, '', page); // keeps the code out of the history and of a reload
  try {
    history.replaceState(null, '', page + await session.complete(answer));
    return null;
  } catch (e) {
    return e;
  }
}

// ---------------------------------------------------------------- start

function route() {
  generation++;
  say('');
  if (session && !session.signedIn) {
    signInPage();
    return;
  }
  const parts = location.hash.replace(/^#\/?/, '').split('/');
  if (parts[0] === 'topics' && parts[1]) {
    let id;
    try { id = decodeURIComponent(parts[1]); } catch { id = parts[1]; }
    topicPage(id, parts[2]);
  } else {
    topicsPage();
  }
}

async function start() {
  try {
    const response = await fetch('config.json', { cache: 'no-store' });
    if (!response.ok) throw new Error();
    settings = await response.json();
  } catch {
    say('The console settings could not be loaded; reload the page', true);
    return;
  }
  const token = document.getElementById('token');
  const tenant = document.getElementById('tenant');
  token.value = credentials.token;
  tenant.value = credentials.tenant;
  document.getElementById('token-field').hidden = !settings.securityEnabled || !!settings.signIn;
  document.getElementById('tenant-field').hidden = !settings.tenantHeader;
  document.getElementById('apply').hidden =
    (!settings.securityEnabled || !!settings.signIn) && !settings.tenantHeader;
  document.getElementById('connection').addEventListener('submit', event => {
    event.preventDefault();
    credentials.token = token.value.trim();
    credentials.tenant = tenant.value.trim();
    store('tmf688.token', credentials.token);
    store('tmf688.tenant', credentials.tenant);
    route(); // reload the page with the new identity
  });
  const failure = settings.signIn ? await startSession() : null;
  window.addEventListener('hashchange', route);
  route();
  if (failure) say(failure.message, true);
}

start();
