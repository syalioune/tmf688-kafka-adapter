// Run with: node --test tmf688-adapter/src/test/js/oidc.test.mjs   (Node 22.7 or later, no dependency)
import assert from 'node:assert/strict';
import { test } from 'node:test';

import { challengeOf, createSession } from '../../main/resources/ui/oidc.js';

const ISSUER = 'https://idp.example.com/realms/demo';
const PAGE = 'https://api.example.com/ui/index.html';
const METADATA = {
  issuer: ISSUER,
  authorization_endpoint: `${ISSUER}/auth?kc=1`,
  token_endpoint: `${ISSUER}/token`,
  end_session_endpoint: `${ISSUER}/logout`
};
const idToken = claims => `h.${Buffer.from(JSON.stringify(claims)).toString('base64url')}.s`;
const json = (body, status = 200) => new Response(JSON.stringify(body), { status });

/** A browser tab and a provider answering token requests with `answers`, in order. */
function tab({ metadata = METADATA, answers = [], entries = new Map() } = {}) {
  const t = { time: 1_000_000, visited: [], requests: [], entries, answers, changes: 0 };
  t.open = (provider = {}) => createSession({
    provider: { issuer: ISSUER, clientId: 'console', scope: 'openid profile', ...provider },
    redirectUri: PAGE,
    storage: {
      get: k => entries.get(k) ?? '', set: (k, v) => entries.set(k, v), remove: k => entries.delete(k)
    },
    navigate: url => t.visited.push(new URL(url)),
    onChange: () => t.changes++,
    now: () => t.time,
    http: async (url, init) => {
      if (url.endsWith('/.well-known/openid-configuration')) return json(metadata);
      assert.equal(url, METADATA.token_endpoint);
      t.requests.push(Object.fromEntries(init.body));
      const answer = t.answers.shift();
      if (!answer) throw new TypeError('network');
      return typeof answer === 'function' ? answer() : answer;
    }
  });
  t.session = t.open();
  return t;
}

const tokens = (n, extra = {}) => json({ access_token: `access-${n}`, refresh_token: `refresh-${n}`,
  id_token: idToken({ preferred_username: 'zoé' }), expires_in: 300, ...extra });

async function signedIn(options = {}) {
  const t = tab({ ...options, answers: [options.first ?? tokens(1), ...options.answers ?? []] });
  await t.session.signIn('#/topics/a');
  const state = t.visited.pop().searchParams.get('state');
  assert.equal(await t.session.complete(`?code=c&state=${state}&iss=${encodeURIComponent(ISSUER)}`), '#/topics/a');
  t.requests.length = 0;
  return t;
}

test('the challenge is the one of RFC 7636 appendix B', async () => {
  assert.equal(await challengeOf('dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk'),
    'E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM');
});

test('signs in with the authorization code flow and PKCE, across a page load', async () => {
  const t = tab({ answers: [tokens(1)] });
  await t.session.signIn('#/topics/a/hubs');
  const { origin, searchParams: q } = t.visited[0];
  assert.equal(origin, 'https://idp.example.com');
  assert.equal(q.get('kc'), '1');
  assert.equal(q.get('response_type'), 'code');
  assert.equal(q.get('client_id'), 'console');
  assert.equal(q.get('redirect_uri'), PAGE);
  assert.equal(q.get('scope'), 'openid profile');
  assert.equal(q.get('code_challenge_method'), 'S256');

  const session = t.open();
  assert.equal(session.signedIn, false);
  assert.equal(await session.complete(`?code=the-code&state=${q.get('state')}`), '#/topics/a/hubs');
  const [request] = t.requests;
  assert.equal(await challengeOf(request.code_verifier), q.get('code_challenge'));
  assert.deepEqual({ ...request, code_verifier: '' }, { grant_type: 'authorization_code', code: 'the-code',
    redirect_uri: PAGE, client_id: 'console', code_verifier: '' });
  assert.equal(session.signedIn, true);
  assert.equal(session.user, 'zoé');
  assert.equal(await session.accessToken(), 'access-1');
  assert.equal(await t.open().accessToken(), 'access-1', 'survives a reload');
});

test('refuses an answer that this tab did not ask for, without showing its text', async () => {
  const t = tab();
  await assert.rejects(t.session.complete('?code=c&state=x'), /not started from this tab/);
  await t.session.signIn('');
  await assert.rejects(t.session.complete('?error=x&error_description=call+me&state=forged'),
    /not started from this tab/);
  await assert.rejects(t.session.complete(`?code=c&state=${t.visited[0].searchParams.get('state')}`),
    /not started from this tab/, 'the state is single use');
  assert.equal(t.requests.length, 0);
});

test('refuses an answer from another issuer and reports a refused login', async () => {
  const t = tab();
  const state = async () => { await t.session.signIn(''); return t.visited.pop().searchParams.get('state'); };
  await assert.rejects(t.session.complete(`?code=c&iss=https://evil.example.com&state=${await state()}`),
    /another identity provider/);
  await assert.rejects(t.session.complete(`?error=access_denied&state=${await state()}`), /access_denied/);
  assert.equal(t.requests.length, 0);
  assert.equal(t.session.signedIn, false);
});

test('refuses metadata of another issuer', async () => {
  const t = tab({ metadata: { ...METADATA, issuer: 'https://evil.example.com' } });
  await assert.rejects(t.session.signIn(''), /does not match/);
  assert.equal(t.visited.length, 0);
});

test('renews once for concurrent requests, shortly before expiry', async () => {
  const t = await signedIn({ answers: [tokens(2)] });
  t.time += 260_000;
  assert.equal(await t.session.accessToken(), 'access-1');
  t.time += 15_000;
  assert.deepEqual(await Promise.all([t.session.accessToken(), t.session.accessToken()]), ['access-2', 'access-2']);
  assert.deepEqual(t.requests, [{ grant_type: 'refresh_token', refresh_token: 'refresh-1', client_id: 'console' }]);
});

test('keeps the refresh token of a provider that does not rotate it', async () => {
  const t = await signedIn({ answers: [json({ access_token: 'access-2', expires_in: 300 }), tokens(3)] });
  t.time += 300_000;
  assert.equal(await t.session.accessToken(), 'access-2');
  assert.equal(t.session.user, 'zoé');
  t.time += 300_000;
  assert.equal(await t.session.accessToken(), 'access-3');
  assert.equal(t.requests[1].refresh_token, 'refresh-1');
});

test('a refused renewal ends the session, an unreachable provider does not', async () => {
  const t = await signedIn({ answers: [] });
  t.time += 280_000;
  assert.equal(await t.session.accessToken(), 'access-1', 'still valid for a few seconds');
  t.time += 20_000;
  await assert.rejects(t.session.accessToken(), /could not be reached/);
  assert.equal(t.session.signedIn, true);
  t.answers.push(json({ error: 'invalid_grant' }, 400));
  await assert.rejects(t.session.accessToken(), /session has expired/);
  assert.equal(t.session.signedIn, false);
  assert.equal(t.entries.size, 0);
});

test('without a refresh token the session ends with the access token', async () => {
  const t = await signedIn({ first: tokens(1, { refresh_token: undefined }) });
  assert.equal(await t.session.replace('access-1'), null);
  t.time += 299_000;
  assert.equal(await t.session.accessToken(), 'access-1');
  t.time += 1_000;
  await assert.rejects(t.session.accessToken(), /session has expired/);
  assert.equal(t.session.signedIn, false);
});

test('replaces a rejected token, unless that was done already', async () => {
  const t = await signedIn({ answers: [tokens(2)] });
  assert.equal(await t.session.replace('access-1'), 'access-2');
  assert.equal(await t.session.replace('access-1'), 'access-2');
  assert.equal(t.requests.length, 1);
});

test('signing out forgets the tokens and ends the provider session', async () => {
  const t = await signedIn();
  await t.session.signOut();
  assert.equal(t.session.signedIn, false);
  assert.equal(t.entries.size, 0);
  const url = t.visited[0];
  assert.equal(url.pathname, '/realms/demo/logout');
  assert.equal(url.searchParams.get('post_logout_redirect_uri'), PAGE);
  assert.ok(url.searchParams.get('id_token_hint'));
  await assert.rejects(t.session.accessToken(), /Sign in to continue/);
});

test('a renewal that ends after signing out does not sign in again', async () => {
  let answer;
  const t = await signedIn({ answers: [() => new Promise(resolve => { answer = resolve; })] });
  t.time += 300_000;
  const token = t.session.accessToken();
  const refused = assert.rejects(token, /Signed out/);
  while (!answer) await new Promise(setImmediate);
  await t.session.signOut();
  answer(tokens(2));
  await refused;
  assert.equal(t.session.signedIn, false);
  assert.equal(t.entries.size, 0);
});

test('tokens of another configuration are dropped', async () => {
  const t = await signedIn();
  assert.equal(t.open({ clientId: 'other' }).signedIn, false);
  assert.equal(t.entries.size, 0);
});
