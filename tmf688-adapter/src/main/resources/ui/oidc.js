// OpenID Connect sign-in for the console: authorization code flow with PKCE, as a public client, and token renewal.
// No DOM access here: everything the browser provides is passed in, so that `node --test` can run it.

const SESSION = 'tmf688.session';
const PENDING = 'tmf688.signin';
const LEEWAY_MS = 30_000; // renew a little early, so that a token does not expire on its way to the adapter

const base64url = bytes => btoa(String.fromCharCode(...bytes))
  .replaceAll('+', '-').replaceAll('/', '_').replaceAll('=', '');

const random = () => base64url(crypto.getRandomValues(new Uint8Array(32)));

export async function challengeOf(verifier) {
  const digest = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(verifier));
  return base64url(new Uint8Array(digest));
}

/** Name to display. The ID token is not verified: nothing is decided on it, the adapter checks the access token. */
function nameIn(idToken) {
  try {
    const payload = atob(idToken.split('.')[1].replaceAll('-', '+').replaceAll('_', '/'));
    const claims = JSON.parse(new TextDecoder().decode(Uint8Array.from(payload, c => c.charCodeAt(0))));
    return String(claims.preferred_username || claims.name || claims.email || claims.sub || '');
  } catch {
    return '';
  }
}

/**
 * @param provider { issuer, clientId, scope } from config.json
 * @param redirectUri page the provider sends the user back to, after sign-in and sign-out
 * @param storage { get(key), set(key, value), remove(key) } on strings, private to the browser tab
 * @param navigate leaves the page for a URL
 * @param onChange called when the user is signed in or out
 */
export function createSession({ provider, redirectUri, storage, navigate, onChange = () => {},
  http = (...args) => fetch(...args), now = () => Date.now() }) {

  let metadata = null;
  let renewal = null; // the one in progress, shared by concurrent requests
  let session = read(SESSION);
  if (session && (session.issuer !== provider.issuer || session.clientId !== provider.clientId)) {
    session = null; // tokens of another configuration must not be sent to this provider
    storage.remove(SESSION);
  }

  function read(key) {
    try { return JSON.parse(storage.get(key)) || null; } catch { return null; }
  }

  function change(value) {
    session = value;
    if (value) storage.set(SESSION, JSON.stringify(value)); else storage.remove(SESSION);
    onChange();
  }

  async function discover() {
    if (metadata) return metadata;
    let found;
    try {
      const response = await http(`${provider.issuer.replace(/\/$/, '')}/.well-known/openid-configuration`);
      if (!response.ok) throw new Error();
      found = await response.json();
    } catch {
      throw new Error('The identity provider could not be reached');
    }
    if (found.issuer !== provider.issuer || !found.authorization_endpoint || !found.token_endpoint) {
      throw new Error('The identity provider does not match the configured issuer');
    }
    return metadata = found;
  }

  /** @throws Error with `code` set to the OAuth error code when the provider refused */
  async function requestTokens(parameters, previous = {}) {
    const { token_endpoint: endpoint } = await discover();
    const requestedAt = now();
    let response;
    let body = null;
    try {
      response = await http(endpoint, {
        method: 'POST',
        body: new URLSearchParams({ ...parameters, client_id: provider.clientId }),
        cache: 'no-store',
        credentials: 'omit'
      });
      body = await response.json();
    } catch {
      if (!response) throw new Error('The identity provider could not be reached');
    }
    if (!response.ok || !body?.access_token) {
      const error = new Error(`The identity provider refused: ${
        body?.error_description || body?.error || response.status}`);
      error.code = body?.error;
      throw error;
    }
    return {
      issuer: provider.issuer,
      clientId: provider.clientId,
      accessToken: body.access_token,
      // A provider that does not rotate refresh tokens leaves them out of the answer.
      refreshToken: body.refresh_token || previous.refreshToken,
      idToken: body.id_token || previous.idToken,
      expiresAt: body.expires_in ? requestedAt + body.expires_in * 1000 : null
    };
  }

  const validFor = ms => session.expiresAt === null || now() + ms < session.expiresAt;

  function expired() {
    change(null);
    return new Error('Your session has expired: sign in again');
  }

  function renew() {
    renewal ??= (async () => {
      const before = session;
      try {
        const renewed = await requestTokens(
          { grant_type: 'refresh_token', refresh_token: before.refreshToken }, before);
        if (session !== before) throw new Error('Signed out');
        change(renewed);
        return renewed.accessToken;
      } catch (e) {
        if (session === before && e.code === 'invalid_grant') throw expired();
        throw e;
      }
    })().finally(() => { renewal = null; });
    return renewal;
  }

  return {
    get signedIn() { return session !== null; },
    get user() { return session?.idToken ? nameIn(session.idToken) : ''; },

    /** Leaves for the login page. `returnTo` is given back by `complete`. */
    async signIn(returnTo) {
      if (!globalThis.crypto?.subtle) throw new Error('Signing in needs HTTPS (or localhost)');
      const { authorization_endpoint: endpoint } = await discover();
      const pending = { state: random(), verifier: random(), returnTo };
      storage.set(PENDING, JSON.stringify(pending));
      const url = new URL(endpoint);
      for (const [name, value] of Object.entries({
        response_type: 'code',
        client_id: provider.clientId,
        redirect_uri: redirectUri,
        scope: provider.scope,
        state: pending.state,
        code_challenge: await challengeOf(pending.verifier),
        code_challenge_method: 'S256'
      })) url.searchParams.set(name, value);
      navigate(url.href);
    },

    /** Handles the return from the login page. @return the `returnTo` of `signIn` */
    async complete(search) {
      const answer = new URLSearchParams(search);
      const pending = read(PENDING);
      storage.remove(PENDING); // single use
      // Checked first: without it, a crafted link could sign the user in as someone else or display its own text.
      if (!pending || answer.get('state') !== pending.state) {
        throw new Error('This sign-in was not started from this tab: sign in again');
      }
      const issuer = answer.get('iss'); // RFC 9207
      if (issuer !== null && issuer !== provider.issuer) {
        throw new Error('The sign-in answer comes from another identity provider');
      }
      if (answer.has('error')) {
        throw new Error(`Sign-in failed: ${answer.get('error_description') || answer.get('error')}`);
      }
      change(await requestTokens({
        grant_type: 'authorization_code',
        code: answer.get('code') ?? '',
        redirect_uri: redirectUri,
        code_verifier: pending.verifier
      }));
      return pending.returnTo;
    },

    /** @return a token to send now, renewed first when it is about to expire */
    async accessToken() {
      if (!session) throw new Error('Sign in to continue');
      if (validFor(LEEWAY_MS)) return session.accessToken;
      if (!session.refreshToken) {
        if (validFor(0)) return session.accessToken;
        throw expired();
      }
      try {
        return await renew();
      } catch (e) {
        if (session && validFor(0)) return session.accessToken; // the next request tries again
        throw e;
      }
    },

    /** @return another token after the adapter answered 401 to `rejected`, or null when there is none */
    async replace(rejected) {
      if (!session) return null;
      if (session.accessToken !== rejected) return session.accessToken; // renewed in the meantime
      return session.refreshToken ? renew() : null;
    },

    /** Forgets the tokens, then ends the session of the provider when it supports it. */
    async signOut() {
      const idToken = session?.idToken;
      change(null);
      const { end_session_endpoint: endpoint } = await discover();
      if (!endpoint) return;
      const url = new URL(endpoint);
      url.searchParams.set('client_id', provider.clientId);
      url.searchParams.set('post_logout_redirect_uri', redirectUri);
      if (idToken) url.searchParams.set('id_token_hint', idToken);
      navigate(url.href);
    }
  };
}
