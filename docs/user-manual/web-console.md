# Web console

The adapter can serve a small web console at `/ui/` to manage topics, publish and read events, and manage
subscriptions. It uses the same [REST API](../specs/api.md) as any other client, so permissions, tenancy, quotas and
callback checks apply unchanged.

The console is **off by default**. Enable it with:

```bash
TMF688_UI_ENABLED=true        # or tmf688.ui.enabled=true
```

The demo stack of [Getting started](getting-started.md) has it on: open <http://localhost:8080/ui/>.

## Topics

The first page lists topics, 50 at a time. **Find** looks up a topic by its exact name. **Create topic** accepts
letters, digits, `.`, `_`, `-` and spaces, then opens the new topic. `contentQuery` and `headerQuery` can only be set
through the API.

Click a topic to open it. **Delete topic** asks for confirmation and is refused (409) while the topic has
subscriptions.

## Events

- **Filter** uses the [filter grammar](subscriptions.md#filter-grammar), for example
  `eventType=ProductCreateEvent&domain!=Internal`. An empty filter shows everything.
- **Limit** is the number of events returned, newest first.
- **Get event** looks up one event by its id.
- Click the id in the last column to see the whole event.

As with the API, only the [recent tail of the topic](topics-and-events.md#reading-recent-events) is visible. The list
does not refresh by itself: press **Load**.

## Publish

Edit the JSON and press **Publish event**. `eventType` and `event` (an object) are mandatory. The stored event, with
the values filled by the server, is shown below the form.

## Subscriptions

Enter a callback URL, optionally a filter, and press **Subscribe**. The callback rules and what a listener must do are
described in [Subscriptions](subscriptions.md). In the demo stack, `http://listener:8080/listener` is the echo listener.

**Status** is the state of the Kafka Connect connector (`RUNNING`, `PAUSED`, `FAILED`, `UNASSIGNED`, `UNKNOWN`). Press
**Refresh** to read it again. A subscription only receives events published after it started consuming.
`RUNNING` does not mean the listener accepts events: failed deliveries are [dead-lettered](../operations.md#monitoring).

## Retries

The console sends an [`Idempotency-Key`](idempotency.md) with every creation. If a request fails, pressing the button
again with the same content is a safe retry. After a success, pressing it again is a new request, so **Publish event**
twice publishes two events (unless the JSON carries its own `id`, which both then share).

## Signing in

With [authentication](authentication.md) on, there are two ways to sign in. In both, an action that your token does not
permit gets a 403.

### With your identity provider

When the operator has [configured it](#configuring-sign-in), press **Sign in**. You log in at your identity provider and
come back to the page you were on. **Sign out** ends the session in the console and, if the provider supports it, there
too.

The console renews its access token while you use it. When the session ends you are asked to sign in again; the page is
left as it is, so copy anything you typed first.

With the demo stack, use `console-admin` / `console-admin` (everything) or `console-reader` / `console-reader`
(topics and events, read only).

### With a pasted token

Otherwise the header shows an **Access token** field. Get a token from your identity provider, paste it and press
**Apply**. It is not renewed: paste a new one when requests start answering 401. For example, with the Keycloak demo
realm:

```bash
curl -s http://localhost:8180/realms/tmf688/protocol/openid-connect/token \
  -d grant_type=client_credentials -d client_id=tmf688-admin -d client_secret=tmf688-admin-secret | jq -r .access_token
```

With [multi-tenancy](multi-tenancy.md) and the `header` strategy, a **Tenant** field appears; its value is sent in the
configured header. This does not change the rule of that strategy: only a trusted gateway may reach the adapter, and the
gateway decides the header. With the `claim` strategy the tenant comes from the token.

Tokens and tenant are kept in the browser tab (session storage) and are gone when it is closed.

## Configuring sign-in

The console signs users in with the OpenID Connect authorization code flow and PKCE. Register a client at your provider:

- **public** (no secret), authorization code flow with PKCE (`S256`), refresh tokens allowed;
- redirect URI, also after logout: `https://<public host>/<gateway prefix, if any>/ui/index.html`;
- allowed web origin (CORS): `https://<public host>`;
- access tokens with the audience and permissions described in [Authentication](authentication.md).

| Property (`tmf688.ui.oidc.*`) | Environment variable | Default |
|---|---|---|
| `client-id` | `TMF688_UI_OIDC_CLIENT_ID` | blank: users paste a token |
| `scope` | `TMF688_UI_OIDC_SCOPE` | `openid profile` |
| `extra-origins` | `TMF688_UI_OIDC_EXTRA_ORIGINS` | none |

- The provider is `tmf688.security.issuer-uri`, which browsers must be able to reach.
- If permissions are read from the `scope` claim (the default), add them to `scope`, for example
  `openid profile tmf688:read tmf688:publish`. Some providers only issue refresh tokens with `offline_access`.
- Set `extra-origins` when the token endpoint is not on the issuer's origin: the browser blocks it otherwise.
- Serve the console over HTTPS. Browsers only offer the cryptography that PKCE needs there and on `localhost`.

## Security notes

- The console files and `/ui/config.json` are public, even with authentication on. They contain no data: the file says
  whether authentication is on, the tenant header name, the event limits and the issuer, client id and scope for sign-in.
- Use TLS: the token is sent with every request.
- Pages carry a Content Security Policy that only allows the adapter's own origin and, for sign-in requests, the identity
  provider's.
- With sign-in, the refresh token is in the browser tab too. Give the console client short sessions and, if your
  provider supports it, refresh token rotation.
- Behind a gateway, route `/ui/` and `/tmf-api/` under the same prefix: the console calls the API by relative URL.
