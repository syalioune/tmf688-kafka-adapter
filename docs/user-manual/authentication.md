# Authentication

With `tmf688.security.enabled=true` the adapter is an OAuth 2.0 resource server: every call needs a JWT access token
from your OpenID Connect provider.

| Operation | Required claim value (default) |
|---|---|
| `GET` topics and events | `tmf688:read` |
| `POST` events | `tmf688:publish` |
| Everything under `/hub` (API level and per topic), reads included | `tmf688:subscribe` |
| `POST` / `DELETE` topics | `tmf688:admin` |
| `/actuator/prometheus` | `tmf688:metrics` |

The [web console](web-console.md#signing-in) files are public when it is enabled; its API calls need a token like any
other. It can [sign users in](web-console.md#configuring-sign-in) with the same issuer.

The values are independent: a caller that publishes and reads needs both. There is no per-topic or per-owner
permission. Permissions apply within a tenant when multi-tenancy is on.

| Property (`tmf688.security.*`) | Environment variable | Default |
|---|---|---|
| `enabled` | `TMF688_SECURITY_ENABLED` | `false` |
| `issuer-uri` | `TMF688_OIDC_ISSUER_URI` | required when enabled |
| `jwk-set-uri` | `TMF688_OIDC_JWK_SET_URI` | discovered from the issuer |
| `audience` | `TMF688_OIDC_AUDIENCE` | not checked (set it) |
| `authorities-claim` | `TMF688_OIDC_AUTHORITIES_CLAIM` | `scope`; Keycloak realm roles: `realm_access.roles` |
| `authorities.read` / `publish` / `subscribe` / `admin` / `metrics` | — | the values above |
| `jws-algorithms` | — | `RS256` |
| `public-paths` | — | health, info and the API documentation |

## Try it with Keycloak

Authentication is off by default in the adapter, and on in the demo stack of [Getting started](getting-started.md).

```bash
docker compose -f deploy/docker-compose.yml up -d --build

TOKEN=$(curl -s http://localhost:8180/realms/tmf688/protocol/openid-connect/token \
  -d grant_type=client_credentials -d client_id=tmf688-admin -d client_secret=tmf688-admin-secret | jq -r .access_token)
curl -s -H "Authorization: Bearer $TOKEN" http://localhost:8080/tmf-api/event/v4/topic

deploy/smoke-test.sh
```

The demo realm (`deploy/keycloak/tmf688-realm.json`) has three confidential clients,
`tmf688-admin` (all permissions), `tmf688-reader` (read only) and `tmf688-metrics` (scrape only). Their secrets are `<client>-secret`.
The public client `tmf688-console` signs in the users `console-admin` and `console-reader` of the web console (the
password is the user name).
The Keycloak console is at <http://localhost:8180> (`admin` / `admin`). Never reuse any of this outside a local demo.
