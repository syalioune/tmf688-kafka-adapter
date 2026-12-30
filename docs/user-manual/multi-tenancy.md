# Multi-tenancy

With `tmf688.tenancy.enabled=true`, tenants share the adapter, Kafka and Connect, but each one only sees its own topics,
events and hubs. Anything that belongs to another tenant answers 404, and a request without a usable tenant gets a 403.

**Identifying the tenant** (`tmf688.tenancy.strategy`):

| Strategy | Source | Use it when |
|---|---|---|
| `claim` (default) | `tenant` claim of the access token (`claim`, dotted paths allowed) | OIDC is enabled (required) |
| `header` | `X-Tenant-Id` header (`header`) | a trusted gateway sets the header and **nothing else can reach the adapter** |
| custom | your own `TenantResolver` bean, which replaces the two above | any other source |

The [web console](web-console.md#signing-in) offers a tenant field with the `header` strategy.

Tenant ids use lower case letters, digits and inner hyphens (63 characters at most).

**Naming.** Kafka topic names do not change (`tmf688.<slug>`), so a topic name is unique across all tenants: a second
tenant asking for it gets a 409. Hub resources carry the tenant: connector `tmf688-hub-<tenant>-<hubId>`, dead letter
topic `tmf688.dlq.<tenant>.<hubId>`. When a topic is deleted and its Kafka topic kept, only the same tenant can reuse
the name.

**Per tenant settings:**

```yaml
tmf688:
  tenancy:
    enabled: true
    require-known: true                # only the default and listed tenants
    quotas: { max-topics: 10, max-hubs: 20 }     # 0 = unlimited (default)
    tenants:
      acme:
        max-hubs: 50
        allowed-hosts: ["*.acme.example.com"]    # in addition to callback.allowed-hosts
        extra-config:                            # merged over connect.extra-config
          http.authorization.type: static
          http.headers.authorization: "${file:/opt/secrets/acme.properties:authorization}"
```

A tenant without its own `extra-config` gets the global one, including any listener credentials in it. Quotas are
checked per adapter instance, so concurrent requests on several instances can exceed them. Exceeding one gives a 403
with code `QUOTA_EXCEEDED`.

**Metrics.** `http.server.requests` gets a `tenant` tag and `tmf688.tenant.topics` counts topics. Only the default and
listed tenants appear by name; the others are grouped as `other` (requests) or not counted (topics).

**Topic notifications.** A `/hub` listener only receives notifications about topics of its tenant. A listener
registered while tenancy was disabled receives those of every tenant: delete it before enabling tenancy.

**Existing data.** Topics and hubs created before tenancy was enabled belong to `default-tenant` (`default`).
Upgrade every adapter instance before enabling it. Disabling it again is not supported: everything becomes visible to
everyone, and hubs created with a tenant can no longer be read or deleted by id.
