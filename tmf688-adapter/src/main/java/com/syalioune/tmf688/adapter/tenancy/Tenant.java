package com.syalioune.tmf688.adapter.tenancy;

/**
 * The tenant of the current request.
 *
 * @param id            tenant id, or null when multi-tenancy is disabled
 * @param defaultTenant true if this tenant owns the resources that carry no tenant (created before tenancy was enabled)
 */
public record Tenant(String id, boolean defaultTenant) {

    /** Multi-tenancy disabled: every resource is visible. */
    public static final Tenant NONE = new Tenant(null, true);

    public boolean enabled() {
        return id != null;
    }

    /** @param owner tenant stored on a resource, null or empty if it has none */
    public boolean owns(String owner) {
        if (!enabled()) {
            return true;
        }
        return owner == null || owner.isEmpty() ? defaultTenant : id.equals(owner);
    }
}
