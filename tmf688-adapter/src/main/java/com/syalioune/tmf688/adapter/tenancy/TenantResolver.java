package com.syalioune.tmf688.adapter.tenancy;

import java.util.Optional;

import jakarta.servlet.http.HttpServletRequest;

/**
 * Tells which tenant a request belongs to. {@code tmf688.tenancy.strategy} selects a built-in implementation;
 * declaring a bean of this type replaces it (subdomain, client certificate, lookup table, ...).
 * <p>
 * The value returned is the security boundary between tenants: it must come from something the caller cannot forge.
 */
@FunctionalInterface
public interface TenantResolver {

    Optional<String> resolve(HttpServletRequest request);
}
