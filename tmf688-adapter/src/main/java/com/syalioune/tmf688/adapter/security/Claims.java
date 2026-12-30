package com.syalioune.tmf688.adapter.security;

import java.util.Map;

import org.springframework.security.oauth2.jwt.Jwt;

/** Claim lookup shared by the permission and tenant converters. */
public final class Claims {

    private Claims() {
    }

    /**
     * The claim is looked up by its exact name first (so namespaced claims containing dots work), then as a dotted path
     * such as {@code realm_access.roles}.
     *
     * @return the claim value, or null
     */
    public static Object lookup(Jwt jwt, String claim) {
        Object value = jwt.getClaims().get(claim);
        if (value == null) {
            value = jwt.getClaims();
            for (String segment : claim.split("\\.")) {
                value = value instanceof Map<?, ?> map ? map.get(segment) : null;
            }
        }
        return value;
    }
}
