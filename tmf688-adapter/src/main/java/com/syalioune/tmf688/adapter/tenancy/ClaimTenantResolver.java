package com.syalioune.tmf688.adapter.tenancy;

import java.util.List;
import java.util.Optional;

import jakarta.servlet.http.HttpServletRequest;

import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;

import com.syalioune.tmf688.adapter.security.Claims;

/** Reads the tenant from a claim of the validated access token: a string, or a list with exactly one string. */
class ClaimTenantResolver implements TenantResolver {

    private final String claim;

    ClaimTenantResolver(String claim) {
        this.claim = claim;
    }

    @Override
    public Optional<String> resolve(HttpServletRequest request) {
        if (!(request.getUserPrincipal() instanceof JwtAuthenticationToken token)) {
            return Optional.empty();
        }
        Object value = Claims.lookup(token.getToken(), claim);
        if (value instanceof List<?> list && list.size() == 1) {
            value = list.getFirst();
        }
        return value instanceof String text ? Optional.of(text) : Optional.empty();
    }
}
