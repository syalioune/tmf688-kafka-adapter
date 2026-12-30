package com.syalioune.tmf688.adapter.security;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.oauth2.jwt.Jwt;

class ClaimAuthoritiesConverterTest {

    private static List<String> convert(String claim, String name, Object value) {
        Jwt jwt = Jwt.withTokenValue("t").header("alg", "RS256").claim(name, value).build();
        return new ClaimAuthoritiesConverter(claim).convert(jwt).stream()
                .map(GrantedAuthority::getAuthority).toList();
    }

    @Test
    void readsSpaceSeparatedScopesListsAndNestedClaims() {
        assertThat(convert("scope", "scope", "a b")).containsExactly("a", "b");
        assertThat(convert("realm_access.roles", "realm_access", Map.of("roles", List.of("a"))))
                .containsExactly("a");
        assertThat(convert("https://x.example.com/roles", "https://x.example.com/roles", List.of("a")))
                .containsExactly("a");
    }

    @Test
    void missingOrUnexpectedClaimGrantsNothing() {
        assertThat(convert("realm_access.roles", "scope", "a")).isEmpty();
        assertThat(convert("scope", "scope", 42)).isEmpty();
    }
}
