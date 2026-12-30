package com.syalioune.tmf688.adapter.security;

import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.stream.Stream;

import org.springframework.core.convert.converter.Converter;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.oauth2.jwt.Jwt;

/** Turns one claim into authorities, without any prefix. See {@link Claims#lookup} for how the claim is found. */
class ClaimAuthoritiesConverter implements Converter<Jwt, Collection<GrantedAuthority>> {

    private final String claim;

    ClaimAuthoritiesConverter(String claim) {
        this.claim = claim;
    }

    @Override
    public Collection<GrantedAuthority> convert(Jwt jwt) {
        Object value = Claims.lookup(jwt, claim);
        Stream<String> names = switch (value) {
            case String text -> Arrays.stream(text.split(" "));
            case List<?> list -> list.stream().filter(String.class::isInstance).map(String.class::cast);
            case null, default -> Stream.empty();
        };
        return names.filter(name -> !name.isBlank())
                .<GrantedAuthority>map(SimpleGrantedAuthority::new)
                .toList();
    }
}
