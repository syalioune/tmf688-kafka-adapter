package com.syalioune.tmf688.adapter.security;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;

import jakarta.servlet.DispatcherType;
import jakarta.servlet.http.HttpServletResponse;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configuration.EnableWebSecurity;
import org.springframework.security.config.annotation.web.configurers.AbstractHttpConfigurer;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.oauth2.core.DelegatingOAuth2TokenValidator;
import org.springframework.security.oauth2.core.OAuth2TokenValidator;
import org.springframework.security.oauth2.jose.jws.SignatureAlgorithm;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwtClaimNames;
import org.springframework.security.oauth2.jwt.JwtClaimValidator;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.security.oauth2.jwt.JwtValidators;
import org.springframework.security.oauth2.jwt.NimbusJwtDecoder;
import org.springframework.security.oauth2.jwt.SupplierJwtDecoder;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationConverter;
import org.springframework.security.oauth2.server.resource.web.BearerTokenAuthenticationEntryPoint;
import org.springframework.security.oauth2.server.resource.web.access.BearerTokenAccessDeniedHandler;
import org.springframework.security.web.SecurityFilterChain;

import com.syalioune.tmf688.adapter.api.ApiPaths;
import com.syalioune.tmf688.adapter.api.model.TmfError;
import com.syalioune.tmf688.adapter.config.Tmf688Properties;

import tools.jackson.databind.json.JsonMapper;

/**
 * Exactly one of the two filter chains is active: open (default) or OIDC protected
 * ({@code tmf688.security.enabled=true}).
 */
@Configuration(proxyBeanMethods = false)
@EnableWebSecurity
public class SecurityConfiguration {

    private static final Logger log = LoggerFactory.getLogger(SecurityConfiguration.class);
    private static final String ENABLED = "tmf688.security.enabled";

    @Bean
    @ConditionalOnProperty(name = ENABLED, havingValue = "false", matchIfMissing = true)
    SecurityFilterChain openFilterChain(HttpSecurity http) {
        log.warn("API authentication is DISABLED (tmf688.security.enabled=false)");
        return http
                .csrf(AbstractHttpConfigurer::disable) // no cookies or sessions to abuse
                .sessionManagement(s -> s.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .authorizeHttpRequests(a -> a.anyRequest().permitAll())
                .build();
    }

    @Bean
    @ConditionalOnProperty(name = ENABLED, havingValue = "true")
    SecurityFilterChain oidcFilterChain(HttpSecurity http, Tmf688Properties props, JsonMapper mapper) {
        var security = props.security();
        var authorities = security.authorities();
        var converter = new JwtAuthenticationConverter();
        converter.setJwtGrantedAuthoritiesConverter(new ClaimAuthoritiesConverter(security.authoritiesClaim()));

        List<String> bases = List.of(ApiPaths.BASE, ApiPaths.LEGACY_BASE);
        String[] hubs = paths(bases, "/topic/*/hub", "/topic/*/hub/*", "/hub", "/hub/*");
        String[] events = paths(bases, "/topic/*/event");
        String[] topics = paths(bases, "/topic");
        String[] topic = paths(bases, "/topic/*");
        String[] topicReads = paths(bases, "/topic", "/topic/**");

        var bearerEntryPoint = new BearerTokenAuthenticationEntryPoint();
        var bearerDenied = new BearerTokenAccessDeniedHandler();

        return http
                .csrf(AbstractHttpConfigurer::disable) // bearer tokens only, no cookies
                .sessionManagement(s -> s.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .authorizeHttpRequests(a -> {
                    // The console files are public: the API calls they make carry the user's token.
                    if (props.ui().enabled()) {
                        a.requestMatchers(HttpMethod.GET, "/ui", "/ui/**").permitAll();
                        a.requestMatchers(HttpMethod.HEAD, "/ui", "/ui/**").permitAll();
                    }
                    a.dispatcherTypeMatchers(DispatcherType.ERROR).permitAll()
                        .requestMatchers(security.publicPaths().toArray(String[]::new)).permitAll()
                        // Order matters: hub rules first, then the broader read rules.
                        .requestMatchers(hubs).hasAuthority(authorities.subscribe())
                        .requestMatchers(HttpMethod.GET, topicReads).hasAuthority(authorities.read())
                        .requestMatchers(HttpMethod.HEAD, topicReads).hasAuthority(authorities.read())
                        .requestMatchers(HttpMethod.POST, events).hasAuthority(authorities.publish())
                        .requestMatchers(HttpMethod.POST, topics).hasAuthority(authorities.admin())
                        .requestMatchers(HttpMethod.DELETE, topic).hasAuthority(authorities.admin())
                        .requestMatchers("/actuator/**").hasAuthority(authorities.metrics())
                        .anyRequest().authenticated();
                })
                .oauth2ResourceServer(o -> o
                        .jwt(jwt -> jwt.jwtAuthenticationConverter(converter))
                        // Keep the RFC 6750 WWW-Authenticate header and add the TMF630 body.
                        .authenticationEntryPoint((request, response, e) -> {
                            bearerEntryPoint.commence(request, response, e);
                            write(mapper, response, HttpStatus.UNAUTHORIZED, "A valid access token is required");
                        })
                        .accessDeniedHandler((request, response, e) -> {
                            bearerDenied.handle(request, response, e);
                            write(mapper, response, HttpStatus.FORBIDDEN, "The access token lacks the required permission");
                        }))
                .build();
    }

    private static String[] paths(List<String> bases, String... suffixes) {
        return bases.stream()
                .flatMap(base -> Arrays.stream(suffixes).map(suffix -> base + suffix))
                .toArray(String[]::new);
    }

    /** Keys are fetched on first use, so the adapter starts even while the identity provider is down. */
    @Bean
    @ConditionalOnProperty(name = ENABLED, havingValue = "true")
    @ConditionalOnMissingBean
    JwtDecoder jwtDecoder(Tmf688Properties props) {
        var security = props.security();
        if (isBlank(security.issuerUri())) {
            throw new IllegalStateException("tmf688.security.issuer-uri is required when security is enabled");
        }
        OAuth2TokenValidator<Jwt> validator = validator(security);
        return new SupplierJwtDecoder(() -> {
            var builder = isBlank(security.jwkSetUri())
                    ? NimbusJwtDecoder.withIssuerLocation(security.issuerUri())
                    : NimbusJwtDecoder.withJwkSetUri(security.jwkSetUri());
            NimbusJwtDecoder decoder = builder
                    .jwsAlgorithms(algorithms -> security.jwsAlgorithms()
                            .forEach(name -> algorithms.add(SignatureAlgorithm.from(name))))
                    .build();
            decoder.setJwtValidator(validator);
            return decoder;
        });
    }

    static OAuth2TokenValidator<Jwt> validator(Tmf688Properties.Security security) {
        OAuth2TokenValidator<Jwt> issuer = JwtValidators.createDefaultWithIssuer(security.issuerUri());
        if (isBlank(security.audience())) {
            log.warn("tmf688.security.audience is not set: tokens issued for other applications are accepted");
            return issuer;
        }
        return new DelegatingOAuth2TokenValidator<>(issuer, new JwtClaimValidator<List<String>>(JwtClaimNames.AUD,
                audience -> audience != null && audience.contains(security.audience())));
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }

    private static void write(JsonMapper mapper, HttpServletResponse response, HttpStatus status, String message)
            throws IOException {
        response.setStatus(status.value());
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        mapper.writeValue(response.getOutputStream(),
                TmfError.of(status.value(), status.name(), status.getReasonPhrase(), message));
    }
}
