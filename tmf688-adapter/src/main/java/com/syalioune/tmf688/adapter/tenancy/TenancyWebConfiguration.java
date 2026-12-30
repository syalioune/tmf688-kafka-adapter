package com.syalioune.tmf688.adapter.tenancy;

import java.util.List;
import java.util.Optional;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.MethodParameter;
import org.springframework.web.bind.support.WebDataBinderFactory;
import org.springframework.web.context.request.NativeWebRequest;
import org.springframework.web.method.support.HandlerMethodArgumentResolver;
import org.springframework.web.method.support.ModelAndViewContainer;
import org.springframework.web.servlet.HandlerInterceptor;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

import com.syalioune.tmf688.adapter.api.ApiException;
import com.syalioune.tmf688.adapter.api.ApiPaths;
import com.syalioune.tmf688.adapter.config.Tmf688Properties;
import com.syalioune.tmf688.adapter.config.Tmf688Properties.TenantStrategy;

/**
 * Resolves the tenant of every API request, after authentication, and hands it to controller methods that declare a
 * {@link Tenant} parameter.
 */
@Configuration(proxyBeanMethods = false)
public class TenancyWebConfiguration implements WebMvcConfigurer {

    /** Request attribute holding the resolved {@link Tenant}. */
    public static final String ATTRIBUTE = Tenant.class.getName();

    private static final Logger log = LoggerFactory.getLogger(TenancyWebConfiguration.class);

    private final Tmf688Properties.Tenancy tenancy;
    private final TenantResolver resolver;

    public TenancyWebConfiguration(Tmf688Properties props, ObjectProvider<TenantResolver> custom) {
        this.tenancy = props.tenancy();
        this.resolver = tenancy.enabled() ? custom.getIfAvailable(() -> builtIn(props)) : null;
    }

    private static TenantResolver builtIn(Tmf688Properties props) {
        var tenancy = props.tenancy();
        if (tenancy.strategy() == TenantStrategy.HEADER) {
            log.warn("Tenant is read from the {} header and not verified: only a trusted gateway may reach the adapter",
                    tenancy.header());
            return request -> Optional.ofNullable(request.getHeader(tenancy.header()));
        }
        if (!props.security().enabled()) {
            throw new IllegalStateException(
                    "tmf688.tenancy.strategy=claim requires tmf688.security.enabled=true");
        }
        return new ClaimTenantResolver(tenancy.claim());
    }

    @Override
    public void addInterceptors(InterceptorRegistry registry) {
        if (!tenancy.enabled()) {
            return;
        }
        registry.addInterceptor(new HandlerInterceptor() {
            @Override
            public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
                request.setAttribute(ATTRIBUTE, resolve(request));
                return true;
            }
        }).addPathPatterns(ApiPaths.BASE + "/**", ApiPaths.LEGACY_BASE + "/**");
    }

    private Tenant resolve(HttpServletRequest request) {
        String id = resolver.resolve(request)
                .orElseThrow(() -> ApiException.forbidden("The request does not identify a tenant"));
        if (!Tmf688Properties.Tenancy.isValidId(id) || (tenancy.requireKnown() && !tenancy.isKnown(id))) {
            throw ApiException.forbidden("Unknown or invalid tenant");
        }
        return new Tenant(id, id.equals(tenancy.defaultTenant()));
    }

    @Override
    public void addArgumentResolvers(List<HandlerMethodArgumentResolver> resolvers) {
        resolvers.add(new HandlerMethodArgumentResolver() {
            @Override
            public boolean supportsParameter(MethodParameter parameter) {
                return parameter.getParameterType() == Tenant.class;
            }

            @Override
            public Object resolveArgument(MethodParameter parameter, ModelAndViewContainer container,
                                          NativeWebRequest request, WebDataBinderFactory binderFactory) {
                if (!tenancy.enabled()) {
                    return Tenant.NONE;
                }
                Object tenant = request.getAttribute(ATTRIBUTE, NativeWebRequest.SCOPE_REQUEST);
                if (tenant == null) { // fail closed: never fall back to "everything is visible"
                    throw new IllegalStateException("No tenant resolved for this request");
                }
                return tenant;
            }
        });
    }
}
