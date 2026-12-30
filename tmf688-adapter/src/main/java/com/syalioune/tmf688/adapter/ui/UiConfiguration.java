package com.syalioune.tmf688.adapter.ui;

import java.util.Set;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.CacheControl;
import org.springframework.web.servlet.HandlerInterceptor;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.ResourceHandlerRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

import com.syalioune.tmf688.adapter.config.Tmf688Properties;

/**
 * Serves the web console from {@code classpath:/ui/} under {@code /ui/} when {@code tmf688.ui.enabled=true}. The files
 * are outside {@code static/} so that nothing is served while the console is disabled.
 */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "tmf688.ui.enabled", havingValue = "true")
public class UiConfiguration implements WebMvcConfigurer {

    /**
     * The console loads nothing but this origin, and has no inline script or style. It calls nothing else either, except
     * the identity provider when sign-in is configured.
     */
    static final String CONTENT_SECURITY_POLICY = "default-src 'self'; img-src 'self' data:; object-src 'none'; "
            + "base-uri 'none'; form-action 'self'; frame-ancestors 'none'";

    private final String contentSecurityPolicy;

    UiConfiguration(Tmf688Properties props) {
        Set<String> origins = SignIn.origins(props);
        this.contentSecurityPolicy = origins.isEmpty() ? CONTENT_SECURITY_POLICY
                : CONTENT_SECURITY_POLICY + "; connect-src 'self' " + String.join(" ", origins);
    }

    @Override
    public void addResourceHandlers(ResourceHandlerRegistry registry) {
        registry.addResourceHandler("/ui/**")
                .addResourceLocations("classpath:/ui/")
                .setCacheControl(CacheControl.noCache()); // revalidate, so that an upgrade is picked up
    }

    @Override
    public void addInterceptors(InterceptorRegistry registry) {
        registry.addInterceptor(new HandlerInterceptor() {
            @Override
            public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
                response.setHeader("Content-Security-Policy", contentSecurityPolicy);
                response.setHeader("Referrer-Policy", "no-referrer");
                return true;
            }
        }).addPathPatterns("/ui/**");
    }
}
