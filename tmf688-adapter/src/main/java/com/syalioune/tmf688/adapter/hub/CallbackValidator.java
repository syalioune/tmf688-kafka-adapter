package com.syalioune.tmf688.adapter.hub;

import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.UnknownHostException;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import com.syalioune.tmf688.adapter.api.ApiException;
import com.syalioune.tmf688.adapter.config.Tmf688Properties;

/**
 * SSRF guard for listener callbacks: Connect workers will POST to whatever URL a subscriber registers.
 * This is a first line of defence only; egress network policies on the Connect workers remain the real control
 * (DNS answers can change between validation and delivery).
 */
@Component
public class CallbackValidator {

    @FunctionalInterface
    public interface Resolver {
        InetAddress[] resolve(String host) throws UnknownHostException;
    }

    private static final byte[] NAT64_PREFIX = {0, 0x64, (byte) 0xff, (byte) 0x9b, 0, 0, 0, 0, 0, 0, 0, 0};

    private final Tmf688Properties.Callback config;
    private final Resolver resolver;

    @Autowired
    public CallbackValidator(Tmf688Properties props) {
        this(props.callback(), InetAddress::getAllByName);
    }

    public CallbackValidator(Tmf688Properties.Callback config, Resolver resolver) {
        this.config = config;
        this.resolver = resolver;
    }

    /** Same checks, and the host must also be in {@code tenantHosts} unless that list is empty. */
    public URI validate(String callback, List<String> tenantHosts) {
        URI uri = validate(callback);
        String host = uri.getHost().toLowerCase(Locale.ROOT);
        if (!tenantHosts.isEmpty() && !isAllowed(host, tenantHosts)) {
            throw ApiException.badRequest("callback host '" + host + "' is not in the allowed list");
        }
        return uri;
    }

    public URI validate(String callback) {
        URI uri;
        try {
            uri = new URI(callback.trim());
        } catch (URISyntaxException e) {
            throw ApiException.badRequest("callback is not a valid URI: " + e.getMessage());
        }
        String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(Locale.ROOT);
        if (!scheme.equals("https") && !(scheme.equals("http") && config.allowHttp())) {
            throw ApiException.badRequest("callback must use https" + (config.allowHttp() ? " or http" : ""));
        }
        if (uri.getUserInfo() != null) {
            throw ApiException.badRequest("callback must not embed credentials");
        }
        String host = uri.getHost();
        if (host == null || host.isBlank()) {
            throw ApiException.badRequest("callback must have a host");
        }
        host = host.toLowerCase(Locale.ROOT);

        if (!config.allowedHosts().isEmpty() && !isAllowed(host, config.allowedHosts())) {
            throw ApiException.badRequest("callback host '" + host + "' is not in the allowed list");
        }
        if (config.blockPrivateNetworks()) {
            InetAddress[] addresses;
            try {
                addresses = resolver.resolve(host);
            } catch (UnknownHostException e) {
                throw ApiException.badRequest("callback host '" + host + "' cannot be resolved");
            }
            for (InetAddress a : addresses) {
                if (isInternal(a)) {
                    throw ApiException.badRequest("callback host '" + host + "' resolves to a non-public address");
                }
            }
        }
        return uri;
    }

    static boolean isAllowed(String host, List<String> allowed) {
        for (String pattern : allowed) {
            String p = pattern.trim().toLowerCase(Locale.ROOT);
            if (p.startsWith("*.") ? host.endsWith(p.substring(1)) : host.equals(p)) {
                return true;
            }
        }
        return false;
    }

    static boolean isInternal(InetAddress a) {
        if (a.isAnyLocalAddress() || a.isLoopbackAddress() || a.isLinkLocalAddress()
                || a.isSiteLocalAddress() || a.isMulticastAddress()) {
            return true;
        }
        byte[] b = a.getAddress();
        if (a instanceof Inet6Address) {
            if ((b[0] & 0xFE) == 0xFC) { // fc00::/7 unique local
                return true;
            }
            // IPv4 embedded in IPv6: 6to4 (2002::/16) and the NAT64 well-known prefix (64:ff9b::/96)
            if (b[0] == 0x20 && b[1] == 0x02) {
                return isInternal(ipv4(b, 2));
            }
            if (Arrays.equals(b, 0, 12, NAT64_PREFIX, 0, 12)) {
                return isInternal(ipv4(b, 12));
            }
            return false;
        }
        int first = b[0] & 0xFF;
        int second = b[1] & 0xFF;
        return first == 0                                   // 0.0.0.0/8 "this network"
                || (first == 100 && (second & 0xC0) == 64)  // 100.64.0.0/10 carrier-grade NAT
                || (first == 192 && second == 0 && b[2] == 0) // 192.0.0.0/24 IETF protocol assignments
                || (first == 198 && (second & 0xFE) == 18)  // 198.18.0.0/15 benchmarking
                || first >= 240;                            // 240.0.0.0/4 reserved and broadcast
    }

    private static InetAddress ipv4(byte[] source, int offset) {
        try {
            return InetAddress.getByAddress(Arrays.copyOfRange(source, offset, offset + 4));
        } catch (UnknownHostException e) {
            throw new IllegalStateException(e); // cannot happen: the array always has 4 bytes
        }
    }
}
