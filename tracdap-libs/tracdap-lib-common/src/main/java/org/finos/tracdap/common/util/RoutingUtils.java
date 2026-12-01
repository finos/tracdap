/*
 * Licensed to the Fintech Open Source Foundation (FINOS) under one or
 * more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * FINOS licenses this file to you under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with the
 * License. You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.finos.tracdap.common.util;

import org.finos.tracdap.common.config.ConfigHelpers;
import org.finos.tracdap.common.config.ConfigKeys;
import org.finos.tracdap.common.exception.EConfig;
import org.finos.tracdap.common.exception.EUnexpected;
import org.finos.tracdap.config.PlatformConfig;
import org.finos.tracdap.config.RoutingTarget;
import org.finos.tracdap.config.ServiceConfig;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

public class RoutingUtils {

    public static final int DEFAULT_HTTP_PORT = 80;
    public static final int DEFAULT_HTTPS_PORT = 443;

    // This is a quick solution for routing between services based on the deployment layout

    private static final Map<String, String> STANDARD_ALIASES = Map.ofEntries(
            Map.entry(ConfigKeys.ADMIN_SERVICE_KEY, "tracdap-svc-admin"),
            Map.entry(ConfigKeys.METADATA_SERVICE_KEY, "tracdap-svc-meta"),
            Map.entry(ConfigKeys.DATA_SERVICE_KEY, "tracdap-svc-data"),
            Map.entry(ConfigKeys.ORCHESTRATOR_SERVICE_KEY, "tracdap-svc-orch"),
            Map.entry(ConfigKeys.GATEWAY_SERVICE_KEY, "tracdap-gateway"));

    public static RoutingTarget serviceTarget(PlatformConfig platformConfig, String serviceKey) {

        if (!platformConfig.containsServices(serviceKey))
            throw new EConfig(String.format("Missing or invalid config: services.%s", serviceKey));

        var serviceConfig = platformConfig.getServicesOrThrow(serviceKey);

        switch (platformConfig.getDeployment().getLayout()) {

            case LAYOUT_NOT_SET:
                throw new EConfig("Missing or invalid config: [deployment.layout]");

            case LOCALHOST:

                return RoutingTarget.newBuilder()
                        .setHost("localhost")
                        .setPort(serviceConfig.getPort())
                        .build();

            case SERVICE_KEY:

                var optionalAlias = serviceConfig.getAlias();
                var serviceKeyOrAlias = optionalAlias.isEmpty() ? STANDARD_ALIASES.get(serviceKey) : optionalAlias;

                if (serviceKeyOrAlias.isEmpty())
                    throw new EConfig(String.format("Missing required config: services.%s.alias", serviceKey));

                return RoutingTarget.newBuilder()
                        .setHost(serviceKeyOrAlias)
                        .setPort(serviceConfig.getPort())
                        .build();

            case SERVICE_ALIAS:

                var serviceAlias = serviceConfig.getAlias();

                if (serviceAlias.isEmpty())
                    throw new EConfig(String.format("Missing required config: services.%s.alias", serviceKey));

                return RoutingTarget.newBuilder()
                        .setHost(serviceAlias)
                        .setPort(serviceConfig.getPort())
                        .build();

            // Should never happen
            default:
                throw new EUnexpected();
        }

    }

    /**
     * Resolve the optional local bind host configured for a service via {@link ConfigKeys#NETWORK_BIND_ADDRESS}.
     *
     * @return trimmed bind host/IP, or {@code null} when unset/blank (meaning wildcard bind)
     */
    public static String serviceBindHost(ServiceConfig serviceConfig) {

        var bindHost = ConfigHelpers.readString(
                "service",
                serviceConfig.getPropertiesMap(),
                ConfigKeys.NETWORK_BIND_ADDRESS,
                false);

        if (bindHost == null || bindHost.isBlank())
            return null;

        return bindHost;
    }

    /**
     * Resolve the local {@link InetSocketAddress} a service should bind to.
     * Falls back to a wildcard bind on the configured port when {@link ConfigKeys#NETWORK_BIND_ADDRESS} is not set.
     */
    public static InetSocketAddress serviceBindAddress(ServiceConfig serviceConfig) {

        return serviceBindAddress(serviceConfig, serviceConfig.getPort());
    }

    /**
     * Resolve the local {@link InetSocketAddress} a service should bind to for an explicit port.
     * Falls back to a wildcard bind when {@link ConfigKeys#NETWORK_BIND_ADDRESS} is not set.
     */
    public static InetSocketAddress serviceBindAddress(ServiceConfig serviceConfig, int port) {

        var bindHost = serviceBindHost(serviceConfig);

        if (bindHost != null) {
            try {
                return new InetSocketAddress(InetAddress.getByName(bindHost), port);
            }
            catch (UnknownHostException e) {
                throw new EConfig(String.format("Invalid bind address [%s]: %s", bindHost, e.getMessage()), e);
            }
        }

        return new InetSocketAddress(port);
    }

    /**
     * Return true when TLS is configured on the gateway itself (inferred from the presence of {@code gateway.tls}).
     * Use {@link #gatewayPublicHttps(PlatformConfig)} when determining external scheme or cookie security, as TLS
     * may be terminated upstream by a load balancer or reverse proxy.
     */
    public static boolean gatewayTlsEnabled(PlatformConfig platformConfig) {

        return platformConfig != null
                && platformConfig.hasGateway()
                && platformConfig.getGateway().hasTls();
    }

    /**
     * Resolve the gateway's TLS port, defaulting to {@value #DEFAULT_HTTPS_PORT} when unset or zero.
     */
    public static int gatewayTlsPort(ServiceConfig gatewayServiceConfig) {

        if (gatewayServiceConfig == null || gatewayServiceConfig.getTlsPort() == 0)
            return DEFAULT_HTTPS_PORT;

        return gatewayServiceConfig.getTlsPort();
    }

    /**
     * Parse, validate, and normalize a gateway public URL ({@code http(s)://host[:port]} with optional trailing slash).
     *
     * <p>Normalizes the scheme to lowercase, omits default ports ({@code :80} for HTTP, {@code :443} for HTTPS),
     * and strips any trailing slash so callers can append relative paths consistently.</p>
     */
    public static URI parseGatewayPublicUrl(String rawUrl) {

        if (rawUrl == null || rawUrl.isBlank())
            throw new EConfig("Gateway publicUrl must not be blank");

        var trimmed = rawUrl.trim();
        final URI uri;

        try {
            uri = URI.create(trimmed);
        }
        catch (IllegalArgumentException e) {
            throw new EConfig(String.format("Invalid gateway publicUrl [%s]: %s", rawUrl, e.getMessage()), e);
        }

        if (uri.getScheme() == null) {
            throw new EConfig(String.format(
                    "Invalid gateway publicUrl [%s]: must include http:// or https:// scheme", rawUrl));
        }

        var scheme = uri.getScheme().toLowerCase(Locale.ROOT);
        if (!"http".equals(scheme) && !"https".equals(scheme)) {
            throw new EConfig(String.format(
                    "Invalid gateway publicUrl [%s]: scheme must be http or https", rawUrl));
        }

        if (uri.getRawUserInfo() != null) {
            throw new EConfig(String.format(
                    "Invalid gateway publicUrl [%s]: must not include userinfo", rawUrl));
        }

        var host = uri.getHost();
        if (host == null || host.isBlank()) {
            throw new EConfig(String.format(
                    "Invalid gateway publicUrl [%s]: missing or invalid host", rawUrl));
        }

        var rawAuthority = uri.getRawAuthority();
        if (rawAuthority != null && rawAuthority.endsWith(":")) {
            throw new EConfig(String.format(
                    "Invalid gateway publicUrl [%s]: empty port after ':'", rawUrl));
        }

        var port = uri.getPort();
        if (port != -1 && (port < 1 || port > 65535)) {
            throw new EConfig(String.format(
                    "Invalid gateway publicUrl [%s]: port [%d] out of range (1-65535)", rawUrl, port));
        }

        if (uri.getRawQuery() != null || uri.getRawFragment() != null) {
            throw new EConfig(String.format(
                    "Invalid gateway publicUrl [%s]: must not include a query string or fragment", rawUrl));
        }

        var rawPath = uri.getRawPath();
        if (rawPath != null && !rawPath.isEmpty() && !"/".equals(rawPath)) {
            throw new EConfig(String.format(
                    "Invalid gateway publicUrl [%s]: must not include a path (expected http(s)://host[:port])", rawUrl));
        }

        var defaultPort = "https".equals(scheme) ? DEFAULT_HTTPS_PORT : DEFAULT_HTTP_PORT;
        var normalizedPort = (port == defaultPort) ? -1 : port;

        var sb = new StringBuilder();
        sb.append(scheme).append("://").append(host);
        if (normalizedPort != -1) {
            sb.append(':').append(normalizedPort);
        }

        return URI.create(sb.toString());
    }

    /**
     * Validate and normalize a gateway public URL string (scheme, host, and optional non-default port without trailing slash).
     */
    public static String validateGatewayPublicUrl(String rawUrl) {

        return parseGatewayPublicUrl(rawUrl).toString();
    }

    /**
     * Return the gateway's normalized public URL ({@code http(s)://host[:port]}, without trailing slash)
     * when {@code gateway.publicUrl} is configured.
     */
    public static Optional<String> gatewayPublicUrl(PlatformConfig platformConfig) {

        if (platformConfig == null || !platformConfig.hasGateway())
            return Optional.empty();

        var gateway = platformConfig.getGateway();

        if (!gateway.hasPublicUrl() || gateway.getPublicUrl().isBlank())
            return Optional.empty();

        var uri = parseGatewayPublicUrl(gateway.getPublicUrl());

        if (gatewayTlsEnabled(platformConfig) && !"https".equals(uri.getScheme())) {
            throw new EConfig(String.format(
                    "Invalid gateway config: [gateway.publicUrl] (%s) must use https when [gateway.tls] is configured",
                    gateway.getPublicUrl()));
        }

        return Optional.of(uri.toString());
    }

    /**
     * Return true when the gateway is exposed to clients over HTTPS, either because {@code gateway.publicUrl} uses
     * the {@code https} scheme (including upstream LB/proxy TLS termination) or because {@code gateway.tls} is
     * configured directly on the gateway.
     */
    public static boolean gatewayPublicHttps(PlatformConfig platformConfig) {

        var publicUrl = gatewayPublicUrl(platformConfig);

        if (publicUrl.isPresent())
            return publicUrl.get().startsWith("https://");

        return gatewayTlsEnabled(platformConfig);
    }
}
