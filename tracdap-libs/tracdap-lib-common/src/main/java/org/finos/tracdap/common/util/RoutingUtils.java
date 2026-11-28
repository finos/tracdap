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
import java.net.UnknownHostException;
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
     * Return true when TLS is configured on the gateway (inferred from the presence of {@code gateway.tls}).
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
     * Validate and normalize a bare gateway hostname (DNS name or IPv4 literal, without scheme, port, or path).
     */
    public static String validateGatewayHostname(String rawHostname) {

        if (rawHostname == null || rawHostname.isBlank())
            throw new EConfig("Gateway hostname must not be blank");

        var hostname = rawHostname.trim();

        for (var i = 0; i < hostname.length(); i++) {
            var ch = hostname.charAt(i);
            if (Character.isWhitespace(ch) || ch == '/' || ch == ':' || ch == '?' || ch == '#' || ch == '@') {
                throw new EConfig(String.format(
                        "Invalid gateway hostname [%s]: must be a bare hostname or IPv4 address without scheme, port, or path",
                        rawHostname));
            }
        }

        return hostname;
    }

    /**
     * Build the gateway's canonical public origin ({@code scheme://host[:port]}) when {@code gateway.hostname}
     * is configured, omitting standard ports (80 for HTTP, 443 for HTTPS).
     */
    public static Optional<String> gatewayPublicOrigin(PlatformConfig platformConfig) {

        if (platformConfig == null || !platformConfig.hasGateway())
            return Optional.empty();

        var gateway = platformConfig.getGateway();

        if (!gateway.hasHostname() || gateway.getHostname().isBlank())
            return Optional.empty();

        var hostname = validateGatewayHostname(gateway.getHostname());
        var gatewayService = platformConfig.getServicesMap().get(ConfigKeys.GATEWAY_SERVICE_KEY);

        if (gatewayTlsEnabled(platformConfig)) {
            var tlsPort = gatewayTlsPort(gatewayService);
            var origin = tlsPort == DEFAULT_HTTPS_PORT
                    ? "https://" + hostname
                    : "https://" + hostname + ":" + tlsPort;
            return Optional.of(origin);
        }
        else {
            var httpPort = gatewayService != null && gatewayService.getPort() > 0
                    ? gatewayService.getPort()
                    : DEFAULT_HTTP_PORT;
            var origin = httpPort == DEFAULT_HTTP_PORT
                    ? "http://" + hostname
                    : "http://" + hostname + ":" + httpPort;
            return Optional.of(origin);
        }
    }
}
