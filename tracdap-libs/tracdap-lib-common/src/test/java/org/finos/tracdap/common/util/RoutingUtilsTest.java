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

import org.finos.tracdap.common.config.ConfigKeys;
import org.finos.tracdap.common.exception.EConfig;
import org.finos.tracdap.config.GatewayConfig;
import org.finos.tracdap.config.GatewayTlsConfig;
import org.finos.tracdap.config.PlatformConfig;
import org.finos.tracdap.config.ServiceConfig;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;


class RoutingUtilsTest {

    @Test
    void serviceBindAddress_unsetDefaultsToWildcard() {

        var config = ServiceConfig.newBuilder()
                .setPort(8081)
                .build();

        assertNull(RoutingUtils.serviceBindHost(config));

        var address = RoutingUtils.serviceBindAddress(config);
        assertEquals(8081, address.getPort());
        assertTrue(address.getAddress().isAnyLocalAddress());
    }

    @Test
    void serviceBindAddress_blankDefaultsToWildcard() {

        var config = ServiceConfig.newBuilder()
                .setPort(8082)
                .putProperties(ConfigKeys.NETWORK_BIND_ADDRESS, "   ")
                .build();

        assertNull(RoutingUtils.serviceBindHost(config));

        var address = RoutingUtils.serviceBindAddress(config);
        assertEquals(8082, address.getPort());
        assertTrue(address.getAddress().isAnyLocalAddress());
    }

    @Test
    void serviceBindAddress_loopbackBindsSpecificInterface() {

        var config = ServiceConfig.newBuilder()
                .setPort(8083)
                .putProperties(ConfigKeys.NETWORK_BIND_ADDRESS, " 127.0.0.1 ")
                .build();

        assertEquals("127.0.0.1", RoutingUtils.serviceBindHost(config));

        var address = RoutingUtils.serviceBindAddress(config);
        assertEquals(8083, address.getPort());
        assertFalse(address.getAddress().isAnyLocalAddress());
        assertTrue(address.getAddress().isLoopbackAddress());
        assertEquals("127.0.0.1", address.getAddress().getHostAddress());
    }

    @Test
    void serviceBindAddress_invalidHostThrowsEConfig() {

        var config = ServiceConfig.newBuilder()
                .setPort(8084)
                .putProperties(ConfigKeys.NETWORK_BIND_ADDRESS, "nonexistent.invalid.")
                .build();

        assertThrows(EConfig.class, () -> RoutingUtils.serviceBindAddress(config));
    }

    @Test
    void gatewayTlsPort_defaultsTo443WhenUnset() {

        var unset = ServiceConfig.newBuilder().setPort(80).build();
        assertEquals(443, RoutingUtils.gatewayTlsPort(unset));

        var explicit = ServiceConfig.newBuilder().setPort(8080).setTlsPort(8443).build();
        assertEquals(8443, RoutingUtils.gatewayTlsPort(explicit));
    }

    @Test
    void gatewayPublicUrl_normalizationAndHttpsDetection() {

        var noUrl = PlatformConfig.newBuilder()
                .putServices(ConfigKeys.GATEWAY_SERVICE_KEY, ServiceConfig.newBuilder().setPort(80).build())
                .build();
        assertEquals(Optional.empty(), RoutingUtils.gatewayPublicUrl(noUrl));
        assertFalse(RoutingUtils.gatewayTlsEnabled(noUrl));
        assertFalse(RoutingUtils.gatewayPublicHttps(noUrl));

        var httpDefault = PlatformConfig.newBuilder()
                .setGateway(GatewayConfig.newBuilder().setPublicUrl("http://trac.example.com:80/"))
                .build();
        assertEquals(Optional.of("http://trac.example.com"), RoutingUtils.gatewayPublicUrl(httpDefault));
        assertFalse(RoutingUtils.gatewayPublicHttps(httpDefault));

        var httpCustom = PlatformConfig.newBuilder()
                .setGateway(GatewayConfig.newBuilder().setPublicUrl("http://trac.example.com:8080/"))
                .build();
        assertEquals(Optional.of("http://trac.example.com:8080"), RoutingUtils.gatewayPublicUrl(httpCustom));
        assertFalse(RoutingUtils.gatewayPublicHttps(httpCustom));

        // Direct gateway TLS
        var httpsDefault = PlatformConfig.newBuilder()
                .setGateway(GatewayConfig.newBuilder()
                        .setPublicUrl("https://trac.example.com:443/")
                        .setTls(GatewayTlsConfig.newBuilder().setCert("cert.pem").setKey("key.pem")))
                .build();
        assertTrue(RoutingUtils.gatewayTlsEnabled(httpsDefault));
        assertTrue(RoutingUtils.gatewayPublicHttps(httpsDefault));
        assertEquals(Optional.of("https://trac.example.com"), RoutingUtils.gatewayPublicUrl(httpsDefault));

        // Upstream TLS termination (LB/Ingress on 443 or custom port, no gateway.tls)
        var upstreamTls = PlatformConfig.newBuilder()
                .setGateway(GatewayConfig.newBuilder().setPublicUrl("https://trac.example.com"))
                .putServices(ConfigKeys.GATEWAY_SERVICE_KEY, ServiceConfig.newBuilder().setPort(8080).build())
                .build();
        assertFalse(RoutingUtils.gatewayTlsEnabled(upstreamTls));
        assertTrue(RoutingUtils.gatewayPublicHttps(upstreamTls));
        assertEquals(Optional.of("https://trac.example.com"), RoutingUtils.gatewayPublicUrl(upstreamTls));

        var upstreamTlsCustomPort = PlatformConfig.newBuilder()
                .setGateway(GatewayConfig.newBuilder().setPublicUrl("HTTPS://corp.example.com:8443/"))
                .putServices(ConfigKeys.GATEWAY_SERVICE_KEY, ServiceConfig.newBuilder().setPort(8080).build())
                .build();
        assertFalse(RoutingUtils.gatewayTlsEnabled(upstreamTlsCustomPort));
        assertTrue(RoutingUtils.gatewayPublicHttps(upstreamTlsCustomPort));
        assertEquals(
                Optional.of("https://corp.example.com:8443"),
                RoutingUtils.gatewayPublicUrl(upstreamTlsCustomPort));

        var ipWithCustomPort = PlatformConfig.newBuilder()
                .setGateway(GatewayConfig.newBuilder()
                        .setPublicUrl("https://127.0.0.1:8443")
                        .setTls(GatewayTlsConfig.newBuilder().setCert("cert.pem").setKey("key.pem")))
                .build();
        assertEquals(Optional.of("https://127.0.0.1:8443"), RoutingUtils.gatewayPublicUrl(ipWithCustomPort));

        // Conflicting http publicUrl with gateway.tls must fail
        var conflicting = PlatformConfig.newBuilder()
                .setGateway(GatewayConfig.newBuilder()
                        .setPublicUrl("http://trac.example.com")
                        .setTls(GatewayTlsConfig.newBuilder().setCert("cert.pem").setKey("key.pem")))
                .build();
        assertThrows(EConfig.class, () -> RoutingUtils.gatewayPublicUrl(conflicting));
        assertThrows(EConfig.class, () -> RoutingUtils.gatewayPublicHttps(conflicting));
    }

    @Test
    void validateGatewayPublicUrl_acceptsValidAndRejectsInvalid() {

        assertEquals("https://trac.example.com", RoutingUtils.validateGatewayPublicUrl(" https://trac.example.com "));
        assertEquals("https://trac.example.com", RoutingUtils.validateGatewayPublicUrl("https://trac.example.com/"));
        assertEquals("https://trac.example.com", RoutingUtils.validateGatewayPublicUrl("HTTPS://trac.example.com:443/"));
        assertEquals("http://192.0.2.10", RoutingUtils.validateGatewayPublicUrl("http://192.0.2.10:80"));
        assertEquals("https://[::1]:8443", RoutingUtils.validateGatewayPublicUrl("https://[::1]:8443/"));

        assertThrows(EConfig.class, () -> RoutingUtils.validateGatewayPublicUrl(""));
        assertThrows(EConfig.class, () -> RoutingUtils.validateGatewayPublicUrl("trac.example.com"));
        assertThrows(EConfig.class, () -> RoutingUtils.validateGatewayPublicUrl("ftp://trac.example.com"));
        assertThrows(EConfig.class, () -> RoutingUtils.validateGatewayPublicUrl("https:///trac"));
        assertThrows(EConfig.class, () -> RoutingUtils.validateGatewayPublicUrl("https://user@trac.example.com"));
        assertThrows(EConfig.class, () -> RoutingUtils.validateGatewayPublicUrl("https://trac.example.com?foo=bar"));
        assertThrows(EConfig.class, () -> RoutingUtils.validateGatewayPublicUrl("https://trac.example.com#frag"));
        assertThrows(EConfig.class, () -> RoutingUtils.validateGatewayPublicUrl("https://trac.example.com:"));
        assertThrows(EConfig.class, () -> RoutingUtils.validateGatewayPublicUrl("https://trac.example.com:0"));
        assertThrows(EConfig.class, () -> RoutingUtils.validateGatewayPublicUrl("https://trac.example.com:70000"));
        assertThrows(EConfig.class, () -> RoutingUtils.validateGatewayPublicUrl("https://trac.example.com/trac"));
        assertThrows(EConfig.class, () -> RoutingUtils.validateGatewayPublicUrl("https://trac.example.com//"));
        assertThrows(EConfig.class, () -> RoutingUtils.validateGatewayPublicUrl("https://trac example.com"));
    }
}
