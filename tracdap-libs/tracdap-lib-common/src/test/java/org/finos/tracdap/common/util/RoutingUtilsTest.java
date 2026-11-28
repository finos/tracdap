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
    void gatewayPublicOrigin_httpAndHttpsStandardAndCustomPorts() {

        var noHost = PlatformConfig.newBuilder()
                .putServices(ConfigKeys.GATEWAY_SERVICE_KEY, ServiceConfig.newBuilder().setPort(80).build())
                .build();
        assertEquals(Optional.empty(), RoutingUtils.gatewayPublicOrigin(noHost));
        assertFalse(RoutingUtils.gatewayTlsEnabled(noHost));

        var httpDefault = PlatformConfig.newBuilder()
                .setGateway(GatewayConfig.newBuilder().setHostname("trac.example.com"))
                .putServices(ConfigKeys.GATEWAY_SERVICE_KEY, ServiceConfig.newBuilder().setPort(80).build())
                .build();
        assertEquals(Optional.of("http://trac.example.com"), RoutingUtils.gatewayPublicOrigin(httpDefault));

        var httpCustom = PlatformConfig.newBuilder()
                .setGateway(GatewayConfig.newBuilder().setHostname("trac.example.com"))
                .putServices(ConfigKeys.GATEWAY_SERVICE_KEY, ServiceConfig.newBuilder().setPort(8080).build())
                .build();
        assertEquals(Optional.of("http://trac.example.com:8080"), RoutingUtils.gatewayPublicOrigin(httpCustom));

        var httpsDefault = PlatformConfig.newBuilder()
                .setGateway(GatewayConfig.newBuilder()
                        .setHostname("trac.example.com")
                        .setTls(GatewayTlsConfig.newBuilder().setCert("cert.pem").setKey("key.pem")))
                .putServices(ConfigKeys.GATEWAY_SERVICE_KEY, ServiceConfig.newBuilder().setPort(80).build())
                .build();
        assertTrue(RoutingUtils.gatewayTlsEnabled(httpsDefault));
        assertEquals(Optional.of("https://trac.example.com"), RoutingUtils.gatewayPublicOrigin(httpsDefault));

        var httpsCustomWithIp = PlatformConfig.newBuilder()
                .setGateway(GatewayConfig.newBuilder()
                        .setHostname("127.0.0.1")
                        .setTls(GatewayTlsConfig.newBuilder().setCert("cert.pem").setKey("key.pem")))
                .putServices(ConfigKeys.GATEWAY_SERVICE_KEY, ServiceConfig.newBuilder().setPort(8080).setTlsPort(8443).build())
                .build();
        assertEquals(Optional.of("https://127.0.0.1:8443"), RoutingUtils.gatewayPublicOrigin(httpsCustomWithIp));
    }

    @Test
    void validateGatewayHostname_rejectsSchemePortAndPath() {

        assertEquals("trac.example.com", RoutingUtils.validateGatewayHostname(" trac.example.com "));
        assertEquals("192.0.2.10", RoutingUtils.validateGatewayHostname("192.0.2.10"));

        assertThrows(EConfig.class, () -> RoutingUtils.validateGatewayHostname(""));
        assertThrows(EConfig.class, () -> RoutingUtils.validateGatewayHostname("https://trac.example.com"));
        assertThrows(EConfig.class, () -> RoutingUtils.validateGatewayHostname("trac.example.com:443"));
        assertThrows(EConfig.class, () -> RoutingUtils.validateGatewayHostname("trac.example.com/path"));
        assertThrows(EConfig.class, () -> RoutingUtils.validateGatewayHostname("trac example.com"));
    }
}
