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

package org.finos.tracdap.gateway;

import org.finos.tracdap.common.config.ConfigManager;
import org.finos.tracdap.common.exception.EStartup;
import org.finos.tracdap.common.netty.ProtocolHandler;
import org.finos.tracdap.common.netty.ProtocolNegotiator;
import org.finos.tracdap.common.plugin.PluginManager;
import org.finos.tracdap.common.service.TracGatewayConfig;
import org.finos.tracdap.common.startup.Startup;
import org.finos.tracdap.config.GatewayTlsConfig;
import org.finos.tracdap.config.ServiceConfig;
import org.finos.tracdap.gateway.test.Http1TestServer;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketServerProtocolConfig;
import io.netty.util.concurrent.DefaultThreadFactory;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.KeyStore;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.util.Arrays;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;


public class GatewayTlsTest {

    @TempDir
    static Path tempDir;

    private static Path rootDir;
    private static Path certFile;
    private static Path keyFile;
    private static Path otherKeyFile;
    private static SSLContext clientSslContext;

    @BeforeAll
    static void generateTestCerts() throws Exception {

        var cwd = Paths.get(".").toAbsolutePath().normalize();
        rootDir = cwd.endsWith("tracdap-gateway")
                ? Paths.get("../..").toAbsolutePath().normalize()
                : cwd;

        certFile = tempDir.resolve("cert.pem");
        keyFile = tempDir.resolve("key.pem");
        otherKeyFile = tempDir.resolve("other-key.pem");

        runOpenssl(
                "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                "-keyout", keyFile.toString(),
                "-out", certFile.toString(),
                "-days", "1",
                "-subj", "/CN=localhost",
                "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1");

        // Second unrelated key for cert/key mismatch validation test
        runOpenssl(
                "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                "-keyout", otherKeyFile.toString(),
                "-out", tempDir.resolve("other-cert.pem").toString(),
                "-days", "1",
                "-subj", "/CN=other");

        clientSslContext = trustContextForPem(Files.readAllBytes(certFile));
    }

    @Test
    void httpsProxyAndHttp308Redirect() throws Exception {

        var backendPort = freePort();
        var httpPort = freePort();
        var httpsPort = freePort();

        var backend = new Http1TestServer(backendPort, rootDir.resolve("doc"));
        backend.start();

        var configYaml = buildGatewayYaml(httpPort, httpsPort, "https://localhost:" + httpsPort + "/", certFile, keyFile, backendPort, "", "");
        var configFile = tempDir.resolve("gw-https.yaml");
        Files.writeString(configFile, configYaml);

        var gateway = startGateway(configFile);

        try {
            var httpsClient = HttpClient.newBuilder()
                    .sslContext(clientSslContext)
                    .followRedirects(HttpClient.Redirect.NEVER)
                    .connectTimeout(Duration.ofSeconds(10))
                    .build();

            // 1. HTTPS proxy works over JDK JSSE
            var httpsReq = HttpRequest.newBuilder()
                    .uri(URI.create("https://localhost:" + httpsPort + "/static/docs/index.rst"))
                    .GET()
                    .build();
            var httpsResp = httpsClient.send(httpsReq, HttpResponse.BodyHandlers.ofString());

            Assertions.assertEquals(200, httpsResp.statusCode());
            Assertions.assertTrue(httpsResp.sslSession().isPresent());
            var protocol = httpsResp.sslSession().get().getProtocol();
            Assertions.assertTrue(
                    protocol.equals("TLSv1.3") || protocol.equals("TLSv1.2"),
                    "Expected TLSv1.3 or TLSv1.2, got " + protocol);
            Assertions.assertTrue(
                    GatewayTls.DEFAULT_CIPHERS.contains(httpsResp.sslSession().get().getCipherSuite()),
                    "Expected Mozilla Intermediate cipher, got " + httpsResp.sslSession().get().getCipherSuite());

            // 2. HTTP port redirects with 308 preserving path & query
            var httpReq = HttpRequest.newBuilder()
                    .uri(URI.create("http://localhost:" + httpPort + "/static/docs/index.rst?foo=bar"))
                    .GET()
                    .build();
            var httpResp = httpsClient.send(httpReq, HttpResponse.BodyHandlers.ofString());

            Assertions.assertEquals(308, httpResp.statusCode());
            Assertions.assertEquals(
                    "https://localhost:" + httpsPort + "/static/docs/index.rst?foo=bar",
                    httpResp.headers().firstValue("location").orElse(""));

            // 3. Spoofed Host header still redirects to configured gateway.hostname (never Host header)
            var rawRedirect = rawHttpExchange(httpPort, "GET /trac-ui/app/ HTTP/1.1\r\nHost: evil.example.com\r\nConnection: close\r\n\r\n");
            Assertions.assertTrue(rawRedirect.startsWith("HTTP/1.1 308"), "Unexpected response: " + rawRedirect);
            Assertions.assertTrue(
                    rawRedirect.toLowerCase().contains("location: https://localhost:" + httpsPort + "/trac-ui/app/"),
                    "Expected redirect to configured hostname, got: " + rawRedirect);

            // 4. Protocol-relative URI is rejected with 400 Bad Request
            var rawBadUri = rawHttpExchange(httpPort, "GET //evil.example.com/phish HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
            Assertions.assertTrue(rawBadUri.startsWith("HTTP/1.1 400"), "Expected 400 for protocol-relative URI, got: " + rawBadUri);

            // 5. /availablez works over HTTPS on localhost
            var availReq = HttpRequest.newBuilder()
                    .uri(URI.create("https://localhost:" + httpsPort + "/availablez"))
                    .GET()
                    .build();
            var availResp = httpsClient.send(availReq, HttpResponse.BodyHandlers.ofString());
            Assertions.assertEquals(200, availResp.statusCode());
        }
        finally {
            gateway.stop();
            backend.stop();
        }
    }

    @Test
    void wssUpgradePreservesSslHandler() throws Exception {

        var wssPort = freePort();

        var plugins = new PluginManager();
        plugins.initConfigPlugins();
        var configFile = tempDir.resolve("dummy-root.yaml");
        Files.writeString(configFile, "platformInfo:\n  environment: UNIT_TESTS\n");
        var configManager = new ConfigManager(configFile.toString(), tempDir, plugins);

        var tlsConfig = GatewayTlsConfig.newBuilder()
                .setCert(certFile.toString())
                .setKey(keyFile.toString())
                .build();
        var sslContext = GatewayTls.buildSslContext(tlsConfig, configManager);

        var wsConfig = WebSocketServerProtocolConfig.newBuilder().websocketPath("/ws").build();
        var protocolHandler = ProtocolHandler.create()
                .withHttp(ChannelInboundHandlerAdapter::new)
                .withWebsocket(() -> new ChannelInboundHandlerAdapter() {
                    @Override
                    public void channelRead(ChannelHandlerContext ctx, Object msg) {
                        if (msg instanceof TextWebSocketFrame) {
                            var text = ((TextWebSocketFrame) msg).text();
                            ((TextWebSocketFrame) msg).release();
                            ctx.writeAndFlush(new TextWebSocketFrame("echo:" + text));
                        }
                    }
                }, req -> wsConfig);

        var concerns = TracGatewayConfig.coreConcerns("wss test", ServiceConfig.newBuilder().build()).build();
        var negotiator = new ProtocolNegotiator(protocolHandler, concerns, () -> sslContext);

        var boss = new NioEventLoopGroup(1, new DefaultThreadFactory("wss-boss"));
        var worker = new NioEventLoopGroup(2, new DefaultThreadFactory("wss-worker"));

        try {
            new ServerBootstrap()
                    .group(boss, worker)
                    .channel(NioServerSocketChannel.class)
                    .childHandler(negotiator)
                    .bind("127.0.0.1", wssPort)
                    .sync();

            var received = new CompletableFuture<String>();
            var wsClient = HttpClient.newBuilder()
                    .sslContext(clientSslContext)
                    .connectTimeout(Duration.ofSeconds(10))
                    .build();

            var ws = wsClient.newWebSocketBuilder()
                    .buildAsync(URI.create("wss://localhost:" + wssPort + "/ws"), new WebSocket.Listener() {
                        @Override
                        public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
                            received.complete(data.toString());
                            return CompletableFuture.completedFuture(null);
                        }
                    })
                    .get(10, TimeUnit.SECONDS);

            ws.sendText("hello-tls", true).get(5, TimeUnit.SECONDS);
            Assertions.assertEquals("echo:hello-tls", received.get(10, TimeUnit.SECONDS));
            ws.sendClose(WebSocket.NORMAL_CLOSURE, "done").get(5, TimeUnit.SECONDS);
        }
        finally {
            worker.shutdownGracefully(0, 3, TimeUnit.SECONDS).syncUninterruptibly();
            boss.shutdownGracefully(0, 3, TimeUnit.SECONDS).syncUninterruptibly();
        }
    }

    @Test
    void explicitProtocolAndCipherOverridesWork() throws Exception {

        var backendPort = freePort();
        var httpPort = freePort();
        var httpsPort = freePort();

        var backend = new Http1TestServer(backendPort, rootDir.resolve("doc"));
        backend.start();

        var configYaml = buildGatewayYaml(
                httpPort, httpsPort, "https://localhost:" + httpsPort, certFile, keyFile, backendPort,
                "    protocols:\n      - TLSv1.2\n",
                "    ciphers:\n      - TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256\n");
        var configFile = tempDir.resolve("gw-tls12-override.yaml");
        Files.writeString(configFile, configYaml);

        var gateway = startGateway(configFile);

        try {
            var httpsClient = HttpClient.newBuilder()
                    .sslContext(clientSslContext)
                    .connectTimeout(Duration.ofSeconds(10))
                    .build();

            var resp = httpsClient.send(
                    HttpRequest.newBuilder().uri(URI.create("https://localhost:" + httpsPort + "/static/docs/index.rst")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());

            Assertions.assertEquals(200, resp.statusCode());
            Assertions.assertEquals("TLSv1.2", resp.sslSession().orElseThrow().getProtocol());
            Assertions.assertEquals("TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256", resp.sslSession().orElseThrow().getCipherSuite());
        }
        finally {
            gateway.stop();
            backend.stop();
        }
    }

    @Test
    void gatewayServesExactConfiguredRandomKeypair() throws Exception {

        var freshCertFile = tempDir.resolve("random-" + UUID.randomUUID() + ".crt");
        var freshKeyFile = tempDir.resolve("random-" + UUID.randomUUID() + ".key");

        runOpenssl(
                "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                "-keyout", freshKeyFile.toString(),
                "-out", freshCertFile.toString(),
                "-days", "1",
                "-subj", "/CN=localhost/OU=" + UUID.randomUUID(),
                "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1");

        var freshCertBytes = Files.readAllBytes(freshCertFile);
        var expectedCert = (X509Certificate) CertificateFactory.getInstance("X.509")
                .generateCertificate(new ByteArrayInputStream(freshCertBytes));
        var freshClientSsl = trustContextForPem(freshCertBytes);

        var backendPort = freePort();
        var httpPort = freePort();
        var httpsPort = freePort();

        var backend = new Http1TestServer(backendPort, rootDir.resolve("doc"));
        backend.start();

        var configFile = tempDir.resolve("gw-random-key.yaml");
        Files.writeString(configFile, buildGatewayYaml(
                httpPort, httpsPort, "https://localhost:" + httpsPort, freshCertFile, freshKeyFile, backendPort, "", ""));

        var gateway = startGateway(configFile);

        try {
            // Client trusting ONLY the newly generated cert succeeds and observes that exact cert & public key
            var trustingClient = HttpClient.newBuilder()
                    .sslContext(freshClientSsl)
                    .connectTimeout(Duration.ofSeconds(10))
                    .build();

            var resp = trustingClient.send(
                    HttpRequest.newBuilder()
                            .uri(URI.create("https://localhost:" + httpsPort + "/static/docs/index.rst"))
                            .GET()
                            .build(),
                    HttpResponse.BodyHandlers.ofString());

            Assertions.assertEquals(200, resp.statusCode());
            var peerCerts = resp.sslSession().orElseThrow().getPeerCertificates();
            Assertions.assertTrue(peerCerts.length >= 1);
            var presentedCert = (X509Certificate) peerCerts[0];

            Assertions.assertEquals(expectedCert.getSerialNumber(), presentedCert.getSerialNumber());
            Assertions.assertEquals(expectedCert.getPublicKey(), presentedCert.getPublicKey());
            Assertions.assertTrue(Arrays.equals(expectedCert.getEncoded(), presentedCert.getEncoded()));

            // Client trusting only an unrelated cert fails the TLS handshake against this gateway
            var unrelatedClient = HttpClient.newBuilder()
                    .sslContext(clientSslContext)
                    .connectTimeout(Duration.ofSeconds(10))
                    .build();

            Assertions.assertThrows(Exception.class, () -> unrelatedClient.send(
                    HttpRequest.newBuilder()
                            .uri(URI.create("https://localhost:" + httpsPort + "/static/docs/index.rst"))
                            .GET()
                            .build(),
                    HttpResponse.BodyHandlers.ofString()));
        }
        finally {
            gateway.stop();
            backend.stop();
        }
    }

    @Test
    void startupValidationRejectsInvalidTlsConfig() throws Exception {

        var backendPort = freePort();

        // Missing publicUrl
        var missingUrl = tempDir.resolve("bad-no-url.yaml");
        Files.writeString(missingUrl, buildGatewayYaml(freePort(), freePort(), null, certFile, keyFile, backendPort, "", ""));
        Assertions.assertThrows(EStartup.class, () -> startGateway(missingUrl));

        // Invalid publicUrl (missing scheme)
        var badUrl = tempDir.resolve("bad-url.yaml");
        Files.writeString(badUrl, buildGatewayYaml(freePort(), freePort(), "localhost", certFile, keyFile, backendPort, "", ""));
        Assertions.assertThrows(EStartup.class, () -> startGateway(badUrl));

        // Invalid publicUrl (includes non-root path)
        var pathUrl = tempDir.resolve("bad-path-url.yaml");
        Files.writeString(pathUrl, buildGatewayYaml(freePort(), freePort(), "https://localhost/trac", certFile, keyFile, backendPort, "", ""));
        Assertions.assertThrows(EStartup.class, () -> startGateway(pathUrl));

        // Conflicting http:// publicUrl with gateway.tls
        var httpUrlWithTls = tempDir.resolve("bad-http-url.yaml");
        Files.writeString(httpUrlWithTls, buildGatewayYaml(freePort(), freePort(), "http://localhost", certFile, keyFile, backendPort, "", ""));
        Assertions.assertThrows(EStartup.class, () -> startGateway(httpUrlWithTls));

        // Colliding HTTP and TLS ports
        var samePort = freePort();
        var portCollision = tempDir.resolve("bad-same-port.yaml");
        Files.writeString(portCollision, buildGatewayYaml(samePort, samePort, "https://localhost:" + samePort, certFile, keyFile, backendPort, "", ""));
        Assertions.assertThrows(EStartup.class, () -> startGateway(portCollision));

        // Mismatched cert and key
        var mismatch = tempDir.resolve("bad-mismatch.yaml");
        var mismatchTlsPort = freePort();
        Files.writeString(mismatch, buildGatewayYaml(freePort(), mismatchTlsPort, "https://localhost:" + mismatchTlsPort, certFile, otherKeyFile, backendPort, "", ""));
        Assertions.assertThrows(EStartup.class, () -> startGateway(mismatch));

        // Unknown cipher override fails fast
        var badCipher = tempDir.resolve("bad-cipher.yaml");
        var badCipherTlsPort = freePort();
        Files.writeString(badCipher, buildGatewayYaml(
                freePort(), badCipherTlsPort, "https://localhost:" + badCipherTlsPort, certFile, keyFile, backendPort,
                "", "    ciphers:\n      - TLS_NOT_A_REAL_CIPHER\n"));
        Assertions.assertThrows(EStartup.class, () -> startGateway(badCipher));

        // Unknown protocol override fails fast
        var badProtocol = tempDir.resolve("bad-protocol.yaml");
        var badProtoTlsPort = freePort();
        Files.writeString(badProtocol, buildGatewayYaml(
                freePort(), badProtoTlsPort, "https://localhost:" + badProtoTlsPort, certFile, keyFile, backendPort,
                "    protocols:\n      - TLSv9.9\n", ""));
        Assertions.assertThrows(EStartup.class, () -> startGateway(badProtocol));
    }

    private static TracPlatformGateway startGateway(Path configFile) {

        var startup = Startup.useConfigFile(TracPlatformGateway.class, tempDir, configFile.toString(), "test-secret");
        startup.runStartupSequence();

        var gateway = new TracPlatformGateway(startup.getPlugins(), startup.getConfig());
        gateway.start();
        return gateway;
    }

    private static String buildGatewayYaml(
            int httpPort, int httpsPort, String publicUrl,
            Path cert, Path key, int backendPort,
            String protocolsBlock, String ciphersBlock) {

        var publicUrlLine = publicUrl != null ? "  publicUrl: " + publicUrl + "\n" : "";

        return "platformInfo:\n"
                + "  environment: UNIT_TESTS\n"
                + "  production: false\n"
                + "gateway:\n"
                + publicUrlLine
                + "  tls:\n"
                + "    cert: " + cert.toAbsolutePath() + "\n"
                + "    key: " + key.toAbsolutePath() + "\n"
                + protocolsBlock
                + ciphersBlock
                + "  routes:\n"
                + "    - routeName: Test Server\n"
                + "      routeType: HTTP\n"
                + "      match:\n"
                + "        host: localhost\n"
                + "        path: /static/docs\n"
                + "      target:\n"
                + "        scheme: http\n"
                + "        host: localhost\n"
                + "        port: " + backendPort + "\n"
                + "        path: /\n"
                + "services:\n"
                + "  gateway:\n"
                + "    port: " + httpPort + "\n"
                + "    tlsPort: " + httpsPort + "\n"
                + "    properties:\n"
                + "      network.bindAddress: 127.0.0.1\n"
                + "      network.idleTimeout: 5\n"
                + "deployment:\n"
                + "  layout: LOCALHOST\n";
    }

    private static String rawHttpExchange(int port, String request) throws Exception {

        try (var socket = new Socket("127.0.0.1", port)) {
            socket.setSoTimeout(5000);
            var out = new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.US_ASCII);
            out.write(request);
            out.flush();

            var in = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII));
            var sb = new StringBuilder();
            String line;
            while ((line = in.readLine()) != null) {
                sb.append(line).append("\r\n");
                if (line.isEmpty())
                    break;
            }
            return sb.toString();
        }
    }

    private static int freePort() throws Exception {
        try (var socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static void runOpenssl(String... args) throws Exception {

        var cmd = new String[args.length + 1];
        cmd[0] = "openssl";
        System.arraycopy(args, 0, cmd, 1, args.length);

        var proc = new ProcessBuilder(cmd).redirectErrorStream(true).start();
        var output = new String(proc.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        var exit = proc.waitFor();
        Assertions.assertEquals(0, exit, "openssl failed: " + output);
    }

    private static SSLContext trustContextForPem(byte[] pemBytes) throws Exception {

        var cf = CertificateFactory.getInstance("X.509");
        var certs = cf.generateCertificates(new ByteArrayInputStream(pemBytes));

        var ks = KeyStore.getInstance(KeyStore.getDefaultType());
        ks.load(null, null);
        int i = 0;
        for (var cert : certs)
            ks.setCertificateEntry("cert-" + i++, cert);

        var tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(ks);

        var ssl = SSLContext.getInstance("TLS");
        ssl.init(null, tmf.getTrustManagers(), null);
        return ssl;
    }
}
