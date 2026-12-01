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
import org.finos.tracdap.config.GatewayTlsConfig;

import io.netty.handler.ssl.CipherSuiteFilter;
import io.netty.handler.ssl.IdentityCipherSuiteFilter;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.SslProvider;
import io.netty.handler.ssl.SupportedCipherSuiteFilter;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.net.ssl.SSLContext;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.security.KeyFactory;
import java.security.NoSuchAlgorithmException;
import java.security.PrivateKey;
import java.security.Signature;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;


public final class GatewayTls {

    private static final Logger log = LoggerFactory.getLogger(GatewayTls.class);

    // Default TLS configuration follows the Mozilla "Intermediate" baseline:
    //   - TLS 1.3 and TLS 1.2 only (legacy TLS 1.0/1.1 disabled)
    //   - AEAD + Forward Secrecy (ECDHE) cipher suites only, covering both RSA and ECDSA certs
    //   - Excludes CBC-mode and static-RSA suites that enterprise/finserv scanners flag as weak
    // Callers with legacy client requirements can override protocols and/or ciphers via
    // gateway.tls.protocols and gateway.tls.ciphers in trac-platform.yaml.

    public static final List<String> DEFAULT_PROTOCOLS = List.of(
            "TLSv1.3",
            "TLSv1.2");

    public static final List<String> DEFAULT_CIPHERS = List.of(
            // TLS 1.3
            "TLS_AES_256_GCM_SHA384",
            "TLS_AES_128_GCM_SHA256",
            "TLS_CHACHA20_POLY1305_SHA256",
            // TLS 1.2 (ECDSA)
            "TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384",
            "TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256",
            "TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256",
            // TLS 1.2 (RSA)
            "TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384",
            "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256",
            "TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256");

    private GatewayTls() {
    }

    public static SslContext buildSslContext(GatewayTlsConfig tlsConfig, ConfigManager configManager) {

        if (tlsConfig.getCert().isBlank())
            throw new EStartup("Gateway TLS config is missing required setting [gateway.tls.cert]");

        if (tlsConfig.getKey().isBlank())
            throw new EStartup("Gateway TLS config is missing required setting [gateway.tls.key]");

        byte[] certBytes;
        byte[] keyBytes;

        try {
            certBytes = configManager.loadBinaryConfig(tlsConfig.getCert());
        }
        catch (Exception e) {
            throw new EStartup(String.format(
                    "Failed to load gateway TLS certificate [%s]: %s",
                    tlsConfig.getCert(), e.getMessage()), e);
        }

        try {
            keyBytes = configManager.loadBinaryConfig(tlsConfig.getKey());
        }
        catch (Exception e) {
            throw new EStartup(String.format(
                    "Failed to load gateway TLS private key [%s]: %s",
                    tlsConfig.getKey(), e.getMessage()), e);
        }

        var supportedParams = defaultSupportedParams();
        var supportedProtocols = Set.of(supportedParams.getProtocols());
        var supportedCiphers = Set.of(supportedParams.getCipherSuites());

        var protocols = resolveProtocols(tlsConfig.getProtocolsList(), supportedProtocols);
        var explicitCiphers = tlsConfig.getCiphersCount() > 0;
        var ciphers = resolveCiphers(tlsConfig.getCiphersList(), supportedCiphers);
        CipherSuiteFilter cipherFilter = explicitCiphers
                ? IdentityCipherSuiteFilter.INSTANCE
                : SupportedCipherSuiteFilter.INSTANCE;

        try {
            verifyCertMatchesKey(certBytes, keyBytes);

            // Explicitly use Java's JSSE TLS implementation (SslProvider.JDK), avoiding native OpenSSL/tcnative.
            var sslContext = SslContextBuilder
                    .forServer(new ByteArrayInputStream(certBytes), new ByteArrayInputStream(keyBytes))
                    .sslProvider(SslProvider.JDK)
                    .protocols(protocols)
                    .ciphers(ciphers, cipherFilter)
                    .build();

            log.info("Gateway TLS configured using JDK JSSE (protocols = {}, ciphers = {})",
                    protocols, sslContext.cipherSuites());

            return sslContext;
        }
        catch (EStartup e) {
            throw e;
        }
        catch (Exception e) {
            throw new EStartup(String.format(
                    "Failed to initialize gateway TLS context (expected PEM certificate chain and unencrypted PKCS#8 PEM private key): %s",
                    e.getMessage()), e);
        }
    }

    private static final Pattern PKCS8_PEM_PATTERN = Pattern.compile(
            "-----BEGIN PRIVATE KEY-----([^-]+)-----END PRIVATE KEY-----",
            Pattern.DOTALL);

    private static void verifyCertMatchesKey(byte[] certBytes, byte[] keyBytes) throws Exception {

        var cf = CertificateFactory.getInstance("X.509");
        var certs = cf.generateCertificates(new ByteArrayInputStream(certBytes));

        if (certs.isEmpty())
            throw new EStartup("Gateway TLS certificate file contains no X.509 certificates");

        var leaf = (X509Certificate) certs.iterator().next();
        var publicKey = leaf.getPublicKey();

        var keyPem = new String(keyBytes, StandardCharsets.US_ASCII);
        var matcher = PKCS8_PEM_PATTERN.matcher(keyPem);

        if (!matcher.find()) {
            throw new EStartup(
                    "Gateway TLS private key must be an unencrypted PKCS#8 PEM key (-----BEGIN PRIVATE KEY-----); " +
                    "convert PKCS#1/SEC1 keys with 'openssl pkey'");
        }

        var der = Base64.getMimeDecoder().decode(matcher.group(1));
        PrivateKey privateKey;

        try {
            var keyFactory = KeyFactory.getInstance(publicKey.getAlgorithm());
            privateKey = keyFactory.generatePrivate(new PKCS8EncodedKeySpec(der));
        }
        catch (Exception e) {
            throw new EStartup(
                    "Gateway TLS private key does not match leaf certificate algorithm [" + publicKey.getAlgorithm() + "]: " + e.getMessage(),
                    e);
        }

        var sigAlg = signatureAlgorithmFor(publicKey.getAlgorithm());
        if (sigAlg != null) {
            var probe = "tracdap-gateway-tls-key-check".getBytes(StandardCharsets.UTF_8);
            var signer = Signature.getInstance(sigAlg);
            signer.initSign(privateKey);
            signer.update(probe);
            var sig = signer.sign();

            var verifier = Signature.getInstance(sigAlg);
            verifier.initVerify(publicKey);
            verifier.update(probe);
            if (!verifier.verify(sig)) {
                throw new EStartup("Gateway TLS private key does not match the leaf certificate public key");
            }
        }
    }

    private static String signatureAlgorithmFor(String keyAlgorithm) {

        switch (keyAlgorithm) {
            case "RSA": return "SHA256withRSA";
            case "EC": return "SHA256withECDSA";
            case "DSA": return "SHA256withDSA";
            case "Ed25519": return "Ed25519";
            case "Ed448": return "Ed448";
            default: return null;
        }
    }

    private static javax.net.ssl.SSLParameters defaultSupportedParams() {

        try {
            return SSLContext.getDefault().getSupportedSSLParameters();
        }
        catch (NoSuchAlgorithmException e) {
            throw new EStartup("JDK default SSLContext is not available: " + e.getMessage(), e);
        }
    }

    private static List<String> resolveProtocols(List<String> configured, Set<String> supported) {

        if (!configured.isEmpty()) {
            var resolved = new ArrayList<String>(configured.size());
            for (var raw : configured) {
                var protocol = raw == null ? "" : raw.trim();
                if (protocol.isEmpty() || !supported.contains(protocol)) {
                    throw new EStartup(String.format(
                            "Unsupported TLS protocol in [gateway.tls.protocols]: [%s]", raw));
                }
                resolved.add(protocol);
            }
            return resolved;
        }

        var resolved = new ArrayList<String>();
        for (var protocol : DEFAULT_PROTOCOLS) {
            if (supported.contains(protocol))
                resolved.add(protocol);
        }

        if (resolved.isEmpty())
            throw new EStartup("None of the default TLS protocols " + DEFAULT_PROTOCOLS + " are supported by this JDK");

        return resolved;
    }

    private static List<String> resolveCiphers(List<String> configured, Set<String> supported) {

        if (!configured.isEmpty()) {
            var resolved = new ArrayList<String>(configured.size());
            for (var raw : configured) {
                var cipher = raw == null ? "" : raw.trim();
                if (cipher.isEmpty() || !supported.contains(cipher)) {
                    throw new EStartup(String.format(
                            "Unsupported TLS cipher suite in [gateway.tls.ciphers]: [%s]", raw));
                }
                resolved.add(cipher);
            }
            return resolved;
        }

        return DEFAULT_CIPHERS;
    }
}
