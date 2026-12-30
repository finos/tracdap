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

package org.finos.tracdap.common.exec.local;

import com.google.common.io.MoreFiles;
import com.google.common.io.RecursiveDeleteOption;
import org.finos.tracdap.common.exception.EStartup;
import org.finos.tracdap.common.exec.BatchConfig;
import org.slf4j.Logger;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.PosixFilePermission;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;


abstract class AbstractSudoBatchExecutor extends AbstractLocalBatchExecutor {

    protected static final String RUNTIME_USER = "trac_runtime";
    protected static final String RUNTIME_GROUP = "trac";
    protected static final long PROBE_TIMEOUT_SECONDS = 10L;
    protected static final long CHMOD_TIMEOUT_SECONDS = 30L;

    // Matches /etc/sudoers.d/trac-local-executor Defaults:trac_platform env_keep
    static final Set<String> SUDO_ENV_KEEP = Set.of(
            "SSL_CERT_FILE", "REQUESTS_CA_BUNDLE", "VIRTUAL_ENV",
            "LANG", "LC_ALL", "LC_CTYPE", "TZ",
            "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY",
            "http_proxy", "https_proxy", "no_proxy");

    Path sudoBinary = Path.of("/usr/bin/sudo");
    Path setprivBinary = Path.of("/usr/bin/setpriv");
    Path chmodBinary = Path.of("/usr/bin/chmod");
    Path trueBinary = Path.of("/usr/bin/true");

    protected AbstractSudoBatchExecutor(Properties properties, Logger logger) {
        super(properties, System.getProperty(PROCESS_USERNAME_PROPERTY), logger);
        if (batchRootDir == null) {
            throw failStartup("%s requires config property [%s]", getClass().getSimpleName(), CONFIG_BATCH_DIR);
        }
    }

    protected EStartup failStartup(String fmt, Object... args) {
        var err = String.format(fmt, args);
        log.error(err);
        return new EStartup(err);
    }

    protected EStartup failStartup(Throwable cause, String fmt, Object... args) {
        var err = String.format(fmt, args);
        log.error(err, cause);
        return new EStartup(err, cause);
    }

    @Override
    protected List<String> tracPythonArgs() {
        return List.of("-I", "-m", "tracdap.rt.launch");
    }

    @Override
    protected void configureEnvironment(ProcessBuilder pb, BatchConfig batchConfig) {
        super.configureEnvironment(pb, batchConfig);
        var unforwarded = batchConfig.getEnvironment().keySet().stream()
                .filter(k -> !SUDO_ENV_KEEP.contains(k))
                .sorted()
                .collect(Collectors.toList());
        if (!unforwarded.isEmpty()) {
            log.warn("Per-job env vars {} are outside sudo env_keep and will be stripped by sudo env_reset", unforwarded);
        }
    }

    @Override
    protected void onDeleteBatchDirFailed(String jobKey, Path batchDir, IOException error) {
        var normalized = batchDir.toAbsolutePath().normalize();
        if (!normalized.startsWith(batchRootDir) || normalized.equals(batchRootDir)) {
            log.error("Refusing chmod fallback outside batchRootDir [{}]: [{}]", batchRootDir, normalized);
            return;
        }
        var scratchDir = normalized.resolve("scratch").normalize();
        if (!scratchDir.startsWith(normalized) || !Files.exists(scratchDir, LinkOption.NOFOLLOW_LINKS)) {
            log.warn("Failed to clean sandbox [{}] for job [{}]: {}", normalized, jobKey, error.getMessage(), error);
            return;
        }
        try {
            var attrs = Files.readAttributes(scratchDir, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
            if (attrs.isSymbolicLink() || !attrs.isDirectory()) {
                log.warn("Refusing chmod fallback on non-directory scratch [{}] for job [{}]", scratchDir, jobKey);
                return;
            }
        }
        catch (IOException e) {
            log.warn("Failed to inspect scratch [{}] for job [{}]: {}", scratchDir, jobKey, e.getMessage());
            return;
        }

        setPosixPermissionsQuietly(normalized, PERM_0750);
        try {
            runChmodFallback(jobKey, scratchDir);
        }
        finally {
            setPosixPermissionsQuietly(normalized, PERM_0700);
        }

        try {
            MoreFiles.deleteRecursively(normalized, RecursiveDeleteOption.ALLOW_INSECURE);
        }
        catch (IOException retryError) {
            log.warn("Failed to clean sandbox [{}] for job [{}] after chmod fallback: {}",
                    normalized, jobKey, retryError.getMessage(), retryError);
        }
    }

    private void runChmodFallback(String jobKey, Path scratchDir) {
        var pb = new ProcessBuilder(List.of(
                sudoBinary.toString(), "-n", "-u", RUNTIME_USER, "-g", RUNTIME_GROUP, "--",
                chmodBinary.toString(), "-fR", "ug+rwx,a-t", "--", scratchDir.toString()));
        pb.redirectInput(ProcessBuilder.Redirect.from(NULL_FILE));
        pb.redirectOutput(ProcessBuilder.Redirect.DISCARD);
        pb.redirectError(ProcessBuilder.Redirect.DISCARD);

        Process proc = null;
        try {
            proc = pb.start();
            // Ignore exit code: scratch itself is owned by trac_platform, so chmod exits 1 even after fixing descendants.
            if (!proc.waitFor(CHMOD_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                log.warn("chmod fallback timed out after {}s for job [{}]", CHMOD_TIMEOUT_SECONDS, jobKey);
                proc.destroyForcibly();
                proc.waitFor(2, TimeUnit.SECONDS);
            }
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            if (proc != null) proc.destroyForcibly();
        }
        catch (IOException e) {
            log.warn("Failed to invoke chmod fallback for job [{}]: {}", jobKey, e.getMessage());
        }
        finally {
            if (proc != null) closeProcessStreams(proc);
        }
    }

    protected void verifyExecutableBinary(Path binary, String description) {
        if (binary == null || !Files.isRegularFile(binary) || !Files.isExecutable(binary)) {
            throw failStartup("Required %s binary is missing or not executable: [%s]", description, binary);
        }
    }

    protected boolean hasWorldPermissions(Path dir) throws IOException {
        var perms = Files.getPosixFilePermissions(dir);
        return perms.contains(PosixFilePermission.OTHERS_READ)
                || perms.contains(PosixFilePermission.OTHERS_WRITE)
                || perms.contains(PosixFilePermission.OTHERS_EXECUTE);
    }

    protected void runStartupProbe(List<String> command, String description) {
        Path outputFile = null;
        Process proc = null;
        try {
            outputFile = Files.createTempFile("trac-probe-", ".out");
            var pb = new ProcessBuilder(command);
            pb.redirectInput(ProcessBuilder.Redirect.from(NULL_FILE));
            pb.redirectErrorStream(true);
            pb.redirectOutput(outputFile.toFile());

            proc = pb.start();
            if (!proc.waitFor(PROBE_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                proc.destroyForcibly();
                proc.waitFor(1, TimeUnit.SECONDS);
                throw failStartup("%s startup probe timed out after %ds", description, PROBE_TIMEOUT_SECONDS);
            }
            if (proc.exitValue() != 0) {
                var out = readBoundedOutput(outputFile);
                throw failStartup("%s startup probe failed (exit %d): %s",
                        description, proc.exitValue(), out.isBlank() ? "(no output)" : out.trim());
            }
        }
        catch (EStartup e) {
            throw e;
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            if (proc != null) proc.destroyForcibly();
            throw failStartup(e, "%s startup probe interrupted", description);
        }
        catch (IOException e) {
            throw failStartup(e, "%s startup probe failed to execute: %s", description, e.getMessage());
        }
        finally {
            if (proc != null) closeProcessStreams(proc);
            if (outputFile != null) {
                try { Files.deleteIfExists(outputFile); } catch (IOException ignored) {}
            }
        }
    }

    private String readBoundedOutput(Path file) {
        try (var stream = Files.newInputStream(file)) {
            var buf = stream.readNBytes(4096);
            return new String(buf, StandardCharsets.UTF_8);
        }
        catch (IOException e) {
            return "";
        }
    }
}
