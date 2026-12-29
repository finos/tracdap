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
import java.io.InputStream;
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

    protected static final Path DEFAULT_SUDO_BINARY = Path.of("/usr/bin/sudo");
    protected static final Path DEFAULT_SETPRIV_BINARY = Path.of("/usr/bin/setpriv");
    protected static final Path DEFAULT_CHMOD_BINARY = Path.of("/usr/bin/chmod");
    protected static final Path DEFAULT_TRUE_BINARY = Path.of("/usr/bin/true");

    protected static final long PROBE_TIMEOUT_SECONDS = 10L;
    protected static final long CHMOD_TIMEOUT_SECONDS = 30L;

    // Matches /etc/sudoers.d/trac-local-executor Defaults:trac_platform env_keep
    static final Set<String> SUDO_ENV_KEEP = Set.of(
            "SSL_CERT_FILE", "REQUESTS_CA_BUNDLE", "VIRTUAL_ENV",
            "LANG", "LC_ALL", "LC_CTYPE", "TZ",
            "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY",
            "http_proxy", "https_proxy", "no_proxy");

    private static final int MAX_PROBE_OUTPUT_BYTES = 4096;

    protected final Path sudoBinary;
    protected final Path setprivBinary;
    protected final Path chmodBinary;
    protected final Path trueBinary;

    protected AbstractSudoBatchExecutor(
            Properties properties,
            Path sudoBinary,
            Path setprivBinary,
            Path chmodBinary,
            Path trueBinary,
            Logger logger) {

        super(properties, System.getProperty(PROCESS_USERNAME_PROPERTY), logger);

        if (batchRootDir == null) {
            var err = String.format(
                    "%s requires config property [%s]",
                    getClass().getSimpleName(), CONFIG_BATCH_DIR);
            log.error(err);
            throw new EStartup(err);
        }

        this.sudoBinary = sudoBinary;
        this.setprivBinary = setprivBinary;
        this.chmodBinary = chmodBinary;
        this.trueBinary = trueBinary;
    }

    @Override
    protected List<String> tracPythonArgs() {
        return List.of("-I", "-m", "tracdap.rt.launch");
    }

    @Override
    protected void configureEnvironment(ProcessBuilder pb, BatchConfig batchConfig) {
        super.configureEnvironment(pb, batchConfig);

        var jobEnv = batchConfig.getEnvironment();
        if (jobEnv != null && !jobEnv.isEmpty()) {
            var unforwarded = jobEnv.keySet().stream()
                    .filter(k -> !SUDO_ENV_KEEP.contains(k))
                    .sorted()
                    .collect(Collectors.toList());

            if (!unforwarded.isEmpty()) {
                log.warn(
                        "Per-job environment variables {} are not in sudo env_keep and will be stripped by sudo env_reset",
                        unforwarded);
            }
        }
    }

    @Override
    protected void onDeleteBatchDirFailed(String jobKey, Path batchDir, IOException error) {

        var normalizedBatchDir = batchDir.toAbsolutePath().normalize();

        if (!normalizedBatchDir.startsWith(batchRootDir) || normalizedBatchDir.equals(batchRootDir)) {
            log.error("Refusing chmod fallback for sandbox directory [{}] outside batchRootDir [{}] (job [{}])",
                    normalizedBatchDir, batchRootDir, jobKey);
            return;
        }

        var scratchDir = normalizedBatchDir.resolve("scratch").normalize();

        if (!scratchDir.startsWith(normalizedBatchDir) || scratchDir.equals(normalizedBatchDir)) {
            log.error("Refusing chmod fallback: invalid scratch path [{}] (job [{}])", scratchDir, jobKey);
            return;
        }

        if (!Files.exists(scratchDir, LinkOption.NOFOLLOW_LINKS)) {
            log.warn("Failed to clean up sandbox directory [{}] for job [{}] (no scratch dir for chmod fallback): {}",
                    normalizedBatchDir, jobKey, error.getMessage(), error);
            return;
        }

        try {
            var attrs = Files.readAttributes(scratchDir, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
            if (attrs.isSymbolicLink() || !attrs.isDirectory()) {
                log.warn("Refusing chmod fallback on non-directory scratch path [{}] for job [{}]", scratchDir, jobKey);
                return;
            }
        }
        catch (IOException attrError) {
            log.warn("Failed to inspect scratch directory [{}] for job [{}]: {}",
                    scratchDir, jobKey, attrError.getMessage(), attrError);
            return;
        }

        log.info("Retrying sandbox cleanup for job [{}] after repairing scratch permissions in [{}]", jobKey, scratchDir);

        setPosixPermissionsQuietly(normalizedBatchDir, PERM_0750);

        try {
            runChmodFallback(jobKey, scratchDir);
        }
        finally {
            setPosixPermissionsQuietly(normalizedBatchDir, PERM_0700);
        }

        try {
            MoreFiles.deleteRecursively(normalizedBatchDir, RecursiveDeleteOption.ALLOW_INSECURE);
        }
        catch (IOException retryError) {
            log.warn("Failed to clean up sandbox directory [{}] for job [{}] after chmod fallback: {}",
                    normalizedBatchDir, jobKey, retryError.getMessage(), retryError);
        }
    }

    private void runChmodFallback(String jobKey, Path scratchDir) {

        var cmd = List.of(
                sudoBinary.toString(),
                "-n", "-u", RUNTIME_USER, "-g", RUNTIME_GROUP, "--",
                chmodBinary.toString(),
                "-fR", "ug+rwx,a-t", "--",
                scratchDir.toString());

        var pb = new ProcessBuilder(cmd);
        pb.redirectInput(ProcessBuilder.Redirect.from(NULL_FILE));
        pb.redirectOutput(ProcessBuilder.Redirect.DISCARD);
        pb.redirectError(ProcessBuilder.Redirect.DISCARD);

        Process proc = null;
        try {
            proc = pb.start();
            // Ignore exit code: scratch itself is owned by trac_platform, so chmod exits 1
            // even after successfully repairing all trac_runtime-owned descendants.
            if (!proc.waitFor(CHMOD_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                log.warn("chmod fallback timed out after {}s for job [{}], terminating", CHMOD_TIMEOUT_SECONDS, jobKey);
                proc.destroyForcibly();
                proc.waitFor(2, TimeUnit.SECONDS);
            }
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            if (proc != null) {
                proc.destroyForcibly();
            }
            log.warn("Interrupted during chmod fallback for job [{}]", jobKey);
        }
        catch (IOException e) {
            log.warn("Failed to invoke chmod fallback for job [{}]: {}", jobKey, e.getMessage());
        }
        finally {
            if (proc != null) {
                closeProcessStreams(proc);
            }
        }
    }

    protected void verifyExecutableBinary(Path binary, String description) {
        if (binary == null || !Files.exists(binary) || !Files.isRegularFile(binary) || !Files.isExecutable(binary)) {
            var err = String.format("Required %s binary is missing or not executable: [%s]", description, binary);
            log.error(err);
            throw new EStartup(err);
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
                var err = String.format("%s startup probe timed out after %ds", description, PROBE_TIMEOUT_SECONDS);
                log.error(err);
                throw new EStartup(err);
            }

            if (proc.exitValue() != 0) {
                var output = readBoundedFile(outputFile);
                var err = String.format(
                        "%s startup probe failed (exit code %d): %s",
                        description, proc.exitValue(), output.isBlank() ? "(no output)" : output.trim());
                log.error(err);
                throw new EStartup(err);
            }
        }
        catch (EStartup e) {
            throw e;
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            if (proc != null) {
                proc.destroyForcibly();
            }
            var err = String.format("%s startup probe interrupted", description);
            log.error(err, e);
            throw new EStartup(err, e);
        }
        catch (IOException e) {
            var err = String.format("%s startup probe failed to execute: %s", description, e.getMessage());
            log.error(err, e);
            throw new EStartup(err, e);
        }
        finally {
            if (proc != null) {
                closeProcessStreams(proc);
            }
            if (outputFile != null) {
                try {
                    Files.deleteIfExists(outputFile);
                }
                catch (IOException ignored) {
                    // Best-effort temp file cleanup
                }
            }
        }
    }

    private String readBoundedFile(Path file) {
        try (InputStream stream = Files.newInputStream(file)) {
            var buffer = new byte[MAX_PROBE_OUTPUT_BYTES];
            var total = 0;
            while (total < buffer.length) {
                var n = stream.read(buffer, total, buffer.length - total);
                if (n < 0) {
                    break;
                }
                total += n;
            }
            return new String(buffer, 0, total, StandardCharsets.UTF_8);
        }
        catch (IOException e) {
            return "";
        }
    }
}
