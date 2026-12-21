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

import org.finos.tracdap.common.exception.EExecutorAccess;
import org.finos.tracdap.common.exec.BatchConfig;
import org.finos.tracdap.common.exec.BatchStatusCode;
import org.finos.tracdap.common.exec.BatchVolumeType;
import org.finos.tracdap.common.exec.ExecutorBasicTestSuite;
import org.finos.tracdap.common.exec.LaunchArg;
import org.finos.tracdap.common.exec.LaunchCmd;
import org.finos.tracdap.common.metadata.UuidFactory;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.HashMap;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;


public class LocalExecutorBasicTest extends ExecutorBasicTestSuite {

    private LocalBatchExecutor localExecutor;

    @BeforeEach
    public void setupExecutor(@TempDir Path tempDir) throws Exception {

        var batchRoot = Files.createDirectory(tempDir.resolve("batches"));

        var executorProps = new Properties();
        executorProps.setProperty(LocalBatchExecutor.CONFIG_VENV_PATH, tempDir.normalize().toString());
        executorProps.setProperty(LocalBatchExecutor.CONFIG_BATCH_DIR, batchRoot.normalize().toString());

        localExecutor = new LocalBatchExecutor(executorProps);
        executor = localExecutor;
        executor.start();
    }

    @Override
    protected boolean targetIsWindows() {

        return System.getProperty("os.name", "unknown").toLowerCase().startsWith("win");
    }

    @Test
    void deleteBatch_beforeSubmit() {

        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var batchState = localExecutor.createBatch(jobKey);
        var batchDir = Path.of(batchState.getBatchDir());

        batchState = localExecutor.addVolume(jobKey, batchState, "config", BatchVolumeType.CONFIG_VOLUME);
        batchState = localExecutor.addFile(
                jobKey, batchState, "config", "sys_config.json",
                "{}".getBytes(StandardCharsets.UTF_8));

        Assertions.assertTrue(Files.exists(batchDir.resolve("config").resolve("sys_config.json")));

        localExecutor.deleteBatch(jobKey, batchState);

        Assertions.assertFalse(Files.exists(batchDir));
    }

    @Test
    void deleteBatch_beforeSubmit_batchPersistRetainsDir(@TempDir Path tempDir) throws Exception {

        var batchRoot = Files.createDirectory(tempDir.resolve("batches"));

        var executorProps = new Properties();
        executorProps.setProperty(LocalBatchExecutor.CONFIG_VENV_PATH, tempDir.normalize().toString());
        executorProps.setProperty(LocalBatchExecutor.CONFIG_BATCH_DIR, batchRoot.normalize().toString());
        executorProps.setProperty(LocalBatchExecutor.CONFIG_BATCH_PERSIST, "true");

        var persistExecutor = new LocalBatchExecutor(executorProps);
        persistExecutor.start();

        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var batchState = persistExecutor.createBatch(jobKey);
        var batchDir = Path.of(batchState.getBatchDir());

        batchState = persistExecutor.addVolume(jobKey, batchState, "config", BatchVolumeType.CONFIG_VOLUME);
        batchState = persistExecutor.addFile(
                jobKey, batchState, "config", "sys_config.json",
                "{}".getBytes(StandardCharsets.UTF_8));

        persistExecutor.deleteBatch(jobKey, batchState);

        Assertions.assertTrue(Files.exists(batchDir.resolve("config").resolve("sys_config.json")));
    }

    @Test
    void deleteBatch_unknownProcessHandleAndIdempotent() {

        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var batchState = localExecutor.createBatch(jobKey);
        var batchDir = Path.of(batchState.getBatchDir());

        batchState = localExecutor.addVolume(jobKey, batchState, "config", BatchVolumeType.CONFIG_VOLUME);
        batchState = localExecutor.addFile(
                jobKey, batchState, "config", "sys_config.json",
                "{}".getBytes(StandardCharsets.UTF_8));

        var detachedState = batchState.withPid(999_999L);

        localExecutor.deleteBatch(jobKey, detachedState);
        Assertions.assertFalse(Files.exists(batchDir));

        // Second call when sandbox directory is already gone should be a no-op
        localExecutor.deleteBatch(jobKey, detachedState);
        Assertions.assertFalse(Files.exists(batchDir));
    }

    @Test
    void submitBatch_stripsNonAllowlistedEnvironment() throws Exception {

        Assumptions.assumeFalse(targetIsWindows());

        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var batchState = localExecutor.createBatch(jobKey);

        try {
            batchState = localExecutor.addVolume(jobKey, batchState, "log", BatchVolumeType.OUTPUT_VOLUME);

            var batchConfig = BatchConfig.forCommand(LaunchCmd.custom("env"), List.of());
            batchConfig.addLoggingRedirect(
                    LaunchArg.path("log", "stdout.log"),
                    LaunchArg.path("log", "stderr.log"));
            batchConfig.addEnvironmentVariable("TRAC_TEST_EXTRA", "expected");

            batchState = localExecutor.submitBatch(jobKey, batchState, batchConfig);
            awaitCompletion(jobKey, batchState, 5000);

            var stdout = new String(
                    localExecutor.getOutputFile(jobKey, batchState, "log", "stdout.log"),
                    StandardCharsets.UTF_8);

            var childEnv = new HashMap<String, String>();
            for (var line : stdout.split("\\R")) {
                var sep = line.indexOf('=');
                if (sep > 0)
                    childEnv.put(line.substring(0, sep), line.substring(sep + 1));
            }

            var allowed = Set.of(
                    "PATH", "HOME", "TMPDIR", "LANG", "LC_ALL", "LC_CTYPE", "TZ",
                    "SSL_CERT_FILE", "REQUESTS_CA_BUNDLE",
                    "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY",
                    "http_proxy", "https_proxy", "no_proxy",
                    "VIRTUAL_ENV", "TRAC_TEST_EXTRA");

            Assertions.assertTrue(childEnv.containsKey("VIRTUAL_ENV"), "VIRTUAL_ENV must be set");
            Assertions.assertEquals("expected", childEnv.get("TRAC_TEST_EXTRA"));

            if (System.getenv("PATH") != null)
                Assertions.assertTrue(childEnv.containsKey("PATH"), "PATH must pass through");

            for (var key : childEnv.keySet()) {
                Assertions.assertTrue(allowed.contains(key), "Unexpected env var leaked to child: " + key);
            }

            var nonAllowlistedHostKey = System.getenv().keySet().stream()
                    .filter(k -> !allowed.contains(k))
                    .findFirst();
            nonAllowlistedHostKey.ifPresent(key ->
                    Assertions.assertFalse(childEnv.containsKey(key), "Host env var should be stripped: " + key));
        }
        finally {
            localExecutor.deleteBatch(jobKey, batchState);
        }
    }

    @Test
    void submitBatch_appliesLaunchPrefix(@TempDir Path tempDir) throws Exception {

        Assumptions.assumeFalse(targetIsWindows());

        var batchRoot = Files.createDirectory(tempDir.resolve("batches"));
        var markerFile = tempDir.resolve("prefix-marker.txt");
        var wrapperScript = tempDir.resolve("prefix-wrapper.sh");

        Files.writeString(wrapperScript,
                "#!/bin/sh\n" +
                "printf '%s' \"$1\" > '" + markerFile.toAbsolutePath() + "'\n" +
                "shift\n" +
                "exec \"$@\"\n",
                StandardCharsets.UTF_8);
        Files.setPosixFilePermissions(wrapperScript, PosixFilePermissions.fromString("rwxr-xr-x"));

        var executorProps = new Properties();
        executorProps.setProperty(LocalBatchExecutor.CONFIG_VENV_PATH, tempDir.normalize().toString());
        executorProps.setProperty(LocalBatchExecutor.CONFIG_BATCH_DIR, batchRoot.normalize().toString());
        executorProps.setProperty(LocalBatchExecutor.CONFIG_LAUNCH_PREFIX, wrapperScript + " --from-prefix");

        var prefixedExecutor = new LocalBatchExecutor(executorProps);
        prefixedExecutor.start();

        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var batchState = prefixedExecutor.createBatch(jobKey);

        try {
            batchState = prefixedExecutor.addVolume(jobKey, batchState, "log", BatchVolumeType.OUTPUT_VOLUME);

            var batchConfig = BatchConfig.forCommand(
                    LaunchCmd.custom("echo"), List.of(LaunchArg.string("wrapped-ok")));
            batchConfig.addLoggingRedirect(
                    LaunchArg.path("log", "stdout.log"),
                    LaunchArg.path("log", "stderr.log"));

            batchState = prefixedExecutor.submitBatch(jobKey, batchState, batchConfig);
            awaitCompletion(prefixedExecutor, jobKey, batchState, 5000);

            Assertions.assertEquals(BatchStatusCode.SUCCEEDED,
                    prefixedExecutor.getBatchStatus(jobKey, batchState).getStatusCode());
            Assertions.assertEquals("--from-prefix", Files.readString(markerFile, StandardCharsets.UTF_8));
            Assertions.assertEquals("wrapped-ok",
                    new String(prefixedExecutor.getOutputFile(jobKey, batchState, "log", "stdout.log"),
                            StandardCharsets.UTF_8).trim());
        }
        finally {
            prefixedExecutor.deleteBatch(jobKey, batchState);
        }
    }

    @Test
    void posixPermissions_enforcedOnSandboxAndVolumes() throws Exception {

        Assumptions.assumeFalse(targetIsWindows());

        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var batchState = localExecutor.createBatch(jobKey);
        var batchDir = Path.of(batchState.getBatchDir());

        try {
            batchState = localExecutor.addVolume(jobKey, batchState, "config", BatchVolumeType.CONFIG_VOLUME);
            batchState = localExecutor.addFile(
                    jobKey, batchState, "config", "sys_config.json",
                    "{}".getBytes(StandardCharsets.UTF_8));
            batchState = localExecutor.addVolume(jobKey, batchState, "scratch", BatchVolumeType.SCRATCH_VOLUME);
            batchState = localExecutor.addVolume(jobKey, batchState, "log", BatchVolumeType.OUTPUT_VOLUME);

            Assertions.assertEquals("rwxr-x---",
                    PosixFilePermissions.toString(Files.getPosixFilePermissions(batchDir)));
            Assertions.assertEquals("rwxr-x---",
                    PosixFilePermissions.toString(Files.getPosixFilePermissions(batchDir.resolve("config"))));
            Assertions.assertEquals("rw-r-----",
                    PosixFilePermissions.toString(Files.getPosixFilePermissions(batchDir.resolve("config/sys_config.json"))));
            Assertions.assertEquals("rwxrwx---",
                    PosixFilePermissions.toString(Files.getPosixFilePermissions(batchDir.resolve("scratch"))));
            Assertions.assertEquals("rwx------",
                    PosixFilePermissions.toString(Files.getPosixFilePermissions(batchDir.resolve("log"))));
        }
        finally {
            localExecutor.deleteBatch(jobKey, batchState);
        }
    }

    @Test
    void outputFile_rejectsSymlinksAndTraversal(@TempDir Path tempDir) throws Exception {

        Assumptions.assumeFalse(targetIsWindows());

        var externalDir = Files.createDirectory(tempDir.resolve("external"));
        var externalSecret = externalDir.resolve("secret.txt");
        Files.writeString(externalSecret, "top-secret", StandardCharsets.UTF_8);

        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var batchState = localExecutor.createBatch(jobKey);
        var batchDir = Path.of(batchState.getBatchDir());

        try {
            batchState = localExecutor.addVolume(jobKey, batchState, "config", BatchVolumeType.CONFIG_VOLUME);
            batchState = localExecutor.addFile(
                    jobKey, batchState, "config", "sys_config.json",
                    "{}".getBytes(StandardCharsets.UTF_8));
            batchState = localExecutor.addVolume(jobKey, batchState, "outputs", BatchVolumeType.OUTPUT_VOLUME);

            var outputsDir = batchDir.resolve("outputs");
            Files.createSymbolicLink(outputsDir.resolve("link.txt"), externalSecret);
            Files.createSymbolicLink(outputsDir.resolve("linkdir"), externalDir);

            var batchConfig = BatchConfig.forCommand(LaunchCmd.custom("true"), List.of());
            batchState = localExecutor.submitBatch(jobKey, batchState, batchConfig);
            awaitCompletion(jobKey, batchState, 5000);
            var finalState = batchState;

            Assertions.assertFalse(localExecutor.hasOutputFile(jobKey, finalState, "outputs", "link.txt"));
            Assertions.assertThrows(EExecutorAccess.class, () ->
                    localExecutor.getOutputFile(jobKey, finalState, "outputs", "link.txt"));

            Assertions.assertFalse(localExecutor.hasOutputFile(jobKey, finalState, "outputs", "linkdir/secret.txt"));
            Assertions.assertThrows(EExecutorAccess.class, () ->
                    localExecutor.getOutputFile(jobKey, finalState, "outputs", "linkdir/secret.txt"));

            Assertions.assertFalse(localExecutor.hasOutputFile(jobKey, finalState, "outputs", "../config/sys_config.json"));
            Assertions.assertThrows(EExecutorAccess.class, () ->
                    localExecutor.getOutputFile(jobKey, finalState, "outputs", "../config/sys_config.json"));
        }
        finally {
            localExecutor.deleteBatch(jobKey, batchState);
        }
    }

    @Test
    void deleteBatch_stdinEofShutdownAndPerEntryErrorTolerance() throws Exception {

        Assumptions.assumeFalse(targetIsWindows());

        // 1. Stdin-EOF shutdown: child exits cleanly when stdin closes
        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var batchState = localExecutor.createBatch(jobKey);
        var batchDir = Path.of(batchState.getBatchDir());

        var batchConfig = BatchConfig.forCommand(
                LaunchCmd.custom("/bin/sh"),
                List.of(LaunchArg.string("-c"), LaunchArg.string("cat >/dev/null")));

        batchState = localExecutor.submitBatch(jobKey, batchState, batchConfig);
        Assertions.assertEquals(BatchStatusCode.RUNNING,
                localExecutor.getBatchStatus(jobKey, batchState).getStatusCode());

        localExecutor.deleteBatch(jobKey, batchState);
        Assertions.assertFalse(Files.exists(batchDir));

        // 2. Per-entry cleanup error tolerance: locked subdir does not abort deleting siblings
        Assumptions.assumeFalse("root".equals(System.getProperty("user.name")));

        var cleanupJobKey = UuidFactory.DEFAULT.allocate().toString();
        var cleanupState = localExecutor.createBatch(cleanupJobKey);
        var cleanupDir = Path.of(cleanupState.getBatchDir());
        var lockedDir = Files.createDirectory(cleanupDir.resolve("locked"));
        Files.writeString(lockedDir.resolve("stuck.txt"), "x", StandardCharsets.UTF_8);
        var siblingDir = Files.createDirectory(cleanupDir.resolve("sibling"));
        var siblingFile = Files.writeString(siblingDir.resolve("ok.txt"), "ok", StandardCharsets.UTF_8);

        Files.setPosixFilePermissions(lockedDir, PosixFilePermissions.fromString("r-x------"));
        try {
            localExecutor.deleteBatch(cleanupJobKey, cleanupState);

            Assertions.assertFalse(Files.exists(siblingFile), "Sibling file must be deleted despite locked dir");
            Assertions.assertFalse(Files.exists(siblingDir), "Sibling dir must be deleted despite locked dir");
        }
        finally {
            if (Files.exists(lockedDir)) {
                Files.setPosixFilePermissions(lockedDir, PosixFilePermissions.fromString("rwx------"));
                Files.deleteIfExists(lockedDir.resolve("stuck.txt"));
                Files.deleteIfExists(lockedDir);
            }
            Files.deleteIfExists(cleanupDir);
        }
    }

    private void awaitCompletion(String jobKey, LocalBatchState state, long timeoutMs) throws InterruptedException {
        awaitCompletion(localExecutor, jobKey, state, timeoutMs);
    }

    private void awaitCompletion(LocalBatchExecutor exec, String jobKey, LocalBatchState state, long timeoutMs)
            throws InterruptedException {

        var deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (exec.getBatchStatus(jobKey, state).getStatusCode() != BatchStatusCode.RUNNING)
                return;
            TimeUnit.MILLISECONDS.sleep(25);
        }
        Assertions.fail("Timed out waiting for batch process to complete");
    }
}
