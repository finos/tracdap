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

import org.finos.tracdap.common.exception.*;
import org.finos.tracdap.common.exec.*;
import org.finos.tracdap.common.metadata.UuidFactory;
import org.finos.tracdap.common.orch.CoreOrchestratorPlugin;
import org.finos.tracdap.config.PluginConfig;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.Logger;

import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Collectors;


public class LocalUnisolatedExecutorTest {

    private static final boolean IS_WINDOWS =
            System.getProperty("os.name", "").toLowerCase(Locale.ROOT).contains("windows");

    private static Properties baseProps(Path tempDir, Path batchRoot) {
        var props = new Properties();
        props.setProperty(AbstractLocalBatchExecutor.CONFIG_VENV_PATH, tempDir.normalize().toString());
        props.setProperty(AbstractLocalBatchExecutor.CONFIG_BATCH_DIR, batchRoot.normalize().toString());
        return props;
    }

    private static BatchConfig quickSuccessCommand() {
        if (IS_WINDOWS) {
            return BatchConfig.forCommand(LaunchCmd.custom("cmd"), List.of(
                    LaunchArg.string("/C"), LaunchArg.string("exit"), LaunchArg.string("0")));
        }
        return BatchConfig.forCommand(LaunchCmd.custom("/bin/sh"), List.of(
                LaunchArg.string("-c"), LaunchArg.string("exit 0")));
    }

    private static BatchConfig sleepCommand(int seconds) {
        if (IS_WINDOWS) {
            return BatchConfig.forCommand(LaunchCmd.custom("cmd"), List.of(
                    LaunchArg.string("/C"), LaunchArg.string("ping"),
                    LaunchArg.string("-n"), LaunchArg.string(Integer.toString(seconds + 1)),
                    LaunchArg.string("127.0.0.1")));
        }
        return BatchConfig.forCommand(LaunchCmd.custom("/bin/sh"), List.of(
                LaunchArg.string("-c"), LaunchArg.string("sleep " + seconds)));
    }

    private static void waitForBatchExit(IBatchExecutor<LocalBatchState> executor, String jobKey, LocalBatchState state)
            throws InterruptedException {
        var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (System.nanoTime() < deadline) {
            var status = executor.getBatchStatus(jobKey, state);
            if (status.getStatusCode() != BatchStatusCode.RUNNING) {
                return;
            }
            TimeUnit.MILLISECONDS.sleep(25);
        }
        Assertions.fail("Batch did not exit within timeout");
    }

    @Test
    void pluginRegistersLocalUnisolatedAndLocalAlias(@TempDir Path tempDir) throws Exception {
        var batchRoot = Files.createDirectory(tempDir.resolve("batches"));
        var plugin = new CoreOrchestratorPlugin();

        var allProtocols = plugin.serviceInfo().stream()
                .filter(s -> s.serviceClass().equals(IBatchExecutor.class))
                .flatMap(s -> s.protocols().stream())
                .collect(Collectors.toSet());

        Assertions.assertTrue(allProtocols.contains("LOCAL_UNISOLATED"));
        Assertions.assertTrue(allProtocols.contains("LOCAL"));
        Assertions.assertTrue(allProtocols.contains("LOCAL_CGROUP"));
        Assertions.assertTrue(allProtocols.contains("LOCAL_SUDO"));

        for (var protocol : List.of("LOCAL_UNISOLATED", "LOCAL")) {
            var pluginConfig = PluginConfig.newBuilder()
                    .setProtocol(protocol)
                    .putProperties(AbstractLocalBatchExecutor.CONFIG_VENV_PATH, tempDir.normalize().toString())
                    .putProperties(AbstractLocalBatchExecutor.CONFIG_BATCH_DIR, batchRoot.normalize().toString())
                    .build();

            var executor = plugin.createService(IBatchExecutor.class, pluginConfig, null);
            Assertions.assertInstanceOf(LocalUnisolatedExecutor.class, executor, protocol);
        }
    }

    @Test
    void createBatch_uses128BitUuidDirName(@TempDir Path tempDir) throws Exception {
        var batchRoot = Files.createDirectory(tempDir.resolve("batches"));
        var executor = new LocalUnisolatedExecutor(baseProps(tempDir, batchRoot));
        executor.start();

        var jobKey = "JOB-1234";
        var state1 = executor.createBatch(jobKey);
        var state2 = executor.createBatch(jobKey);

        try {
            var name1 = Path.of(state1.getBatchDir()).getFileName().toString();
            var name2 = Path.of(state2.getBatchDir()).getFileName().toString();

            var prefix = "tracdap_job-1234_";
            Assertions.assertTrue(name1.startsWith(prefix), name1);
            Assertions.assertTrue(name2.startsWith(prefix), name2);

            var uuid1 = UUID.fromString(name1.substring(prefix.length()));
            var uuid2 = UUID.fromString(name2.substring(prefix.length()));
            Assertions.assertNotEquals(uuid1, uuid2);
        }
        finally {
            executor.deleteBatch(jobKey, state1);
            executor.deleteBatch(jobKey, state2);
        }
    }

    @Test
    void posixModes_appliedToBatchVolumesAndFiles(@TempDir Path tempDir) throws Exception {
        Assumptions.assumeFalse(IS_WINDOWS, "POSIX permissions are not supported on Windows");
        Assumptions.assumeTrue(
                FileSystems.getDefault().supportedFileAttributeViews().contains("posix"),
                "Filesystem does not support POSIX permissions");

        var batchRoot = Files.createDirectory(tempDir.resolve("batches"));
        var executor = new LocalUnisolatedExecutor(baseProps(tempDir, batchRoot));
        executor.start();

        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var state = executor.createBatch(jobKey);

        try {
            state = executor.addVolume(jobKey, state, "config", BatchVolumeType.CONFIG_VOLUME);
            state = executor.addVolume(jobKey, state, "scratch", BatchVolumeType.SCRATCH_VOLUME);
            state = executor.addVolume(jobKey, state, "log", BatchVolumeType.OUTPUT_VOLUME);
            state = executor.addFile(jobKey, state, "config", "sys_config.json", "{}".getBytes(StandardCharsets.UTF_8));

            var batchDir = Path.of(state.getBatchDir());
            Assertions.assertEquals("rwxr-x---", PosixFilePermissions.toString(Files.getPosixFilePermissions(batchDir)));
            Assertions.assertEquals("rwxr-x---", PosixFilePermissions.toString(Files.getPosixFilePermissions(batchDir.resolve("config"))));
            Assertions.assertEquals("rwxrwx---", PosixFilePermissions.toString(Files.getPosixFilePermissions(batchDir.resolve("scratch"))));
            Assertions.assertEquals("rwx------", PosixFilePermissions.toString(Files.getPosixFilePermissions(batchDir.resolve("log"))));
            Assertions.assertEquals("rw-r-----", PosixFilePermissions.toString(Files.getPosixFilePermissions(batchDir.resolve("config/sys_config.json"))));
        }
        finally {
            executor.deleteBatch(jobKey, state);
        }
    }

    @Test
    void environmentAllowlist_andEnvPassThrough(@TempDir Path tempDir) throws Exception {
        var batchRoot = Files.createDirectory(tempDir.resolve("batches"));

        var defaultExec = new LocalUnisolatedExecutor(baseProps(tempDir, batchRoot));
        var pb1 = new ProcessBuilder();
        pb1.environment().clear();
        pb1.environment().put("PATH", "/usr/bin");
        pb1.environment().put("HOME", "/home/test");
        pb1.environment().put("SSL_CERT_FILE", "/etc/ssl/cert.pem");
        pb1.environment().put("TRAC_SECRET_KEY", "super-secret");
        pb1.environment().put("GITHUB_TOKEN", "ghp_secret");
        pb1.environment().put("AWS_ACCESS_KEY_ID", "AKIA123");
        pb1.environment().put("UNLISTED_VAR", "nope");

        var cfg1 = quickSuccessCommand();
        cfg1.addEnvironmentVariable("JOB_CUSTOM_VAR", "custom-value");

        defaultExec.configureEnvironment(pb1, cfg1);

        Assertions.assertEquals("/usr/bin", pb1.environment().get("PATH"));
        Assertions.assertEquals("/home/test", pb1.environment().get("HOME"));
        Assertions.assertEquals("/etc/ssl/cert.pem", pb1.environment().get("SSL_CERT_FILE"));
        Assertions.assertEquals(tempDir.normalize().toString(), pb1.environment().get("VIRTUAL_ENV"));
        Assertions.assertEquals("custom-value", pb1.environment().get("JOB_CUSTOM_VAR"));
        Assertions.assertFalse(pb1.environment().containsKey("TRAC_SECRET_KEY"));
        Assertions.assertFalse(pb1.environment().containsKey("GITHUB_TOKEN"));
        Assertions.assertFalse(pb1.environment().containsKey("AWS_ACCESS_KEY_ID"));
        Assertions.assertFalse(pb1.environment().containsKey("UNLISTED_VAR"));

        var passProps = baseProps(tempDir, batchRoot);
        passProps.setProperty(
                LocalUnisolatedExecutor.CONFIG_ENV_PASS_THROUGH,
                "GITHUB_TOKEN,AWS_*,GOOGLE_*,CLOUDSDK_*,AZURE_*");

        var passExec = new LocalUnisolatedExecutor(passProps);
        var pb2 = new ProcessBuilder();
        pb2.environment().clear();
        pb2.environment().put("PATH", "/usr/bin");
        pb2.environment().put("TRAC_SECRET_KEY", "super-secret");
        pb2.environment().put("GITHUB_TOKEN", "ghp_ok");
        pb2.environment().put("AWS_ACCESS_KEY_ID", "AKIA123");
        pb2.environment().put("GOOGLE_APPLICATION_CREDENTIALS", "/tmp/gcp.json");
        pb2.environment().put("CLOUDSDK_AUTH_CREDENTIAL_FILE_OVERRIDE", "/tmp/gcloud.json");
        pb2.environment().put("AZURE_CONFIG_DIR", "/tmp/azure");
        pb2.environment().put("UNLISTED_VAR", "nope");

        passExec.configureEnvironment(pb2, quickSuccessCommand());

        Assertions.assertEquals("ghp_ok", pb2.environment().get("GITHUB_TOKEN"));
        Assertions.assertEquals("AKIA123", pb2.environment().get("AWS_ACCESS_KEY_ID"));
        Assertions.assertEquals("/tmp/gcp.json", pb2.environment().get("GOOGLE_APPLICATION_CREDENTIALS"));
        Assertions.assertEquals("/tmp/gcloud.json", pb2.environment().get("CLOUDSDK_AUTH_CREDENTIAL_FILE_OVERRIDE"));
        Assertions.assertEquals("/tmp/azure", pb2.environment().get("AZURE_CONFIG_DIR"));
        Assertions.assertFalse(pb2.environment().containsKey("TRAC_SECRET_KEY"));
        Assertions.assertFalse(pb2.environment().containsKey("UNLISTED_VAR"));
    }

    @Test
    void invalidEnvPassThroughPattern_failsStartup(@TempDir Path tempDir) throws Exception {
        var batchRoot = Files.createDirectory(tempDir.resolve("batches"));

        for (var badPattern : List.of("*", "AWS_*_KEY", "*_TOKEN")) {
            var props = baseProps(tempDir, batchRoot);
            props.setProperty(LocalUnisolatedExecutor.CONFIG_ENV_PASS_THROUGH, badPattern);
            Assertions.assertThrows(EStartup.class, () -> new LocalUnisolatedExecutor(props), badPattern);
        }
    }

    @Test
    void missingBatchHandle_returnsLostFailedAndSafeOutputs(@TempDir Path tempDir) throws Exception {
        var batchRoot = Files.createDirectory(tempDir.resolve("batches"));
        var executor = new LocalUnisolatedExecutor(baseProps(tempDir, batchRoot));
        executor.start();

        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var state = executor.createBatch(jobKey);
        state = executor.addVolume(jobKey, state, "log", BatchVolumeType.OUTPUT_VOLUME);
        var lostState = state.withPid(999_999L);

        try {
            var status = executor.getBatchStatus(jobKey, lostState);
            Assertions.assertEquals(BatchStatusCode.FAILED, status.getStatusCode());
            Assertions.assertEquals(AbstractLocalBatchExecutor.BATCH_LOST_MESSAGE, status.getStatusMessage());

            Assertions.assertFalse(executor.hasOutputFile(jobKey, lostState, "log", "trac_rt_stderr.log"));

            Assertions.assertThrows(
                    EExecutorFailure.class,
                    () -> executor.getOutputFile(jobKey, lostState, "log", "trac_rt_stderr.log"));
        }
        finally {
            executor.deleteBatch(jobKey, lostState);
        }
    }

    @Test
    void submitBatch_ioExceptionWrapsInTemporaryFailure(@TempDir Path tempDir) throws Exception {
        var batchRoot = Files.createDirectory(tempDir.resolve("batches"));
        var executor = new LocalUnisolatedExecutor(baseProps(tempDir, batchRoot));
        executor.start();

        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var state = executor.createBatch(jobKey);

        try {
            var missingCmd = tempDir.resolve("does_not_exist_binary_" + UUID.randomUUID()).toString();
            var cfg = BatchConfig.forCommand(LaunchCmd.custom(missingCmd), List.of());

            Assertions.assertThrows(
                    EExecutorTemporaryFailure.class,
                    () -> executor.submitBatch(jobKey, state, cfg));
        }
        finally {
            executor.deleteBatch(jobKey, state);
        }
    }

    @Test
    void stoppingExecutor_rejectsSubmitAndTerminatesRunningBatches(@TempDir Path tempDir) throws Exception {
        var batchRoot = Files.createDirectory(tempDir.resolve("batches"));
        var executor = new LocalUnisolatedExecutor(baseProps(tempDir, batchRoot));
        executor.start();

        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var state = executor.createBatch(jobKey);

        try {
            state = executor.submitBatch(jobKey, state, sleepCommand(30));
            var pid = state.getPid();
            var handle = ProcessHandle.of(pid);

            executor.stop();

            if (handle.isPresent()) {
                Assertions.assertFalse(handle.get().isAlive(), "Running batch process should be terminated on stop()");
            }

            Assertions.assertThrows(EExecutorUnavailable.class, () -> executor.createBatch("after-stop"));

            var finalState = state;
            Assertions.assertThrows(
                    EExecutorUnavailable.class,
                    () -> executor.submitBatch("after-stop", finalState, quickSuccessCommand()));
        }
        finally {
            executor.deleteBatch(jobKey, state);
        }
    }

    @Test
    void pathTraversalAndAbsolutePaths_rejected(@TempDir Path tempDir) throws Exception {
        var batchRoot = Files.createDirectory(tempDir.resolve("batches"));
        var executor = new LocalUnisolatedExecutor(baseProps(tempDir, batchRoot));
        executor.start();

        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var state = executor.createBatch(jobKey);
        state = executor.addVolume(jobKey, state, "config", BatchVolumeType.CONFIG_VOLUME);
        state = executor.addVolume(jobKey, state, "scratch", BatchVolumeType.SCRATCH_VOLUME);
        state = executor.addVolume(jobKey, state, "log", BatchVolumeType.OUTPUT_VOLUME);

        try {
            var badPaths = List.of("/etc/passwd", "../escape.txt", "sub/../../escape.txt", "\\windows\\system32");
            var finalState = state;

            for (var bad : badPaths) {
                Assertions.assertThrows(
                        EExecutorValidation.class,
                        () -> executor.addFile(jobKey, finalState, "config", bad, new byte[0]),
                        "addFile should reject: " + bad);
                Assertions.assertThrows(
                        EExecutorValidation.class,
                        () -> executor.decodeLaunchArg(LaunchArg.path("config", bad), finalState),
                        "decodeLaunchArg should reject: " + bad);
            }

            // "." is valid for decodeLaunchArg (e.g. --scratch-dir <scratch>/.), but not for addFile
            var scratchArg = executor.decodeLaunchArg(LaunchArg.path("scratch", "."), state);
            Assertions.assertEquals(
                    Path.of(state.getBatchDir()).resolve("scratch").toAbsolutePath().normalize().toString(),
                    scratchArg);
            Assertions.assertThrows(
                    EExecutorValidation.class,
                    () -> executor.addFile(jobKey, finalState, "config", ".", new byte[0]));

            // Submit & finish a quick batch so hasOutputFile/getOutputFile reach path validation
            state = executor.submitBatch(jobKey, state, quickSuccessCommand());
            waitForBatchExit(executor, jobKey, state);

            var doneState = state;
            for (var bad : badPaths) {
                Assertions.assertThrows(
                        EExecutorValidation.class,
                        () -> executor.hasOutputFile(jobKey, doneState, "log", bad),
                        "hasOutputFile should reject: " + bad);
                Assertions.assertThrows(
                        EExecutorValidation.class,
                        () -> executor.getOutputFile(jobKey, doneState, "log", bad),
                        "getOutputFile should reject: " + bad);
            }
        }
        finally {
            executor.deleteBatch(jobKey, state);
        }
    }

    @Test
    void symlinks_rejectedInOutputsLaunchAndSafeOnDelete(@TempDir Path tempDir) throws Exception {
        var batchRoot = Files.createDirectory(tempDir.resolve("batches"));
        var externalDir = Files.createDirectory(tempDir.resolve("external"));
        var secretFile = externalDir.resolve("secret.txt");
        Files.writeString(secretFile, "top-secret");

        var executor = new LocalUnisolatedExecutor(baseProps(tempDir, batchRoot));
        executor.start();

        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var state = executor.createBatch(jobKey);
        state = executor.addVolume(jobKey, state, "scratch", BatchVolumeType.SCRATCH_VOLUME);
        state = executor.addVolume(jobKey, state, "log", BatchVolumeType.OUTPUT_VOLUME);

        var batchDir = Path.of(state.getBatchDir());
        var logLink = batchDir.resolve("log").resolve("trac_rt_stderr.log");
        var scratchDirLink = batchDir.resolve("scratch").resolve("escape_dir");

        try {
            Files.createSymbolicLink(logLink, secretFile);
            Files.createSymbolicLink(scratchDirLink, externalDir);
        }
        catch (UnsupportedOperationException | FileSystemException e) {
            executor.deleteBatch(jobKey, state);
            Assumptions.assumeTrue(false, "Symlinks unavailable in this environment: " + e.getMessage());
            return;
        }

        try {
            var preSubmitState = state;
            Assertions.assertThrows(
                    EExecutorValidation.class,
                    () -> executor.decodeLaunchArg(LaunchArg.path("log", "trac_rt_stderr.log"), preSubmitState));

            Assertions.assertThrows(
                    EExecutorValidation.class,
                    () -> executor.addFile(jobKey, preSubmitState, "scratch", "escape_dir/pwn.txt", new byte[1]));

            state = executor.submitBatch(jobKey, state, quickSuccessCommand());
            waitForBatchExit(executor, jobKey, state);

            Assertions.assertFalse(executor.hasOutputFile(jobKey, state, "log", "trac_rt_stderr.log"));

            var postSubmitState = state;
            Assertions.assertThrows(
                    EExecutorFailure.class,
                    () -> executor.getOutputFile(jobKey, postSubmitState, "log", "trac_rt_stderr.log"));
        }
        finally {
            executor.deleteBatch(jobKey, state);
        }

        // MoreFiles.deleteRecursively must unlink the symlink without touching externalDir
        Assertions.assertFalse(Files.exists(batchDir, LinkOption.NOFOLLOW_LINKS));
        Assertions.assertTrue(Files.exists(secretFile));
        Assertions.assertEquals("top-secret", Files.readString(secretFile));
    }

    @Test
    void getOutputFile_capsToTrailing1MiB(@TempDir Path tempDir) throws Exception {
        var batchRoot = Files.createDirectory(tempDir.resolve("batches"));
        var executor = new LocalUnisolatedExecutor(baseProps(tempDir, batchRoot));
        executor.start();

        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var state = executor.createBatch(jobKey);
        state = executor.addVolume(jobKey, state, "log", BatchVolumeType.OUTPUT_VOLUME);

        try {
            state = executor.submitBatch(jobKey, state, quickSuccessCommand());
            waitForBatchExit(executor, jobKey, state);

            var totalSize = AbstractLocalBatchExecutor.MAX_OUTPUT_FILE_BYTES + 512 * 1024;
            var payload = new byte[totalSize];
            Arrays.fill(payload, 0, 512 * 1024, (byte) 'A');
            Arrays.fill(payload, 512 * 1024, totalSize, (byte) 'B');
            var tail = "tracdap.rt.exceptions.EModelExec: tail-sentinel\n".getBytes(StandardCharsets.UTF_8);
            System.arraycopy(tail, 0, payload, totalSize - tail.length, tail.length);

            var outFile = Path.of(state.getBatchDir()).resolve("log").resolve("trac_rt_stderr.log");
            Files.write(outFile, payload);

            var read = executor.getOutputFile(jobKey, state, "log", "trac_rt_stderr.log");
            Assertions.assertEquals(AbstractLocalBatchExecutor.MAX_OUTPUT_FILE_BYTES, read.length);
            Assertions.assertEquals((byte) 'B', read[0]);
            Assertions.assertArrayEquals(
                    tail,
                    Arrays.copyOfRange(read, read.length - tail.length, read.length));
        }
        finally {
            executor.deleteBatch(jobKey, state);
        }
    }

    @Test
    void stdinRedirectedToNullFile_eofImmediately(@TempDir Path tempDir) throws Exception {
        Assumptions.assumeFalse(IS_WINDOWS, "POSIX cat stdin EOF test");

        var batchRoot = Files.createDirectory(tempDir.resolve("batches"));
        var executor = new LocalUnisolatedExecutor(baseProps(tempDir, batchRoot));
        executor.start();

        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var state = executor.createBatch(jobKey);

        try {
            // cat with no arguments blocks forever if stdin is a pipe, exits immediately on /dev/null
            var cfg = BatchConfig.forCommand(LaunchCmd.custom("/bin/cat"), List.of());
            state = executor.submitBatch(jobKey, state, cfg);

            waitForBatchExit(executor, jobKey, state);
            Assertions.assertEquals(BatchStatusCode.SUCCEEDED, executor.getBatchStatus(jobKey, state).getStatusCode());
        }
        finally {
            executor.deleteBatch(jobKey, state);
        }
    }

    @Test
    void linuxTracPlatformStartup_logsIsolationWarning(@TempDir Path tempDir) throws Exception {
        var batchRoot = Files.createDirectory(tempDir.resolve("batches"));
        var props = baseProps(tempDir, batchRoot);

        var warnings = new CopyOnWriteArrayList<String>();
        var capturingLogger = (Logger) Proxy.newProxyInstance(
                Logger.class.getClassLoader(),
                new Class<?>[]{Logger.class},
                (proxy, method, args) -> {
                    if ("warn".equals(method.getName()) && args != null && args.length > 0 && args[0] instanceof String) {
                        warnings.add((String) args[0]);
                    }
                    if (method.getReturnType() == boolean.class) {
                        return false;
                    }
                    return null;
                });

        var nonLinux = new LocalUnisolatedExecutor(props, false, "trac_platform", capturingLogger);
        nonLinux.start();
        Assertions.assertTrue(warnings.isEmpty(), "Should not warn on non-Linux");

        var otherUser = new LocalUnisolatedExecutor(props, true, "devuser", capturingLogger);
        otherUser.start();
        Assertions.assertTrue(warnings.isEmpty(), "Should not warn for non-trac_platform user");

        var linuxPlatform = new LocalUnisolatedExecutor(props, true, "trac_platform", capturingLogger);
        linuxPlatform.start();
        Assertions.assertTrue(
                warnings.stream().anyMatch(m -> m.contains("LOCAL_CGROUP") && m.contains("LOCAL_SUDO")),
                "Expected Linux trac_platform warning mentioning LOCAL_CGROUP and LOCAL_SUDO, got: " + warnings);
    }

    @Test
    void concurrentSubmitStatusDelete_stress(@TempDir Path tempDir) throws Exception {
        var batchRoot = Files.createDirectory(tempDir.resolve("batches"));
        var executor = new LocalUnisolatedExecutor(baseProps(tempDir, batchRoot));
        executor.start();

        var jobCount = 24;
        var pool = Executors.newFixedThreadPool(8);

        try {
            var futures = new ArrayList<Future<?>>();
            for (int i = 0; i < jobCount; i++) {
                final int idx = i;
                futures.add(pool.submit(() -> {
                    var jobKey = "stress-job-" + idx + "-" + UUID.randomUUID();
                    var state = executor.createBatch(jobKey);
                    try {
                        state = executor.addVolume(jobKey, state, "config", BatchVolumeType.CONFIG_VOLUME);
                        state = executor.addFile(jobKey, state, "config", "f.txt", "ok".getBytes(StandardCharsets.UTF_8));
                        state = executor.submitBatch(jobKey, state, quickSuccessCommand());
                        waitForBatchExit(executor, jobKey, state);
                        Assertions.assertEquals(
                                BatchStatusCode.SUCCEEDED,
                                executor.getBatchStatus(jobKey, state).getStatusCode());
                    }
                    catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException(e);
                    }
                    finally {
                        executor.deleteBatch(jobKey, state);
                    }
                }));
            }

            for (var f : futures) {
                f.get(30, TimeUnit.SECONDS);
            }

            Assertions.assertTrue(executor.batches.isEmpty(), "Expected no leftover entries in batches map");
            try (var entries = Files.list(batchRoot)) {
                Assertions.assertEquals(0L, entries.count(), "Expected no leftover batch dirs");
            }
        }
        finally {
            pool.shutdownNow();
            executor.stop();
        }
    }
}
