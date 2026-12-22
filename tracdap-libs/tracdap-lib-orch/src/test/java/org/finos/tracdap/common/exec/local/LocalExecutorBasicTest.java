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
import org.finos.tracdap.common.exception.EExecutorFailure;
import org.finos.tracdap.common.exception.EExecutorValidation;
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
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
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

        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var batchState = localExecutor.createBatch(jobKey);

        try {
            batchState = localExecutor.addVolume(jobKey, batchState, "log", BatchVolumeType.OUTPUT_VOLUME);

            BatchConfig batchConfig;
            if (targetIsWindows()) {
                batchConfig = BatchConfig.forCommand(
                        LaunchCmd.custom("cmd"), List.of(LaunchArg.string("/C"), LaunchArg.string("set")));
            }
            else {
                batchConfig = BatchConfig.forCommand(LaunchCmd.custom("env"), List.of());
            }
            batchConfig.addLoggingRedirect(
                    LaunchArg.path("log", "stdout.log"),
                    LaunchArg.path("log", "stderr.log"));
            batchConfig.addEnvironmentVariable("TRAC_TEST_EXTRA", "expected");

            batchState = localExecutor.submitBatch(jobKey, batchState, batchConfig);
            awaitCompletion(jobKey, batchState, 5000);

            Assertions.assertEquals(BatchStatusCode.SUCCEEDED,
                    localExecutor.getBatchStatus(jobKey, batchState).getStatusCode());

            var stdout = new String(
                    localExecutor.getOutputFile(jobKey, batchState, "log", "stdout.log"),
                    StandardCharsets.UTF_8);

            var childEnv = new HashMap<String, String>();
            for (var line : stdout.split("\\R")) {
                var sep = line.indexOf('=');
                if (sep > 0)
                    childEnv.put(line.substring(0, sep), line.substring(sep + 1));
            }

            var allowed = new HashSet<>(Set.of(
                    "PATH", "HOME", "TMPDIR", "LANG", "LC_ALL", "LC_CTYPE", "TZ",
                    "SSL_CERT_FILE", "REQUESTS_CA_BUNDLE",
                    "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY",
                    "http_proxy", "https_proxy", "no_proxy",
                    "VIRTUAL_ENV", "TRAC_TEST_EXTRA"));

            if (targetIsWindows()) {
                allowed.addAll(Set.of(
                        "SYSTEMROOT", "WINDIR", "TEMP", "TMP",
                        "PATHEXT", "COMSPEC", "LOCALAPPDATA", "USERPROFILE",
                        "PROMPT")); // cmd.exe synthesizes PROMPT itself when unset
                var allowedUpper = new HashSet<String>();
                for (var key : allowed)
                    allowedUpper.add(key.toUpperCase(Locale.ROOT));

                Assertions.assertTrue(childEnv.keySet().stream().anyMatch(k -> k.equalsIgnoreCase("VIRTUAL_ENV")),
                        "VIRTUAL_ENV must be set");
                Assertions.assertEquals("expected", childEnv.get("TRAC_TEST_EXTRA"));

                for (var key : childEnv.keySet()) {
                    Assertions.assertTrue(allowedUpper.contains(key.toUpperCase(Locale.ROOT)),
                            "Unexpected env var leaked to child: " + key);
                }

                var nonAllowlistedHostKey = System.getenv().keySet().stream()
                        .filter(k -> !allowedUpper.contains(k.toUpperCase(Locale.ROOT)))
                        .findFirst();
                nonAllowlistedHostKey.ifPresent(key ->
                        Assertions.assertFalse(
                                childEnv.keySet().stream().anyMatch(k -> k.equalsIgnoreCase(key)),
                                "Host env var should be stripped: " + key));
            }
            else {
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
        }
        finally {
            localExecutor.deleteBatch(jobKey, batchState);
        }
    }

    @Test
    void submitBatch_envPassThroughAllowsConfiguredVar(@TempDir Path tempDir) throws Exception {

        var baseAllowed = new HashSet<>(Set.of(
                "PATH", "HOME", "TMPDIR", "LANG", "LC_ALL", "LC_CTYPE", "TZ",
                "SSL_CERT_FILE", "REQUESTS_CA_BUNDLE",
                "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY",
                "http_proxy", "https_proxy", "no_proxy",
                "VIRTUAL_ENV"));
        if (targetIsWindows()) {
            baseAllowed.addAll(Set.of(
                    "SYSTEMROOT", "WINDIR", "TEMP", "TMP",
                    "PATHEXT", "COMSPEC", "LOCALAPPDATA", "USERPROFILE",
                    "PROMPT"));
        }

        var baseAllowedUpper = new HashSet<String>();
        for (var key : baseAllowed)
            baseAllowedUpper.add(key.toUpperCase(Locale.ROOT));

        var hostEntry = System.getenv().entrySet().stream()
                .filter(e -> e.getKey().matches("[A-Za-z_][A-Za-z0-9_]*"))
                .filter(e -> e.getValue().chars().allMatch(c -> c >= 0x20 && c <= 0x7e))
                .filter(e -> targetIsWindows()
                        ? !baseAllowedUpper.contains(e.getKey().toUpperCase(Locale.ROOT))
                        : !baseAllowed.contains(e.getKey()))
                .findFirst();
        Assumptions.assumeTrue(hostEntry.isPresent(), "No non-allowlisted host env var available");

        var passKey = hostEntry.get().getKey();
        var passVal = hostEntry.get().getValue();
        var configuredKey = targetIsWindows() ? passKey.toLowerCase(Locale.ROOT) : passKey;

        var batchRoot = Files.createDirectory(tempDir.resolve("batches"));
        var executorProps = new Properties();
        executorProps.setProperty(LocalBatchExecutor.CONFIG_VENV_PATH, tempDir.normalize().toString());
        executorProps.setProperty(LocalBatchExecutor.CONFIG_BATCH_DIR, batchRoot.normalize().toString());
        executorProps.setProperty(LocalBatchExecutor.CONFIG_ENV_PASS_THROUGH, "  " + configuredKey + " , UNSET_VAR_EXAMPLE  ");

        var passExecutor = new LocalBatchExecutor(executorProps);
        passExecutor.start();

        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var batchState = passExecutor.createBatch(jobKey);

        try {
            batchState = passExecutor.addVolume(jobKey, batchState, "log", BatchVolumeType.OUTPUT_VOLUME);

            var batchConfig = targetIsWindows()
                    ? BatchConfig.forCommand(LaunchCmd.custom("cmd"), List.of(LaunchArg.string("/C"), LaunchArg.string("set")))
                    : BatchConfig.forCommand(LaunchCmd.custom("env"), List.of());
            batchConfig.addLoggingRedirect(
                    LaunchArg.path("log", "stdout.log"),
                    LaunchArg.path("log", "stderr.log"));

            batchState = passExecutor.submitBatch(jobKey, batchState, batchConfig);
            awaitCompletion(passExecutor, jobKey, batchState, 5000);

            Assertions.assertEquals(BatchStatusCode.SUCCEEDED,
                    passExecutor.getBatchStatus(jobKey, batchState).getStatusCode());

            var stdout = new String(
                    passExecutor.getOutputFile(jobKey, batchState, "log", "stdout.log"),
                    StandardCharsets.UTF_8);

            var childEnv = new HashMap<String, String>();
            for (var line : stdout.split("\\R")) {
                var sep = line.indexOf('=');
                if (sep > 0)
                    childEnv.put(line.substring(0, sep), line.substring(sep + 1));
            }

            if (targetIsWindows()) {
                var expectedUpper = new HashSet<>(baseAllowedUpper);
                expectedUpper.add(passKey.toUpperCase(Locale.ROOT));
                var matchedVal = childEnv.entrySet().stream()
                        .filter(e -> e.getKey().equalsIgnoreCase(passKey))
                        .map(java.util.Map.Entry::getValue)
                        .findFirst();
                Assertions.assertEquals(passVal, matchedVal.orElse(null));
                for (var key : childEnv.keySet()) {
                    Assertions.assertTrue(expectedUpper.contains(key.toUpperCase(Locale.ROOT)),
                            "Unexpected env var leaked to child: " + key);
                }
            }
            else {
                Assertions.assertEquals(passVal, childEnv.get(passKey));
                for (var key : childEnv.keySet()) {
                    Assertions.assertTrue(baseAllowed.contains(key) || passKey.equals(key),
                            "Unexpected env var leaked to child: " + key);
                }
            }
        }
        finally {
            passExecutor.deleteBatch(jobKey, batchState);
        }
    }

    @Test
    void submitBatch_blankLaunchPrefixTreatedAsUnset(@TempDir Path tempDir) throws Exception {

        var batchRoot = Files.createDirectory(tempDir.resolve("batches"));
        var executorProps = new Properties();
        executorProps.setProperty(LocalBatchExecutor.CONFIG_VENV_PATH, tempDir.normalize().toString());
        executorProps.setProperty(LocalBatchExecutor.CONFIG_BATCH_DIR, batchRoot.normalize().toString());
        executorProps.setProperty(LocalBatchExecutor.CONFIG_LAUNCH_PREFIX, "   \t  ");

        var blankPrefixExecutor = new LocalBatchExecutor(executorProps);
        blankPrefixExecutor.start();

        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var batchState = blankPrefixExecutor.createBatch(jobKey);

        try {
            batchState = blankPrefixExecutor.addVolume(jobKey, batchState, "log", BatchVolumeType.OUTPUT_VOLUME);

            var batchConfig = targetIsWindows()
                    ? BatchConfig.forCommand(LaunchCmd.custom("cmd"), List.of(LaunchArg.string("/C"), LaunchArg.string("echo ok")))
                    : BatchConfig.forCommand(LaunchCmd.custom("echo"), List.of(LaunchArg.string("ok")));
            batchConfig.addLoggingRedirect(
                    LaunchArg.path("log", "stdout.log"),
                    LaunchArg.path("log", "stderr.log"));

            batchState = blankPrefixExecutor.submitBatch(jobKey, batchState, batchConfig);
            awaitCompletion(blankPrefixExecutor, jobKey, batchState, 5000);

            Assertions.assertEquals(BatchStatusCode.SUCCEEDED,
                    blankPrefixExecutor.getBatchStatus(jobKey, batchState).getStatusCode());
            Assertions.assertEquals("ok",
                    new String(blankPrefixExecutor.getOutputFile(jobKey, batchState, "log", "stdout.log"),
                            StandardCharsets.UTF_8).trim());
        }
        finally {
            blankPrefixExecutor.deleteBatch(jobKey, batchState);
        }
    }

    @Test
    void submitBatch_appliesLaunchPrefix(@TempDir Path tempDir) throws Exception {

        Assumptions.assumeFalse(targetIsWindows());

        var batchRoot = Files.createDirectory(tempDir.resolve("batches"));
        var markerFile = tempDir.resolve("prefix-marker.txt");
        var wrapperScript = tempDir.resolve("prefix-wrapper.sh");
        Assumptions.assumeFalse(wrapperScript.toString().matches(".*\\s.*"));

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
    void outputFile_rejectsTraversalAbsoluteDirectoryAndMissing() throws Exception {

        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var batchState = localExecutor.createBatch(jobKey);
        var batchDir = Path.of(batchState.getBatchDir());

        try {
            batchState = localExecutor.addVolume(jobKey, batchState, "config", BatchVolumeType.CONFIG_VOLUME);
            batchState = localExecutor.addFile(
                    jobKey, batchState, "config", "sys_config.json",
                    "{}".getBytes(StandardCharsets.UTF_8));
            var stateBeforeEscape = batchState;
            Assertions.assertThrows(EExecutorValidation.class, () ->
                    localExecutor.addFile(
                            jobKey, stateBeforeEscape, "config", "../escape.txt",
                            "bad".getBytes(StandardCharsets.UTF_8)));

            batchState = localExecutor.addVolume(jobKey, batchState, "outputs", BatchVolumeType.OUTPUT_VOLUME);

            var outputsDir = batchDir.resolve("outputs");
            var nestedDir = Files.createDirectory(outputsDir.resolve("subdir"));
            var nestedFile = Files.writeString(nestedDir.resolve("nested.txt"), "hello", StandardCharsets.UTF_8);

            var batchConfig = targetIsWindows()
                    ? BatchConfig.forCommand(LaunchCmd.custom("cmd"), List.of(LaunchArg.string("/C"), LaunchArg.string("echo ok")))
                    : BatchConfig.forCommand(LaunchCmd.custom("true"), List.of());
            batchState = localExecutor.submitBatch(jobKey, batchState, batchConfig);
            awaitCompletion(jobKey, batchState, 5000);
            var finalState = batchState;

            Assertions.assertTrue(localExecutor.hasOutputFile(jobKey, finalState, "outputs", "subdir/nested.txt"));
            Assertions.assertEquals("hello",
                    new String(localExecutor.getOutputFile(jobKey, finalState, "outputs", "subdir/nested.txt"),
                            StandardCharsets.UTF_8));

            for (var unsafePath : List.of(
                    "../config/sys_config.json",
                    "../outputs/subdir/nested.txt",
                    nestedFile.toAbsolutePath().toString(),
                    ".",
                    "subdir")) {
                Assertions.assertFalse(localExecutor.hasOutputFile(jobKey, finalState, "outputs", unsafePath),
                        "Expected hasOutputFile=false for: " + unsafePath);
                Assertions.assertThrows(EExecutorAccess.class, () ->
                        localExecutor.getOutputFile(jobKey, finalState, "outputs", unsafePath),
                        "Expected EExecutorAccess for: " + unsafePath);
            }

            Assertions.assertFalse(localExecutor.hasOutputFile(jobKey, finalState, "outputs", "does_not_exist.txt"));
            Assertions.assertThrows(EExecutorFailure.class, () ->
                    localExecutor.getOutputFile(jobKey, finalState, "outputs", "does_not_exist.txt"));
        }
        finally {
            localExecutor.deleteBatch(jobKey, batchState);
        }
    }

    @Test
    void outputFile_rejectsSymlinks(@TempDir Path tempDir) throws Exception {

        Assumptions.assumeFalse(targetIsWindows());

        var externalDir = Files.createDirectory(tempDir.resolve("external"));
        var externalSecret = externalDir.resolve("secret.txt");
        Files.writeString(externalSecret, "top-secret", StandardCharsets.UTF_8);

        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var batchState = localExecutor.createBatch(jobKey);
        var batchDir = Path.of(batchState.getBatchDir());

        try {
            batchState = localExecutor.addVolume(jobKey, batchState, "outputs", BatchVolumeType.OUTPUT_VOLUME);

            var outputsDir = batchDir.resolve("outputs");
            var realFile = Files.writeString(outputsDir.resolve("real.txt"), "real", StandardCharsets.UTF_8);
            Files.createSymbolicLink(outputsDir.resolve("link.txt"), externalSecret);
            Files.createSymbolicLink(outputsDir.resolve("linkdir"), externalDir);
            Files.createSymbolicLink(outputsDir.resolve("dangling.txt"), externalDir.resolve("missing.txt"));
            Files.createSymbolicLink(outputsDir.resolve("intra.txt"), realFile);

            var batchConfig = BatchConfig.forCommand(LaunchCmd.custom("true"), List.of());
            batchState = localExecutor.submitBatch(jobKey, batchState, batchConfig);
            awaitCompletion(jobKey, batchState, 5000);
            var finalState = batchState;

            for (var linkPath : List.of(
                    "link.txt",
                    "linkdir/secret.txt",
                    "dangling.txt",
                    "intra.txt",
                    "linkdir/../real.txt")) {
                Assertions.assertFalse(localExecutor.hasOutputFile(jobKey, finalState, "outputs", linkPath),
                        "Expected hasOutputFile=false for symlink path: " + linkPath);
                Assertions.assertThrows(EExecutorAccess.class, () ->
                        localExecutor.getOutputFile(jobKey, finalState, "outputs", linkPath),
                        "Expected EExecutorAccess for symlink path: " + linkPath);
            }
        }
        finally {
            localExecutor.deleteBatch(jobKey, batchState);
        }
    }

    @Test
    void deleteBatch_stdinEofShutdown(@TempDir Path tempDir) throws Exception {

        Assumptions.assumeFalse(targetIsWindows());

        var readyFile = tempDir.resolve("eof-ready.txt");
        var markerFile = tempDir.resolve("eof-marker.txt");
        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var batchState = localExecutor.createBatch(jobKey);
        var batchDir = Path.of(batchState.getBatchDir());

        var batchConfig = BatchConfig.forCommand(
                LaunchCmd.custom("/bin/sh"),
                List.of(LaunchArg.string("-c"),
                        LaunchArg.string("trap '' TERM; printf 'ready' > '" + readyFile.toAbsolutePath() + "'; cat >/dev/null; printf 'eof-clean' > '" + markerFile.toAbsolutePath() + "'")));

        batchState = localExecutor.submitBatch(jobKey, batchState, batchConfig);
        boolean deleted = false;
        try {
            awaitFile(readyFile, 5000);
            Assertions.assertEquals(BatchStatusCode.RUNNING,
                    localExecutor.getBatchStatus(jobKey, batchState).getStatusCode());

            localExecutor.deleteBatch(jobKey, batchState);
            deleted = true;
            Assertions.assertFalse(Files.exists(batchDir));
            Assertions.assertEquals("eof-clean", Files.readString(markerFile, StandardCharsets.UTF_8));
        }
        finally {
            if (!deleted) {
                localExecutor.deleteBatch(jobKey, batchState);
            }
        }
    }

    @Test
    void deleteBatch_launchPrefixStdinEofShutdown(@TempDir Path tempDir) throws Exception {

        Assumptions.assumeFalse(targetIsWindows());

        var batchRoot = Files.createDirectory(tempDir.resolve("batches"));
        var readyFile = tempDir.resolve("prefix-eof-ready.txt");
        var markerFile = tempDir.resolve("prefix-eof-marker.txt");
        var wrapperScript = tempDir.resolve("exec-wrapper.sh");
        Assumptions.assumeFalse(wrapperScript.toString().matches(".*\\s.*"));

        Files.writeString(wrapperScript, "#!/bin/sh\nexec \"$@\"\n", StandardCharsets.UTF_8);
        Files.setPosixFilePermissions(wrapperScript, PosixFilePermissions.fromString("rwxr-xr-x"));

        var executorProps = new Properties();
        executorProps.setProperty(LocalBatchExecutor.CONFIG_VENV_PATH, tempDir.normalize().toString());
        executorProps.setProperty(LocalBatchExecutor.CONFIG_BATCH_DIR, batchRoot.normalize().toString());
        executorProps.setProperty(LocalBatchExecutor.CONFIG_LAUNCH_PREFIX, wrapperScript.toString());

        var prefixedExecutor = new LocalBatchExecutor(executorProps);
        prefixedExecutor.start();

        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var batchState = prefixedExecutor.createBatch(jobKey);
        var batchDir = Path.of(batchState.getBatchDir());
        boolean deleted = false;

        try {
            var batchConfig = BatchConfig.forCommand(
                    LaunchCmd.custom("/bin/sh"),
                    List.of(LaunchArg.string("-c"),
                            LaunchArg.string("trap '' TERM; printf 'ready' > '" + readyFile.toAbsolutePath() + "'; cat >/dev/null; printf 'eof-clean' > '" + markerFile.toAbsolutePath() + "'")));

            batchState = prefixedExecutor.submitBatch(jobKey, batchState, batchConfig);
            awaitFile(readyFile, 5000);
            Assertions.assertEquals(BatchStatusCode.RUNNING,
                    prefixedExecutor.getBatchStatus(jobKey, batchState).getStatusCode());

            prefixedExecutor.deleteBatch(jobKey, batchState);
            deleted = true;
            Assertions.assertFalse(Files.exists(batchDir));
            Assertions.assertEquals("eof-clean", Files.readString(markerFile, StandardCharsets.UTF_8));
        }
        finally {
            if (!deleted) {
                prefixedExecutor.deleteBatch(jobKey, batchState);
            }
            prefixedExecutor.stop();
        }
    }

    @Test
    void deleteBatch_perEntryErrorTolerance() throws Exception {

        Assumptions.assumeFalse(targetIsWindows());
        Assumptions.assumeFalse("root".equals(System.getProperty("user.name")));

        var cleanupJobKey = UuidFactory.DEFAULT.allocate().toString();
        var cleanupState = localExecutor.createBatch(cleanupJobKey);
        var cleanupDir = Path.of(cleanupState.getBatchDir());
        cleanupState = localExecutor.addVolume(cleanupJobKey, cleanupState, "scratch", BatchVolumeType.SCRATCH_VOLUME);
        var scratchDir = cleanupDir.resolve("scratch");
        var unreadableDir = Files.createDirectory(scratchDir.resolve("unreadable"));
        Files.writeString(unreadableDir.resolve("hidden.txt"), "h", StandardCharsets.UTF_8);
        var lockedDir = Files.createDirectory(scratchDir.resolve("locked"));
        Files.writeString(lockedDir.resolve("stuck.txt"), "x", StandardCharsets.UTF_8);
        var siblingDir = Files.createDirectory(scratchDir.resolve("sibling"));
        var siblingFile = Files.writeString(siblingDir.resolve("ok.txt"), "ok", StandardCharsets.UTF_8);

        Files.setPosixFilePermissions(unreadableDir, PosixFilePermissions.fromString("---------"));
        Files.setPosixFilePermissions(lockedDir, PosixFilePermissions.fromString("r-x------"));
        try {
            localExecutor.deleteBatch(cleanupJobKey, cleanupState);

            Assertions.assertFalse(Files.exists(siblingFile), "Sibling file must be deleted despite failing dirs");
            Assertions.assertFalse(Files.exists(siblingDir), "Sibling dir must be deleted despite failing dirs");
            Assertions.assertTrue(Files.exists(lockedDir), "Locked dir should remain when unlink fails");
        }
        finally {
            if (Files.exists(unreadableDir)) {
                Files.setPosixFilePermissions(unreadableDir, PosixFilePermissions.fromString("rwx------"));
                Files.deleteIfExists(unreadableDir.resolve("hidden.txt"));
                Files.deleteIfExists(unreadableDir);
            }
            if (Files.exists(lockedDir)) {
                Files.setPosixFilePermissions(lockedDir, PosixFilePermissions.fromString("rwx------"));
                Files.deleteIfExists(lockedDir.resolve("stuck.txt"));
                Files.deleteIfExists(lockedDir);
            }
            Files.deleteIfExists(scratchDir);
            Files.deleteIfExists(cleanupDir);
        }
    }

    @Test
    void addFile_rejectsIntermediateSymlink(@TempDir Path tempDir) throws Exception {

        Assumptions.assumeFalse(targetIsWindows());

        var externalDir = Files.createDirectory(tempDir.resolve("external"));
        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var batchState = localExecutor.createBatch(jobKey);
        var batchDir = Path.of(batchState.getBatchDir());

        try {
            batchState = localExecutor.addVolume(jobKey, batchState, "scratch", BatchVolumeType.SCRATCH_VOLUME);
            Files.createSymbolicLink(batchDir.resolve("scratch").resolve("sublink"), externalDir);
            var finalState = batchState;

            Assertions.assertThrows(EExecutorAccess.class, () ->
                    localExecutor.addFile(
                            jobKey, finalState, "scratch", "sublink/pwn.txt",
                            "bad".getBytes(StandardCharsets.UTF_8)));
            Assertions.assertFalse(Files.exists(externalDir.resolve("pwn.txt")));
        }
        finally {
            localExecutor.deleteBatch(jobKey, batchState);
        }
    }

    @Test
    void decodeLaunchArg_allowsEmptyPathForVolumeRoot() throws Exception {

        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var batchState = localExecutor.createBatch(jobKey);
        var batchDir = Path.of(batchState.getBatchDir());

        try {
            batchState = localExecutor.addVolume(jobKey, batchState, "scratch", BatchVolumeType.SCRATCH_VOLUME);
            batchState = localExecutor.addVolume(jobKey, batchState, "log", BatchVolumeType.OUTPUT_VOLUME);

            var batchConfig = targetIsWindows()
                    ? BatchConfig.forCommand(
                            LaunchCmd.custom("cmd"),
                            List.of(LaunchArg.string("/C"), LaunchArg.string("echo"), LaunchArg.path("scratch", "")))
                    : BatchConfig.forCommand(
                            LaunchCmd.custom("echo"),
                            List.of(LaunchArg.path("scratch", "")));
            batchConfig.addLoggingRedirect(
                    LaunchArg.path("log", "stdout.log"),
                    LaunchArg.path("log", "stderr.log"));

            batchState = localExecutor.submitBatch(jobKey, batchState, batchConfig);
            awaitCompletion(jobKey, batchState, 5000);

            Assertions.assertEquals(BatchStatusCode.SUCCEEDED,
                    localExecutor.getBatchStatus(jobKey, batchState).getStatusCode());

            var stdout = new String(
                    localExecutor.getOutputFile(jobKey, batchState, "log", "stdout.log"),
                    StandardCharsets.UTF_8).trim();
            if (targetIsWindows() && stdout.length() >= 2 && stdout.startsWith("\"") && stdout.endsWith("\"")) {
                stdout = stdout.substring(1, stdout.length() - 1);
            }
            var expected = batchDir.resolve("scratch").toAbsolutePath().normalize().toString();
            Assertions.assertEquals(expected, stdout);
        }
        finally {
            localExecutor.deleteBatch(jobKey, batchState);
        }
    }

    @Test
    void deleteBatch_doesNotFollowSymlinkBatchDir(@TempDir Path tempDir) throws Exception {

        Assumptions.assumeFalse(targetIsWindows());

        var externalTarget = Files.createDirectory(tempDir.resolve("external-target"));
        Files.setPosixFilePermissions(externalTarget, PosixFilePermissions.fromString("rwxr-x---"));
        var keepFile = Files.writeString(externalTarget.resolve("keep.txt"), "keep", StandardCharsets.UTF_8);

        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var batchState = localExecutor.createBatch(jobKey);
        var batchDir = Path.of(batchState.getBatchDir());

        Files.delete(batchDir);
        Files.createSymbolicLink(batchDir, externalTarget);

        localExecutor.deleteBatch(jobKey, batchState);

        Assertions.assertFalse(Files.exists(batchDir, java.nio.file.LinkOption.NOFOLLOW_LINKS));
        Assertions.assertTrue(Files.exists(externalTarget));
        Assertions.assertTrue(Files.exists(keepFile));
        Assertions.assertEquals("rwxr-x---",
                PosixFilePermissions.toString(Files.getPosixFilePermissions(externalTarget)));
    }

    @Test
    void decodeLaunchArg_rejectsSymlinkInVolume(@TempDir Path tempDir) throws Exception {

        Assumptions.assumeFalse(targetIsWindows());

        var externalDir = Files.createDirectory(tempDir.resolve("external"));
        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var batchState = localExecutor.createBatch(jobKey);
        var batchDir = Path.of(batchState.getBatchDir());

        try {
            batchState = localExecutor.addVolume(jobKey, batchState, "scratch", BatchVolumeType.SCRATCH_VOLUME);
            batchState = localExecutor.addVolume(jobKey, batchState, "log", BatchVolumeType.OUTPUT_VOLUME);
            Files.createSymbolicLink(batchDir.resolve("scratch").resolve("sublink"), externalDir);
            Files.createSymbolicLink(batchDir.resolve("log").resolve("loglink"), externalDir);
            var finalState = batchState;

            var nestedConfig = BatchConfig.forCommand(
                    LaunchCmd.custom("true"),
                    List.of(LaunchArg.path("scratch", "sublink/file.txt")));
            Assertions.assertThrows(EExecutorAccess.class, () ->
                    localExecutor.submitBatch(jobKey, finalState, nestedConfig));

            var directConfig = BatchConfig.forCommand(
                    LaunchCmd.custom("true"),
                    List.of(LaunchArg.path("scratch", "sublink")));
            Assertions.assertThrows(EExecutorAccess.class, () ->
                    localExecutor.submitBatch(jobKey, finalState, directConfig));

            var redirectConfig = BatchConfig.forCommand(LaunchCmd.custom("true"), List.of());
            redirectConfig.addLoggingRedirect(
                    LaunchArg.path("log", "loglink/stdout.log"),
                    LaunchArg.path("log", "stderr.log"));
            Assertions.assertThrows(EExecutorAccess.class, () ->
                    localExecutor.submitBatch(jobKey, finalState, redirectConfig));
        }
        finally {
            localExecutor.deleteBatch(jobKey, batchState);
        }
    }

    @Test
    void submitBatch_rejectsVolumeRootLoggingRedirect() throws Exception {

        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var batchState = localExecutor.createBatch(jobKey);

        try {
            batchState = localExecutor.addVolume(jobKey, batchState, "log", BatchVolumeType.OUTPUT_VOLUME);
            var finalState = batchState;

            for (var rootArg : List.of("", ".")) {
                var stdOutConfig = BatchConfig.forCommand(LaunchCmd.custom("true"), List.of());
                stdOutConfig.addLoggingRedirect(
                        LaunchArg.path("log", rootArg),
                        LaunchArg.path("log", "stderr.log"));
                Assertions.assertThrows(EExecutorValidation.class, () ->
                        localExecutor.submitBatch(jobKey, finalState, stdOutConfig));

                var stdErrConfig = BatchConfig.forCommand(LaunchCmd.custom("true"), List.of());
                stdErrConfig.addLoggingRedirect(
                        LaunchArg.path("log", "stdout.log"),
                        LaunchArg.path("log", rootArg));
                Assertions.assertThrows(EExecutorValidation.class, () ->
                        localExecutor.submitBatch(jobKey, finalState, stdErrConfig));
            }
        }
        finally {
            localExecutor.deleteBatch(jobKey, batchState);
        }
    }

    private void awaitFile(Path file, long timeoutMs) throws InterruptedException {

        var deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (Files.exists(file))
                return;
            TimeUnit.MILLISECONDS.sleep(25);
        }
        Assertions.fail("Timed out waiting for file: " + file);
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
