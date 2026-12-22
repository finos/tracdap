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
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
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
    void submitBatch_environmentAllowlistAndPassThrough(@TempDir Path tempDir) throws Exception {

        var allowed = baseAllowedEnvKeys();
        var childEnv = captureChildEnv(localExecutor, Map.of("TRAC_TEST_EXTRA", "expected"));

        Assertions.assertTrue(hasKey(childEnv, "VIRTUAL_ENV"));
        Assertions.assertEquals("expected", childEnv.get("TRAC_TEST_EXTRA"));
        for (var key : childEnv.keySet()) {
            Assertions.assertTrue(isAllowedKey(allowed, key) || "TRAC_TEST_EXTRA".equals(key),
                    "Unexpected env var leaked: " + key);
        }

        var hostEntry = System.getenv().entrySet().stream()
                .filter(e -> e.getKey().matches("[A-Za-z_][A-Za-z0-9_]*"))
                .filter(e -> e.getValue().chars().allMatch(c -> c >= 0x20 && c <= 0x7e))
                .filter(e -> !isAllowedKey(allowed, e.getKey()))
                .findFirst();
        if (hostEntry.isEmpty())
            return;

        var passKey = hostEntry.get().getKey();
        var passVal = hostEntry.get().getValue();
        Assertions.assertFalse(hasKey(childEnv, passKey), "Host env var should be stripped: " + passKey);

        var configuredKey = targetIsWindows() ? passKey.toLowerCase(Locale.ROOT) : passKey;
        var passExecutor = newExecutor(tempDir, LocalBatchExecutor.CONFIG_ENV_PASS_THROUGH,
                "  " + configuredKey + " , UNSET_VAR_EXAMPLE  ");
        try {
            var passEnv = captureChildEnv(passExecutor, Map.of());
            Assertions.assertEquals(passVal, getValue(passEnv, passKey));
            for (var key : passEnv.keySet()) {
                Assertions.assertTrue(isAllowedKey(allowed, key) || keysMatch(key, passKey),
                        "Unexpected env var leaked: " + key);
            }
        }
        finally {
            passExecutor.stop();
        }
    }

    @Test
    void submitBatch_launchPrefixAndBlankPrefix(@TempDir Path tempDir) throws Exception {

        var blankExec = newExecutor(tempDir.resolve("blank"), LocalBatchExecutor.CONFIG_LAUNCH_PREFIX, "   \t  ");
        try {
            var out = runEcho(blankExec, LaunchArg.string("ok"));
            Assertions.assertEquals("ok", out);
        }
        finally {
            blankExec.stop();
        }

        if (targetIsWindows())
            return;

        var markerFile = tempDir.resolve("prefix-marker.txt");
        var wrapper = tempDir.resolve("prefix-wrapper.sh");
        Assumptions.assumeFalse(wrapper.toString().matches(".*\\s.*") || markerFile.toString().matches(".*\\s.*"));

        Files.writeString(wrapper, "#!/bin/sh\nprintf '%s' \"$1\" > \"$2\"\nshift 2\nexec \"$@\"\n", StandardCharsets.UTF_8);
        Files.setPosixFilePermissions(wrapper, PosixFilePermissions.fromString("rwxr-xr-x"));

        var prefixedExec = newExecutor(tempDir.resolve("prefixed"), LocalBatchExecutor.CONFIG_LAUNCH_PREFIX,
                wrapper + " --from-prefix " + markerFile.toAbsolutePath());
        try {
            Assertions.assertEquals("wrapped-ok", runEcho(prefixedExec, LaunchArg.string("wrapped-ok")));
            Assertions.assertEquals("--from-prefix", Files.readString(markerFile, StandardCharsets.UTF_8));
        }
        finally {
            prefixedExec.stop();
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
            batchState = localExecutor.addFile(jobKey, batchState, "config", "sys_config.json", "{}".getBytes(StandardCharsets.UTF_8));
            batchState = localExecutor.addVolume(jobKey, batchState, "scratch", BatchVolumeType.SCRATCH_VOLUME);
            batchState = localExecutor.addVolume(jobKey, batchState, "log", BatchVolumeType.OUTPUT_VOLUME);

            Assertions.assertEquals("rwxr-x---", PosixFilePermissions.toString(Files.getPosixFilePermissions(batchDir)));
            Assertions.assertEquals("rwxr-x---", PosixFilePermissions.toString(Files.getPosixFilePermissions(batchDir.resolve("config"))));
            Assertions.assertEquals("rw-r-----", PosixFilePermissions.toString(Files.getPosixFilePermissions(batchDir.resolve("config/sys_config.json"))));
            Assertions.assertEquals("rwxrwx---", PosixFilePermissions.toString(Files.getPosixFilePermissions(batchDir.resolve("scratch"))));
            Assertions.assertEquals("rwx------", PosixFilePermissions.toString(Files.getPosixFilePermissions(batchDir.resolve("log"))));
        }
        finally {
            localExecutor.deleteBatch(jobKey, batchState);
        }
    }

    @Test
    void volumePaths_rejectTraversalSymlinksAndRootRedirects(@TempDir Path tempDir) throws Exception {

        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var batchState = localExecutor.createBatch(jobKey);
        var batchDir = Path.of(batchState.getBatchDir());
        Path unreadableDir = null;
        try {
            batchState = localExecutor.addVolume(jobKey, batchState, "config", BatchVolumeType.CONFIG_VOLUME);
            batchState = localExecutor.addVolume(jobKey, batchState, "scratch", BatchVolumeType.SCRATCH_VOLUME);
            batchState = localExecutor.addVolume(jobKey, batchState, "outputs", BatchVolumeType.OUTPUT_VOLUME);
            batchState = localExecutor.addFile(jobKey, batchState, "config", "sys_config.json", "{}".getBytes(StandardCharsets.UTF_8));

            var state1 = batchState;
            Assertions.assertThrows(EExecutorValidation.class, () ->
                    localExecutor.addFile(jobKey, state1, "config", "../escape.txt", "x".getBytes(StandardCharsets.UTF_8)));

            for (var rootArg : List.of("", ".")) {
                var badRedirect = BatchConfig.forCommand(LaunchCmd.custom("true"), List.of());
                badRedirect.addLoggingRedirect(LaunchArg.path("outputs", rootArg), LaunchArg.path("outputs", "stderr.log"));
                Assertions.assertThrows(EExecutorValidation.class, () -> localExecutor.submitBatch(jobKey, state1, badRedirect));
            }

            var outputsDir = batchDir.resolve("outputs");
            var nestedFile = Files.writeString(Files.createDirectory(outputsDir.resolve("subdir")).resolve("nested.txt"),
                    "hello", StandardCharsets.UTF_8);

            var unsafePaths = new java.util.ArrayList<>(List.of(
                    "../config/sys_config.json", "../outputs/subdir/nested.txt",
                    nestedFile.toAbsolutePath().toString(), ".", "subdir"));

            if (!targetIsWindows()) {
                var externalDir = Files.createDirectory(tempDir.resolve("external"));
                var externalSecret = Files.writeString(externalDir.resolve("secret.txt"), "secret", StandardCharsets.UTF_8);
                Files.createSymbolicLink(batchDir.resolve("scratch").resolve("sublink"), externalDir);
                Files.createSymbolicLink(outputsDir.resolve("link.txt"), externalSecret);
                Files.createSymbolicLink(outputsDir.resolve("linkdir"), externalDir);
                Files.createSymbolicLink(outputsDir.resolve("dangling.txt"), externalDir.resolve("missing.txt"));
                Files.createSymbolicLink(outputsDir.resolve("intra.txt"), nestedFile);
                unsafePaths.addAll(List.of("link.txt", "linkdir/secret.txt", "dangling.txt", "intra.txt", "linkdir/../subdir/nested.txt"));

                Assertions.assertThrows(EExecutorAccess.class, () ->
                        localExecutor.addFile(jobKey, state1, "scratch", "sublink/pwn.txt", "x".getBytes(StandardCharsets.UTF_8)));
                Assertions.assertThrows(EExecutorAccess.class, () -> localExecutor.submitBatch(jobKey, state1,
                        BatchConfig.forCommand(LaunchCmd.custom("true"), List.of(LaunchArg.path("scratch", "sublink/file.txt")))));

                if (!"root".equals(System.getProperty("user.name"))) {
                    unreadableDir = Files.createDirectory(outputsDir.resolve("noaccess"));
                    Files.writeString(unreadableDir.resolve("hidden.txt"), "h", StandardCharsets.UTF_8);
                    Files.setPosixFilePermissions(unreadableDir, PosixFilePermissions.fromString("---------"));
                    unsafePaths.add("noaccess/hidden.txt");
                }
            }

            var echoConfig = targetIsWindows()
                    ? BatchConfig.forCommand(LaunchCmd.custom("cmd"),
                            List.of(LaunchArg.string("/C"), LaunchArg.string("echo"), LaunchArg.path("scratch", "")))
                    : BatchConfig.forCommand(LaunchCmd.custom("echo"), List.of(LaunchArg.path("scratch", "")));
            echoConfig.addLoggingRedirect(LaunchArg.path("outputs", "stdout.log"), LaunchArg.path("outputs", "stderr.log"));

            batchState = localExecutor.submitBatch(jobKey, batchState, echoConfig);
            awaitCompletion(localExecutor, jobKey, batchState, 5000);
            var finalState = batchState;

            var stdout = new String(localExecutor.getOutputFile(jobKey, finalState, "outputs", "stdout.log"),
                    StandardCharsets.UTF_8).trim();
            if (targetIsWindows() && stdout.length() >= 2 && stdout.startsWith("\"") && stdout.endsWith("\""))
                stdout = stdout.substring(1, stdout.length() - 1);
            Assertions.assertEquals(batchDir.resolve("scratch").toAbsolutePath().normalize().toString(), stdout);
            Assertions.assertTrue(localExecutor.hasOutputFile(jobKey, finalState, "outputs", "subdir/nested.txt"));
            Assertions.assertEquals("hello", new String(
                    localExecutor.getOutputFile(jobKey, finalState, "outputs", "subdir/nested.txt"), StandardCharsets.UTF_8));

            for (var unsafePath : unsafePaths) {
                Assertions.assertFalse(localExecutor.hasOutputFile(jobKey, finalState, "outputs", unsafePath), unsafePath);
                Assertions.assertThrows(EExecutorAccess.class, () ->
                        localExecutor.getOutputFile(jobKey, finalState, "outputs", unsafePath), unsafePath);
            }
            Assertions.assertFalse(localExecutor.hasOutputFile(jobKey, finalState, "outputs", "missing.txt"));
            Assertions.assertThrows(EExecutorFailure.class, () ->
                    localExecutor.getOutputFile(jobKey, finalState, "outputs", "missing.txt"));
        }
        finally {
            if (unreadableDir != null && Files.exists(unreadableDir))
                Files.setPosixFilePermissions(unreadableDir, PosixFilePermissions.fromString("rwx------"));
            localExecutor.deleteBatch(jobKey, batchState);
        }
    }

    @Test
    void deleteBatch_stdinEofShutdown(@TempDir Path tempDir) throws Exception {

        Assumptions.assumeFalse(targetIsWindows());

        verifyStdinEofShutdown(localExecutor, tempDir.resolve("direct-ready"), tempDir.resolve("direct-marker"));

        var wrapper = tempDir.resolve("exec-wrapper.sh");
        Assumptions.assumeFalse(wrapper.toString().matches(".*\\s.*"));
        Files.writeString(wrapper, "#!/bin/sh\nexec \"$@\"\n", StandardCharsets.UTF_8);
        Files.setPosixFilePermissions(wrapper, PosixFilePermissions.fromString("rwxr-xr-x"));

        var prefixedExec = newExecutor(tempDir.resolve("prefixed"), LocalBatchExecutor.CONFIG_LAUNCH_PREFIX, wrapper.toString());
        try {
            verifyStdinEofShutdown(prefixedExec, tempDir.resolve("prefix-ready"), tempDir.resolve("prefix-marker"));
        }
        finally {
            prefixedExec.stop();
        }
    }

    @Test
    void deleteBatch_cleanupToleratesErrorsAndSkipsSymlinks(@TempDir Path tempDir) throws Exception {

        Assumptions.assumeFalse(targetIsWindows());
        Assumptions.assumeFalse("root".equals(System.getProperty("user.name")));

        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var state = localExecutor.createBatch(jobKey);
        var batchDir = Path.of(state.getBatchDir());
        state = localExecutor.addVolume(jobKey, state, "scratch", BatchVolumeType.SCRATCH_VOLUME);
        var scratchDir = batchDir.resolve("scratch");
        var lockedDir = Files.createDirectory(scratchDir.resolve("locked"));
        Files.writeString(lockedDir.resolve("stuck.txt"), "x", StandardCharsets.UTF_8);
        var siblingFile = Files.writeString(Files.createDirectory(scratchDir.resolve("sibling")).resolve("ok.txt"),
                "ok", StandardCharsets.UTF_8);
        Files.setPosixFilePermissions(lockedDir, PosixFilePermissions.fromString("r-x------"));
        try {
            localExecutor.deleteBatch(jobKey, state);
            Assertions.assertFalse(Files.exists(siblingFile));
            Assertions.assertTrue(Files.exists(lockedDir));
        }
        finally {
            Files.setPosixFilePermissions(batchDir, PosixFilePermissions.fromString("rwx------"));
            Files.setPosixFilePermissions(lockedDir, PosixFilePermissions.fromString("rwx------"));
            Files.deleteIfExists(lockedDir.resolve("stuck.txt"));
            Files.deleteIfExists(lockedDir);
            Files.deleteIfExists(scratchDir);
            Files.deleteIfExists(batchDir);
        }

        var externalTarget = Files.createDirectory(tempDir.resolve("external-target"));
        Files.setPosixFilePermissions(externalTarget, PosixFilePermissions.fromString("rwxr-x---"));
        var keepFile = Files.writeString(externalTarget.resolve("keep.txt"), "keep", StandardCharsets.UTF_8);
        var symKey = UuidFactory.DEFAULT.allocate().toString();
        var symState = localExecutor.createBatch(symKey);
        var symDir = Path.of(symState.getBatchDir());
        Files.delete(symDir);
        Files.createSymbolicLink(symDir, externalTarget);

        localExecutor.deleteBatch(symKey, symState);
        Assertions.assertFalse(Files.exists(symDir, LinkOption.NOFOLLOW_LINKS));
        Assertions.assertTrue(Files.exists(keepFile));
        Assertions.assertEquals("rwxr-x---", PosixFilePermissions.toString(Files.getPosixFilePermissions(externalTarget)));
    }

    private LocalBatchExecutor newExecutor(Path root, String propKey, String propVal) throws Exception {
        Files.createDirectories(root);
        var batchRoot = Files.createDirectory(root.resolve("batches"));
        var props = new Properties();
        props.setProperty(LocalBatchExecutor.CONFIG_VENV_PATH, root.normalize().toString());
        props.setProperty(LocalBatchExecutor.CONFIG_BATCH_DIR, batchRoot.normalize().toString());
        props.setProperty(propKey, propVal);
        var exec = new LocalBatchExecutor(props);
        exec.start();
        return exec;
    }

    private Map<String, String> captureChildEnv(LocalBatchExecutor exec, Map<String, String> extraEnv) throws Exception {
        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var state = exec.createBatch(jobKey);
        try {
            state = exec.addVolume(jobKey, state, "log", BatchVolumeType.OUTPUT_VOLUME);
            var cfg = targetIsWindows()
                    ? BatchConfig.forCommand(LaunchCmd.custom("cmd"), List.of(LaunchArg.string("/C"), LaunchArg.string("set")))
                    : BatchConfig.forCommand(LaunchCmd.custom("env"), List.of());
            cfg.addLoggingRedirect(LaunchArg.path("log", "stdout.log"), LaunchArg.path("log", "stderr.log"));
            extraEnv.forEach(cfg::addEnvironmentVariable);
            state = exec.submitBatch(jobKey, state, cfg);
            awaitCompletion(exec, jobKey, state, 5000);
            Assertions.assertEquals(BatchStatusCode.SUCCEEDED, exec.getBatchStatus(jobKey, state).getStatusCode());
            var env = new HashMap<String, String>();
            for (var line : new String(exec.getOutputFile(jobKey, state, "log", "stdout.log"), StandardCharsets.UTF_8).split("\\R")) {
                var sep = line.indexOf('=');
                if (sep > 0)
                    env.put(line.substring(0, sep), line.substring(sep + 1));
            }
            return env;
        }
        finally {
            exec.deleteBatch(jobKey, state);
        }
    }

    private String runEcho(LocalBatchExecutor exec, LaunchArg arg) throws Exception {
        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var state = exec.createBatch(jobKey);
        try {
            state = exec.addVolume(jobKey, state, "log", BatchVolumeType.OUTPUT_VOLUME);
            var cfg = targetIsWindows()
                    ? BatchConfig.forCommand(LaunchCmd.custom("cmd"), List.of(LaunchArg.string("/C"), LaunchArg.string("echo"), arg))
                    : BatchConfig.forCommand(LaunchCmd.custom("echo"), List.of(arg));
            cfg.addLoggingRedirect(LaunchArg.path("log", "stdout.log"), LaunchArg.path("log", "stderr.log"));
            state = exec.submitBatch(jobKey, state, cfg);
            awaitCompletion(exec, jobKey, state, 5000);
            Assertions.assertEquals(BatchStatusCode.SUCCEEDED, exec.getBatchStatus(jobKey, state).getStatusCode());
            return new String(exec.getOutputFile(jobKey, state, "log", "stdout.log"), StandardCharsets.UTF_8).trim();
        }
        finally {
            exec.deleteBatch(jobKey, state);
        }
    }

    private void verifyStdinEofShutdown(LocalBatchExecutor exec, Path readyFile, Path markerFile) throws Exception {
        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var state = exec.createBatch(jobKey);
        var batchDir = Path.of(state.getBatchDir());
        boolean deleted = false;
        try {
            var cfg = BatchConfig.forCommand(LaunchCmd.custom("/bin/sh"), List.of(
                    LaunchArg.string("-c"),
                    LaunchArg.string("trap '' TERM; printf 'ready' > \"$1\"; cat >/dev/null; printf 'eof-clean' > \"$2\""),
                    LaunchArg.string("_"),
                    LaunchArg.string(readyFile.toAbsolutePath().toString()),
                    LaunchArg.string(markerFile.toAbsolutePath().toString())));
            state = exec.submitBatch(jobKey, state, cfg);
            awaitFile(readyFile, 5000);
            Assertions.assertEquals(BatchStatusCode.RUNNING, exec.getBatchStatus(jobKey, state).getStatusCode());
            exec.deleteBatch(jobKey, state);
            deleted = true;
            Assertions.assertFalse(Files.exists(batchDir));
            Assertions.assertEquals("eof-clean", Files.readString(markerFile, StandardCharsets.UTF_8));
        }
        finally {
            if (!deleted)
                exec.deleteBatch(jobKey, state);
        }
    }

    private Set<String> baseAllowedEnvKeys() {
        var keys = new HashSet<>(Set.of(
                "PATH", "HOME", "TMPDIR", "LANG", "LC_ALL", "LC_CTYPE", "TZ",
                "SSL_CERT_FILE", "REQUESTS_CA_BUNDLE",
                "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY",
                "http_proxy", "https_proxy", "no_proxy", "VIRTUAL_ENV"));
        if (targetIsWindows()) {
            keys.addAll(Set.of("SYSTEMROOT", "WINDIR", "TEMP", "TMP",
                    "PATHEXT", "COMSPEC", "LOCALAPPDATA", "USERPROFILE", "PROMPT"));
        }
        return keys;
    }

    private boolean isAllowedKey(Set<String> allowed, String key) {
        return targetIsWindows()
                ? allowed.stream().anyMatch(k -> k.equalsIgnoreCase(key))
                : allowed.contains(key);
    }

    private boolean hasKey(Map<String, String> env, String key) {
        return targetIsWindows()
                ? env.keySet().stream().anyMatch(k -> k.equalsIgnoreCase(key))
                : env.containsKey(key);
    }

    private boolean keysMatch(String a, String b) {
        return targetIsWindows() ? a.equalsIgnoreCase(b) : a.equals(b);
    }

    private String getValue(Map<String, String> env, String key) {
        if (!targetIsWindows())
            return env.get(key);
        return env.entrySet().stream()
                .filter(e -> e.getKey().equalsIgnoreCase(key))
                .map(Map.Entry::getValue)
                .findFirst().orElse(null);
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
