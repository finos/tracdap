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
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;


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
        Set<String> allowed = targetIsWindows() ? new TreeSet<>(String.CASE_INSENSITIVE_ORDER) : new HashSet<>();
        allowed.addAll(LocalBatchExecutor.POSIX_ENV_ALLOWLIST);
        allowed.add("VIRTUAL_ENV");
        if (targetIsWindows()) {
            allowed.addAll(LocalBatchExecutor.WINDOWS_ENV_ALLOWLIST);
            allowed.add("PROMPT");
        }

        var childEnv = captureChildEnv(localExecutor, Map.of("TRAC_TEST_EXTRA", "expected"));
        Assertions.assertTrue(childEnv.containsKey("VIRTUAL_ENV"));
        Assertions.assertEquals("expected", childEnv.get("TRAC_TEST_EXTRA"));
        childEnv.keySet().forEach(k -> Assertions.assertTrue(allowed.contains(k) || "TRAC_TEST_EXTRA".equals(k), "Leaked: " + k));

        var hostEntry = System.getenv().entrySet().stream()
                .filter(e -> e.getKey().matches("[A-Za-z_][A-Za-z0-9_]*") && e.getValue().chars().allMatch(c -> c >= 0x20 && c <= 0x7e))
                .filter(e -> !allowed.contains(e.getKey()))
                .findFirst();
        if (hostEntry.isEmpty())
            return;

        var passKey = hostEntry.get().getKey();
        Assertions.assertFalse(childEnv.containsKey(passKey), "Host env var should be stripped: " + passKey);

        var cfgKey = targetIsWindows() ? passKey.toLowerCase(Locale.ROOT) : passKey;
        var passExec = newExecutor(tempDir, LocalBatchExecutor.CONFIG_ENV_PASS_THROUGH, "  " + cfgKey + " , UNSET_VAR_EXAMPLE  ");
        try {
            var passEnv = captureChildEnv(passExec, Map.of());
            Assertions.assertEquals(hostEntry.get().getValue(), passEnv.get(passKey));
            passEnv.keySet().forEach(k -> Assertions.assertTrue(
                    allowed.contains(k) || (targetIsWindows() ? k.equalsIgnoreCase(passKey) : k.equals(passKey)), "Leaked: " + k));
        }
        finally {
            passExec.stop();
        }
    }

    @Test
    void submitBatch_launchPrefixAndBlankPrefix(@TempDir Path tempDir) throws Exception {
        var blankExec = newExecutor(tempDir.resolve("blank"), LocalBatchExecutor.CONFIG_LAUNCH_PREFIX, "   \t  ");
        try {
            Assertions.assertEquals("ok", runEcho(blankExec, LaunchArg.string("ok")));
        }
        finally {
            blankExec.stop();
        }
        if (targetIsWindows())
            return;

        var marker = tempDir.resolve("prefix-marker.txt");
        var wrapper = tempDir.resolve("prefix-wrapper.sh");
        Assumptions.assumeFalse(wrapper.toString().matches(".*\\s.*") || marker.toString().matches(".*\\s.*"));
        Files.writeString(wrapper, "#!/bin/sh\nprintf '%s' \"$1\" > \"$2\"\nshift 2\nexec \"$@\"\n", StandardCharsets.UTF_8);
        Files.setPosixFilePermissions(wrapper, PosixFilePermissions.fromString("rwxr-xr-x"));

        var prefixedExec = newExecutor(tempDir.resolve("prefixed"), LocalBatchExecutor.CONFIG_LAUNCH_PREFIX,
                wrapper + " --from-prefix " + marker.toAbsolutePath());
        try {
            Assertions.assertEquals("wrapped-ok", runEcho(prefixedExec, LaunchArg.string("wrapped-ok")));
            Assertions.assertEquals("--from-prefix", Files.readString(marker, StandardCharsets.UTF_8));
        }
        finally {
            prefixedExec.stop();
        }
    }

    @Test
    void posixPermissions_enforcedOnSandboxAndVolumes() throws Exception {
        Assumptions.assumeFalse(targetIsWindows());
        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var state = localExecutor.createBatch(jobKey);
        var batchDir = Path.of(state.getBatchDir());
        try {
            state = localExecutor.addVolume(jobKey, state, "config", BatchVolumeType.CONFIG_VOLUME);
            state = localExecutor.addFile(jobKey, state, "config", "sys_config.json", "{}".getBytes(StandardCharsets.UTF_8));
            state = localExecutor.addVolume(jobKey, state, "scratch", BatchVolumeType.SCRATCH_VOLUME);
            state = localExecutor.addVolume(jobKey, state, "log", BatchVolumeType.OUTPUT_VOLUME);

            Assertions.assertEquals("rwxr-x---", PosixFilePermissions.toString(Files.getPosixFilePermissions(batchDir)));
            Assertions.assertEquals("rwxr-x---", PosixFilePermissions.toString(Files.getPosixFilePermissions(batchDir.resolve("config"))));
            Assertions.assertEquals("rw-r-----", PosixFilePermissions.toString(Files.getPosixFilePermissions(batchDir.resolve("config/sys_config.json"))));
            Assertions.assertEquals("rwxrwx---", PosixFilePermissions.toString(Files.getPosixFilePermissions(batchDir.resolve("scratch"))));
            Assertions.assertEquals("rwx------", PosixFilePermissions.toString(Files.getPosixFilePermissions(batchDir.resolve("log"))));
        }
        finally {
            localExecutor.deleteBatch(jobKey, state);
        }
    }

    @Test
    void volumePaths_rejectTraversalSymlinksAndRootRedirects(@TempDir Path tempDir) throws Exception {
        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var state = localExecutor.createBatch(jobKey);
        var batchDir = Path.of(state.getBatchDir());
        Path unreadableDir = null;
        try {
            state = localExecutor.addVolume(jobKey, state, "config", BatchVolumeType.CONFIG_VOLUME);
            state = localExecutor.addVolume(jobKey, state, "scratch", BatchVolumeType.SCRATCH_VOLUME);
            state = localExecutor.addVolume(jobKey, state, "outputs", BatchVolumeType.OUTPUT_VOLUME);
            state = localExecutor.addFile(jobKey, state, "config", "sys_config.json", "{}".getBytes(StandardCharsets.UTF_8));

            var s1 = state;
            Assertions.assertThrows(EExecutorValidation.class, () ->
                    localExecutor.addFile(jobKey, s1, "config", "../escape.txt", "x".getBytes(StandardCharsets.UTF_8)));
            for (var rootArg : List.of("", ".")) {
                var badRedirect = BatchConfig.forCommand(LaunchCmd.custom("true"), List.of());
                badRedirect.addLoggingRedirect(LaunchArg.path("outputs", rootArg), LaunchArg.path("outputs", "stderr.log"));
                Assertions.assertThrows(EExecutorValidation.class, () -> localExecutor.submitBatch(jobKey, s1, badRedirect));
            }

            var outputsDir = batchDir.resolve("outputs");
            var nestedFile = Files.writeString(Files.createDirectory(outputsDir.resolve("subdir")).resolve("nested.txt"), "hello", StandardCharsets.UTF_8);
            var unsafePaths = new ArrayList<>(List.of(
                    "../config/sys_config.json", "../outputs/subdir/nested.txt", nestedFile.toAbsolutePath().toString(), ".", "subdir"));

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
                        localExecutor.addFile(jobKey, s1, "scratch", "sublink/pwn.txt", "x".getBytes(StandardCharsets.UTF_8)));
                Assertions.assertThrows(EExecutorAccess.class, () -> localExecutor.submitBatch(jobKey, s1,
                        BatchConfig.forCommand(LaunchCmd.custom("true"), List.of(LaunchArg.path("scratch", "sublink/file.txt")))));
                if (!"root".equals(System.getProperty("user.name"))) {
                    unreadableDir = Files.createDirectory(outputsDir.resolve("noaccess"));
                    Files.writeString(unreadableDir.resolve("hidden.txt"), "h", StandardCharsets.UTF_8);
                    Files.setPosixFilePermissions(unreadableDir, PosixFilePermissions.fromString("---------"));
                    unsafePaths.add("noaccess/hidden.txt");
                }
            }

            var echoCfg = targetIsWindows()
                    ? BatchConfig.forCommand(LaunchCmd.custom("cmd"), List.of(LaunchArg.string("/C"), LaunchArg.string("echo"), LaunchArg.path("scratch", "")))
                    : BatchConfig.forCommand(LaunchCmd.custom("echo"), List.of(LaunchArg.path("scratch", "")));
            echoCfg.addLoggingRedirect(LaunchArg.path("outputs", "stdout.log"), LaunchArg.path("outputs", "stderr.log"));
            state = localExecutor.submitBatch(jobKey, state, echoCfg);
            var finalState = state;
            awaitTrue(() -> localExecutor.getBatchStatus(jobKey, finalState).getStatusCode() != BatchStatusCode.RUNNING, 5000, "batch did not finish");

            var stdout = new String(localExecutor.getOutputFile(jobKey, finalState, "outputs", "stdout.log"), StandardCharsets.UTF_8).trim();
            if (targetIsWindows() && stdout.length() >= 2 && stdout.startsWith("\"") && stdout.endsWith("\""))
                stdout = stdout.substring(1, stdout.length() - 1);
            Assertions.assertEquals(batchDir.resolve("scratch").toAbsolutePath().normalize().toString(), stdout);
            Assertions.assertTrue(localExecutor.hasOutputFile(jobKey, finalState, "outputs", "subdir/nested.txt"));
            Assertions.assertEquals("hello", new String(localExecutor.getOutputFile(jobKey, finalState, "outputs", "subdir/nested.txt"), StandardCharsets.UTF_8));

            for (var p : unsafePaths) {
                Assertions.assertFalse(localExecutor.hasOutputFile(jobKey, finalState, "outputs", p), p);
                Assertions.assertThrows(EExecutorAccess.class, () -> localExecutor.getOutputFile(jobKey, finalState, "outputs", p), p);
            }
            Assertions.assertFalse(localExecutor.hasOutputFile(jobKey, finalState, "outputs", "missing.txt"));
            Assertions.assertThrows(EExecutorFailure.class, () -> localExecutor.getOutputFile(jobKey, finalState, "outputs", "missing.txt"));
        }
        finally {
            if (unreadableDir != null && Files.exists(unreadableDir))
                Files.setPosixFilePermissions(unreadableDir, PosixFilePermissions.fromString("rwx------"));
            localExecutor.deleteBatch(jobKey, state);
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
        var siblingFile = Files.writeString(Files.createDirectory(scratchDir.resolve("sibling")).resolve("ok.txt"), "ok", StandardCharsets.UTF_8);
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
        var props = new Properties();
        props.setProperty(LocalBatchExecutor.CONFIG_VENV_PATH, root.normalize().toString());
        props.setProperty(LocalBatchExecutor.CONFIG_BATCH_DIR, Files.createDirectory(root.resolve("batches")).normalize().toString());
        props.setProperty(propKey, propVal);
        var exec = new LocalBatchExecutor(props);
        exec.start();
        return exec;
    }

    private String runAndCaptureStdout(LocalBatchExecutor exec, LaunchCmd cmd, List<LaunchArg> args, Map<String, String> extraEnv) throws Exception {
        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var state = exec.createBatch(jobKey);
        try {
            state = exec.addVolume(jobKey, state, "log", BatchVolumeType.OUTPUT_VOLUME);
            var cfg = BatchConfig.forCommand(cmd, args);
            cfg.addLoggingRedirect(LaunchArg.path("log", "stdout.log"), LaunchArg.path("log", "stderr.log"));
            extraEnv.forEach(cfg::addEnvironmentVariable);
            state = exec.submitBatch(jobKey, state, cfg);
            var s = state;
            awaitTrue(() -> exec.getBatchStatus(jobKey, s).getStatusCode() != BatchStatusCode.RUNNING, 5000, "batch did not finish");
            Assertions.assertEquals(BatchStatusCode.SUCCEEDED, exec.getBatchStatus(jobKey, s).getStatusCode());
            return new String(exec.getOutputFile(jobKey, s, "log", "stdout.log"), StandardCharsets.UTF_8);
        }
        finally {
            exec.deleteBatch(jobKey, state);
        }
    }

    private Map<String, String> captureChildEnv(LocalBatchExecutor exec, Map<String, String> extraEnv) throws Exception {
        var out = targetIsWindows()
                ? runAndCaptureStdout(exec, LaunchCmd.custom("cmd"), List.of(LaunchArg.string("/C"), LaunchArg.string("set")), extraEnv)
                : runAndCaptureStdout(exec, LaunchCmd.custom("env"), List.of(), extraEnv);
        Map<String, String> env = targetIsWindows() ? new TreeMap<>(String.CASE_INSENSITIVE_ORDER) : new HashMap<>();
        for (var line : out.split("\\R")) {
            var sep = line.indexOf('=');
            if (sep > 0)
                env.put(line.substring(0, sep), line.substring(sep + 1));
        }
        return env;
    }

    private String runEcho(LocalBatchExecutor exec, LaunchArg arg) throws Exception {
        var out = targetIsWindows()
                ? runAndCaptureStdout(exec, LaunchCmd.custom("cmd"), List.of(LaunchArg.string("/C"), LaunchArg.string("echo"), arg), Map.of())
                : runAndCaptureStdout(exec, LaunchCmd.custom("echo"), List.of(arg), Map.of());
        return out.trim();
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
            awaitTrue(() -> Files.exists(readyFile), 5000, "ready file not created");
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

    private void awaitTrue(BooleanSupplier condition, long timeoutMs, String failureMessage) throws InterruptedException {
        var deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean())
                return;
            TimeUnit.MILLISECONDS.sleep(25);
        }
        Assertions.fail("Timed out: " + failureMessage);
    }
}
