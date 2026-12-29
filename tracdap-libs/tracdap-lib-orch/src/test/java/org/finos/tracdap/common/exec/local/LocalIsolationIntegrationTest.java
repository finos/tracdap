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

import org.finos.tracdap.common.exec.*;
import org.finos.tracdap.common.metadata.UuidFactory;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.*;
import java.util.concurrent.TimeUnit;


/**
 * Real Linux kernel integration tests for {@link LocalCgroupExecutor} and {@link LocalSudoExecutor}.
 *
 * <p>Intended to run as {@code trac_platform:trac} inside a delegated systemd cgroup v2 scope
 * ({@code Delegate=yes}, {@code DelegateSubgroup=orch}) with {@code /etc/sudoers.d/trac-local-executor}
 * installed (see {@code .github/workflows/integration.yaml}, job {@code local-isolation}).</p>
 */
@Tag("integration")
@Tag("local-isolation")
public class LocalIsolationIntegrationTest {

    private static Path prepareSharedTempRoot(Path tempDir) throws IOException {
        // JUnit @TempDir defaults to 0700; grant group traverse (0750) so trac_runtime:trac can reach batch dirs
        Files.setPosixFilePermissions(tempDir, PosixFilePermissions.fromString("rwxr-x---"));
        var batchRoot = Files.createDirectory(tempDir.resolve("jobs"));
        Files.setPosixFilePermissions(batchRoot, PosixFilePermissions.fromString("rwx--x---"));
        return batchRoot;
    }

    private static Properties baseProps(Path venvDir, Path batchRoot) {
        var props = new Properties();
        props.setProperty(AbstractLocalBatchExecutor.CONFIG_VENV_PATH, venvDir.toAbsolutePath().normalize().toString());
        props.setProperty(AbstractLocalBatchExecutor.CONFIG_BATCH_DIR, batchRoot.toAbsolutePath().normalize().toString());
        return props;
    }

    private static BatchStatus waitForCompletion(
            IBatchExecutor<LocalBatchState> executor, String jobKey, LocalBatchState state, long timeoutSeconds)
            throws InterruptedException {
        var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds);
        while (System.nanoTime() < deadline) {
            var status = executor.getBatchStatus(jobKey, state);
            if (status.getStatusCode() != BatchStatusCode.RUNNING) {
                return status;
            }
            TimeUnit.MILLISECONDS.sleep(50);
        }
        Assertions.fail("Batch [" + jobKey + "] did not finish within " + timeoutSeconds + "s");
        return null;
    }

    private static boolean anyLiveProcessContains(String marker) {
        return ProcessHandle.allProcesses()
                .filter(ProcessHandle::isAlive)
                .anyMatch(ph -> ph.info().commandLine().map(cmd -> cmd.contains(marker)).orElse(false));
    }

    @Test
    void localCgroup_uidSwitchSecretStripAndPrivateProc(@TempDir Path tempDir) throws Exception {
        var batchRoot = prepareSharedTempRoot(tempDir);
        var exec = new LocalCgroupExecutor(baseProps(tempDir, batchRoot));
        exec.start();

        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var state = exec.createBatch(jobKey);

        try {
            state = exec.addVolume(jobKey, state, "log", BatchVolumeType.OUTPUT_VOLUME);

            var hostPid = ProcessHandle.current().pid();
            var script = "echo \"USER=$(id -un)\"; " +
                    "echo \"GROUP=$(id -gn)\"; " +
                    "echo \"SECRET=${TRAC_SECRET_KEY:-UNSET}\"; " +
                    "echo \"PROCS=$(ls /proc | grep -E '^[0-9]+$' | tr '\\n' ' ')\"";

            var cfg = BatchConfig.forCommand(LaunchCmd.custom("/bin/sh"), List.of(
                    LaunchArg.string("-c"), LaunchArg.string(script)));
            cfg.addLoggingRedirect(
                    LaunchArg.path("log", "stdout.log"),
                    LaunchArg.path("log", "stderr.log"));

            state = exec.submitBatch(jobKey, state, cfg);
            var status = waitForCompletion(exec, jobKey, state, 15);
            Assertions.assertEquals(BatchStatusCode.SUCCEEDED, status.getStatusCode(), status.getStatusMessage());

            var stdout = new String(exec.getOutputFile(jobKey, state, "log", "stdout.log"), StandardCharsets.UTF_8);
            Assertions.assertTrue(stdout.contains("USER=trac_runtime\n"), stdout);
            Assertions.assertTrue(stdout.contains("GROUP=trac\n"), stdout);
            Assertions.assertTrue(stdout.contains("SECRET=UNSET\n"), stdout);
            Assertions.assertTrue(stdout.contains("PROCS=1 ") || stdout.contains(" 1 "), "Expected PID 1 in private /proc: " + stdout);
            Assertions.assertFalse(stdout.contains(" " + hostPid + " "), "Orchestrator host PID must not be visible in private /proc: " + stdout);
        }
        finally {
            exec.deleteBatch(jobKey, state);
            exec.stop();
        }
    }

    @Test
    void localCgroup_cgroupKillTerminatesSetsidEscapedChild(@TempDir Path tempDir) throws Exception {
        var batchRoot = prepareSharedTempRoot(tempDir);
        var exec = new LocalCgroupExecutor(baseProps(tempDir, batchRoot));
        exec.start();

        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var state = exec.createBatch(jobKey);
        var marker = "trac_escaped_marker_" + UUID.randomUUID();
        Path jobCgroup = null;

        try {
            state = exec.addVolume(jobKey, state, "scratch", BatchVolumeType.SCRATCH_VOLUME);
            jobCgroup = exec.getJobsCgroup().resolve(Path.of(state.getBatchDir()).getFileName());

            // Spawn a setsid-detached background child carrying a unique marker; touch ready from
            // inside the detached child so we know it is live before triggering deleteBatch().
            // Trailing `; true` prevents dash from tail-call exec-ing sleep and dropping the marker.
            var script = "setsid /bin/sh -c 'touch \"$1/ready\"; sleep 60; true' " + marker +
                    " \"$1\" >/dev/null 2>&1 </dev/null & sleep 60";

            var cfg = BatchConfig.forCommand(LaunchCmd.custom("/bin/sh"), List.of(
                    LaunchArg.string("-c"), LaunchArg.string(script),
                    LaunchArg.string("job"), LaunchArg.path("scratch", ".")));

            state = exec.submitBatch(jobKey, state, cfg);

            var readyFile = Path.of(state.getBatchDir()).resolve("scratch/ready");
            var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (!Files.exists(readyFile) && System.nanoTime() < deadline) {
                TimeUnit.MILLISECONDS.sleep(25);
            }
            Assertions.assertTrue(Files.exists(readyFile), "Job did not reach ready state");

            // Force-kill via deleteBatch() -> cgroup.kill must kill both leader and setsid child
            exec.deleteBatch(jobKey, state);

            Assertions.assertFalse(Files.exists(Path.of(state.getBatchDir())), "Batch directory should be deleted");
            Assertions.assertFalse(Files.exists(jobCgroup), "Job cgroup should be removed (implies 0 remaining tasks)");
            Assertions.assertFalse(anyLiveProcessContains(marker), "setsid-escaped child should not survive cgroup.kill");
        }
        finally {
            exec.deleteBatch(jobKey, state);
            exec.stop();
        }
    }

    @Test
    void localCgroup_pidsMaxEnforcedWithSmallCap(@TempDir Path tempDir) throws Exception {
        var batchRoot = prepareSharedTempRoot(tempDir);
        var props = baseProps(tempDir, batchRoot);
        props.setProperty(LocalCgroupExecutor.CONFIG_MAX_JOB_TASKS, "16");

        var exec = new LocalCgroupExecutor(props);
        exec.start();

        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var state = exec.createBatch(jobKey);

        try {
            state = exec.addVolume(jobKey, state, "log", BatchVolumeType.OUTPUT_VOLUME);

            // Attempt up to 24 harmless sleep children against maxJobTasks=16; stop immediately on fork failure
            var py = "import subprocess, sys\n" +
                    "procs = []\n" +
                    "blocked = False\n" +
                    "try:\n" +
                    "    for _ in range(24):\n" +
                    "        procs.append(subprocess.Popen(['/bin/sleep', '10']))\n" +
                    "except OSError:\n" +
                    "    blocked = True\n" +
                    "finally:\n" +
                    "    for p in procs:\n" +
                    "        p.kill()\n" +
                    "        p.wait()\n" +
                    "print('FORK_BLOCKED' if blocked else f'SPAWNED_ALL_{len(procs)}')\n" +
                    "sys.exit(0 if blocked else 1)\n";

            var cfg = BatchConfig.forCommand(LaunchCmd.custom("/usr/bin/python3"), List.of(
                    LaunchArg.string("-c"), LaunchArg.string(py)));
            cfg.addLoggingRedirect(
                    LaunchArg.path("log", "stdout.log"),
                    LaunchArg.path("log", "stderr.log"));

            state = exec.submitBatch(jobKey, state, cfg);
            var status = waitForCompletion(exec, jobKey, state, 15);
            var stdout = new String(exec.getOutputFile(jobKey, state, "log", "stdout.log"), StandardCharsets.UTF_8);

            Assertions.assertEquals(BatchStatusCode.SUCCEEDED, status.getStatusCode(), "stdout=" + stdout);
            Assertions.assertTrue(stdout.contains("FORK_BLOCKED"), stdout);
        }
        finally {
            exec.deleteBatch(jobKey, state);
            exec.stop();
        }
    }

    @Test
    void localCgroup_chmod000ScratchCleanup(@TempDir Path tempDir) throws Exception {
        var batchRoot = prepareSharedTempRoot(tempDir);
        var exec = new LocalCgroupExecutor(baseProps(tempDir, batchRoot));
        exec.start();

        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var state = exec.createBatch(jobKey);

        try {
            state = exec.addVolume(jobKey, state, "scratch", BatchVolumeType.SCRATCH_VOLUME);

            var script = "mkdir -p \"$1/locked\" \"$1/sticky\" && " +
                    "echo secret > \"$1/locked/f.txt\" && chmod 000 \"$1/locked/f.txt\" && chmod 000 \"$1/locked\" && " +
                    "echo sticky > \"$1/sticky/f.txt\" && chmod 1770 \"$1/sticky\"";

            var cfg = BatchConfig.forCommand(LaunchCmd.custom("/bin/sh"), List.of(
                    LaunchArg.string("-c"), LaunchArg.string(script),
                    LaunchArg.string("job"), LaunchArg.path("scratch", ".")));

            state = exec.submitBatch(jobKey, state, cfg);
            var status = waitForCompletion(exec, jobKey, state, 15);
            Assertions.assertEquals(BatchStatusCode.SUCCEEDED, status.getStatusCode(), status.getStatusMessage());

            exec.deleteBatch(jobKey, state);
            Assertions.assertFalse(Files.exists(Path.of(state.getBatchDir())), "chmod 000 scratch dir must be cleaned up");
        }
        finally {
            exec.deleteBatch(jobKey, state);
            exec.stop();
        }
    }

    @Test
    void localSudo_uidSwitchSecretStripKillAndChmod000Cleanup(@TempDir Path tempDir) throws Exception {
        var batchRoot = prepareSharedTempRoot(tempDir);
        var exec = new LocalSudoExecutor(baseProps(tempDir, batchRoot));
        exec.start();

        // 1. UID/GID switch + TRAC_SECRET_KEY stripped + chmod 000 scratch cleanup
        var jobKey1 = UuidFactory.DEFAULT.allocate().toString();
        var state1 = exec.createBatch(jobKey1);
        try {
            state1 = exec.addVolume(jobKey1, state1, "scratch", BatchVolumeType.SCRATCH_VOLUME);
            state1 = exec.addVolume(jobKey1, state1, "log", BatchVolumeType.OUTPUT_VOLUME);

            var script = "echo \"USER=$(id -un)\"; echo \"GROUP=$(id -gn)\"; " +
                    "echo \"SECRET=${TRAC_SECRET_KEY:-UNSET}\"; " +
                    "mkdir -p \"$1/locked\" && echo x > \"$1/locked/f\" && chmod 000 \"$1/locked/f\" \"$1/locked\"";

            var cfg = BatchConfig.forCommand(LaunchCmd.custom("/bin/sh"), List.of(
                    LaunchArg.string("-c"), LaunchArg.string(script),
                    LaunchArg.string("job"), LaunchArg.path("scratch", ".")));
            cfg.addLoggingRedirect(
                    LaunchArg.path("log", "stdout.log"),
                    LaunchArg.path("log", "stderr.log"));

            state1 = exec.submitBatch(jobKey1, state1, cfg);
            var status = waitForCompletion(exec, jobKey1, state1, 15);
            Assertions.assertEquals(BatchStatusCode.SUCCEEDED, status.getStatusCode(), status.getStatusMessage());

            var stdout = new String(exec.getOutputFile(jobKey1, state1, "log", "stdout.log"), StandardCharsets.UTF_8);
            Assertions.assertTrue(stdout.contains("USER=trac_runtime\n"), stdout);
            Assertions.assertTrue(stdout.contains("GROUP=trac\n"), stdout);
            Assertions.assertTrue(stdout.contains("SECRET=UNSET\n"), stdout);

            exec.deleteBatch(jobKey1, state1);
            Assertions.assertFalse(Files.exists(Path.of(state1.getBatchDir())));
        }
        finally {
            exec.deleteBatch(jobKey1, state1);
        }

        // 2. Forced kill via sudo kill -s KILL -- -<pgid>
        var jobKey2 = UuidFactory.DEFAULT.allocate().toString();
        var state2 = exec.createBatch(jobKey2);
        var marker = "trac_sudo_kill_marker_" + UUID.randomUUID();
        try {
            state2 = exec.addVolume(jobKey2, state2, "scratch", BatchVolumeType.SCRATCH_VOLUME);
            var script = "touch \"$1/ready\"; exec /bin/sh -c 'sleep 60; true' " + marker;
            var cfg = BatchConfig.forCommand(LaunchCmd.custom("/bin/sh"), List.of(
                    LaunchArg.string("-c"), LaunchArg.string(script),
                    LaunchArg.string("job"), LaunchArg.path("scratch", ".")));

            state2 = exec.submitBatch(jobKey2, state2, cfg);

            var readyFile = Path.of(state2.getBatchDir()).resolve("scratch/ready");
            var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (!Files.exists(readyFile) && System.nanoTime() < deadline) {
                TimeUnit.MILLISECONDS.sleep(25);
            }
            Assertions.assertTrue(Files.exists(readyFile), "LOCAL_SUDO job did not reach ready state");

            exec.deleteBatch(jobKey2, state2);
            Assertions.assertFalse(Files.exists(Path.of(state2.getBatchDir())));
            Assertions.assertFalse(anyLiveProcessContains(marker), "LOCAL_SUDO job process survived deleteBatch()");
        }
        finally {
            exec.deleteBatch(jobKey2, state2);
            exec.stop();
        }
    }
}
