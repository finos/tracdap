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


@Tag("integration")
@Tag("local-isolation")
public class LocalIsolationIntegrationTest {

    private static Properties initBatchProps(Path tempDir) throws IOException {
        Files.setPosixFilePermissions(tempDir, PosixFilePermissions.fromString("rwxr-x---"));
        var batchRoot = Files.createDirectory(tempDir.resolve("jobs"));
        Files.setPosixFilePermissions(batchRoot, PosixFilePermissions.fromString("rwx--x---"));
        var props = new Properties();
        props.setProperty(AbstractLocalBatchExecutor.CONFIG_VENV_PATH, tempDir.toAbsolutePath().normalize().toString());
        props.setProperty(AbstractLocalBatchExecutor.CONFIG_BATCH_DIR, batchRoot.toAbsolutePath().normalize().toString());
        return props;
    }

    private static BatchStatus waitDone(IBatchExecutor<LocalBatchState> exec, String key, LocalBatchState state) throws InterruptedException {
        var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        while (System.nanoTime() < deadline) {
            var status = exec.getBatchStatus(key, state);
            if (status.getStatusCode() != BatchStatusCode.RUNNING) return status;
            TimeUnit.MILLISECONDS.sleep(50);
        }
        Assertions.fail("Batch timed out: " + key);
        return null;
    }

    private static void waitForFile(Path file) throws InterruptedException {
        var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!Files.exists(file) && System.nanoTime() < deadline) TimeUnit.MILLISECONDS.sleep(25);
        Assertions.assertTrue(Files.exists(file), "Timed out waiting for " + file);
    }

    private static boolean anyLiveProcessContains(String marker) {
        return ProcessHandle.allProcesses().filter(ProcessHandle::isAlive)
                .anyMatch(ph -> ph.info().commandLine().map(c -> c.contains(marker)).orElse(false));
    }

    @Test
    void localCgroup_uidSwitchSecretStripAndPrivateProc(@TempDir Path tempDir) throws Exception {
        var exec = new LocalCgroupExecutor(initBatchProps(tempDir));
        exec.start();
        var key = UuidFactory.DEFAULT.allocate().toString();
        var state = exec.addVolume(key, exec.createBatch(key), "log", BatchVolumeType.OUTPUT_VOLUME);
        try {
            var script = "echo \"USER=$(id -un)\"; echo \"GROUP=$(id -gn)\"; echo \"SECRET=${TRAC_SECRET_KEY:-UNSET}\"; " +
                    "echo \"PROCS=$(ls /proc | grep -E '^[0-9]+$' | tr '\\n' ' ')\"";
            var cfg = BatchConfig.forCommand(LaunchCmd.custom("/bin/sh"), List.of(LaunchArg.string("-c"), LaunchArg.string(script)));
            cfg.addLoggingRedirect(LaunchArg.path("log", "stdout.log"), LaunchArg.path("log", "stderr.log"));

            state = exec.submitBatch(key, state, cfg);
            Assertions.assertEquals(BatchStatusCode.SUCCEEDED, waitDone(exec, key, state).getStatusCode());

            var out = new String(exec.getOutputFile(key, state, "log", "stdout.log"), StandardCharsets.UTF_8);
            Assertions.assertTrue(out.contains("USER=trac_runtime\n"), out);
            Assertions.assertTrue(out.contains("GROUP=trac\n"), out);
            Assertions.assertTrue(out.contains("SECRET=UNSET\n"), out);
            Assertions.assertTrue(out.contains("PROCS=1 ") || out.contains(" 1 "), out);
            Assertions.assertFalse(out.contains(" " + ProcessHandle.current().pid() + " "), out);
        }
        finally {
            exec.deleteBatch(key, state);
            exec.stop();
        }
    }

    @Test
    void localCgroup_cgroupKillTerminatesSetsidEscapedChild(@TempDir Path tempDir) throws Exception {
        var exec = new LocalCgroupExecutor(initBatchProps(tempDir));
        exec.start();
        var key = UuidFactory.DEFAULT.allocate().toString();
        var state = exec.addVolume(key, exec.createBatch(key), "scratch", BatchVolumeType.SCRATCH_VOLUME);
        var marker = "trac_escaped_" + UUID.randomUUID();
        var jobCgroup = exec.getJobsCgroup().resolve(Path.of(state.getBatchDir()).getFileName());
        try {
            // Trailing `; true` prevents dash tail-call exec from dropping the marker argv
            var script = "setsid /bin/sh -c 'touch \"$1/ready\"; sleep 60; true' " + marker + " \"$1\" >/dev/null 2>&1 </dev/null & sleep 60";
            var cfg = BatchConfig.forCommand(LaunchCmd.custom("/bin/sh"),
                    List.of(LaunchArg.string("-c"), LaunchArg.string(script), LaunchArg.string("job"), LaunchArg.path("scratch", ".")));

            state = exec.submitBatch(key, state, cfg);
            waitForFile(Path.of(state.getBatchDir()).resolve("scratch/ready"));

            exec.deleteBatch(key, state);
            Assertions.assertFalse(Files.exists(Path.of(state.getBatchDir())));
            Assertions.assertFalse(Files.exists(jobCgroup));
            Assertions.assertFalse(anyLiveProcessContains(marker));
        }
        finally {
            exec.deleteBatch(key, state);
            exec.stop();
        }
    }

    @Test
    void localCgroup_pidsMaxEnforcedWithSmallCap(@TempDir Path tempDir) throws Exception {
        var props = initBatchProps(tempDir);
        props.setProperty(LocalCgroupExecutor.CONFIG_MAX_JOB_TASKS, "16");
        var exec = new LocalCgroupExecutor(props);
        exec.start();
        var key = UuidFactory.DEFAULT.allocate().toString();
        var state = exec.addVolume(key, exec.createBatch(key), "log", BatchVolumeType.OUTPUT_VOLUME);
        try {
            var py = "import subprocess, sys\nprocs=[]; blocked=False\n" +
                    "try:\n  for _ in range(24): procs.append(subprocess.Popen(['/bin/sleep','10']))\n" +
                    "except OSError: blocked=True\n" +
                    "finally:\n  for p in procs: p.kill(); p.wait()\n" +
                    "print('FORK_BLOCKED' if blocked else f'ALL_{len(procs)}')\nsys.exit(0 if blocked else 1)\n";
            var cfg = BatchConfig.forCommand(LaunchCmd.custom("/usr/bin/python3"), List.of(LaunchArg.string("-c"), LaunchArg.string(py)));
            cfg.addLoggingRedirect(LaunchArg.path("log", "stdout.log"), LaunchArg.path("log", "stderr.log"));

            state = exec.submitBatch(key, state, cfg);
            var status = waitDone(exec, key, state);
            var out = new String(exec.getOutputFile(key, state, "log", "stdout.log"), StandardCharsets.UTF_8);
            Assertions.assertEquals(BatchStatusCode.SUCCEEDED, status.getStatusCode(), out);
            Assertions.assertTrue(out.contains("FORK_BLOCKED"), out);
        }
        finally {
            exec.deleteBatch(key, state);
            exec.stop();
        }
    }

    @Test
    void localCgroup_chmod000AndStickyScratchCleanup(@TempDir Path tempDir) throws Exception {
        var exec = new LocalCgroupExecutor(initBatchProps(tempDir));
        exec.start();
        var key = UuidFactory.DEFAULT.allocate().toString();
        var state = exec.addVolume(key, exec.createBatch(key), "scratch", BatchVolumeType.SCRATCH_VOLUME);
        try {
            var script = "mkdir -p \"$1/locked\" \"$1/sticky\" && echo x > \"$1/locked/f\" && chmod 000 \"$1/locked/f\" \"$1/locked\" && echo y > \"$1/sticky/f\" && chmod 1770 \"$1/sticky\"";
            var cfg = BatchConfig.forCommand(LaunchCmd.custom("/bin/sh"),
                    List.of(LaunchArg.string("-c"), LaunchArg.string(script), LaunchArg.string("job"), LaunchArg.path("scratch", ".")));
            state = exec.submitBatch(key, state, cfg);
            Assertions.assertEquals(BatchStatusCode.SUCCEEDED, waitDone(exec, key, state).getStatusCode());

            exec.deleteBatch(key, state);
            Assertions.assertFalse(Files.exists(Path.of(state.getBatchDir())));
        }
        finally {
            exec.deleteBatch(key, state);
            exec.stop();
        }
    }

    @Test
    void localSudo_uidSwitchSecretStripKillAndChmod000Cleanup(@TempDir Path tempDir) throws Exception {
        var exec = new LocalSudoExecutor(initBatchProps(tempDir));
        exec.start();

        var k1 = UuidFactory.DEFAULT.allocate().toString();
        var s1 = exec.addVolume(k1, exec.addVolume(k1, exec.createBatch(k1), "scratch", BatchVolumeType.SCRATCH_VOLUME), "log", BatchVolumeType.OUTPUT_VOLUME);
        try {
            var script = "echo \"USER=$(id -un)\"; echo \"GROUP=$(id -gn)\"; echo \"SECRET=${TRAC_SECRET_KEY:-UNSET}\"; " +
                    "mkdir -p \"$1/locked\" && echo x > \"$1/locked/f\" && chmod 000 \"$1/locked/f\" \"$1/locked\"";
            var cfg = BatchConfig.forCommand(LaunchCmd.custom("/bin/sh"),
                    List.of(LaunchArg.string("-c"), LaunchArg.string(script), LaunchArg.string("job"), LaunchArg.path("scratch", ".")));
            cfg.addLoggingRedirect(LaunchArg.path("log", "stdout.log"), LaunchArg.path("log", "stderr.log"));

            s1 = exec.submitBatch(k1, s1, cfg);
            Assertions.assertEquals(BatchStatusCode.SUCCEEDED, waitDone(exec, k1, s1).getStatusCode());
            var out = new String(exec.getOutputFile(k1, s1, "log", "stdout.log"), StandardCharsets.UTF_8);
            Assertions.assertTrue(out.contains("USER=trac_runtime\n") && out.contains("GROUP=trac\n") && out.contains("SECRET=UNSET\n"), out);

            exec.deleteBatch(k1, s1);
            Assertions.assertFalse(Files.exists(Path.of(s1.getBatchDir())));
        }
        finally {
            exec.deleteBatch(k1, s1);
        }

        var k2 = UuidFactory.DEFAULT.allocate().toString();
        var s2 = exec.addVolume(k2, exec.createBatch(k2), "scratch", BatchVolumeType.SCRATCH_VOLUME);
        var marker = "trac_sudo_kill_" + UUID.randomUUID();
        try {
            var cfg = BatchConfig.forCommand(LaunchCmd.custom("/bin/sh"),
                    List.of(LaunchArg.string("-c"), LaunchArg.string("touch \"$1/ready\"; exec /bin/sh -c 'sleep 60; true' " + marker),
                            LaunchArg.string("job"), LaunchArg.path("scratch", ".")));
            s2 = exec.submitBatch(k2, s2, cfg);
            waitForFile(Path.of(s2.getBatchDir()).resolve("scratch/ready"));

            exec.deleteBatch(k2, s2);
            Assertions.assertFalse(Files.exists(Path.of(s2.getBatchDir())));
            Assertions.assertFalse(anyLiveProcessContains(marker));
        }
        finally {
            exec.deleteBatch(k2, s2);
            exec.stop();
        }
    }
}
