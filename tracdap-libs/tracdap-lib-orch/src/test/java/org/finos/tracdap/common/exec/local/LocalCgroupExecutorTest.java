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

import org.finos.tracdap.common.exception.EExecutorTemporaryFailure;
import org.finos.tracdap.common.exception.EStartup;
import org.finos.tracdap.common.exec.*;
import org.finos.tracdap.common.metadata.UuidFactory;
import org.finos.tracdap.common.orch.CoreOrchestratorPlugin;
import org.finos.tracdap.config.PluginConfig;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.Logger;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.*;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;


public class LocalCgroupExecutorTest {

    private static final boolean IS_WINDOWS =
            System.getProperty("os.name", "").toLowerCase(Locale.ROOT).contains("windows");

    private static void assumePosix() {
        Assumptions.assumeFalse(IS_WINDOWS, "LocalCgroupExecutor tests require POSIX");
        Assumptions.assumeTrue(
                FileSystems.getDefault().supportedFileAttributeViews().contains("posix"),
                "Filesystem does not support POSIX permissions");
    }

    private static Path createExecutableScript(Path dir, String name, String body) throws IOException {
        var script = dir.resolve(name);
        Files.writeString(script, "#!/bin/sh\n" + body + "\n", StandardCharsets.UTF_8);
        Files.setPosixFilePermissions(script, PosixFilePermissions.fromString("rwxr-xr-x"));
        return script;
    }

    private static class FakeCgroupEnv {
        final Path batchRoot;
        final Path binDir;
        final Path cgroupFsRoot;
        final Path serviceCgroup;
        final Path procSelfCgroup;
        final Path sudoStub;
        final Path unshareStub;
        final Path setprivStub;
        final Path chmodStub;
        final Path trueStub;
        final Path argsLog;

        FakeCgroupEnv(Path tempDir, String controllers, String servicePidsMax, boolean probeSucceeds) throws IOException {
            this.batchRoot = Files.createDirectory(tempDir.resolve("batches"));
            Files.setPosixFilePermissions(batchRoot, PosixFilePermissions.fromString("rwx--x---"));

            this.binDir = Files.createDirectory(tempDir.resolve("bin"));
            this.argsLog = tempDir.resolve("sudo_args.log");

            this.unshareStub = createExecutableScript(binDir, "unshare", "exit 0");
            this.setprivStub = createExecutableScript(binDir, "setpriv", "exit 0");
            this.chmodStub = createExecutableScript(binDir, "chmod", "exit 0");
            this.trueStub = createExecutableScript(binDir, "true", "exit 0");

            // Stub sudo: for startup probe (last arg is trueStub) exit 0 or 1;
            // for job runs, log argv and exec the final command after the last `--`
            var probeExit = probeSucceeds ? "0" : "1";
            this.sudoStub = createExecutableScript(binDir, "sudo",
                    "printf '%s\\n' \"$*\" >> \"" + argsLog + "\"\n" +
                    "for arg in \"$@\"; do last=\"$arg\"; done\n" +
                    "if [ \"$last\" = \"" + trueStub + "\" ]; then exit " + probeExit + "; fi\n" +
                    "while [ \"$#\" -gt 0 ]; do\n" +
                    "  if [ \"$1\" = \"--no-new-privs\" ] && [ \"$2\" = \"--\" ]; then\n" +
                    "    shift 2\n" +
                    "    exec \"$@\"\n" +
                    "  fi\n" +
                    "  shift\n" +
                    "done\n" +
                    "exit 0");

            this.cgroupFsRoot = Files.createDirectory(tempDir.resolve("cgroup"));
            this.serviceCgroup = Files.createDirectories(cgroupFsRoot.resolve("system.slice/tracdap-svc-orch.service"));
            Files.createDirectory(serviceCgroup.resolve("orch"));

            if (controllers != null) {
                Files.writeString(serviceCgroup.resolve("cgroup.controllers"), controllers + "\n");
            }
            Files.writeString(serviceCgroup.resolve("cgroup.subtree_control"), "");
            if (servicePidsMax != null) {
                Files.writeString(serviceCgroup.resolve("pids.max"), servicePidsMax + "\n");
            }

            this.procSelfCgroup = tempDir.resolve("proc_self_cgroup");
            Files.writeString(procSelfCgroup, "0::/system.slice/tracdap-svc-orch.service/orch\n");
        }
    }

    private static class TestableLocalCgroupExecutor extends LocalCgroupExecutor {

        private final boolean createCgroupKillFile;
        private final AtomicBoolean simulateBusy;
        private final AtomicLong clockMs;
        private final AtomicBoolean failCreateJobCgroup;

        TestableLocalCgroupExecutor(
                Properties props,
                FakeCgroupEnv env,
                boolean createCgroupKillFile,
                AtomicBoolean simulateBusy,
                AtomicLong clockMs,
                AtomicBoolean failCreateJobCgroup,
                long busyBudgetMs,
                long busySleepMs,
                long drainIntervalMs,
                long alertAfterMs,
                long dropAfterMs,
                Logger logger) {

            super(
                    props,
                    env.procSelfCgroup,
                    env.cgroupFsRoot,
                    Path.of("/bin/sh"),
                    env.sudoStub,
                    env.unshareStub,
                    env.setprivStub,
                    env.chmodStub,
                    env.trueStub,
                    busyBudgetMs,
                    busySleepMs,
                    drainIntervalMs,
                    alertAfterMs,
                    dropAfterMs,
                    logger);

            this.createCgroupKillFile = createCgroupKillFile;
            this.simulateBusy = simulateBusy;
            this.clockMs = clockMs;
            this.failCreateJobCgroup = failCreateJobCgroup;
        }

        @Override
        protected Path createJobCgroupDir(Path parent, String name) throws IOException {
            if (failCreateJobCgroup.get() && name.startsWith("tracdap_")) {
                throw new IOException("Simulated ENOSPC creating cgroup");
            }
            var dir = super.createJobCgroupDir(parent, name);
            // Simulate kernel-populated cgroup v2 control files
            Files.writeString(dir.resolve("cgroup.procs"), "");
            Files.writeString(dir.resolve("cgroup.subtree_control"), "");
            Files.writeString(dir.resolve("pids.max"), "max");
            if (createCgroupKillFile) {
                Files.writeString(dir.resolve("cgroup.kill"), "0");
            }
            return dir;
        }

        @Override
        protected void deleteCgroupDir(Path cgroupDir) throws IOException {
            if (!Files.exists(cgroupDir)) {
                return;
            }
            if (simulateBusy.get() && cgroupDir.getFileName().toString().startsWith("tracdap_")) {
                // Match real Linux cgroup v2 kernfs rmdir(2) EBUSY translation in OpenJDK
                throw new FileSystemException(cgroupDir.toString(), null, "Device or resource busy");
            }
            // Remove simulated pseudo-files so regular-FS rmdir succeeds
            try (var files = Files.list(cgroupDir)) {
                var list = new ArrayList<Path>();
                files.forEach(list::add);
                for (var f : list) {
                    Files.deleteIfExists(f);
                }
            }
            Files.deleteIfExists(cgroupDir);
        }

        @Override
        protected long currentTimeMillis() {
            return clockMs != null ? clockMs.get() : super.currentTimeMillis();
        }
    }

    private static Logger capturingLogger(List<String> warnings, List<String> errors) {
        return (Logger) Proxy.newProxyInstance(
                Logger.class.getClassLoader(),
                new Class<?>[]{Logger.class},
                (proxy, method, args) -> {
                    if (args != null && args.length > 0 && args[0] instanceof String) {
                        var msg = (String) args[0];
                        if ("warn".equals(method.getName()) && warnings != null) {
                            warnings.add(msg);
                        }
                        else if ("error".equals(method.getName()) && errors != null) {
                            errors.add(msg);
                        }
                    }
                    if (method.getReturnType() == boolean.class) {
                        return false;
                    }
                    return null;
                });
    }

    @Test
    void pluginCreatesLocalCgroupExecutor(@TempDir Path tempDir) throws Exception {
        var batchRoot = Files.createDirectory(tempDir.resolve("batches"));
        var plugin = new CoreOrchestratorPlugin();

        var pluginConfig = PluginConfig.newBuilder()
                .setProtocol("LOCAL_CGROUP")
                .putProperties(AbstractLocalBatchExecutor.CONFIG_VENV_PATH, tempDir.normalize().toString())
                .putProperties(AbstractLocalBatchExecutor.CONFIG_BATCH_DIR, batchRoot.normalize().toString())
                .build();

        var executor = plugin.createService(IBatchExecutor.class, pluginConfig, null);
        Assertions.assertInstanceOf(LocalCgroupExecutor.class, executor);
    }

    @Test
    void missingBatchDirOrInvalidMaxJobTasks_failsClosed(@TempDir Path tempDir) throws Exception {
        var noBatchDir = new Properties();
        noBatchDir.setProperty(AbstractLocalBatchExecutor.CONFIG_VENV_PATH, tempDir.normalize().toString());
        Assertions.assertThrows(EStartup.class, () -> new LocalCgroupExecutor(noBatchDir));

        var batchRoot = Files.createDirectory(tempDir.resolve("batches"));
        for (var bad : List.of("-1", "abc")) {
            var props = new Properties();
            props.setProperty(AbstractLocalBatchExecutor.CONFIG_VENV_PATH, tempDir.normalize().toString());
            props.setProperty(AbstractLocalBatchExecutor.CONFIG_BATCH_DIR, batchRoot.normalize().toString());
            props.setProperty(LocalCgroupExecutor.CONFIG_MAX_JOB_TASKS, bad);
            Assertions.assertThrows(EStartup.class, () -> new LocalCgroupExecutor(props), bad);
        }
    }

    @Test
    void start_failsClosedOnWorldPermsProbeFailureMissingOrchOrMissingPidsOrCgroupKill(@TempDir Path tempDir) throws Exception {
        assumePosix();

        // 1. World-accessible batchDir fails closed
        {
            var dir = Files.createDirectory(tempDir.resolve("case_world"));
            var env = new FakeCgroupEnv(dir, "pids memory", "262144", true);
            Files.setPosixFilePermissions(env.batchRoot, PosixFilePermissions.fromString("rwxr-xr-x"));

            var props = new Properties();
            props.setProperty(AbstractLocalBatchExecutor.CONFIG_VENV_PATH, dir.toString());
            props.setProperty(AbstractLocalBatchExecutor.CONFIG_BATCH_DIR, env.batchRoot.toString());

            var exec = new TestableLocalCgroupExecutor(
                    props, env, true, new AtomicBoolean(false), null, new AtomicBoolean(false),
                    200, 20, 50, 200, 500, null);
            Assertions.assertThrows(EStartup.class, exec::start);
        }

        // 2. Failing sudo+unshare+setpriv probe fails closed
        {
            var dir = Files.createDirectory(tempDir.resolve("case_probe_fail"));
            var env = new FakeCgroupEnv(dir, "pids", "262144", false);

            var props = new Properties();
            props.setProperty(AbstractLocalBatchExecutor.CONFIG_VENV_PATH, dir.toString());
            props.setProperty(AbstractLocalBatchExecutor.CONFIG_BATCH_DIR, env.batchRoot.toString());

            var exec = new TestableLocalCgroupExecutor(
                    props, env, true, new AtomicBoolean(false), null, new AtomicBoolean(false),
                    200, 20, 50, 200, 500, null);
            Assertions.assertThrows(EStartup.class, exec::start);
        }

        // 3. /proc/self/cgroup not ending in /orch fails closed
        {
            var dir = Files.createDirectory(tempDir.resolve("case_no_orch"));
            var env = new FakeCgroupEnv(dir, "pids", "262144", true);
            Files.writeString(env.procSelfCgroup, "0::/system.slice/tracdap-svc-orch.service\n");

            var props = new Properties();
            props.setProperty(AbstractLocalBatchExecutor.CONFIG_VENV_PATH, dir.toString());
            props.setProperty(AbstractLocalBatchExecutor.CONFIG_BATCH_DIR, env.batchRoot.toString());

            var exec = new TestableLocalCgroupExecutor(
                    props, env, true, new AtomicBoolean(false), null, new AtomicBoolean(false),
                    200, 20, 50, 200, 500, null);
            Assertions.assertThrows(EStartup.class, exec::start);
        }

        // 4. Missing pids controller fails closed when maxJobTasks > 0
        {
            var dir = Files.createDirectory(tempDir.resolve("case_no_pids"));
            var env = new FakeCgroupEnv(dir, "cpu memory", "262144", true);

            var props = new Properties();
            props.setProperty(AbstractLocalBatchExecutor.CONFIG_VENV_PATH, dir.toString());
            props.setProperty(AbstractLocalBatchExecutor.CONFIG_BATCH_DIR, env.batchRoot.toString());

            var exec = new TestableLocalCgroupExecutor(
                    props, env, true, new AtomicBoolean(false), null, new AtomicBoolean(false),
                    200, 20, 50, 200, 500, null);
            Assertions.assertThrows(EStartup.class, exec::start);
        }

        // 5. Missing cgroup.kill fails closed
        {
            var dir = Files.createDirectory(tempDir.resolve("case_no_kill"));
            var env = new FakeCgroupEnv(dir, "pids", "262144", true);

            var props = new Properties();
            props.setProperty(AbstractLocalBatchExecutor.CONFIG_VENV_PATH, dir.toString());
            props.setProperty(AbstractLocalBatchExecutor.CONFIG_BATCH_DIR, env.batchRoot.toString());

            var exec = new TestableLocalCgroupExecutor(
                    props, env, false, new AtomicBoolean(false), null, new AtomicBoolean(false),
                    200, 20, 50, 200, 500, null);
            Assertions.assertThrows(EStartup.class, exec::start);
        }
    }

    @Test
    void start_configuresPidsHeadroomAndSweepsStaleCgroups(@TempDir Path tempDir) throws Exception {
        assumePosix();

        // Case A: serviceMax = 262144 -> jobs/pids.max = 262144 - 4096 = 258048
        var dirA = Files.createDirectory(tempDir.resolve("case_a"));
        var envA = new FakeCgroupEnv(dirA, "cpu pids memory", "262144", true);
        var staleDir = Files.createDirectories(envA.serviceCgroup.resolve("jobs/tracdap_old_job_1234"));
        Files.writeString(staleDir.resolve("cgroup.kill"), "0");
        Files.writeString(envA.serviceCgroup.resolve("jobs/cgroup.subtree_control"), "");
        Files.writeString(envA.serviceCgroup.resolve("jobs/pids.max"), "max");

        var propsA = new Properties();
        propsA.setProperty(AbstractLocalBatchExecutor.CONFIG_VENV_PATH, dirA.toString());
        propsA.setProperty(AbstractLocalBatchExecutor.CONFIG_BATCH_DIR, envA.batchRoot.toString());

        var execA = new TestableLocalCgroupExecutor(
                propsA, envA, true, new AtomicBoolean(false), null, new AtomicBoolean(false),
                200, 20, 50, 200, 500, null);
        execA.start();

        Assertions.assertEquals("+pids", Files.readString(envA.serviceCgroup.resolve("cgroup.subtree_control")).trim());
        Assertions.assertEquals("+pids", Files.readString(envA.serviceCgroup.resolve("jobs/cgroup.subtree_control")).trim());
        Assertions.assertEquals("258048", Files.readString(envA.serviceCgroup.resolve("jobs/pids.max")).trim());
        Assertions.assertFalse(Files.exists(staleDir), "Stale tracdap_* cgroup should be swept on start()");

        // Case B: serviceMax = 1000 -> jobs/pids.max = 1000 - 250 = 750
        var dirB = Files.createDirectory(tempDir.resolve("case_b"));
        var envB = new FakeCgroupEnv(dirB, "pids", "1000", true);
        var propsB = new Properties();
        propsB.setProperty(AbstractLocalBatchExecutor.CONFIG_VENV_PATH, dirB.toString());
        propsB.setProperty(AbstractLocalBatchExecutor.CONFIG_BATCH_DIR, envB.batchRoot.toString());

        var execB = new TestableLocalCgroupExecutor(
                propsB, envB, true, new AtomicBoolean(false), null, new AtomicBoolean(false),
                200, 20, 50, 200, 500, null);
        execB.start();

        Assertions.assertEquals("750", Files.readString(envB.serviceCgroup.resolve("jobs/pids.max")).trim());
    }

    @Test
    void submitDeleteAndStop_executesInlineCgroupEntryAndCleansUp(@TempDir Path tempDir) throws Exception {
        assumePosix();

        var env = new FakeCgroupEnv(tempDir, "pids", "max", true);
        var warnings = new CopyOnWriteArrayList<String>();
        var failCreate = new AtomicBoolean(false);

        var props = new Properties();
        props.setProperty(AbstractLocalBatchExecutor.CONFIG_VENV_PATH, tempDir.toString());
        props.setProperty(AbstractLocalBatchExecutor.CONFIG_BATCH_DIR, env.batchRoot.toString());
        props.setProperty(LocalCgroupExecutor.CONFIG_MAX_JOB_TASKS, "128");

        var exec = new TestableLocalCgroupExecutor(
                props, env, true, new AtomicBoolean(false), null, failCreate,
                200, 20, 50, 200, 500, capturingLogger(warnings, null));
        exec.start();

        // Submit a real command via inline /bin/sh -> stub sudo -> /bin/sh -c "exit 0"
        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var state = exec.createBatch(jobKey);
        var cfg = BatchConfig.forCommand(LaunchCmd.custom("/bin/sh"), List.of(
                LaunchArg.string("-c"), LaunchArg.string("exit 0")));
        cfg.addEnvironmentVariable("UNFORWARDED_CUSTOM_VAR", "val");

        state = exec.submitBatch(jobKey, state, cfg);

        var cgroupDir = exec.getJobsCgroup().resolve(Path.of(state.getBatchDir()).getFileName());
        Assertions.assertEquals("128", Files.readString(cgroupDir.resolve("pids.max")).trim());

        // Wait for process to finish and verify inline /bin/sh wrote its PID into cgroup.procs
        var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (exec.getBatchStatus(jobKey, state).getStatusCode() == BatchStatusCode.RUNNING && System.nanoTime() < deadline) {
            TimeUnit.MILLISECONDS.sleep(20);
        }
        Assertions.assertEquals(BatchStatusCode.SUCCEEDED, exec.getBatchStatus(jobKey, state).getStatusCode());

        var writtenPid = Files.readString(cgroupDir.resolve("cgroup.procs")).trim();
        Assertions.assertFalse(writtenPid.isEmpty(), "Inline sh must write its PID to cgroup.procs");
        Assertions.assertEquals(Long.toString(state.getPid()), writtenPid);

        // Verify exact sudo/unshare/setpriv flags logged by stub
        var loggedArgs = Files.readString(env.argsLog);
        Assertions.assertTrue(loggedArgs.contains("-n -u trac_runtime -g trac --"), loggedArgs);
        Assertions.assertTrue(loggedArgs.contains("--map-current-user --pid --fork --mount-proc --ipc --kill-child --"), loggedArgs);
        Assertions.assertTrue(loggedArgs.contains("--no-new-privs --"), loggedArgs);

        // Verify WARN emitted for unforwarded per-job env var
        Assertions.assertTrue(
                warnings.stream().anyMatch(w -> w.contains("env_keep") || w.contains("env_reset")),
                "Expected warning for unforwarded per-job env var, got: " + warnings);

        exec.deleteBatch(jobKey, state);
        Assertions.assertFalse(Files.exists(cgroupDir), "Job cgroup should be removed on deleteBatch()");

        // Verify IOException during cgroup creation wraps into EExecutorTemporaryFailure
        var failKey = UuidFactory.DEFAULT.allocate().toString();
        var failState = exec.createBatch(failKey);
        failCreate.set(true);
        try {
            var finalFailState = failState;
            Assertions.assertThrows(
                    EExecutorTemporaryFailure.class,
                    () -> exec.submitBatch(failKey, finalFailState, cfg));
        }
        finally {
            failCreate.set(false);
            exec.deleteBatch(failKey, failState);
        }

        // Verify stop() kills running job and removes its cgroup
        var sleepKey = UuidFactory.DEFAULT.allocate().toString();
        var sleepState = exec.createBatch(sleepKey);
        var sleepCfg = BatchConfig.forCommand(LaunchCmd.custom("/bin/sh"), List.of(
                LaunchArg.string("-c"), LaunchArg.string("sleep 30")));
        sleepState = exec.submitBatch(sleepKey, sleepState, sleepCfg);
        var sleepCgroup = exec.getJobsCgroup().resolve(Path.of(sleepState.getBatchDir()).getFileName());

        exec.stop();
        Assertions.assertFalse(Files.exists(sleepCgroup), "Live job cgroup should be removed during stop()");
        exec.deleteBatch(sleepKey, sleepState);
    }

    @Test
    void busyCgroupCleanup_defersAlertsAndDropsOrClears(@TempDir Path tempDir) throws Exception {
        assumePosix();

        var env = new FakeCgroupEnv(tempDir, "pids", "max", true);
        var simulateBusy = new AtomicBoolean(true);
        var clockMs = new AtomicLong(1_000L);
        var warnings = new CopyOnWriteArrayList<String>();
        var errors = new CopyOnWriteArrayList<String>();

        var props = new Properties();
        props.setProperty(AbstractLocalBatchExecutor.CONFIG_VENV_PATH, tempDir.toString());
        props.setProperty(AbstractLocalBatchExecutor.CONFIG_BATCH_DIR, env.batchRoot.toString());

        // Large drain interval so we drive drainPendingCgroupsOnce() deterministically with fake clock
        var exec = new TestableLocalCgroupExecutor(
                props, env, true, simulateBusy, clockMs, new AtomicBoolean(false),
                50, 10, 60_000, 300_000L, 86_400_000L,
                capturingLogger(warnings, errors));
        exec.start();

        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var state = exec.createBatch(jobKey);
        var cfg = BatchConfig.forCommand(LaunchCmd.custom("/bin/sh"), List.of(
                LaunchArg.string("-c"), LaunchArg.string("exit 0")));
        state = exec.submitBatch(jobKey, state, cfg);
        var cgroupDir = exec.getJobsCgroup().resolve(Path.of(state.getBatchDir()).getFileName());

        exec.deleteBatch(jobKey, state);

        // Busy after retry budget -> queued in pendingCgroupCleanup
        Assertions.assertEquals(1, exec.pendingCgroupCleanupSize());
        Assertions.assertTrue(Files.exists(cgroupDir));
        Assertions.assertTrue(errors.isEmpty(), "Should not alert before 5 min threshold");

        // Advance clock past 5 min -> logs exactly one ERROR alert
        clockMs.set(1_000L + 300_000L);
        exec.drainPendingCgroupsOnce();
        Assertions.assertEquals(1, exec.pendingCgroupCleanupSize());
        Assertions.assertEquals(1, errors.size(), "Expected one-time alert after 5 min");

        // Second drain still under 24h -> no duplicate alert
        clockMs.set(1_000L + 600_000L);
        exec.drainPendingCgroupsOnce();
        Assertions.assertEquals(1, errors.size(), "Should not spam duplicate 5-min alerts");

        // Advance clock past 24h -> drops entry and logs final ERROR
        clockMs.set(1_000L + 86_400_000L);
        exec.drainPendingCgroupsOnce();
        Assertions.assertEquals(0, exec.pendingCgroupCleanupSize());
        Assertions.assertEquals(2, errors.size(), "Expected drop ERROR after 24h");

        // Now verify clearing when EBUSY lifts on a fresh job
        var jobKey2 = UuidFactory.DEFAULT.allocate().toString();
        var state2 = exec.createBatch(jobKey2);
        state2 = exec.submitBatch(jobKey2, state2, cfg);
        var cgroupDir2 = exec.getJobsCgroup().resolve(Path.of(state2.getBatchDir()).getFileName());
        exec.deleteBatch(jobKey2, state2);
        Assertions.assertEquals(1, exec.pendingCgroupCleanupSize());

        simulateBusy.set(false);
        exec.drainPendingCgroupsOnce();
        Assertions.assertEquals(0, exec.pendingCgroupCleanupSize());
        Assertions.assertFalse(Files.exists(cgroupDir2));

        exec.stop();
    }
}
