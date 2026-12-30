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

    static final boolean IS_WINDOWS = System.getProperty("os.name", "").toLowerCase(Locale.ROOT).contains("windows");

    static void assumePosix() {
        Assumptions.assumeFalse(IS_WINDOWS, "Requires POSIX");
        Assumptions.assumeTrue(FileSystems.getDefault().supportedFileAttributeViews().contains("posix"));
    }

    static Path createScript(Path dir, String name, String body) throws IOException {
        var script = dir.resolve(name);
        Files.writeString(script, "#!/bin/sh\n" + body + "\n", StandardCharsets.UTF_8);
        Files.setPosixFilePermissions(script, PosixFilePermissions.fromString("rwxr-xr-x"));
        return script;
    }

    static Logger capturingLogger(List<String> warnings, List<String> errors) {
        return (Logger) Proxy.newProxyInstance(Logger.class.getClassLoader(), new Class<?>[]{Logger.class},
                (proxy, method, args) -> {
                    if (args != null && args.length > 0 && args[0] instanceof String) {
                        if ("warn".equals(method.getName()) && warnings != null) warnings.add((String) args[0]);
                        else if ("error".equals(method.getName()) && errors != null) errors.add((String) args[0]);
                    }
                    return method.getReturnType() == boolean.class ? false : null;
                });
    }

    private static class FakeCgroupEnv {
        final Path batchRoot, cgroupFsRoot, serviceCgroup, procSelfCgroup, sudoStub, unshareStub, setprivStub, chmodStub, trueStub, argsLog;

        FakeCgroupEnv(Path root, String controllers, String servicePidsMax, boolean probeOk) throws IOException {
            batchRoot = Files.createDirectory(root.resolve("batches"));
            Files.setPosixFilePermissions(batchRoot, PosixFilePermissions.fromString("rwx--x---"));
            var bin = Files.createDirectory(root.resolve("bin"));
            argsLog = root.resolve("sudo_args.log");
            unshareStub = createScript(bin, "unshare", "exit 0");
            setprivStub = createScript(bin, "setpriv", "exit 0");
            chmodStub = createScript(bin, "chmod", "exit 0");
            trueStub = createScript(bin, "true", "exit 0");
            sudoStub = createScript(bin, "sudo",
                    "printf '%s\\n' \"$*\" >> \"" + argsLog + "\"\n" +
                    "for a in \"$@\"; do last=\"$a\"; done\n" +
                    "if [ \"$last\" = \"" + trueStub + "\" ]; then exit " + (probeOk ? "0" : "1") + "; fi\n" +
                    "while [ \"$#\" -gt 0 ]; do\n" +
                    "  if [ \"$1\" = \"--no-new-privs\" ] && [ \"$2\" = \"--\" ]; then shift 2; exec \"$@\"; fi\n" +
                    "  shift\n" +
                    "done");

            cgroupFsRoot = Files.createDirectory(root.resolve("cgroup"));
            serviceCgroup = Files.createDirectories(cgroupFsRoot.resolve("system.slice/tracdap-svc-orch.service"));
            Files.createDirectory(serviceCgroup.resolve("orch"));
            Files.writeString(serviceCgroup.resolve("cgroup.controllers"), controllers + "\n");
            Files.writeString(serviceCgroup.resolve("cgroup.subtree_control"), "");
            if (servicePidsMax != null) Files.writeString(serviceCgroup.resolve("pids.max"), servicePidsMax + "\n");
            procSelfCgroup = root.resolve("proc_self_cgroup");
            Files.writeString(procSelfCgroup, "0::/system.slice/tracdap-svc-orch.service/orch\n");
        }
    }

    private static class FakeCgroupExecutor extends LocalCgroupExecutor {
        boolean createKillFile = true;
        final AtomicBoolean simulateBusy = new AtomicBoolean(false);
        final AtomicBoolean failCreateJobCgroup = new AtomicBoolean(false);
        AtomicLong clockMs;

        FakeCgroupExecutor(Properties props, FakeCgroupEnv env, Logger logger) {
            super(props, logger);
            this.procSelfCgroup = env.procSelfCgroup;
            this.cgroupFsRoot = env.cgroupFsRoot;
            this.sudoBinary = env.sudoStub;
            this.unshareBinary = env.unshareStub;
            this.setprivBinary = env.setprivStub;
            this.chmodBinary = env.chmodStub;
            this.trueBinary = env.trueStub;
            this.busyRetryBudgetMs = 50;
            this.busyRetrySleepMs = 10;
            this.pendingDrainIntervalMs = 60_000;
        }

        @Override
        protected Path createJobCgroupDir(Path parent, String name) throws IOException {
            if (failCreateJobCgroup.get() && name.startsWith("tracdap_")) throw new IOException("Simulated ENOSPC");
            var dir = super.createJobCgroupDir(parent, name);
            Files.writeString(dir.resolve("cgroup.procs"), "");
            Files.writeString(dir.resolve("cgroup.subtree_control"), "");
            Files.writeString(dir.resolve("pids.max"), "max");
            if (createKillFile) Files.writeString(dir.resolve("cgroup.kill"), "0");
            return dir;
        }

        @Override
        protected void deleteCgroupDir(Path cgroupDir) throws IOException {
            if (!Files.exists(cgroupDir)) return;
            if (simulateBusy.get() && cgroupDir.getFileName().toString().startsWith("tracdap_")) {
                throw new FileSystemException(cgroupDir.toString(), null, "Device or resource busy");
            }
            try (var files = Files.list(cgroupDir)) {
                for (var f : files.toArray(Path[]::new)) Files.deleteIfExists(f);
            }
            Files.deleteIfExists(cgroupDir);
        }

        @Override
        protected long currentTimeMillis() { return clockMs != null ? clockMs.get() : super.currentTimeMillis(); }
    }

    private static Properties props(Path venv, Path batchDir) {
        var p = new Properties();
        p.setProperty(AbstractLocalBatchExecutor.CONFIG_VENV_PATH, venv.toString());
        p.setProperty(AbstractLocalBatchExecutor.CONFIG_BATCH_DIR, batchDir.toString());
        return p;
    }

    @Test
    void pluginAndConfigValidation(@TempDir Path tempDir) throws Exception {
        var batchRoot = Files.createDirectory(tempDir.resolve("batches"));
        var plugin = new CoreOrchestratorPlugin();
        var cfg = PluginConfig.newBuilder().setProtocol("LOCAL_CGROUP")
                .putProperties(AbstractLocalBatchExecutor.CONFIG_VENV_PATH, tempDir.toString())
                .putProperties(AbstractLocalBatchExecutor.CONFIG_BATCH_DIR, batchRoot.toString()).build();
        Assertions.assertInstanceOf(LocalCgroupExecutor.class, plugin.createService(IBatchExecutor.class, cfg, null));

        var noBatch = new Properties();
        noBatch.setProperty(AbstractLocalBatchExecutor.CONFIG_VENV_PATH, tempDir.toString());
        Assertions.assertThrows(EStartup.class, () -> new LocalCgroupExecutor(noBatch));

        for (var bad : List.of("-1", "abc")) {
            var p = props(tempDir, batchRoot);
            p.setProperty(LocalCgroupExecutor.CONFIG_MAX_JOB_TASKS, bad);
            Assertions.assertThrows(EStartup.class, () -> new LocalCgroupExecutor(p));
        }
    }

    @Test
    void start_failClosedCases(@TempDir Path tempDir) throws Exception {
        assumePosix();

        // 1. world-accessible batchDir
        var d1 = Files.createDirectory(tempDir.resolve("c1"));
        var e1 = new FakeCgroupEnv(d1, "pids", "262144", true);
        Files.setPosixFilePermissions(e1.batchRoot, PosixFilePermissions.fromString("rwxr-xr-x"));
        Assertions.assertThrows(EStartup.class, new FakeCgroupExecutor(props(d1, e1.batchRoot), e1, null)::start);

        // 2. failing probe
        var d2 = Files.createDirectory(tempDir.resolve("c2"));
        var e2 = new FakeCgroupEnv(d2, "pids", "262144", false);
        Assertions.assertThrows(EStartup.class, new FakeCgroupExecutor(props(d2, e2.batchRoot), e2, null)::start);

        // 3. missing /orch suffix
        var d3 = Files.createDirectory(tempDir.resolve("c3"));
        var e3 = new FakeCgroupEnv(d3, "pids", "262144", true);
        Files.writeString(e3.procSelfCgroup, "0::/system.slice/tracdap-svc-orch.service\n");
        Assertions.assertThrows(EStartup.class, new FakeCgroupExecutor(props(d3, e3.batchRoot), e3, null)::start);

        // 4. missing pids controller
        var d4 = Files.createDirectory(tempDir.resolve("c4"));
        var e4 = new FakeCgroupEnv(d4, "cpu memory", "262144", true);
        Assertions.assertThrows(EStartup.class, new FakeCgroupExecutor(props(d4, e4.batchRoot), e4, null)::start);

        // 5. missing cgroup.kill
        var d5 = Files.createDirectory(tempDir.resolve("c5"));
        var e5 = new FakeCgroupEnv(d5, "pids", "262144", true);
        var exec5 = new FakeCgroupExecutor(props(d5, e5.batchRoot), e5, null);
        exec5.createKillFile = false;
        Assertions.assertThrows(EStartup.class, exec5::start);
    }

    @Test
    void start_pidsHeadroomMathAndStaleSweep(@TempDir Path tempDir) throws Exception {
        assumePosix();

        var d1 = Files.createDirectory(tempDir.resolve("a"));
        var e1 = new FakeCgroupEnv(d1, "cpu pids", "262144", true);
        var stale = Files.createDirectories(e1.serviceCgroup.resolve("jobs/tracdap_old_1"));
        Files.writeString(stale.resolve("cgroup.kill"), "0");
        Files.writeString(e1.serviceCgroup.resolve("jobs/cgroup.subtree_control"), "");
        Files.writeString(e1.serviceCgroup.resolve("jobs/pids.max"), "max");
        new FakeCgroupExecutor(props(d1, e1.batchRoot), e1, null).start();

        Assertions.assertEquals("+pids", Files.readString(e1.serviceCgroup.resolve("cgroup.subtree_control")).trim());
        Assertions.assertEquals("258048", Files.readString(e1.serviceCgroup.resolve("jobs/pids.max")).trim());
        Assertions.assertFalse(Files.exists(stale));

        var d2 = Files.createDirectory(tempDir.resolve("b"));
        var e2 = new FakeCgroupEnv(d2, "pids", "1000", true);
        new FakeCgroupExecutor(props(d2, e2.batchRoot), e2, null).start();
        Assertions.assertEquals("750", Files.readString(e2.serviceCgroup.resolve("jobs/pids.max")).trim());
    }

    @Test
    void submitDeleteTempFailureAndStop(@TempDir Path tempDir) throws Exception {
        assumePosix();

        var env = new FakeCgroupEnv(tempDir, "pids", "max", true);
        var warnings = new CopyOnWriteArrayList<String>();
        var p = props(tempDir, env.batchRoot);
        p.setProperty(LocalCgroupExecutor.CONFIG_MAX_JOB_TASKS, "128");
        var exec = new FakeCgroupExecutor(p, env, capturingLogger(warnings, null));
        exec.start();

        var key = UuidFactory.DEFAULT.allocate().toString();
        var state = exec.createBatch(key);
        var cfg = BatchConfig.forCommand(LaunchCmd.custom("/bin/sh"), List.of(LaunchArg.string("-c"), LaunchArg.string("exit 0")));
        cfg.addEnvironmentVariable("UNFORWARDED_VAR", "v");

        state = exec.submitBatch(key, state, cfg);
        var cg = exec.getJobsCgroup().resolve(Path.of(state.getBatchDir()).getFileName());
        Assertions.assertEquals("128", Files.readString(cg.resolve("pids.max")).trim());

        var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (exec.getBatchStatus(key, state).getStatusCode() == BatchStatusCode.RUNNING && System.nanoTime() < deadline) {
            TimeUnit.MILLISECONDS.sleep(20);
        }
        Assertions.assertEquals(BatchStatusCode.SUCCEEDED, exec.getBatchStatus(key, state).getStatusCode());
        Assertions.assertEquals(Long.toString(state.getPid()), Files.readString(cg.resolve("cgroup.procs")).trim());

        var args = Files.readString(env.argsLog);
        Assertions.assertTrue(args.contains("-n -u trac_runtime -g trac --"));
        Assertions.assertTrue(args.contains("--map-current-user --pid --fork --mount-proc --ipc --kill-child --"));
        Assertions.assertTrue(warnings.stream().anyMatch(w -> w.contains("env_keep")));

        exec.deleteBatch(key, state);
        Assertions.assertFalse(Files.exists(cg));

        // IOException on cgroup create -> EExecutorTemporaryFailure
        var failKey = UuidFactory.DEFAULT.allocate().toString();
        var failState = exec.createBatch(failKey);
        exec.failCreateJobCgroup.set(true);
        try {
            var fs = failState;
            Assertions.assertThrows(EExecutorTemporaryFailure.class, () -> exec.submitBatch(failKey, fs, cfg));
        }
        finally {
            exec.failCreateJobCgroup.set(false);
            exec.deleteBatch(failKey, failState);
        }

        // stop() kills live job and removes its cgroup
        var sleepKey = UuidFactory.DEFAULT.allocate().toString();
        var sleepState = exec.submitBatch(sleepKey, exec.createBatch(sleepKey),
                BatchConfig.forCommand(LaunchCmd.custom("/bin/sh"), List.of(LaunchArg.string("-c"), LaunchArg.string("sleep 30"))));
        var sleepCg = exec.getJobsCgroup().resolve(Path.of(sleepState.getBatchDir()).getFileName());
        exec.stop();
        Assertions.assertFalse(Files.exists(sleepCg));
        exec.deleteBatch(sleepKey, sleepState);
    }

    @Test
    void busyCgroupCleanup_ebusyAlertsDropsAndClears(@TempDir Path tempDir) throws Exception {
        assumePosix();

        var env = new FakeCgroupEnv(tempDir, "pids", "max", true);
        var errors = new CopyOnWriteArrayList<String>();
        var exec = new FakeCgroupExecutor(props(tempDir, env.batchRoot), env, capturingLogger(null, errors));
        exec.simulateBusy.set(true);
        exec.clockMs = new AtomicLong(1_000L);
        exec.start();

        var cfg = BatchConfig.forCommand(LaunchCmd.custom("/bin/sh"), List.of(LaunchArg.string("-c"), LaunchArg.string("exit 0")));
        var k1 = UuidFactory.DEFAULT.allocate().toString();
        var s1 = exec.submitBatch(k1, exec.createBatch(k1), cfg);
        exec.deleteBatch(k1, s1);

        Assertions.assertEquals(1, exec.pendingCgroupCleanupSize());
        Assertions.assertTrue(errors.isEmpty());

        exec.clockMs.set(1_000L + 300_000L);
        exec.drainPendingCgroupsOnce();
        Assertions.assertEquals(1, errors.size());

        exec.clockMs.set(1_000L + 600_000L);
        exec.drainPendingCgroupsOnce();
        Assertions.assertEquals(1, errors.size());

        exec.clockMs.set(1_000L + 86_400_000L);
        exec.drainPendingCgroupsOnce();
        Assertions.assertEquals(0, exec.pendingCgroupCleanupSize());
        Assertions.assertEquals(2, errors.size());

        // Clears when EBUSY lifts
        var k2 = UuidFactory.DEFAULT.allocate().toString();
        var s2 = exec.submitBatch(k2, exec.createBatch(k2), cfg);
        var cg2 = exec.getJobsCgroup().resolve(Path.of(s2.getBatchDir()).getFileName());
        exec.deleteBatch(k2, s2);
        Assertions.assertEquals(1, exec.pendingCgroupCleanupSize());

        exec.simulateBusy.set(false);
        exec.drainPendingCgroupsOnce();
        Assertions.assertEquals(0, exec.pendingCgroupCleanupSize());
        Assertions.assertFalse(Files.exists(cg2));
        exec.stop();
    }
}
