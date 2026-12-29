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

import org.finos.tracdap.common.exception.EStartup;
import org.finos.tracdap.common.exec.*;
import org.finos.tracdap.common.metadata.UuidFactory;
import org.finos.tracdap.common.orch.CoreOrchestratorPlugin;
import org.finos.tracdap.config.PluginConfig;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mockito;
import org.slf4j.Logger;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.*;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;


public class LocalSudoExecutorTest {

    private static final boolean IS_WINDOWS =
            System.getProperty("os.name", "").toLowerCase(Locale.ROOT).contains("windows");

    private static void assumePosix() {
        Assumptions.assumeFalse(IS_WINDOWS, "LocalSudoExecutor stub tests require POSIX");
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

    private static Logger capturingLogger(List<String> warnings) {
        return (Logger) Proxy.newProxyInstance(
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
    }

    private static ProcessHandle mockHandle(long pid, String user, List<ProcessHandle> children, List<ProcessHandle> descendants) {
        var handle = Mockito.mock(ProcessHandle.class);
        var info = Mockito.mock(ProcessHandle.Info.class);
        Mockito.when(handle.pid()).thenReturn(pid);
        Mockito.when(handle.info()).thenReturn(info);
        Mockito.when(info.user()).thenReturn(Optional.ofNullable(user));
        Mockito.when(handle.children()).thenAnswer(inv -> children.stream());
        Mockito.when(handle.descendants()).thenAnswer(inv -> descendants.stream());
        return handle;
    }

    @Test
    void pluginCreatesLocalSudoExecutor(@TempDir Path tempDir) throws Exception {
        var batchRoot = Files.createDirectory(tempDir.resolve("batches"));
        var plugin = new CoreOrchestratorPlugin();

        var pluginConfig = PluginConfig.newBuilder()
                .setProtocol("LOCAL_SUDO")
                .putProperties(AbstractLocalBatchExecutor.CONFIG_VENV_PATH, tempDir.normalize().toString())
                .putProperties(AbstractLocalBatchExecutor.CONFIG_BATCH_DIR, batchRoot.normalize().toString())
                .build();

        var executor = plugin.createService(IBatchExecutor.class, pluginConfig, null);
        Assertions.assertInstanceOf(LocalSudoExecutor.class, executor);
    }

    @Test
    void missingBatchDir_failsClosed(@TempDir Path tempDir) {
        var props = new Properties();
        props.setProperty(AbstractLocalBatchExecutor.CONFIG_VENV_PATH, tempDir.normalize().toString());
        Assertions.assertThrows(EStartup.class, () -> new LocalSudoExecutor(props));
    }

    @Test
    void collectKillTargetsDeepestFirst_filtersRootSelfAndPidLe1() {
        var selfPid = 5000L;

        var leaf1 = mockHandle(3001L, "trac_runtime", List.of(), List.of());
        var leaf2 = mockHandle(3002L, "trac_runtime", List.of(), List.of());
        var rootOwned = mockHandle(3003L, "root", List.of(), List.of());
        var pidOne = mockHandle(1L, "trac_runtime", List.of(), List.of());
        var selfHandle = mockHandle(selfPid, "trac_runtime", List.of(), List.of());

        var mid = mockHandle(2001L, "trac_runtime", List.of(leaf1, leaf2, rootOwned, pidOne, selfHandle), List.of(leaf1, leaf2, rootOwned));
        var root = mockHandle(1001L, "trac_runtime", List.of(mid), List.of(mid, leaf1, leaf2, rootOwned, pidOne, selfHandle));

        var targets = LocalSudoExecutor.collectKillTargetsDeepestFirst(root, selfPid);

        Assertions.assertEquals(4, targets.size(), "Expected only non-root pid>1 non-self handles: " + targets);
        Assertions.assertTrue(targets.subList(0, 2).containsAll(List.of(3001L, 3002L)), "Leaves must come first: " + targets);
        Assertions.assertEquals(2001L, targets.get(2), "Mid node must come after leaves: " + targets);
        Assertions.assertEquals(1001L, targets.get(3), "Root handle must come last: " + targets);
    }

    @Test
    void start_warnsOnWorldPermsAndFailsClosedOnBadProbe(@TempDir Path tempDir) throws Exception {
        assumePosix();

        var batchRoot = Files.createDirectory(tempDir.resolve("batches"));
        Files.setPosixFilePermissions(batchRoot, PosixFilePermissions.fromString("rwxr-xr-x"));

        var binDir = Files.createDirectory(tempDir.resolve("bin"));
        var setsidStub = createExecutableScript(binDir, "setsid", "exit 0");
        var setprivStub = createExecutableScript(binDir, "setpriv", "exit 0");
        var killStub = createExecutableScript(binDir, "kill", "exit 0");
        var chmodStub = createExecutableScript(binDir, "chmod", "exit 0");
        var trueStub = createExecutableScript(binDir, "true", "exit 0");
        var okSudo = createExecutableScript(binDir, "sudo_ok", "exit 0");
        var badSudo = createExecutableScript(binDir, "sudo_bad", "echo 'sudo: a password is required' >&2; exit 1");

        var props = new Properties();
        props.setProperty(AbstractLocalBatchExecutor.CONFIG_VENV_PATH, tempDir.toString());
        props.setProperty(AbstractLocalBatchExecutor.CONFIG_BATCH_DIR, batchRoot.toString());

        var warnings = new CopyOnWriteArrayList<String>();
        var okExec = new LocalSudoExecutor(
                props, okSudo, setsidStub, setprivStub, killStub, chmodStub, trueStub, capturingLogger(warnings));
        okExec.start();

        Assertions.assertTrue(
                warnings.stream().anyMatch(w -> w.contains("world permissions")),
                "Expected world-permissions warning on LOCAL_SUDO, got: " + warnings);

        var badExec = new LocalSudoExecutor(
                props, badSudo, setsidStub, setprivStub, killStub, chmodStub, trueStub, null);
        Assertions.assertThrows(EStartup.class, badExec::start);
    }

    @Test
    void submitKillAndChmodFallback_workWithStubBinaries(@TempDir Path tempDir) throws Exception {
        assumePosix();

        var batchRoot = Files.createDirectory(tempDir.resolve("batches"));
        Files.setPosixFilePermissions(batchRoot, PosixFilePermissions.fromString("rwx--x---"));

        var binDir = Files.createDirectory(tempDir.resolve("bin"));
        var sudoLog = tempDir.resolve("sudo.log");

        var setsidStub = createExecutableScript(binDir, "setsid", "exit 0");
        var setprivStub = createExecutableScript(binDir, "setpriv", "exit 0");
        var killStub = createExecutableScript(binDir, "kill", "exit 0");
        var chmodStub = createExecutableScript(binDir, "chmod", "exit 0");
        var trueStub = createExecutableScript(binDir, "true", "exit 0");

        // Stub sudo: handles startup probe, job execution, kill (-s KILL -- -<pid>...), and chmod fallback
        var sudoStub = createExecutableScript(binDir, "sudo",
                "printf '%s\\n' \"$*\" >> \"" + sudoLog + "\"\n" +
                "for arg in \"$@\"; do last=\"$arg\"; done\n" +
                "if [ \"$last\" = \"" + trueStub + "\" ]; then exit 0; fi\n" +
                "while [ \"$#\" -gt 0 ]; do\n" +
                "  if [ \"$1\" = \"" + killStub + "\" ]; then\n" +
                "    shift\n" +
                "    for tok in \"$@\"; do\n" +
                "      case \"$tok\" in -[0-9]*) pid=\"${tok#-}\"; /bin/kill -9 \"$pid\" 2>/dev/null || true ;; esac\n" +
                "    done\n" +
                "    exit 0\n" +
                "  fi\n" +
                "  if [ \"$1\" = \"" + chmodStub + "\" ]; then\n" +
                "    # Repair perms then exit 1 (simulating trac_platform-owned scratch dir)\n" +
                "    /bin/chmod -fR u+rwx \"$last\" 2>/dev/null || true\n" +
                "    exit 1\n" +
                "  fi\n" +
                "  if [ \"$1\" = \"--no-new-privs\" ] && [ \"$2\" = \"--\" ]; then\n" +
                "    shift 2\n" +
                "    exec \"$@\"\n" +
                "  fi\n" +
                "  shift\n" +
                "done\n" +
                "exit 0");

        var props = new Properties();
        props.setProperty(AbstractLocalBatchExecutor.CONFIG_VENV_PATH, tempDir.toString());
        props.setProperty(AbstractLocalBatchExecutor.CONFIG_BATCH_DIR, batchRoot.toString());

        var warnings = new CopyOnWriteArrayList<String>();
        var exec = new LocalSudoExecutor(
                props, sudoStub, setsidStub, setprivStub, killStub, chmodStub, trueStub, capturingLogger(warnings));
        exec.start();

        // 1. Launch sleeping job with unforwarded env var, verify sudo kill terminates it
        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var state = exec.createBatch(jobKey);
        state = exec.addVolume(jobKey, state, "scratch", BatchVolumeType.SCRATCH_VOLUME);

        var sleepCfg = BatchConfig.forCommand(LaunchCmd.custom("/bin/sh"), List.of(
                LaunchArg.string("-c"), LaunchArg.string("sleep 30")));
        sleepCfg.addEnvironmentVariable("CUSTOM_SECRET", "hidden");

        state = exec.submitBatch(jobKey, state, sleepCfg);
        var pid = state.getPid();

        Assertions.assertTrue(
                warnings.stream().anyMatch(w -> w.contains("env_keep") || w.contains("env_reset")),
                "Expected warning for unforwarded per-job env var, got: " + warnings);

        // Lock a nested dir inside scratch to mode 000 so initial MoreFiles.deleteRecursively fails
        var lockedDir = Path.of(state.getBatchDir()).resolve("scratch/locked");
        Files.createDirectory(lockedDir);
        Files.writeString(lockedDir.resolve("file.txt"), "locked");
        Files.setPosixFilePermissions(lockedDir, PosixFilePermissions.fromString("---------"));

        exec.deleteBatch(jobKey, state);

        // Process killed and locked scratch dir cleaned up via chmod fallback despite exit code 1!
        var handle = ProcessHandle.of(pid);
        if (handle.isPresent()) {
            Assertions.assertFalse(handle.get().isAlive(), "Job process should be killed by deleteBatch()");
        }
        Assertions.assertFalse(Files.exists(Path.of(state.getBatchDir())), "Locked scratch dir should be cleaned via chmod fallback");

        var logText = Files.readString(sudoLog);
        Assertions.assertTrue(logText.contains("-n -u trac_runtime -g trac -- " + setsidStub + " -w -- " + setprivStub + " --no-new-privs --"), logText);
        Assertions.assertTrue(logText.contains(killStub + " -s KILL -- -"), logText);
        Assertions.assertTrue(logText.contains(chmodStub + " -fR ug+rwx,a-t -- "), logText);
    }
}
