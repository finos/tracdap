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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mockito;

import java.nio.file.*;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.*;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.finos.tracdap.common.exec.local.LocalCgroupExecutorTest.*;


public class LocalSudoExecutorTest {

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
    void pluginAndMissingBatchDir(@TempDir Path tempDir) throws Exception {
        var batchRoot = Files.createDirectory(tempDir.resolve("batches"));
        var cfg = PluginConfig.newBuilder().setProtocol("LOCAL_SUDO")
                .putProperties(AbstractLocalBatchExecutor.CONFIG_VENV_PATH, tempDir.toString())
                .putProperties(AbstractLocalBatchExecutor.CONFIG_BATCH_DIR, batchRoot.toString()).build();
        Assertions.assertInstanceOf(LocalSudoExecutor.class,
                new CoreOrchestratorPlugin().createService(IBatchExecutor.class, cfg, null));

        var noBatch = new Properties();
        noBatch.setProperty(AbstractLocalBatchExecutor.CONFIG_VENV_PATH, tempDir.toString());
        Assertions.assertThrows(EStartup.class, () -> new LocalSudoExecutor(noBatch));
    }

    @Test
    void collectKillTargetsDeepestFirst_filtersRootSelfAndPidLe1() {
        var selfPid = 5000L;
        var leaf1 = mockHandle(3001L, "trac_runtime", List.of(), List.of());
        var leaf2 = mockHandle(3002L, "trac_runtime", List.of(), List.of());
        var rootOwned = mockHandle(3003L, "root", List.of(), List.of());
        var pidOne = mockHandle(1L, "trac_runtime", List.of(), List.of());
        var selfHandle = mockHandle(selfPid, "trac_runtime", List.of(), List.of());
        var mid = mockHandle(2001L, "trac_runtime", List.of(leaf1, leaf2, rootOwned, pidOne, selfHandle), List.of(leaf1, leaf2));
        var root = mockHandle(1001L, "trac_runtime", List.of(mid), List.of(mid, leaf1, leaf2, rootOwned, pidOne, selfHandle));

        var targets = LocalSudoExecutor.collectKillTargetsDeepestFirst(root, selfPid);
        Assertions.assertEquals(4, targets.size());
        Assertions.assertTrue(targets.subList(0, 2).containsAll(List.of(3001L, 3002L)));
        Assertions.assertEquals(2001L, targets.get(2));
        Assertions.assertEquals(1001L, targets.get(3));
    }

    @Test
    void start_warnsOnWorldPermsAndFailsOnBadProbe(@TempDir Path tempDir) throws Exception {
        assumePosix();
        var batchRoot = Files.createDirectory(tempDir.resolve("batches"));
        Files.setPosixFilePermissions(batchRoot, PosixFilePermissions.fromString("rwxr-xr-x"));
        var bin = Files.createDirectory(tempDir.resolve("bin"));

        var props = new Properties();
        props.setProperty(AbstractLocalBatchExecutor.CONFIG_VENV_PATH, tempDir.toString());
        props.setProperty(AbstractLocalBatchExecutor.CONFIG_BATCH_DIR, batchRoot.toString());

        var warnings = new CopyOnWriteArrayList<String>();
        var ok = new LocalSudoExecutor(props, capturingLogger(warnings, null));
        ok.sudoBinary = createScript(bin, "sudo_ok", "exit 0");
        ok.setsidBinary = createScript(bin, "setsid", "exit 0");
        ok.setprivBinary = createScript(bin, "setpriv", "exit 0");
        ok.killBinary = createScript(bin, "kill", "exit 0");
        ok.chmodBinary = createScript(bin, "chmod", "exit 0");
        ok.trueBinary = createScript(bin, "true", "exit 0");
        ok.start();
        Assertions.assertTrue(warnings.stream().anyMatch(w -> w.contains("world permissions")));

        var bad = new LocalSudoExecutor(props, null);
        bad.sudoBinary = createScript(bin, "sudo_bad", "echo denied >&2; exit 1");
        bad.setsidBinary = ok.setsidBinary;
        bad.setprivBinary = ok.setprivBinary;
        bad.killBinary = ok.killBinary;
        bad.chmodBinary = ok.chmodBinary;
        bad.trueBinary = ok.trueBinary;
        Assertions.assertThrows(EStartup.class, bad::start);
    }

    @Test
    void submitKillAndChmodFallback(@TempDir Path tempDir) throws Exception {
        assumePosix();
        var batchRoot = Files.createDirectory(tempDir.resolve("batches"));
        Files.setPosixFilePermissions(batchRoot, PosixFilePermissions.fromString("rwx--x---"));
        var bin = Files.createDirectory(tempDir.resolve("bin"));
        var sudoLog = tempDir.resolve("sudo.log");

        var setsid = createScript(bin, "setsid", "exit 0");
        var setpriv = createScript(bin, "setpriv", "exit 0");
        var kill = createScript(bin, "kill", "exit 0");
        var chmod = createScript(bin, "chmod", "exit 0");
        var trueBin = createScript(bin, "true", "exit 0");
        var sudo = createScript(bin, "sudo",
                "printf '%s\\n' \"$*\" >> \"" + sudoLog + "\"\n" +
                "for a in \"$@\"; do last=\"$a\"; done\n" +
                "if [ \"$last\" = \"" + trueBin + "\" ]; then exit 0; fi\n" +
                "while [ \"$#\" -gt 0 ]; do\n" +
                "  if [ \"$1\" = \"" + kill + "\" ]; then shift; for t in \"$@\"; do case \"$t\" in -[0-9]*) /bin/kill -9 \"${t#-}\" 2>/dev/null || true ;; esac; done; exit 0; fi\n" +
                "  if [ \"$1\" = \"" + chmod + "\" ]; then /bin/chmod -fR u+rwx \"$last\" 2>/dev/null || true; exit 1; fi\n" +
                "  if [ \"$1\" = \"--no-new-privs\" ] && [ \"$2\" = \"--\" ]; then shift 2; exec \"$@\"; fi\n" +
                "  shift\n" +
                "done");

        var props = new Properties();
        props.setProperty(AbstractLocalBatchExecutor.CONFIG_VENV_PATH, tempDir.toString());
        props.setProperty(AbstractLocalBatchExecutor.CONFIG_BATCH_DIR, batchRoot.toString());

        var warnings = new CopyOnWriteArrayList<String>();
        var exec = new LocalSudoExecutor(props, capturingLogger(warnings, null));
        exec.sudoBinary = sudo;
        exec.setsidBinary = setsid;
        exec.setprivBinary = setpriv;
        exec.killBinary = kill;
        exec.chmodBinary = chmod;
        exec.trueBinary = trueBin;
        exec.start();

        var key = UuidFactory.DEFAULT.allocate().toString();
        var state = exec.addVolume(key, exec.createBatch(key), "scratch", BatchVolumeType.SCRATCH_VOLUME);
        var cfg = BatchConfig.forCommand(LaunchCmd.custom("/bin/sh"), List.of(LaunchArg.string("-c"), LaunchArg.string("sleep 30")));
        cfg.addEnvironmentVariable("CUSTOM_VAR", "x");

        state = exec.submitBatch(key, state, cfg);
        Assertions.assertTrue(warnings.stream().anyMatch(w -> w.contains("env_keep")));

        var locked = Files.createDirectory(Path.of(state.getBatchDir()).resolve("scratch/locked"));
        Files.writeString(locked.resolve("f"), "x");
        Files.setPosixFilePermissions(locked, PosixFilePermissions.fromString("---------"));

        exec.deleteBatch(key, state);
        Assertions.assertFalse(ProcessHandle.of(state.getPid()).map(ProcessHandle::isAlive).orElse(false));
        Assertions.assertFalse(Files.exists(Path.of(state.getBatchDir())));

        var log = Files.readString(sudoLog);
        Assertions.assertTrue(log.contains(setsid + " -w -- " + setpriv + " --no-new-privs --"));
        Assertions.assertTrue(log.contains(kill + " -s KILL -- -"));
        Assertions.assertTrue(log.contains(chmod + " -fR ug+rwx,a-t -- "));
    }
}
