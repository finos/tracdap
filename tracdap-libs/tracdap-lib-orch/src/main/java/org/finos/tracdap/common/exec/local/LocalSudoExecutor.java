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

import org.slf4j.Logger;

import java.io.IOException;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;


public class LocalSudoExecutor extends AbstractSudoBatchExecutor {

    private static final Path DEFAULT_SETSID_BINARY = Path.of("/usr/bin/setsid");
    private static final Path DEFAULT_KILL_BINARY = Path.of("/usr/bin/kill");

    private static final long KILL_RETRY_BUDGET_MS = 500L;
    private static final long KILL_RETRY_SLEEP_MS = 50L;
    private static final long KILL_CMD_TIMEOUT_SECONDS = 5L;
    private static final long DELETE_WAIT_SECONDS = 2L;
    private static final long STOP_DEADLINE_NANOS = TimeUnit.SECONDS.toNanos(5L);

    private final Path setsidBinary;
    private final Path killBinary;

    public LocalSudoExecutor(Properties properties) {
        this(
                properties,
                DEFAULT_SUDO_BINARY,
                DEFAULT_SETSID_BINARY,
                DEFAULT_SETPRIV_BINARY,
                DEFAULT_KILL_BINARY,
                DEFAULT_CHMOD_BINARY,
                DEFAULT_TRUE_BINARY,
                null);
    }

    LocalSudoExecutor(
            Properties properties,
            Path sudoBinary,
            Path setsidBinary,
            Path setprivBinary,
            Path killBinary,
            Path chmodBinary,
            Path trueBinary,
            Logger logger) {

        super(properties, sudoBinary, setprivBinary, chmodBinary, trueBinary, logger);
        this.setsidBinary = setsidBinary;
        this.killBinary = killBinary;
    }

    @Override
    public void start() {
        super.start();

        if (posixSupported) {
            try {
                if (hasWorldPermissions(batchRootDir)) {
                    log.warn(
                            "LOCAL_SUDO batchDir [{}] has world permissions (expected o=---, e.g. 0710); " +
                            "continuing because Docker Desktop bind mounts may not enforce POSIX modes",
                            batchRootDir);
                }
            }
            catch (IOException | UnsupportedOperationException e) {
                log.warn("Could not inspect POSIX permissions on batchDir [{}]: {}", batchRootDir, e.getMessage());
            }
        }

        verifyExecutableBinary(sudoBinary, "sudo");
        verifyExecutableBinary(setsidBinary, "setsid");
        verifyExecutableBinary(setprivBinary, "setpriv");
        verifyExecutableBinary(killBinary, "kill");
        verifyExecutableBinary(chmodBinary, "chmod");
        verifyExecutableBinary(trueBinary, "true");

        var probeCmd = List.of(
                sudoBinary.toString(),
                "-n", "-u", RUNTIME_USER, "-g", RUNTIME_GROUP, "--",
                setsidBinary.toString(),
                "-w", "--",
                setprivBinary.toString(),
                "--no-new-privs", "--",
                trueBinary.toString());

        runStartupProbe(probeCmd, "LOCAL_SUDO (sudo + setsid + setpriv)");

        log.info("LOCAL_SUDO executor ready: batchDir [{}]", batchRootDir);
    }

    @Override
    protected BatchProcess launchProcess(
            String jobKey, LocalBatchState batchState, ProcessBuilder pb, List<String> runtimeCommand)
            throws IOException {

        var batchDir = Path.of(batchState.getBatchDir()).toAbsolutePath().normalize();

        var command = new ArrayList<String>(14 + runtimeCommand.size());
        command.add(sudoBinary.toString());
        command.add("-n");
        command.add("-u");
        command.add(RUNTIME_USER);
        command.add("-g");
        command.add(RUNTIME_GROUP);
        command.add("--");
        command.add(setsidBinary.toString());
        command.add("-w");
        command.add("--");
        command.add(setprivBinary.toString());
        command.add("--no-new-privs");
        command.add("--");
        command.addAll(runtimeCommand);

        pb.command(command);
        var process = pb.start();

        return new BatchProcess(process, batchDir);
    }

    @Override
    protected void terminateBatchProcess(String jobKey, BatchProcess batch) {
        var process = batch.process();

        if (!process.isAlive()) {
            return;
        }

        log.warn("Process for job [{}] is not complete, it will be forcibly terminated", jobKey);

        var selfPid = ProcessHandle.current().pid();
        var retryDeadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(KILL_RETRY_BUDGET_MS);

        while (process.isAlive()) {
            var targets = collectKillTargetsDeepestFirst(process.toHandle(), selfPid);
            if (!targets.isEmpty()) {
                runSudoKill(jobKey, targets);
            }

            if (!process.isAlive()) {
                break;
            }

            var remainingMs = TimeUnit.NANOSECONDS.toMillis(retryDeadline - System.nanoTime());
            if (remainingMs <= 0) {
                break;
            }

            try {
                Thread.sleep(Math.min(KILL_RETRY_SLEEP_MS, remainingMs));
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }

        try {
            if (!process.waitFor(DELETE_WAIT_SECONDS, TimeUnit.SECONDS)) {
                log.warn("Process for job [{}] (pid [{}]) did not exit within {}s after sudo kill",
                        jobKey, process.pid(), DELETE_WAIT_SECONDS);
            }
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Interrupted waiting for job [{}] (pid [{}]) termination", jobKey, process.pid());
        }
    }

    @Override
    protected void stopAllBatches() {

        var remaining = new ArrayList<Map.Entry<String, BatchProcess>>();
        for (var key : new ArrayList<>(batches.keySet())) {
            var batch = batches.remove(key);
            if (batch != null) {
                remaining.add(Map.entry(key, batch));
            }
        }

        if (remaining.isEmpty()) {
            return;
        }

        var selfPid = ProcessHandle.current().pid();
        var stopDeadline = System.nanoTime() + STOP_DEADLINE_NANOS;
        var retryDeadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(KILL_RETRY_BUDGET_MS);

        // Bounded retry loop across all live batches (non-blocking across batch count)
        while (true) {
            var anyAlive = false;
            var allTargets = new LinkedHashSet<Long>();

            for (var entry : remaining) {
                var process = entry.getValue().process();
                if (process.isAlive()) {
                    anyAlive = true;
                    allTargets.addAll(collectKillTargetsDeepestFirst(process.toHandle(), selfPid));
                }
            }

            if (!anyAlive) {
                break;
            }

            if (!allTargets.isEmpty()) {
                runSudoKill("shutdown", new ArrayList<>(allTargets));
            }

            var remainingMs = TimeUnit.NANOSECONDS.toMillis(retryDeadline - System.nanoTime());
            if (remainingMs <= 0) {
                break;
            }

            try {
                Thread.sleep(Math.min(KILL_RETRY_SLEEP_MS, remainingMs));
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }

        // Wait against one shared 5s deadline across all remaining batches
        for (var entry : remaining) {
            var process = entry.getValue().process();
            try {
                if (process.isAlive()) {
                    var waitNanos = stopDeadline - System.nanoTime();
                    if (waitNanos > 0) {
                        process.waitFor(waitNanos, TimeUnit.NANOSECONDS);
                    }
                }
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
            finally {
                closeProcessStreams(process);
            }
        }

        // Ensure streams are closed even if interrupted early
        for (var entry : remaining) {
            closeProcessStreams(entry.getValue().process());
        }
    }

    static List<Long> collectKillTargetsDeepestFirst(ProcessHandle root, long selfPid) {
        var depthByPid = new LinkedHashMap<Long, Integer>();
        var queue = new ArrayDeque<Map.Entry<ProcessHandle, Integer>>();
        var visited = new HashSet<Long>();

        queue.add(Map.entry(root, 0));
        visited.add(root.pid());

        while (!queue.isEmpty()) {
            var item = queue.poll();
            var handle = item.getKey();
            var depth = item.getValue();

            if (isKillableHandle(handle, selfPid)) {
                depthByPid.merge(handle.pid(), depth, Math::max);
            }

            try {
                var children = handle.children().collect(Collectors.toList());
                for (var child : children) {
                    if (visited.add(child.pid())) {
                        queue.add(Map.entry(child, depth + 1));
                    }
                }
            }
            catch (UnsupportedOperationException ignored) {
                // Best effort
            }
        }

        // Also union with descendants() in case a grandchild appeared between children() snapshots
        try {
            var descendants = root.descendants().collect(Collectors.toList());
            for (var desc : descendants) {
                if (isKillableHandle(desc, selfPid)) {
                    depthByPid.putIfAbsent(desc.pid(), Integer.MAX_VALUE);
                }
            }
        }
        catch (UnsupportedOperationException ignored) {
            // Best effort
        }

        return depthByPid.entrySet().stream()
                .sorted((a, b) -> Integer.compare(b.getValue(), a.getValue()))
                .map(Map.Entry::getKey)
                .collect(Collectors.toList());
    }

    private static boolean isKillableHandle(ProcessHandle handle, long selfPid) {
        var pid = handle.pid();
        if (pid <= 1L || pid == selfPid) {
            return false;
        }
        var user = handle.info().user().orElse("");
        return !"root".equals(user);
    }

    private static final int KILL_CHUNK_SIZE = 256;

    private void runSudoKill(String jobKey, List<Long> pids) {

        for (int start = 0; start < pids.size(); start += KILL_CHUNK_SIZE) {
            var end = Math.min(start + KILL_CHUNK_SIZE, pids.size());
            var cmd = new ArrayList<String>(11 + (end - start));
            cmd.add(sudoBinary.toString());
            cmd.add("-n");
            cmd.add("-u");
            cmd.add(RUNTIME_USER);
            cmd.add("-g");
            cmd.add(RUNTIME_GROUP);
            cmd.add("--");
            cmd.add(killBinary.toString());
            cmd.add("-s");
            cmd.add("KILL");
            cmd.add("--");

            for (int i = start; i < end; i++) {
                var pid = pids.get(i);
                if (pid > 1L) {
                    cmd.add("-" + pid);
                }
            }

            if (cmd.size() <= 11) {
                continue;
            }

            var pb = new ProcessBuilder(cmd);
            pb.redirectInput(ProcessBuilder.Redirect.from(NULL_FILE));
            pb.redirectOutput(ProcessBuilder.Redirect.DISCARD);
            pb.redirectError(ProcessBuilder.Redirect.DISCARD);

            Process proc = null;
            try {
                proc = pb.start();
                if (!proc.waitFor(KILL_CMD_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                    log.warn("sudo kill timed out after {}s for job [{}]", KILL_CMD_TIMEOUT_SECONDS, jobKey);
                    proc.destroyForcibly();
                    proc.waitFor(1, TimeUnit.SECONDS);
                }
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                if (proc != null) {
                    proc.destroyForcibly();
                }
                log.warn("Interrupted during sudo kill for job [{}]", jobKey);
                return;
            }
            catch (IOException e) {
                log.warn("Failed to run sudo kill for job [{}]: {}", jobKey, e.getMessage());
            }
            finally {
                if (proc != null) {
                    closeProcessStreams(proc);
                }
            }
        }
    }
}
