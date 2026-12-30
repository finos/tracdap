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

    private static final long KILL_RETRY_BUDGET_MS = 500L;
    private static final long KILL_RETRY_SLEEP_MS = 50L;
    private static final long KILL_CMD_TIMEOUT_SECONDS = 5L;
    private static final long DELETE_WAIT_SECONDS = 2L;
    private static final long STOP_DEADLINE_NANOS = TimeUnit.SECONDS.toNanos(5L);
    private static final int KILL_CHUNK_SIZE = 256;

    // Package-private for unit tests
    Path setsidBinary = Path.of("/usr/bin/setsid");
    Path killBinary = Path.of("/usr/bin/kill");

    public LocalSudoExecutor(Properties properties) {
        this(properties, null);
    }

    LocalSudoExecutor(Properties properties, Logger logger) {
        super(properties, logger);
    }

    @Override
    public void start() {
        super.start();

        if (posixSupported) {
            try {
                if (hasWorldPermissions(batchRootDir)) {
                    log.warn("LOCAL_SUDO batchDir [{}] has world permissions (expected o=---); " +
                            "continuing because Docker Desktop bind mounts may not enforce POSIX modes", batchRootDir);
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

        runStartupProbe(List.of(
                sudoBinary.toString(), "-n", "-u", RUNTIME_USER, "-g", RUNTIME_GROUP, "--",
                setsidBinary.toString(), "-w", "--",
                setprivBinary.toString(), "--no-new-privs", "--",
                trueBinary.toString()),
                "LOCAL_SUDO (sudo + setsid + setpriv)");

        log.info("LOCAL_SUDO executor ready: batchDir [{}]", batchRootDir);
    }

    @Override
    protected BatchProcess launchProcess(
            String jobKey, LocalBatchState batchState, ProcessBuilder pb, List<String> runtimeCommand)
            throws IOException {

        var command = new ArrayList<>(List.of(
                sudoBinary.toString(), "-n", "-u", RUNTIME_USER, "-g", RUNTIME_GROUP, "--",
                setsidBinary.toString(), "-w", "--",
                setprivBinary.toString(), "--no-new-privs", "--"));
        command.addAll(runtimeCommand);

        pb.command(command);
        return new BatchProcess(pb.start(), Path.of(batchState.getBatchDir()).toAbsolutePath().normalize());
    }

    @Override
    protected void terminateBatchProcess(String jobKey, BatchProcess batch) {
        var process = batch.process();
        if (!process.isAlive()) return;

        log.warn("Process for job [{}] is not complete, it will be forcibly terminated", jobKey);
        killProcessesWithRetry(jobKey, List.of(process));

        try {
            if (!process.waitFor(DELETE_WAIT_SECONDS, TimeUnit.SECONDS)) {
                log.warn("Process for job [{}] (pid [{}]) did not exit within {}s", jobKey, process.pid(), DELETE_WAIT_SECONDS);
            }
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    protected void stopAllBatches() {
        var procs = new ArrayList<Process>();
        for (var key : new ArrayList<>(batches.keySet())) {
            var batch = batches.remove(key);
            if (batch != null) procs.add(batch.process());
        }
        if (procs.isEmpty()) return;

        var stopDeadline = System.nanoTime() + STOP_DEADLINE_NANOS;
        killProcessesWithRetry("shutdown", procs);

        for (var proc : procs) {
            try {
                if (proc.isAlive()) {
                    var waitNanos = stopDeadline - System.nanoTime();
                    if (waitNanos > 0) proc.waitFor(waitNanos, TimeUnit.NANOSECONDS);
                }
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
            finally {
                closeProcessStreams(proc);
            }
        }
        for (var proc : procs) closeProcessStreams(proc);
    }

    private void killProcessesWithRetry(String label, List<Process> procs) {
        var selfPid = ProcessHandle.current().pid();
        var retryDeadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(KILL_RETRY_BUDGET_MS);

        while (true) {
            var anyAlive = false;
            var targets = new LinkedHashSet<Long>();
            for (var proc : procs) {
                if (proc.isAlive()) {
                    anyAlive = true;
                    targets.addAll(collectKillTargetsDeepestFirst(proc.toHandle(), selfPid));
                }
            }
            if (!anyAlive) return;
            if (!targets.isEmpty()) runSudoKill(label, new ArrayList<>(targets));

            var remainingMs = TimeUnit.NANOSECONDS.toMillis(retryDeadline - System.nanoTime());
            if (remainingMs <= 0) return;
            try { Thread.sleep(Math.min(KILL_RETRY_SLEEP_MS, remainingMs)); }
            catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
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
                handle.children().forEach(child -> {
                    if (visited.add(child.pid())) queue.add(Map.entry(child, depth + 1));
                });
            }
            catch (UnsupportedOperationException ignored) {}
        }

        try {
            root.descendants().forEach(desc -> {
                if (isKillableHandle(desc, selfPid)) depthByPid.putIfAbsent(desc.pid(), Integer.MAX_VALUE);
            });
        }
        catch (UnsupportedOperationException ignored) {}

        return depthByPid.entrySet().stream()
                .sorted((a, b) -> Integer.compare(b.getValue(), a.getValue()))
                .map(Map.Entry::getKey)
                .collect(Collectors.toList());
    }

    private static boolean isKillableHandle(ProcessHandle handle, long selfPid) {
        var pid = handle.pid();
        return pid > 1L && pid != selfPid && !"root".equals(handle.info().user().orElse(""));
    }

    private void runSudoKill(String label, List<Long> pids) {
        for (int start = 0; start < pids.size(); start += KILL_CHUNK_SIZE) {
            var end = Math.min(start + KILL_CHUNK_SIZE, pids.size());
            var cmd = new ArrayList<>(List.of(
                    sudoBinary.toString(), "-n", "-u", RUNTIME_USER, "-g", RUNTIME_GROUP, "--",
                    killBinary.toString(), "-s", "KILL", "--"));
            for (int i = start; i < end; i++) {
                if (pids.get(i) > 1L) cmd.add("-" + pids.get(i));
            }
            if (cmd.size() <= 11) continue;

            var pb = new ProcessBuilder(cmd);
            pb.redirectInput(ProcessBuilder.Redirect.from(NULL_FILE));
            pb.redirectOutput(ProcessBuilder.Redirect.DISCARD);
            pb.redirectError(ProcessBuilder.Redirect.DISCARD);

            Process proc = null;
            try {
                proc = pb.start();
                if (!proc.waitFor(KILL_CMD_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                    log.warn("sudo kill timed out after {}s for [{}]", KILL_CMD_TIMEOUT_SECONDS, label);
                    proc.destroyForcibly();
                    proc.waitFor(1, TimeUnit.SECONDS);
                }
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                if (proc != null) proc.destroyForcibly();
                return;
            }
            catch (IOException e) {
                log.warn("Failed to run sudo kill for [{}]: {}", label, e.getMessage());
            }
            finally {
                if (proc != null) closeProcessStreams(proc);
            }
        }
    }
}
