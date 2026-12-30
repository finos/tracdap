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
import org.finos.tracdap.common.exception.ETracInternal;
import org.slf4j.Logger;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;


public class LocalCgroupExecutor extends AbstractSudoBatchExecutor {

    public static final String CONFIG_MAX_JOB_TASKS = "maxJobTasks";
    public static final int DEFAULT_MAX_JOB_TASKS = 512;

    private static final String CGROUP_V2_PREFIX = "0::";
    private static final String ORCH_SUBGROUP_SUFFIX = "/orch";
    private static final String JOBS_SUBGROUP_NAME = "jobs";
    private static final String STALE_JOB_DIR_PREFIX = "tracdap_";

    private static final long MAX_ORCH_TASK_HEADROOM = 4096L;
    private static final long DELETE_WAIT_SECONDS = 5L;
    private static final long DELETE_KILL_POLL_MS = 100L;
    private static final long STOP_DEADLINE_NANOS = TimeUnit.SECONDS.toNanos(5L);
    private static final long STOP_PASS2_DEADLINE_NANOS = TimeUnit.MILLISECONDS.toNanos(500L);

    private final int maxJobTasks;

    // Package-private for unit tests against fake cgroup trees
    Path procSelfCgroup = Path.of("/proc/self/cgroup");
    Path cgroupFsRoot = Path.of("/sys/fs/cgroup");
    Path shBinary = Path.of("/bin/sh");
    Path unshareBinary = Path.of("/usr/bin/unshare");
    long busyRetryBudgetMs = 2_000L;
    long busyRetrySleepMs = 100L;
    long pendingDrainIntervalMs = 10_000L;
    long pendingAlertAfterMs = TimeUnit.MINUTES.toMillis(5L);
    long pendingDropAfterMs = TimeUnit.HOURS.toMillis(24L);

    private volatile Path jobsCgroup;
    private final ConcurrentHashMap<Path, PendingCgroup> pendingCgroupCleanup = new ConcurrentHashMap<>();
    private final AtomicBoolean drainScheduled = new AtomicBoolean(false);

    private static final class CgroupBatchProcess extends BatchProcess {
        final Path jobCgroup;
        CgroupBatchProcess(Process process, Path batchDir, Path jobCgroup) {
            super(process, batchDir);
            this.jobCgroup = jobCgroup;
        }
    }

    private static final class PendingCgroup {
        final long firstSeenMs;
        volatile boolean alerted;
        PendingCgroup(long firstSeenMs) { this.firstSeenMs = firstSeenMs; }
    }

    public LocalCgroupExecutor(Properties properties) {
        this(properties, null);
    }

    LocalCgroupExecutor(Properties properties, Logger logger) {
        super(properties, logger);
        this.maxJobTasks = parseMaxJobTasks(properties);
    }

    @Override
    public void start() {
        super.start();
        verifyBatchDirNotWorldAccessible();

        verifyExecutableBinary(shBinary, "sh");
        verifyExecutableBinary(sudoBinary, "sudo");
        verifyExecutableBinary(unshareBinary, "unshare");
        verifyExecutableBinary(setprivBinary, "setpriv");
        verifyExecutableBinary(chmodBinary, "chmod");
        verifyExecutableBinary(trueBinary, "true");

        runStartupProbe(List.of(
                sudoBinary.toString(), "-n", "-u", RUNTIME_USER, "-g", RUNTIME_GROUP, "--",
                unshareBinary.toString(), "--map-current-user", "--pid", "--fork", "--mount-proc", "--ipc", "--kill-child", "--",
                setprivBinary.toString(), "--no-new-privs", "--",
                trueBinary.toString()),
                "LOCAL_CGROUP (sudo + unshare + setpriv)");

        var root = resolveCgroupRoot();
        var jobs = initJobsCgroup(root);
        if (maxJobTasks > 0) {
            configurePidsController(root, jobs);
        }
        probeCgroupKill(jobs);
        this.jobsCgroup = jobs;
        sweepStaleJobCgroups(jobs);

        log.info("LOCAL_CGROUP executor ready: jobs cgroup [{}], maxJobTasks = {}", jobs, maxJobTasks);
    }

    @Override
    protected BatchProcess launchProcess(
            String jobKey, LocalBatchState batchState, ProcessBuilder pb, List<String> runtimeCommand)
            throws IOException {

        var jobsDir = this.jobsCgroup;
        if (jobsDir == null) {
            throw new ETracInternal("LocalCgroupExecutor has not been started");
        }

        var batchDir = Path.of(batchState.getBatchDir()).toAbsolutePath().normalize();
        var jobCgroup = createJobCgroupDir(jobsDir, batchDir.getFileName().toString());

        try {
            if (maxJobTasks > 0) {
                writeCgroupControl(jobCgroup.resolve("pids.max"), Integer.toString(maxJobTasks));
            }

            // Launch via inline `/bin/sh -eu -c` to enter the job cgroup before `exec sudo`:
            // (1) Java ProcessBuilder has no pre-exec / CLONE_INTO_CGROUP hook;
            // (2) writing cgroup.procs after pb.start() fails with EPERM once setuid sudo switches UID and races unshare;
            // (3) RHEL/AlmaLinux 10 removed cgexec, and we avoid systemd-run to stay lightweight and untied to systemd/D-Bus;
            // (4) Java has no execve(), and a compiled C helper would break noarch RPMs.
            // `exec` leaves zero sh processes running, and `-e` aborts before `exec sudo` if deleteBatch() removed the cgroup.
            var command = new ArrayList<>(List.of(
                    shBinary.toString(), "-eu", "-c",
                    "printf \"%d\\n\" \"$$\" > \"$1\" && shift && exec \"$@\"",
                    "trac-cgroup-launch", jobCgroup.resolve("cgroup.procs").toString(),
                    sudoBinary.toString(), "-n", "-u", RUNTIME_USER, "-g", RUNTIME_GROUP, "--",
                    unshareBinary.toString(), "--map-current-user", "--pid", "--fork", "--mount-proc", "--ipc", "--kill-child", "--",
                    setprivBinary.toString(), "--no-new-privs", "--"));
            command.addAll(runtimeCommand);

            pb.command(command);
            return new CgroupBatchProcess(pb.start(), batchDir, jobCgroup);
        }
        catch (IOException | RuntimeException e) {
            killCgroupQuietly(jobCgroup);
            try { deleteCgroupDir(jobCgroup); }
            catch (IOException ce) { log.warn("Failed to remove job cgroup [{}] after launch failure: {}", jobCgroup, ce.getMessage()); }
            throw e;
        }
    }

    @Override
    protected void terminateBatchProcess(String jobKey, BatchProcess batch) {
        var cgroupBatch = (CgroupBatchProcess) batch;
        var process = batch.process();
        var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(DELETE_WAIT_SECONDS);

        // Repeat cgroup.kill (+ destroyForcibly if sh hasn't exec'd sudo yet) in short slices to close early-launch race.
        while (true) {
            killCgroupQuietly(cgroupBatch.jobCgroup);
            if (!process.isAlive()) break;
            process.destroyForcibly();

            var remainingMs = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
            if (remainingMs <= 0) {
                log.warn("Process for job [{}] (pid [{}]) did not exit within {}s", jobKey, process.pid(), DELETE_WAIT_SECONDS);
                break;
            }
            try {
                if (process.waitFor(Math.min(DELETE_KILL_POLL_MS, remainingMs), TimeUnit.MILLISECONDS)) break;
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }

        removeJobCgroupWithRetry(jobKey, cgroupBatch.jobCgroup);
    }

    @Override
    protected void onMissingBatchOnDelete(String jobKey, Path batchDir) {
        var jobsDir = this.jobsCgroup;
        var name = batchDir.getFileName();
        if (jobsDir == null || name == null || !name.toString().startsWith(STALE_JOB_DIR_PREFIX)) return;
        var jobCgroup = jobsDir.resolve(name).normalize();
        if (jobCgroup.startsWith(jobsDir) && Files.exists(jobCgroup, LinkOption.NOFOLLOW_LINKS)) {
            killCgroupQuietly(jobCgroup);
            removeJobCgroupWithRetry(jobKey, jobCgroup);
        }
    }

    @Override
    protected void stopAllBatches() {
        var remaining = new ArrayList<Map.Entry<String, CgroupBatchProcess>>();
        for (var key : new ArrayList<>(batches.keySet())) {
            var batch = batches.remove(key);
            if (batch instanceof CgroupBatchProcess) {
                remaining.add(Map.entry(key, (CgroupBatchProcess) batch));
            }
        }

        // Pass 1: kill all live cgroups upfront, then wait against one shared 5s deadline
        for (var e : remaining) killCgroupQuietly(e.getValue().jobCgroup);
        waitAllUpTo(remaining, System.nanoTime() + STOP_DEADLINE_NANOS);

        // Pass 2: second cgroup.kill + destroyForcibly (closes early-launch race), one shared 500ms deadline
        for (var e : remaining) {
            killCgroupQuietly(e.getValue().jobCgroup);
            if (e.getValue().process().isAlive()) e.getValue().process().destroyForcibly();
        }
        waitAllUpTo(remaining, System.nanoTime() + STOP_PASS2_DEADLINE_NANOS);

        for (var e : remaining) {
            try {
                deleteCgroupDir(e.getValue().jobCgroup);
            }
            catch (IOException ex) {
                log.warn("Could not remove cgroup [{}] during shutdown: {}", e.getValue().jobCgroup, ex.getMessage());
            }
            finally {
                closeProcessStreams(e.getValue().process());
            }
        }

        drainPendingCgroupsOnce();
    }

    private void waitAllUpTo(List<Map.Entry<String, CgroupBatchProcess>> entries, long deadlineNanos) {
        for (var e : entries) {
            var proc = e.getValue().process();
            if (!proc.isAlive()) continue;
            var waitNanos = deadlineNanos - System.nanoTime();
            if (waitNanos <= 0) break;
            try { proc.waitFor(waitNanos, TimeUnit.NANOSECONDS); }
            catch (InterruptedException ie) { Thread.currentThread().interrupt(); break; }
        }
    }

    // Package-private test hooks
    Path getJobsCgroup() { return jobsCgroup; }
    int pendingCgroupCleanupSize() { return pendingCgroupCleanup.size(); }
    protected Path createJobCgroupDir(Path parent, String name) throws IOException { return createDirectoryWithMode(parent.resolve(name), PERM_0700); }
    protected void deleteCgroupDir(Path cgroupDir) throws IOException { Files.deleteIfExists(cgroupDir); }
    protected long currentTimeMillis() { return System.currentTimeMillis(); }

    private int parseMaxJobTasks(Properties properties) {
        var raw = properties.getProperty(CONFIG_MAX_JOB_TASKS);
        if (raw == null || raw.isBlank()) return DEFAULT_MAX_JOB_TASKS;
        try {
            var value = Integer.parseInt(raw.trim());
            if (value < 0) throw failStartup("Invalid [%s]: must be >= 0, got [%d]", CONFIG_MAX_JOB_TASKS, value);
            return value;
        }
        catch (NumberFormatException e) {
            throw failStartup("Invalid [%s]: expected integer, got [%s]", CONFIG_MAX_JOB_TASKS, raw);
        }
    }

    private void verifyBatchDirNotWorldAccessible() {
        if (!posixSupported) {
            throw failStartup("LOCAL_CGROUP requires a POSIX filesystem for batchDir [%s]", batchRootDir);
        }
        try {
            if (hasWorldPermissions(batchRootDir)) {
                throw failStartup("LOCAL_CGROUP batchDir [%s] must not have world permissions (expected o=---)", batchRootDir);
            }
        }
        catch (EStartup e) { throw e; }
        catch (IOException | UnsupportedOperationException e) {
            throw failStartup(e, "Failed to inspect POSIX permissions on batchDir [%s]: %s", batchRootDir, e.getMessage());
        }
    }

    private Path resolveCgroupRoot() {
        List<String> lines;
        try {
            lines = Files.readAllLines(procSelfCgroup, StandardCharsets.UTF_8);
        }
        catch (IOException e) {
            throw failStartup(e, "Failed to read cgroup membership from [%s]: %s", procSelfCgroup, e.getMessage());
        }

        var cgroupPath = lines.stream()
                .filter(l -> l.startsWith(CGROUP_V2_PREFIX))
                .map(l -> l.substring(CGROUP_V2_PREFIX.length()).trim())
                .findFirst().orElse("");

        if (cgroupPath.isEmpty()) {
            throw failStartup("Cgroup v2 unified hierarchy entry (0::...) not found in [%s]", procSelfCgroup);
        }
        if (!cgroupPath.endsWith(ORCH_SUBGROUP_SUFFIX)) {
            throw failStartup("Orchestrator cgroup [%s] does not end with [%s] (Delegate=yes, DelegateSubgroup=orch required)",
                    cgroupPath, ORCH_SUBGROUP_SUFFIX);
        }

        var fsRoot = cgroupFsRoot.toAbsolutePath().normalize();
        var rootRel = cgroupPath.substring(0, cgroupPath.length() - ORCH_SUBGROUP_SUFFIX.length());
        while (rootRel.startsWith("/")) rootRel = rootRel.substring(1);

        var resolved = rootRel.isEmpty() ? fsRoot : fsRoot.resolve(rootRel).normalize();
        if (!resolved.startsWith(fsRoot) || !Files.isDirectory(resolved)) {
            throw failStartup("Delegated cgroup root does not exist: [%s]", resolved);
        }
        return resolved;
    }

    private Path initJobsCgroup(Path root) {
        var jobsDir = root.resolve(JOBS_SUBGROUP_NAME);
        try {
            if (Files.exists(jobsDir, LinkOption.NOFOLLOW_LINKS)) {
                if (!Files.isDirectory(jobsDir, LinkOption.NOFOLLOW_LINKS)) {
                    throw failStartup("Jobs cgroup path is not a directory: [%s]", jobsDir);
                }
                setPosixPermissionsQuietly(jobsDir, PERM_0700);
                return jobsDir;
            }
            return createJobCgroupDir(root, JOBS_SUBGROUP_NAME);
        }
        catch (EStartup e) { throw e; }
        catch (IOException e) {
            throw failStartup(e, "Failed to create jobs cgroup [%s]: %s", jobsDir, e.getMessage());
        }
    }

    private void configurePidsController(Path root, Path jobsDir) {
        try {
            var controllers = Set.of(Files.readString(root.resolve("cgroup.controllers"), StandardCharsets.UTF_8).trim().split("\\s+"));
            if (!controllers.contains("pids")) {
                throw failStartup("Required cgroup controller [pids] is not delegated under [%s]", root);
            }
            writeCgroupControl(root.resolve("cgroup.subtree_control"), "+pids");
            writeCgroupControl(jobsDir.resolve("cgroup.subtree_control"), "+pids");

            var pidsMaxFile = root.resolve("pids.max");
            if (Files.exists(pidsMaxFile)) {
                var rawMax = Files.readString(pidsMaxFile, StandardCharsets.UTF_8).trim();
                if (!"max".equals(rawMax) && !rawMax.isEmpty()) {
                    long serviceMax;
                    try { serviceMax = Long.parseLong(rawMax); }
                    catch (NumberFormatException e) { throw failStartup(e, "Invalid pids.max [%s] in [%s]", rawMax, pidsMaxFile); }

                    // Reserve task headroom for the sibling <cgroupRoot>/orch JVM so job task exhaustion cannot wedge the orchestrator.
                    long jobsMax = serviceMax - Math.min(MAX_ORCH_TASK_HEADROOM, serviceMax / 4L);
                    if (jobsMax <= 0) throw failStartup("Service pids.max [%d] too small to reserve orchestrator headroom", serviceMax);
                    writeCgroupControl(jobsDir.resolve("pids.max"), Long.toString(jobsMax));
                }
            }
        }
        catch (EStartup e) { throw e; }
        catch (IOException e) {
            throw failStartup(e, "Failed to enable cgroup pids controller under [%s]: %s", root, e.getMessage());
        }
    }

    private void probeCgroupKill(Path jobsDir) {
        Path probeDir = null;
        try {
            probeDir = createJobCgroupDir(jobsDir, ".probe_" + UUID.randomUUID());
            writeCgroupControl(probeDir.resolve("cgroup.kill"), "1");
        }
        catch (IOException e) {
            throw failStartup(e, "Cgroup v2 cgroup.kill probe failed under [%s] (requires Linux >= 5.14): %s", jobsDir, e.getMessage());
        }
        finally {
            if (probeDir != null) {
                try { deleteCgroupDir(probeDir); }
                catch (IOException e) { log.warn("Failed to remove cgroup.kill probe [{}]: {}", probeDir, e.getMessage()); }
            }
        }
    }

    private void sweepStaleJobCgroups(Path jobsDir) {
        try (var entries = Files.list(jobsDir)) {
            entries.filter(p -> p.getFileName() != null
                            && p.getFileName().toString().startsWith(STALE_JOB_DIR_PREFIX)
                            && Files.isDirectory(p, LinkOption.NOFOLLOW_LINKS))
                    .forEach(cgroup -> {
                        killCgroupQuietly(cgroup);
                        try { deleteCgroupDir(cgroup); }
                        catch (IOException e) {
                            if (isCgroupBusyException(e)) enqueuePendingCleanup(cgroup);
                            else log.warn("Failed to sweep stale cgroup [{}]: {}", cgroup, e.getMessage());
                        }
                    });
        }
        catch (IOException e) {
            log.warn("Failed to list stale cgroups in [{}]: {}", jobsDir, e.getMessage());
        }
    }

    private void removeJobCgroupWithRetry(String jobKey, Path jobCgroup) {
        var deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(busyRetryBudgetMs);
        while (true) {
            try {
                deleteCgroupDir(jobCgroup);
                return;
            }
            catch (IOException e) {
                if (!isCgroupBusyException(e)) {
                    log.error("Non-recoverable error removing cgroup [{}] for job [{}]: {}", jobCgroup, jobKey, e.getMessage(), e);
                    return;
                }
                killCgroupQuietly(jobCgroup);
                var remainingMs = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
                if (remainingMs <= 0) {
                    log.warn("Cgroup [{}] for job [{}] still busy after {}ms; deferring cleanup", jobCgroup, jobKey, busyRetryBudgetMs);
                    enqueuePendingCleanup(jobCgroup);
                    return;
                }
                try { Thread.sleep(Math.min(busyRetrySleepMs, remainingMs)); }
                catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    enqueuePendingCleanup(jobCgroup);
                    return;
                }
            }
        }
    }

    private void enqueuePendingCleanup(Path jobCgroup) {
        pendingCgroupCleanup.putIfAbsent(jobCgroup, new PendingCgroup(currentTimeMillis()));
        schedulePendingDrain();
    }

    private void schedulePendingDrain() {
        if (stopping || pendingCgroupCleanup.isEmpty()) return;
        if (drainScheduled.compareAndSet(false, true)) {
            CompletableFuture.runAsync(this::drainPendingCgroupsTask,
                    CompletableFuture.delayedExecutor(pendingDrainIntervalMs, TimeUnit.MILLISECONDS));
        }
    }

    private void drainPendingCgroupsTask() {
        try { drainPendingCgroupsOnce(); }
        finally { drainScheduled.set(false); }
        if (!stopping && !pendingCgroupCleanup.isEmpty()) schedulePendingDrain();
    }

    void drainPendingCgroupsOnce() {
        if (pendingCgroupCleanup.isEmpty()) return;
        var now = currentTimeMillis();
        for (var entry : new ArrayList<>(pendingCgroupCleanup.entrySet())) {
            var cgroupPath = entry.getKey();
            var state = entry.getValue();
            killCgroupQuietly(cgroupPath);
            try {
                deleteCgroupDir(cgroupPath);
                pendingCgroupCleanup.remove(cgroupPath, state);
            }
            catch (IOException e) {
                if (isCgroupBusyException(e)) {
                    var ageMs = now - state.firstSeenMs;
                    if (ageMs >= pendingDropAfterMs) {
                        log.error("Dropping stuck cgroup [{}] after {}ms", cgroupPath, ageMs);
                        pendingCgroupCleanup.remove(cgroupPath, state);
                    }
                    else if (ageMs >= pendingAlertAfterMs && !state.alerted) {
                        state.alerted = true;
                        log.error("Cgroup [{}] stuck busy for {}ms; continuing cleanup retries", cgroupPath, ageMs);
                    }
                }
                else {
                    log.error("Dropping cgroup [{}] on non-EBUSY error: {}", cgroupPath, e.getMessage(), e);
                    pendingCgroupCleanup.remove(cgroupPath, state);
                }
            }
        }
    }

    static boolean isCgroupBusyException(IOException e) {
        if (e instanceof DirectoryNotEmptyException) return true;
        if (e instanceof FileSystemException) {
            var reason = ((FileSystemException) e).getReason();
            if (reason != null) {
                var lower = reason.toLowerCase(Locale.ROOT);
                return lower.contains("busy") || lower.contains("ebusy");
            }
        }
        return false;
    }

    private void killCgroupQuietly(Path jobCgroup) {
        try { writeCgroupControl(jobCgroup.resolve("cgroup.kill"), "1"); }
        catch (NoSuchFileException ignored) {}
        catch (IOException e) { log.debug("Failed to write cgroup.kill in [{}]: {}", jobCgroup, e.getMessage()); }
    }

    private void writeCgroupControl(Path controlFile, String value) throws IOException {
        Files.writeString(controlFile, value, StandardCharsets.UTF_8,
                StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING);
    }
}
