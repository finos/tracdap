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

    private static final Path DEFAULT_PROC_SELF_CGROUP = Path.of("/proc/self/cgroup");
    private static final Path DEFAULT_CGROUP_FS_ROOT = Path.of("/sys/fs/cgroup");
    private static final Path DEFAULT_SH_BINARY = Path.of("/bin/sh");
    private static final Path DEFAULT_UNSHARE_BINARY = Path.of("/usr/bin/unshare");

    private static final String CGROUP_V2_PREFIX = "0::";
    private static final String ORCH_SUBGROUP_SUFFIX = "/orch";
    private static final String JOBS_SUBGROUP_NAME = "jobs";
    private static final String STALE_JOB_DIR_PREFIX = "tracdap_";

    private static final long MAX_ORCH_TASK_HEADROOM = 4096L;
    private static final long DELETE_WAIT_SECONDS = 5L;
    private static final long DELETE_KILL_POLL_MS = 100L;
    private static final long STOP_DEADLINE_NANOS = TimeUnit.SECONDS.toNanos(5L);
    private static final long STOP_PASS2_DEADLINE_NANOS = TimeUnit.MILLISECONDS.toNanos(500L);

    private static final long DEFAULT_BUSY_RETRY_BUDGET_MS = 2_000L;
    private static final long DEFAULT_BUSY_RETRY_SLEEP_MS = 100L;
    private static final long DEFAULT_PENDING_DRAIN_INTERVAL_MS = 10_000L;
    private static final long DEFAULT_PENDING_ALERT_AFTER_MS = TimeUnit.MINUTES.toMillis(5L);
    private static final long DEFAULT_PENDING_DROP_AFTER_MS = TimeUnit.HOURS.toMillis(24L);

    private final int maxJobTasks;
    private final Path procSelfCgroup;
    private final Path cgroupFsRoot;
    private final Path shBinary;
    private final Path unshareBinary;

    private final long busyRetryBudgetMs;
    private final long busyRetrySleepMs;
    private final long pendingDrainIntervalMs;
    private final long pendingAlertAfterMs;
    private final long pendingDropAfterMs;

    private volatile Path cgroupRoot;
    private volatile Path jobsCgroup;

    private final ConcurrentHashMap<Path, PendingCgroup> pendingCgroupCleanup = new ConcurrentHashMap<>();
    private final AtomicBoolean drainScheduled = new AtomicBoolean(false);


    private static final class CgroupBatchProcess extends BatchProcess {

        private final Path jobCgroup;

        CgroupBatchProcess(Process process, Path batchDir, Path jobCgroup) {
            super(process, batchDir);
            this.jobCgroup = jobCgroup;
        }

        Path jobCgroup() {
            return jobCgroup;
        }
    }


    private static final class PendingCgroup {

        private final long firstSeenMs;
        private volatile boolean alerted;

        PendingCgroup(long firstSeenMs) {
            this.firstSeenMs = firstSeenMs;
        }
    }


    public LocalCgroupExecutor(Properties properties) {
        this(
                properties,
                DEFAULT_PROC_SELF_CGROUP,
                DEFAULT_CGROUP_FS_ROOT,
                DEFAULT_SH_BINARY,
                DEFAULT_SUDO_BINARY,
                DEFAULT_UNSHARE_BINARY,
                DEFAULT_SETPRIV_BINARY,
                DEFAULT_CHMOD_BINARY,
                DEFAULT_TRUE_BINARY,
                DEFAULT_BUSY_RETRY_BUDGET_MS,
                DEFAULT_BUSY_RETRY_SLEEP_MS,
                DEFAULT_PENDING_DRAIN_INTERVAL_MS,
                DEFAULT_PENDING_ALERT_AFTER_MS,
                DEFAULT_PENDING_DROP_AFTER_MS,
                null);
    }

    LocalCgroupExecutor(
            Properties properties,
            Path procSelfCgroup,
            Path cgroupFsRoot,
            Path shBinary,
            Path sudoBinary,
            Path unshareBinary,
            Path setprivBinary,
            Path chmodBinary,
            Path trueBinary,
            long busyRetryBudgetMs,
            long busyRetrySleepMs,
            long pendingDrainIntervalMs,
            long pendingAlertAfterMs,
            long pendingDropAfterMs,
            Logger logger) {

        super(properties, sudoBinary, setprivBinary, chmodBinary, trueBinary, logger);

        this.maxJobTasks = parseMaxJobTasks(properties);
        this.procSelfCgroup = procSelfCgroup;
        this.cgroupFsRoot = cgroupFsRoot.toAbsolutePath().normalize();
        this.shBinary = shBinary;
        this.unshareBinary = unshareBinary;
        this.busyRetryBudgetMs = busyRetryBudgetMs;
        this.busyRetrySleepMs = busyRetrySleepMs;
        this.pendingDrainIntervalMs = pendingDrainIntervalMs;
        this.pendingAlertAfterMs = pendingAlertAfterMs;
        this.pendingDropAfterMs = pendingDropAfterMs;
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

        var probeCmd = List.of(
                sudoBinary.toString(),
                "-n", "-u", RUNTIME_USER, "-g", RUNTIME_GROUP, "--",
                unshareBinary.toString(),
                "--map-current-user", "--pid", "--fork", "--mount-proc", "--ipc", "--kill-child", "--",
                setprivBinary.toString(),
                "--no-new-privs", "--",
                trueBinary.toString());

        runStartupProbe(probeCmd, "LOCAL_CGROUP (sudo + unshare + setpriv)");

        this.cgroupRoot = resolveCgroupRoot();
        this.jobsCgroup = initJobsCgroup(this.cgroupRoot);

        if (maxJobTasks > 0) {
            configurePidsController(this.cgroupRoot, this.jobsCgroup);
        }

        probeCgroupKill(this.jobsCgroup);
        sweepStaleJobCgroups(this.jobsCgroup);

        log.info("LOCAL_CGROUP executor ready: jobs cgroup [{}], maxJobTasks = {}", this.jobsCgroup, maxJobTasks);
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
        var cgroupName = batchDir.getFileName().toString();
        var jobCgroup = createJobCgroupDir(jobsDir, cgroupName);

        try {
            if (maxJobTasks > 0) {
                writeCgroupControl(jobCgroup.resolve("pids.max"), Integer.toString(maxJobTasks));
            }

            // Why we launch via inline `/bin/sh -eu -c ...` to enter the job cgroup before `exec sudo`:
            // (1) Java's ProcessBuilder has no pre-exec or CLONE_INTO_CGROUP hook;
            // (2) writing cgroup.procs from Java after pb.start() fails with EPERM once setuid sudo
            //     switches UID and races against unshare forking python;
            // (3) RHEL/AlmaLinux 10 removed cgexec, and we avoid systemd-run to keep job launching
            //     lightweight and untied to systemd/D-Bus;
            // (4) Java has no execve(), and shipping a compiled C helper would break noarch RPMs.
            // Because sh immediately `exec`s sudo in-place, zero sh processes remain once launched,
            // and `-e` aborts before `exec sudo` if deleteBatch() already removed the cgroup.
            var command = new ArrayList<String>(24 + runtimeCommand.size());
            command.add(shBinary.toString());
            command.add("-eu");
            command.add("-c");
            command.add("printf \"%d\\n\" \"$$\" > \"$1\" && shift && exec \"$@\"");
            command.add("trac-cgroup-launch");
            command.add(jobCgroup.resolve("cgroup.procs").toString());
            command.add(sudoBinary.toString());
            command.add("-n");
            command.add("-u");
            command.add(RUNTIME_USER);
            command.add("-g");
            command.add(RUNTIME_GROUP);
            command.add("--");
            command.add(unshareBinary.toString());
            command.add("--map-current-user");
            command.add("--pid");
            command.add("--fork");
            command.add("--mount-proc");
            command.add("--ipc");
            command.add("--kill-child");
            command.add("--");
            command.add(setprivBinary.toString());
            command.add("--no-new-privs");
            command.add("--");
            command.addAll(runtimeCommand);

            pb.command(command);
            var process = pb.start();

            return new CgroupBatchProcess(process, batchDir, jobCgroup);
        }
        catch (IOException | RuntimeException e) {
            killCgroupQuietly(jobCgroup);
            try {
                deleteCgroupDir(jobCgroup);
            }
            catch (IOException cleanupError) {
                log.warn("Failed to remove job cgroup [{}] after launch failure for job [{}]: {}",
                        jobCgroup, jobKey, cleanupError.getMessage());
            }
            throw e;
        }
    }

    @Override
    protected void terminateBatchProcess(String jobKey, BatchProcess batch) {
        var cgroupBatch = (CgroupBatchProcess) batch;
        var jobCgroup = cgroupBatch.jobCgroup();
        var process = batch.process();

        var waitDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(DELETE_WAIT_SECONDS);

        // Repeat cgroup.kill (plus destroyForcibly in case /bin/sh has not yet exec'd sudo)
        // in short slices so an early-launch race before cgroup.procs is written never stalls
        // for the full DELETE_WAIT_SECONDS.
        while (true) {
            killCgroupQuietly(jobCgroup);
            if (!process.isAlive()) {
                break;
            }
            process.destroyForcibly();

            var remainingMs = TimeUnit.NANOSECONDS.toMillis(waitDeadline - System.nanoTime());
            if (remainingMs <= 0) {
                log.warn("Process for job [{}] (pid [{}]) did not exit within {}s after cgroup.kill",
                        jobKey, process.pid(), DELETE_WAIT_SECONDS);
                break;
            }

            try {
                if (process.waitFor(Math.min(DELETE_KILL_POLL_MS, remainingMs), TimeUnit.MILLISECONDS)) {
                    break;
                }
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.warn("Interrupted waiting for job [{}] (pid [{}]) termination", jobKey, process.pid());
                break;
            }
        }

        removeJobCgroupWithRetry(jobKey, jobCgroup);
    }

    @Override
    protected void onMissingBatchOnDelete(String jobKey, Path batchDir) {
        var jobsDir = this.jobsCgroup;
        if (jobsDir == null) {
            return;
        }
        var cgroupName = batchDir.getFileName();
        if (cgroupName == null || !cgroupName.toString().startsWith(STALE_JOB_DIR_PREFIX)) {
            return;
        }
        var jobCgroup = jobsDir.resolve(cgroupName).normalize();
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

        // Pass 1: kill all live batch cgroups upfront
        for (var entry : remaining) {
            killCgroupQuietly(entry.getValue().jobCgroup());
        }

        // Wait against one shared 5s deadline across all live batches
        var deadline = System.nanoTime() + STOP_DEADLINE_NANOS;
        for (var entry : remaining) {
            var process = entry.getValue().process();
            if (!process.isAlive()) {
                continue;
            }
            var waitNanos = deadline - System.nanoTime();
            if (waitNanos <= 0) {
                break;
            }
            try {
                process.waitFor(waitNanos, TimeUnit.NANOSECONDS);
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }

        // Pass 2: second cgroup.kill + destroyForcibly upfront for all still-alive batches
        // (closes early-launch race where /bin/sh wrote cgroup.procs after Pass 1), then wait
        // against one short shared deadline so 500 D-state jobs stay bounded inside shutdown budget.
        for (var entry : remaining) {
            var batch = entry.getValue();
            killCgroupQuietly(batch.jobCgroup());
            if (batch.process().isAlive()) {
                batch.process().destroyForcibly();
            }
        }

        var pass2Deadline = System.nanoTime() + STOP_PASS2_DEADLINE_NANOS;
        for (var entry : remaining) {
            var process = entry.getValue().process();
            if (!process.isAlive()) {
                continue;
            }
            var waitNanos = pass2Deadline - System.nanoTime();
            if (waitNanos <= 0) {
                break;
            }
            try {
                process.waitFor(waitNanos, TimeUnit.NANOSECONDS);
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }

        for (var entry : remaining) {
            var batch = entry.getValue();
            try {
                deleteCgroupDir(batch.jobCgroup());
            }
            catch (IOException e) {
                log.warn("Could not remove cgroup [{}] during shutdown for job [{}]: {}",
                        batch.jobCgroup(), entry.getKey(), e.getMessage());
            }
            finally {
                closeProcessStreams(batch.process());
            }
        }

        // Final non-blocking drain pass over any previously busy cgroups
        drainPendingCgroupsOnce();
    }

    // -----------------------------------------------------------------------------------------------------------------
    // Package-private hooks for unit testing against fake cgroup trees
    // -----------------------------------------------------------------------------------------------------------------

    Path getJobsCgroup() {
        return jobsCgroup;
    }

    int pendingCgroupCleanupSize() {
        return pendingCgroupCleanup.size();
    }

    protected Path createJobCgroupDir(Path parent, String name) throws IOException {
        return createDirectoryWithMode(parent.resolve(name), PERM_0700);
    }

    protected void deleteCgroupDir(Path cgroupDir) throws IOException {
        Files.deleteIfExists(cgroupDir);
    }

    protected long currentTimeMillis() {
        return System.currentTimeMillis();
    }

    // -----------------------------------------------------------------------------------------------------------------
    // Cgroup setup & cleanup internals
    // -----------------------------------------------------------------------------------------------------------------

    private int parseMaxJobTasks(Properties properties) {
        var raw = properties.getProperty(CONFIG_MAX_JOB_TASKS);
        if (raw == null || raw.isBlank()) {
            return DEFAULT_MAX_JOB_TASKS;
        }
        try {
            var value = Integer.parseInt(raw.trim());
            if (value < 0) {
                var err = String.format("Invalid [%s]: must be >= 0, got [%d]", CONFIG_MAX_JOB_TASKS, value);
                log.error(err);
                throw new EStartup(err);
            }
            return value;
        }
        catch (NumberFormatException e) {
            var err = String.format("Invalid [%s]: expected an integer, got [%s]", CONFIG_MAX_JOB_TASKS, raw);
            log.error(err);
            throw new EStartup(err);
        }
    }

    private void verifyBatchDirNotWorldAccessible() {
        if (!posixSupported) {
            var err = String.format("LOCAL_CGROUP requires a POSIX filesystem for batchDir [%s]", batchRootDir);
            log.error(err);
            throw new EStartup(err);
        }
        try {
            if (hasWorldPermissions(batchRootDir)) {
                var err = String.format(
                        "LOCAL_CGROUP batchDir [%s] must not have world permissions (expected o=---, e.g. 0710)",
                        batchRootDir);
                log.error(err);
                throw new EStartup(err);
            }
        }
        catch (IOException | UnsupportedOperationException e) {
            var err = String.format("Failed to inspect POSIX permissions on batchDir [%s]: %s", batchRootDir, e.getMessage());
            log.error(err, e);
            throw new EStartup(err, e);
        }
    }

    private Path resolveCgroupRoot() {
        List<String> lines;
        try {
            lines = Files.readAllLines(procSelfCgroup, StandardCharsets.UTF_8);
        }
        catch (IOException e) {
            var err = String.format("Failed to read cgroup membership from [%s]: %s", procSelfCgroup, e.getMessage());
            log.error(err, e);
            throw new EStartup(err, e);
        }

        String cgroupPath = null;
        for (var line : lines) {
            if (line.startsWith(CGROUP_V2_PREFIX)) {
                cgroupPath = line.substring(CGROUP_V2_PREFIX.length()).trim();
                break;
            }
        }

        if (cgroupPath == null || cgroupPath.isEmpty()) {
            var err = String.format("Cgroup v2 unified hierarchy entry (0::...) not found in [%s]", procSelfCgroup);
            log.error(err);
            throw new EStartup(err);
        }

        if (!cgroupPath.endsWith(ORCH_SUBGROUP_SUFFIX)) {
            var err = String.format(
                    "Orchestrator cgroup [%s] does not end with [%s]; ensure systemd Delegate=yes and DelegateSubgroup=orch",
                    cgroupPath, ORCH_SUBGROUP_SUFFIX);
            log.error(err);
            throw new EStartup(err);
        }

        var rootRel = cgroupPath.substring(0, cgroupPath.length() - ORCH_SUBGROUP_SUFFIX.length());
        while (rootRel.startsWith("/")) {
            rootRel = rootRel.substring(1);
        }

        var resolved = rootRel.isEmpty()
                ? cgroupFsRoot
                : cgroupFsRoot.resolve(rootRel).normalize();

        if (!resolved.startsWith(cgroupFsRoot) || !Files.isDirectory(resolved)) {
            var err = String.format("Delegated cgroup root does not exist or is invalid: [%s]", resolved);
            log.error(err);
            throw new EStartup(err);
        }

        return resolved;
    }

    private Path initJobsCgroup(Path root) {
        var jobsDir = root.resolve(JOBS_SUBGROUP_NAME);
        try {
            if (Files.exists(jobsDir, LinkOption.NOFOLLOW_LINKS)) {
                if (!Files.isDirectory(jobsDir, LinkOption.NOFOLLOW_LINKS)) {
                    var err = String.format("Jobs cgroup path exists and is not a directory: [%s]", jobsDir);
                    log.error(err);
                    throw new EStartup(err);
                }
                setPosixPermissionsQuietly(jobsDir, PERM_0700);
                return jobsDir;
            }
            return createJobCgroupDir(root, JOBS_SUBGROUP_NAME);
        }
        catch (IOException e) {
            var err = String.format("Failed to create jobs cgroup [%s]: %s", jobsDir, e.getMessage());
            log.error(err, e);
            throw new EStartup(err, e);
        }
    }

    private void configurePidsController(Path root, Path jobsDir) {
        var controllersFile = root.resolve("cgroup.controllers");
        try {
            var controllersText = Files.readString(controllersFile, StandardCharsets.UTF_8).trim();
            var controllers = Set.of(controllersText.split("\\s+"));
            if (!controllers.contains("pids")) {
                var err = String.format(
                        "Required cgroup controller [pids] is not delegated in [%s] (found: [%s])",
                        controllersFile, controllersText);
                log.error(err);
                throw new EStartup(err);
            }

            writeCgroupControl(root.resolve("cgroup.subtree_control"), "+pids");
            writeCgroupControl(jobsDir.resolve("cgroup.subtree_control"), "+pids");

            var servicePidsMaxFile = root.resolve("pids.max");
            if (Files.exists(servicePidsMaxFile)) {
                var rawMax = Files.readString(servicePidsMaxFile, StandardCharsets.UTF_8).trim();
                if (!"max".equals(rawMax) && !rawMax.isEmpty()) {
                    long serviceMax;
                    try {
                        serviceMax = Long.parseLong(rawMax);
                    }
                    catch (NumberFormatException e) {
                        var err = String.format("Invalid pids.max value [%s] in [%s]", rawMax, servicePidsMaxFile);
                        log.error(err);
                        throw new EStartup(err, e);
                    }

                    // Reserve task headroom for the sibling <cgroupRoot>/orch JVM so job task
                    // exhaustion cannot wedge or crash the orchestrator itself.
                    long reserve = Math.min(MAX_ORCH_TASK_HEADROOM, serviceMax / 4L);
                    long jobsMax = serviceMax - reserve;
                    if (jobsMax <= 0) {
                        var err = String.format(
                                "Delegated service pids.max [%d] is too small to reserve orchestrator headroom",
                                serviceMax);
                        log.error(err);
                        throw new EStartup(err);
                    }
                    writeCgroupControl(jobsDir.resolve("pids.max"), Long.toString(jobsMax));
                }
            }
        }
        catch (EStartup e) {
            throw e;
        }
        catch (IOException e) {
            var err = String.format("Failed to enable cgroup pids controller under [%s]: %s", root, e.getMessage());
            log.error(err, e);
            throw new EStartup(err, e);
        }
    }

    private void probeCgroupKill(Path jobsDir) {
        var probeName = ".probe_" + UUID.randomUUID();
        Path probeDir = null;
        try {
            probeDir = createJobCgroupDir(jobsDir, probeName);
            writeCgroupControl(probeDir.resolve("cgroup.kill"), "1");
        }
        catch (IOException e) {
            var err = String.format(
                    "Cgroup v2 cgroup.kill probe failed under [%s] (requires Linux kernel >= 5.14): %s",
                    jobsDir, e.getMessage());
            log.error(err, e);
            throw new EStartup(err, e);
        }
        finally {
            if (probeDir != null) {
                try {
                    deleteCgroupDir(probeDir);
                }
                catch (IOException e) {
                    log.warn("Failed to remove cgroup.kill probe directory [{}]: {}", probeDir, e.getMessage());
                }
            }
        }
    }

    private void sweepStaleJobCgroups(Path jobsDir) {
        try (var entries = Files.list(jobsDir)) {
            var stale = new ArrayList<Path>();
            entries.forEach(p -> {
                var name = p.getFileName();
                if (name != null && name.toString().startsWith(STALE_JOB_DIR_PREFIX)
                        && Files.isDirectory(p, LinkOption.NOFOLLOW_LINKS)) {
                    stale.add(p);
                }
            });

            for (var cgroup : stale) {
                log.info("Sweeping stale job cgroup [{}]", cgroup);
                killCgroupQuietly(cgroup);
                try {
                    deleteCgroupDir(cgroup);
                }
                catch (IOException e) {
                    if (isCgroupBusyException(e)) {
                        log.warn("Stale job cgroup [{}] is still busy; scheduling deferred cleanup", cgroup);
                        enqueuePendingCleanup(cgroup);
                    }
                    else {
                        log.warn("Failed to sweep stale job cgroup [{}]: {}", cgroup, e.getMessage());
                    }
                }
            }
        }
        catch (IOException e) {
            log.warn("Failed to list stale cgroups in [{}]: {}", jobsDir, e.getMessage());
        }
    }

    private void removeJobCgroupWithRetry(String jobKey, Path jobCgroup) {
        var deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(busyRetryBudgetMs);

        while (true) {
            try {
                deleteCgroupDir(jobCgroup);
                return;
            }
            catch (IOException e) {
                if (!isCgroupBusyException(e)) {
                    log.error("Non-recoverable error removing cgroup [{}] for job [{}]: {}",
                            jobCgroup, jobKey, e.getMessage(), e);
                    return;
                }
                killCgroupQuietly(jobCgroup);
                var remainingMs = TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime());
                if (remainingMs <= 0) {
                    log.warn("Job cgroup [{}] for job [{}] remained busy after {}ms; deferring cleanup",
                            jobCgroup, jobKey, busyRetryBudgetMs);
                    enqueuePendingCleanup(jobCgroup);
                    return;
                }
                try {
                    Thread.sleep(Math.min(busyRetrySleepMs, remainingMs));
                }
                catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    log.warn("Interrupted retrying cgroup deletion [{}] for job [{}]; deferring cleanup",
                            jobCgroup, jobKey);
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
        if (stopping || pendingCgroupCleanup.isEmpty()) {
            return;
        }
        if (drainScheduled.compareAndSet(false, true)) {
            var delayed = CompletableFuture.delayedExecutor(pendingDrainIntervalMs, TimeUnit.MILLISECONDS);
            CompletableFuture.runAsync(this::drainPendingCgroupsTask, delayed);
        }
    }

    private void drainPendingCgroupsTask() {
        try {
            drainPendingCgroupsOnce();
        }
        finally {
            drainScheduled.set(false);
        }

        if (!stopping && !pendingCgroupCleanup.isEmpty()) {
            schedulePendingDrain();
        }
    }

    void drainPendingCgroupsOnce() {
        if (pendingCgroupCleanup.isEmpty()) {
            return;
        }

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
                        log.error("Dropping stuck cgroup [{}] from cleanup queue after {}ms", cgroupPath, ageMs);
                        pendingCgroupCleanup.remove(cgroupPath, state);
                    }
                    else if (ageMs >= pendingAlertAfterMs && !state.alerted) {
                        state.alerted = true;
                        log.error("Cgroup [{}] has remained busy for {}ms; continuing periodic cleanup", cgroupPath, ageMs);
                    }
                }
                else {
                    log.error("Dropping cgroup [{}] from cleanup queue due to non-EBUSY error: {}",
                            cgroupPath, e.getMessage(), e);
                    pendingCgroupCleanup.remove(cgroupPath, state);
                }
            }
        }
    }

    static boolean isCgroupBusyException(IOException e) {
        if (e instanceof DirectoryNotEmptyException) {
            return true;
        }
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
        try {
            writeCgroupControl(jobCgroup.resolve("cgroup.kill"), "1");
        }
        catch (NoSuchFileException ignored) {
            // Already removed
        }
        catch (IOException e) {
            log.debug("Failed to write cgroup.kill in [{}]: {}", jobCgroup, e.getMessage());
        }
    }

    private void writeCgroupControl(Path controlFile, String value) throws IOException {
        Files.writeString(
                controlFile, value, StandardCharsets.UTF_8,
                StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING);
    }
}
