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
import org.slf4j.Logger;

import java.io.IOException;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;


public class LocalUnisolatedExecutor extends AbstractLocalBatchExecutor {

    public static final String CONFIG_ENV_PASS_THROUGH = "envPassThrough";

    private static final String TRAC_PLATFORM_USER = "trac_platform";
    private static final long TERMINATE_WAIT_SECONDS = 2L;
    private static final long STOP_DEADLINE_NANOS = TimeUnit.SECONDS.toNanos(5L);

    private final boolean isLinux;
    private final Set<String> envPassThroughExact;
    private final List<String> envPassThroughPrefixes;

    public LocalUnisolatedExecutor(Properties properties) {
        this(properties, IS_LINUX, System.getProperty(PROCESS_USERNAME_PROPERTY), null);
    }

    LocalUnisolatedExecutor(Properties properties, boolean isLinux, String batchUser, Logger logger) {
        super(properties, (batchUser == null || batchUser.isBlank()) ? null : batchUser, logger);
        this.isLinux = isLinux;

        var exact = new LinkedHashSet<String>();
        var prefixes = new ArrayList<String>();
        parseEnvPassThrough(properties.getProperty(CONFIG_ENV_PASS_THROUGH), exact, prefixes);

        this.envPassThroughExact = Collections.unmodifiableSet(exact);
        this.envPassThroughPrefixes = Collections.unmodifiableList(prefixes);
    }

    @Override
    public void start() {
        super.start();

        if (isLinux && TRAC_PLATFORM_USER.equals(batchUser)) {
            log.warn(
                    "LocalUnisolatedExecutor is running as [{}] on Linux without OS-level job isolation; " +
                    "configure LOCAL_CGROUP (systemd Linux) or LOCAL_SUDO (Docker) for production deployments",
                    TRAC_PLATFORM_USER);
        }
    }

    @Override
    protected boolean isAllowedInheritedEnvVar(String key) {
        if (super.isAllowedInheritedEnvVar(key)) {
            return true;
        }
        return matchesEnvPassThrough(key);
    }

    @Override
    protected BatchProcess launchProcess(
            String jobKey, LocalBatchState batchState, ProcessBuilder pb, List<String> runtimeCommand)
            throws IOException {

        pb.command(runtimeCommand);
        var process = pb.start();
        return new BatchProcess(process, Path.of(batchState.getBatchDir()));
    }

    @Override
    protected void terminateBatchProcess(String jobKey, BatchProcess batch) {
        var process = batch.process();

        if (!process.isAlive()) {
            return;
        }

        log.warn("Process for job [{}] is not complete, it will be forcibly terminated", jobKey);

        destroyProcessTree(process);

        try {
            if (!process.waitFor(TERMINATE_WAIT_SECONDS, TimeUnit.SECONDS)) {
                log.warn("Process for job [{}] (pid [{}]) did not exit within {}s after forcible termination",
                        jobKey, process.pid(), TERMINATE_WAIT_SECONDS);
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

        for (var entry : remaining) {
            var process = entry.getValue().process();
            if (process.isAlive()) {
                log.warn("Terminating running job [{}] (pid [{}]) during executor shutdown",
                        entry.getKey(), process.pid());
                destroyProcessTree(process);
            }
        }

        var deadline = System.nanoTime() + STOP_DEADLINE_NANOS;

        for (var entry : remaining) {
            var process = entry.getValue().process();
            try {
                if (process.isAlive()) {
                    var waitNanos = deadline - System.nanoTime();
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

    private void destroyProcessTree(Process process) {
        try {
            var descendants = process.toHandle().descendants().collect(Collectors.toList());
            for (var descendant : descendants) {
                descendant.destroyForcibly();
            }
        }
        catch (UnsupportedOperationException ignored) {
            // Best effort if platform does not support process tree inspection
        }
        process.destroyForcibly();
    }

    private void parseEnvPassThrough(String rawConfig, Set<String> exact, List<String> prefixes) {
        if (rawConfig == null || rawConfig.isBlank()) {
            return;
        }

        for (var rawToken : rawConfig.split(",")) {
            var token = rawToken.trim();
            if (token.isEmpty()) {
                continue;
            }

            var starIdx = token.indexOf('*');
            if (starIdx >= 0) {
                if (starIdx == 0 || starIdx != token.length() - 1) {
                    var msg = String.format(
                            "Invalid [%s] pattern [%s]: only non-empty prefix wildcards ending with '*' are supported",
                            CONFIG_ENV_PASS_THROUGH, token);
                    log.error(msg);
                    throw new EStartup(msg);
                }
                var prefix = token.substring(0, starIdx);
                prefixes.add(IS_WINDOWS ? prefix.toUpperCase(Locale.ROOT) : prefix);
            }
            else {
                exact.add(IS_WINDOWS ? token.toUpperCase(Locale.ROOT) : token);
            }
        }
    }

    private boolean matchesEnvPassThrough(String key) {
        if (key == null || (envPassThroughExact.isEmpty() && envPassThroughPrefixes.isEmpty())) {
            return false;
        }

        var normalizedKey = IS_WINDOWS ? key.toUpperCase(Locale.ROOT) : key;

        if (envPassThroughExact.contains(normalizedKey)) {
            return true;
        }

        for (var prefix : envPassThroughPrefixes) {
            if (normalizedKey.startsWith(prefix)) {
                return true;
            }
        }

        return false;
    }
}
