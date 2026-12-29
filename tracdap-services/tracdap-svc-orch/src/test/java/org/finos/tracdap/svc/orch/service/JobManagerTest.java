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

package org.finos.tracdap.svc.orch.service;

import org.finos.tracdap.common.cache.IJobCache;
import org.finos.tracdap.common.cache.IJobCacheManager;
import org.finos.tracdap.common.plugin.PluginRegistry;
import org.finos.tracdap.config.PlatformConfig;
import org.finos.tracdap.config.PluginConfig;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.time.Duration;
import java.util.concurrent.ScheduledExecutorService;


public class JobManagerTest {

    @ParameterizedTest
    @ValueSource(strings = { CacheStatus.RESULTS_SAVED, CacheStatus.READY_FOR_CLEANUP })
    @SuppressWarnings("unchecked")
    void cleanUpJobUsesExecutorTicketDuration(String status) {

        var cacheManager = Mockito.mock(IJobCacheManager.class);
        Mockito.when(cacheManager.getCache(JobManager.JOB_CACHE_NAME, JobState.class))
                .thenReturn(Mockito.mock(IJobCache.class));

        var registry = new PluginRegistry();
        registry.addSingleton(JobProcessor.class, Mockito.mock(JobProcessor.class));
        registry.addSingleton(ScheduledExecutorService.class, Mockito.mock(ScheduledExecutorService.class));
        registry.addSingleton(IJobCacheManager.class, cacheManager);

        var config = PlatformConfig.newBuilder()
                .setJobCache(PluginConfig.newBuilder()
                        .putProperties(JobManager.TICKET_DURATION_CONFI_KEY, "15"))
                .setExecutor(PluginConfig.newBuilder()
                        .putProperties(JobManager.TICKET_DURATION_CONFI_KEY, "180"))
                .build();

        var jobManager = new JobManager(config, registry);
        var op = jobManager.getNextOperation("JOB-1", 1, status);

        Assertions.assertEquals("clean_up_job", op.operationName);
        Assertions.assertEquals(Duration.ofSeconds(180), op.timeout);
    }
}
