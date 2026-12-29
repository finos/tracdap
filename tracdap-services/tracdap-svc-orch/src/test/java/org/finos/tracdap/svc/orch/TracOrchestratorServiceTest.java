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

package org.finos.tracdap.svc.orch;

import org.finos.tracdap.common.config.ConfigManager;
import org.finos.tracdap.common.exec.IBatchExecutor;
import org.finos.tracdap.common.plugin.PluginManager;
import org.finos.tracdap.svc.orch.service.JobManager;

import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.netty.channel.EventLoopGroup;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.io.Serializable;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;


public class TracOrchestratorServiceTest {

    @Test
    void jobManagerExecutor_sizeNameAndDelayedTaskShutdown() throws Exception {

        var pool = TracOrchestratorService.createJobManagerExecutor();

        try {
            Assertions.assertEquals(TracOrchestratorService.JOB_MANAGER_THREADS, pool.getCorePoolSize());
            Assertions.assertFalse(pool.getExecuteExistingDelayedTasksAfterShutdownPolicy());
            Assertions.assertFalse(pool.getContinueExistingPeriodicTasksAfterShutdownPolicy());

            var threadName = pool.submit(() -> Thread.currentThread().getName()).get(5, TimeUnit.SECONDS);
            Assertions.assertTrue(threadName.startsWith("orch-jobs"), "Unexpected thread name: " + threadName);

            var delayedRan = new AtomicBoolean(false);
            pool.schedule(() -> delayedRan.set(true), 2, TimeUnit.MINUTES);

            pool.shutdown();
            Assertions.assertTrue(pool.awaitTermination(2, TimeUnit.SECONDS));
            Assertions.assertFalse(delayedRan.get());
        }
        finally {
            pool.shutdownNow();
        }
    }

    @Test
    void doShutdown_drainsJobManagerBeforeClientAndExecutor() throws Exception {

        var events = Collections.synchronizedList(new ArrayList<String>());
        var service = mockServiceForShutdown(events);

        var taskStarted = new CountDownLatch(1);
        var allowTaskFinish = new CountDownLatch(1);

        Mockito.doAnswer(inv -> {
            events.add("jobManager.stop");
            allowTaskFinish.countDown();
            return null;
        }).when(service.jobManager).stop();

        service.jobManagerExecutor.submit(() -> {
            taskStarted.countDown();
            try {
                Assertions.assertTrue(allowTaskFinish.await(5, TimeUnit.SECONDS));
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            events.add("job-task-done");
        });

        Assertions.assertTrue(taskStarted.await(5, TimeUnit.SECONDS));

        var exitCode = service.doShutdown(Duration.ofSeconds(10));

        Assertions.assertEquals(0, exitCode);
        Assertions.assertEquals(
                List.of("server", "jobManager.stop", "job-task-done", "clientChannel", "batchExecutor.stop"),
                events);
    }

    @Test
    void doShutdown_capsJobPoolDrainSoExecutorStillStops() throws Exception {

        var events = Collections.synchronizedList(new ArrayList<String>());
        var service = mockServiceForShutdown(events);
        service.jobManagerShutdownCap = Duration.ofMillis(150);

        var taskStarted = new CountDownLatch(1);
        var taskInterrupted = new CountDownLatch(1);
        service.jobManagerExecutor.submit(() -> {
            taskStarted.countDown();
            try {
                Thread.sleep(30_000);
            }
            catch (InterruptedException e) {
                taskInterrupted.countDown();
                Thread.currentThread().interrupt();
            }
        });

        Assertions.assertTrue(taskStarted.await(5, TimeUnit.SECONDS));

        var exitCode = service.doShutdown(Duration.ofSeconds(5));

        Assertions.assertEquals(-1, exitCode);
        Assertions.assertTrue(taskInterrupted.await(2, TimeUnit.SECONDS));
        Assertions.assertTrue(events.contains("batchExecutor.stop"));
        Assertions.assertTrue(events.indexOf("jobManager.stop") < events.indexOf("batchExecutor.stop"));
    }

    @SuppressWarnings("unchecked")
    private static TracOrchestratorService mockServiceForShutdown(List<String> events) throws Exception {

        var service = new TracOrchestratorService(
                Mockito.mock(PluginManager.class),
                Mockito.mock(ConfigManager.class));

        service.server = Mockito.mock(Server.class);
        Mockito.when(service.server.shutdown()).thenAnswer(inv -> {
            events.add("server");
            return service.server;
        });
        Mockito.when(service.server.awaitTermination(Mockito.anyLong(), Mockito.any())).thenReturn(true);

        service.jobManager = Mockito.mock(JobManager.class);
        Mockito.doAnswer(inv -> {
            events.add("jobManager.stop");
            return null;
        }).when(service.jobManager).stop();

        service.jobManagerExecutor = TracOrchestratorService.createJobManagerExecutor();

        service.clientChannel = Mockito.mock(ManagedChannel.class);
        Mockito.when(service.clientChannel.shutdown()).thenAnswer(inv -> {
            events.add("clientChannel");
            return service.clientChannel;
        });
        Mockito.when(service.clientChannel.awaitTermination(Mockito.anyLong(), Mockito.any())).thenReturn(true);

        service.batchExecutor = (IBatchExecutor<? extends Serializable>) Mockito.mock(IBatchExecutor.class);
        Mockito.doAnswer(inv -> {
            events.add("batchExecutor.stop");
            return null;
        }).when(service.batchExecutor).stop();

        service.serviceGroup = mockEventLoopGroup();
        service.nettyGroup = mockEventLoopGroup();
        service.bossGroup = mockEventLoopGroup();

        return service;
    }

    private static EventLoopGroup mockEventLoopGroup() throws Exception {
        var group = Mockito.mock(EventLoopGroup.class);
        Mockito.when(group.awaitTermination(Mockito.anyLong(), Mockito.any())).thenReturn(true);
        return group;
    }
}
