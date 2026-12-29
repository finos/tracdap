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

import org.finos.tracdap.common.exec.BatchVolumeType;
import org.finos.tracdap.common.exec.ExecutorBasicTestSuite;
import org.finos.tracdap.common.metadata.UuidFactory;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;


public class LocalExecutorBasicTest extends ExecutorBasicTestSuite {

    private LocalUnisolatedExecutor localExecutor;

    @BeforeEach
    public void setupExecutor(@TempDir Path tempDir) throws Exception {

        var batchRoot = Files.createDirectory(tempDir.resolve("batches"));

        var executorProps = new Properties();
        executorProps.setProperty(AbstractLocalBatchExecutor.CONFIG_VENV_PATH, tempDir.normalize().toString());
        executorProps.setProperty(AbstractLocalBatchExecutor.CONFIG_BATCH_DIR, batchRoot.normalize().toString());

        localExecutor = new LocalUnisolatedExecutor(executorProps);
        executor = localExecutor;
        executor.start();
    }

    @Override
    protected boolean targetIsWindows() {

        return System.getProperty("os.name", "unknown").toLowerCase().startsWith("win");
    }

    @Test
    void deleteBatch_beforeSubmit() {

        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var batchState = localExecutor.createBatch(jobKey);
        var batchDir = Path.of(batchState.getBatchDir());

        batchState = localExecutor.addVolume(jobKey, batchState, "config", BatchVolumeType.CONFIG_VOLUME);
        batchState = localExecutor.addFile(
                jobKey, batchState, "config", "sys_config.json",
                "{}".getBytes(StandardCharsets.UTF_8));

        Assertions.assertTrue(Files.exists(batchDir.resolve("config").resolve("sys_config.json")));

        localExecutor.deleteBatch(jobKey, batchState);

        Assertions.assertFalse(Files.exists(batchDir));
    }

    @Test
    void deleteBatch_beforeSubmit_batchPersistRetainsDir(@TempDir Path tempDir) throws Exception {

        var batchRoot = Files.createDirectory(tempDir.resolve("batches"));

        var executorProps = new Properties();
        executorProps.setProperty(AbstractLocalBatchExecutor.CONFIG_VENV_PATH, tempDir.normalize().toString());
        executorProps.setProperty(AbstractLocalBatchExecutor.CONFIG_BATCH_DIR, batchRoot.normalize().toString());
        executorProps.setProperty(AbstractLocalBatchExecutor.CONFIG_BATCH_PERSIST, "true");

        var persistExecutor = new LocalUnisolatedExecutor(executorProps);
        persistExecutor.start();

        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var batchState = persistExecutor.createBatch(jobKey);
        var batchDir = Path.of(batchState.getBatchDir());

        batchState = persistExecutor.addVolume(jobKey, batchState, "config", BatchVolumeType.CONFIG_VOLUME);
        batchState = persistExecutor.addFile(
                jobKey, batchState, "config", "sys_config.json",
                "{}".getBytes(StandardCharsets.UTF_8));

        persistExecutor.deleteBatch(jobKey, batchState);

        Assertions.assertTrue(Files.exists(batchDir.resolve("config").resolve("sys_config.json")));
    }

    @Test
    void deleteBatch_unknownProcessHandleAndIdempotent() {

        var jobKey = UuidFactory.DEFAULT.allocate().toString();
        var batchState = localExecutor.createBatch(jobKey);
        var batchDir = Path.of(batchState.getBatchDir());

        batchState = localExecutor.addVolume(jobKey, batchState, "config", BatchVolumeType.CONFIG_VOLUME);
        batchState = localExecutor.addFile(
                jobKey, batchState, "config", "sys_config.json",
                "{}".getBytes(StandardCharsets.UTF_8));

        var detachedState = batchState.withPid(999_999L);

        localExecutor.deleteBatch(jobKey, detachedState);
        Assertions.assertFalse(Files.exists(batchDir));

        // Second call when sandbox directory is already gone should be a no-op
        localExecutor.deleteBatch(jobKey, detachedState);
        Assertions.assertFalse(Files.exists(batchDir));
    }
}
