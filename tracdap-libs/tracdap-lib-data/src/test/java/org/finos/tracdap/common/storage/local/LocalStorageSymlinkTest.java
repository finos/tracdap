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

package org.finos.tracdap.common.storage.local;

import org.finos.tracdap.common.async.Flows;
import org.finos.tracdap.common.data.DataContext;
import org.finos.tracdap.common.data.util.Bytes;
import org.finos.tracdap.common.exception.EStorageAccess;
import org.finos.tracdap.common.storage.IStorageManager;

import io.netty.util.concurrent.DefaultEventExecutor;
import io.netty.util.concurrent.DefaultThreadFactory;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.stream.Stream;


public class LocalStorageSymlinkTest {

    @TempDir
    Path tempDir;

    private Path storageRoot;
    private Path outsideDir;
    private Path outsideSecret;

    private BufferAllocator allocator;
    private DefaultEventExecutor eventExecutor;
    private DataContext dataContext;
    private LocalFileStorage storage;

    @BeforeEach
    void setup() throws Exception {

        storageRoot = Files.createDirectory(tempDir.resolve("root"));
        outsideDir = Files.createDirectory(tempDir.resolve("outside"));
        outsideSecret = outsideDir.resolve("secret.txt");
        Files.writeString(outsideSecret, "top-secret-data", StandardCharsets.UTF_8);

        var props = new Properties();
        props.put(IStorageManager.PROP_STORAGE_KEY, "TEST_STORAGE");
        props.put(LocalFileStorage.CONFIG_ROOT_PATH, storageRoot.toString());

        storage = new LocalFileStorage("TEST_STORAGE", props);
        allocator = new RootAllocator();
        eventExecutor = new DefaultEventExecutor(new DefaultThreadFactory("t-symlink-test"));
        dataContext = new DataContext(eventExecutor, allocator);
    }

    @AfterEach
    void tearDown() {

        storage.close();
        eventExecutor.shutdownGracefully().syncUninterruptibly();
        allocator.close();
    }

    private void assertAccessDenied(CompletableFuture<?> future) {

        var ex = Assertions.assertThrows(CompletionException.class, future::join);
        Assertions.assertInstanceOf(EStorageAccess.class, ex.getCause());
    }

    @Test
    void fileSymlink_readAndStatRejected() throws Exception {

        Files.createSymbolicLink(storageRoot.resolve("evil.txt"), outsideSecret);

        assertAccessDenied(storage.exists("evil.txt", dataContext).toCompletableFuture());
        assertAccessDenied(storage.stat("evil.txt", dataContext).toCompletableFuture());
        assertAccessDenied(storage.size("evil.txt", dataContext).toCompletableFuture());
        assertAccessDenied(storage.ls(".", dataContext).toCompletableFuture());
        assertAccessDenied(storage.rm("evil.txt", dataContext).toCompletableFuture());
        assertAccessDenied(storage.readChunk("evil.txt", 0, 4, dataContext).toCompletableFuture());
        Assertions.assertTrue(Files.exists(outsideSecret));

        var readFuture = Flows.fold(
                storage.reader("evil.txt", dataContext),
                (acc, buf) -> { buf.close(); return acc; },
                null).toCompletableFuture();
        assertAccessDenied(readFuture);
    }

    private void assertWriteRejected(String storagePath, String content) {

        var signal = new CompletableFuture<Long>();
        var writer = storage.writer(storagePath, signal, dataContext);
        var buf = Bytes.copyToBuffer(content.getBytes(StandardCharsets.UTF_8), allocator);

        try {
            Flows.publish(Stream.of(buf)).subscribe(writer);
            assertAccessDenied(signal);
        }
        finally {
            if (buf.refCnt() > 0)
                buf.close();
        }
    }

    @Test
    void fileSymlink_writeRejectedAndTargetUnmodified() throws Exception {

        Files.createSymbolicLink(storageRoot.resolve("evil.txt"), outsideSecret);

        assertWriteRejected("evil.txt", "overwritten");
        Assertions.assertEquals("top-secret-data", Files.readString(outsideSecret, StandardCharsets.UTF_8));
    }

    @Test
    void danglingSymlink_writeRejectedAndTargetNotCreated() throws Exception {

        var outsideTarget = outsideDir.resolve("created_by_escape.txt");
        Files.createSymbolicLink(storageRoot.resolve("dangling.txt"), outsideTarget);

        assertWriteRejected("dangling.txt", "escaped");
        Assertions.assertFalse(Files.exists(outsideTarget));
    }

    @Test
    void dirSymlink_operationsRejectedAndTargetUntouched() throws Exception {

        Files.createSymbolicLink(storageRoot.resolve("linked_dir"), outsideDir);

        assertAccessDenied(storage.exists("linked_dir/secret.txt", dataContext).toCompletableFuture());
        assertAccessDenied(storage.stat("linked_dir/secret.txt", dataContext).toCompletableFuture());
        assertAccessDenied(storage.ls("linked_dir", dataContext).toCompletableFuture());
        assertAccessDenied(storage.mkdir("linked_dir/subdir", true, dataContext).toCompletableFuture());
        assertAccessDenied(storage.rm("linked_dir/secret.txt", dataContext).toCompletableFuture());
        assertAccessDenied(storage.rmdir("linked_dir", dataContext).toCompletableFuture());

        var readFuture = Flows.fold(
                storage.reader("linked_dir/secret.txt", dataContext),
                (acc, buf) -> { buf.close(); return acc; },
                null).toCompletableFuture();
        assertAccessDenied(readFuture);

        assertWriteRejected("linked_dir/secret.txt", "overwritten");

        Assertions.assertTrue(Files.exists(outsideSecret));
        Assertions.assertEquals("top-secret-data", Files.readString(outsideSecret, StandardCharsets.UTF_8));
        Assertions.assertFalse(Files.exists(outsideDir.resolve("subdir")));
    }

    @Test
    void directReaderOnSymlink_rejectedAtOpen() throws Exception {

        var linkPath = Files.createSymbolicLink(storageRoot.resolve("race_read.txt"), outsideSecret);
        var reader = new LocalFileReader(
                storageRoot, "race_read.txt", linkPath,
                dataContext,
                new LocalStorageErrors("TEST_STORAGE"));

        var readFuture = Flows.fold(
                reader,
                (acc, buf) -> { buf.close(); return acc; },
                null).toCompletableFuture();
        assertAccessDenied(readFuture);
    }

    @Test
    void directWriterOnSymlink_rejectedAtOpen() throws Exception {

        var linkPath = Files.createSymbolicLink(storageRoot.resolve("race.txt"), outsideSecret);
        var signal = new CompletableFuture<Long>();
        var writer = new LocalFileWriter(
                storageRoot, "race.txt", linkPath, signal,
                dataContext.eventLoopExecutor(),
                new LocalStorageErrors("TEST_STORAGE"));
        var buf = Bytes.copyToBuffer("race-overwrite".getBytes(StandardCharsets.UTF_8), allocator);

        try {
            Flows.publish(Stream.of(buf)).subscribe(writer);
            // Queue a trailing completion to confirm failed doStart() sets gotError and ignores it cleanly
            writer.onComplete();
            assertAccessDenied(signal);
        }
        finally {
            if (buf.refCnt() > 0)
                buf.close();
        }

        Assertions.assertEquals("top-secret-data", Files.readString(outsideSecret, StandardCharsets.UTF_8));
    }

    @Test
    void symlinkInsideRoot_alsoRejected() throws Exception {

        var realFile = storageRoot.resolve("real.txt");
        Files.writeString(realFile, "hello", StandardCharsets.UTF_8);
        Files.createSymbolicLink(storageRoot.resolve("alias.txt"), realFile);

        assertAccessDenied(storage.stat("alias.txt", dataContext).toCompletableFuture());
        assertAccessDenied(storage.readChunk("alias.txt", 0, 5, dataContext).toCompletableFuture());
    }
}
