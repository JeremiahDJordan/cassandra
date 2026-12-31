/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.io.filesystem;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;

import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.io.filesystem.NetworkFileSystem.OpenByPath;
import org.assertj.core.api.Assertions;
import org.assertj.core.api.ThrowableAssert;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class NetworkFileSystemTest
{
    private static final String TERMS = "da-1-bti-SAI+ed+idx+TermsData.db";
    private static final String KEYS = "da-1-bti-SAI+ga+1+idx+Keys.db";
    private static final String DATA = "da-1-bti-Data.db";
    private static final String LOG = "da_txn_flush_1.log";

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    private final NetworkFileSystem fileSystem = new NetworkFileSystem(FileSystems.getDefault());
    private Path directory;

    @Before
    public void setUp() throws IOException
    {
        fileSystem.setOpenByPath(OpenByPath.ALLOWED);
        directory = fileSystem.getPath(folder.getRoot().getPath());
        for (String name : List.of(TERMS, KEYS, DATA, LOG))
            Files.write(directory.resolve(name), new byte[1 << 15]);
    }

    @Test
    public void testKinds()
    {
        assertEquals("SAI TermsData.db", NetworkFileSystem.kindOf(TERMS));
        assertEquals("SAI TermsData.db", NetworkFileSystem.kindOf("nb-3g7k_0yqb_2-big-SAI_an_index_TermsData.db"));
        assertEquals("SAI Keys.db", NetworkFileSystem.kindOf(KEYS));
        assertEquals("Data.db", NetworkFileSystem.kindOf(DATA));
        for (String name : List.of(LOG, "CommitLog-7-1766707200000.log", "manifest.json", "Keys.db"))
            assertNull(name, NetworkFileSystem.kindOf(name));
    }

    /**
     * As a storage that only knows handles has the files.
     */
    @Test
    public void testOpenByPath() throws IOException
    {
        fileSystem.setOpenByPath(OpenByPath.REFUSED);
        for (String name : List.of(TERMS, KEYS))
        {
            Path file = directory.resolve(name);
            assertRefused(name, () -> FileChannel.open(file));
            assertRefused(name, () -> Files.newInputStream(file));
            Path ofHandle = fileSystem.ofHandle(file);
            FileChannel.open(ofHandle).close();
            assertRefused(name, () -> FileChannel.open(ofHandle));
        }
        FileChannel.open(directory.resolve(DATA)).close();
        Path marker = directory.resolve("da-1-bti-SAI+ed+idx+ColumnComplete.db");
        Files.write(marker, new byte[]{ 7 });
        assertArrayEquals(new byte[]{ 7 }, Files.readAllBytes(marker));

        // until they are on the storage
        fileSystem.setFinished(file -> false);
        FileChannel.open(directory.resolve(KEYS)).close();
    }

    @Test
    public void testRefusals() throws IOException
    {
        for (String name : List.of(TERMS, KEYS, DATA))
        {
            try (FileChannel channel = FileChannel.open(directory.resolve(name)))
            {
                assertRefused(name, () -> channel.map(FileChannel.MapMode.READ_ONLY, 0, 10));
            }
        }
        for (String name : List.of(TERMS, KEYS))
        {
            Path file = directory.resolve(name);
            assertRefused(name, () -> FileChannel.open(file, StandardOpenOption.WRITE));
            assertRefused(name, () -> Files.write(file, new byte[1], StandardOpenOption.APPEND));

            Files.move(file, directory.resolve("moved"));
            Files.move(directory.resolve("moved"), file);
            fileSystem.setRefusesRename(true);
            assertRefused(name, () -> Files.move(file, directory.resolve("moved")));
            assertRefused("moved", () -> Files.move(directory.resolve("moved"), file));
            fileSystem.setRefusesRename(false);

            Files.delete(file);
            try (FileChannel channel = FileChannel.open(file, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE))
            {
                channel.write(ByteBuffer.allocate(10));
                assertRefused(name, () -> channel.truncate(5));
            }
            assertEquals(10, Files.size(file));
        }
    }

    @Test
    public void testOtherFilesAreWritten() throws IOException
    {
        Files.write(directory.resolve(DATA), new byte[1], StandardOpenOption.APPEND);
        try (FileChannel channel = FileChannel.open(directory.resolve(LOG), StandardOpenOption.READ, StandardOpenOption.WRITE))
        {
            channel.truncate(10);
            assertEquals(10, channel.map(FileChannel.MapMode.READ_ONLY, 0, 10).remaining());
        }
    }

    private StorageReads.Recording readsAt(long... positions) throws IOException
    {
        try (FileChannel channel = FileChannel.open(directory.resolve(KEYS)))
        {
            fileSystem.reads.start();
            for (long position : positions)
                channel.read(ByteBuffer.allocate(100), position);
            return fileSystem.reads.stop();
        }
    }

    @Test
    public void testReadsAndRequests() throws Exception
    {
        // the last one is after the end
        StorageReads.Recording recording = readsAt(0, 200, (1 << 12) - 1, 5000, 1 << 15);
        assertEquals(4, recording.reads().size());
        assertEquals(0, recording.requests(StorageReads.Request.LENGTH));

        fileSystem.reads.start();
        assertTrue(Files.exists(directory.resolve(KEYS)));
        assertEquals(1 << 15, Files.size(directory.resolve(KEYS)));
        try (FileChannel channel = FileChannel.open(directory.resolve(KEYS)))
        {
            assertEquals(1 << 15, channel.size());
        }
        assertEquals(1 << 15, Files.size(directory.resolve(LOG)));
        recording = fileSystem.reads.stop();
        assertEquals(1, recording.requests(StorageReads.Request.EXISTS));
        assertEquals(2, recording.requests(StorageReads.Request.LENGTH));
    }

    @Test
    public void testReadsInSequence()
    {
        List<StorageReads.Read> reads = new ArrayList<>();
        // three at the same time, one that starts in the middle of them, and one after all
        for (long[] times : new long[][]{ { 0, 10 }, { 1, 11 }, { 2, 12 }, { 5, 15 }, { 15, 25 } })
            reads.add(new StorageReads.Read("Data.db", "reader", times[0], times[1], 1, NetworkFileSystem.Layer.SLOW));
        assertEquals(2, StorageReads.inSequence(reads));
        assertEquals(0, StorageReads.inSequence(List.of()));
    }

    private static void assertRefused(String name, ThrowableAssert.ThrowingCallable call)
    {
        Assertions.assertThatThrownBy(call).isInstanceOf(UnsupportedOperationException.class).hasMessageContaining(name);
    }
}
