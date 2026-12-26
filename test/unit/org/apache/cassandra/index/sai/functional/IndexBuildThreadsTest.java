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

package org.apache.cassandra.index.sai.functional;

import java.nio.ByteBuffer;
import java.util.Random;
import java.util.concurrent.TimeUnit;

import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DataRateSpec;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.compaction.TableOperation;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.disk.StorageAttachedIndexWriter;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.service.StorageService;
import org.assertj.core.api.Assertions;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class IndexBuildThreadsTest extends SAITester
{
    private static final int KIB = 1 << 10;
    private static final String CREATE_INDEX = "CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'";
    private static final String UNCOMPRESSED = "{'enabled': false}";

    private int compactors;
    private int indexBuilders;

    @Before
    public void saveThreads()
    {
        compactors = DatabaseDescriptor.getConcurrentCompactors();
        indexBuilders = StorageService.instance.getConcurrentIndexBuilders();
    }

    @After
    public void restoreSettings()
    {
        setThroughput(0);
        StorageService.instance.setConcurrentIndexBuilders(indexBuilders);
        DatabaseDescriptor.setConcurrentCompactors(compactors);
    }

    @Test
    public void testMoreIndexBuildersThanCompactors()
    {
        createTableWithCompression(UNCOMPRESSED);
        for (int i = 0; i < 4; i++)
            writeSSTable(i, 128, 16 * KIB, 16 * KIB);
        DatabaseDescriptor.setConcurrentCompactors(1);
        StorageService.instance.setConcurrentIndexBuilders(4);

        // the limit keeps the builds running while they are counted
        setThroughput(1);
        String index = createIndexAsync(CREATE_INDEX);
        waitForAssert(() -> assertEquals(4, runningIndexBuilds()));

        setThroughput(0);
        waitForIndexQueryable(index);
    }

    @Test
    public void testFewerIndexBuildersThanCompactors()
    {
        createTableWithCompression(UNCOMPRESSED);
        for (int i = 0; i < 4; i++)
            writeSSTable(i, 128, 16 * KIB, 16 * KIB);
        DatabaseDescriptor.setConcurrentCompactors(2);
        StorageService.instance.setConcurrentIndexBuilders(1);

        setThroughput(1);
        String index = createIndexAsync(CREATE_INDEX);
        waitForAssert(() -> assertEquals(1, runningIndexBuilds()));

        // the other build was waiting for a thread
        StorageService.instance.setConcurrentIndexBuilders(2);
        waitForAssert(() -> assertEquals(2, runningIndexBuilds()));

        setThroughput(0);
        waitForIndexQueryable(index);
    }

    @Test
    public void testThroughputLimit()
    {
        createTableWithCompression(UNCOMPRESSED);
        for (int k = 0; k < 512; k++)
            insert(k, 0, 16 * KIB, 16 * KIB);
        flush();
        setThroughput(2);

        assertThrottled(buildMillis());
        assertEquals(512, execute("SELECT k FROM %s WHERE v >= 0").size());
    }

    @Test
    public void testThroughputLimitWithWidePartition()
    {
        createTableWithCompression(UNCOMPRESSED);
        writeSSTable(0, 512, 16 * KIB, 16 * KIB);
        setThroughput(2);

        assertThrottled(buildMillis());
        assertEquals(512, execute("SELECT k FROM %s WHERE v >= 0").size());
    }

    @Test
    public void testThroughputLimitCountsCompressedBytes()
    {
        // 64 MiB, of which an eighth can't be compressed
        createTableWithCompression("{'class': 'LZ4Compressor'}");
        writeSSTable(0, 512, 128 * KIB, 16 * KIB);
        setThroughput(2);

        assertThrottled(buildMillis());
    }

    @Test
    public void testThroughputLimitSetDuringBuild() throws Throwable
    {
        createTableWithCompression(UNCOMPRESSED);
        writeSSTable(0, 512, 16 * KIB, 16 * KIB);

        Injections.Barrier scanStarted = Injections.newBarrier("pause_index_build", 2, false)
                                                   .add(InvokePointBuilder.newInvokePoint().onClass(StorageAttachedIndexWriter.class).onMethod("startPartition"))
                                                   .build();
        Injections.inject(scanStarted);
        try
        {
            String index = createIndexAsync(CREATE_INDEX);
            waitForAssert(() -> assertEquals(1, scanStarted.getCount()));

            setThroughput(2);
            long start = System.nanoTime();
            scanStarted.countDown();
            waitForIndexQueryable(index);
            assertThrottled(millisSince(start));
        }
        finally
        {
            scanStarted.disable();
        }
    }

    @Test
    public void testThroughputLimitRemovedDuringBuild()
    {
        String index = startThrottledBuild();

        long start = System.nanoTime();
        setThroughput(0);
        waitForIndexQueryable(index);
        assertTrue(millisSince(start) < 15000);
    }

    @Test
    public void testLowThroughputLimitRaisedDuringBuild()
    {
        createTableWithCompression(UNCOMPRESSED);
        writeSSTable(0, 512, 16 * KIB, 16 * KIB);
        DatabaseDescriptor.getRawConfig().index_build_throughput = new DataRateSpec.LongBytesPerSecondBound("1KiB/s");
        String index = createThrottledIndex();

        long start = System.nanoTime();
        setThroughput(100);
        waitForIndexQueryable(index);
        assertTrue(millisSince(start) < 15000);
    }

    @Test
    public void testThroughputLimitWithoutRows()
    {
        createTable("CREATE TABLE %s (k int, c int, v int static, data blob static, PRIMARY KEY (k, c)) WITH compression = " + UNCOMPRESSED);
        disableCompaction();
        for (int k = 0; k < 2560; k++)
            execute("INSERT INTO %s (k, v, data) VALUES (?, ?, ?)", k, k, ByteBuffer.allocate(16 * KIB));
        flush();
        setThroughput(1);
        String index = createThrottledIndex();

        // the limit applies while the partitions are read, not only at the end of the sstable
        for (TableOperation operation : CompactionManager.instance.active.getTableOperations())
        {
            TableOperation.Progress progress = operation.getProgress();
            if (progress.operationType() == OperationType.INDEX_BUILD)
                assertTrue(progress.completed() < progress.total() / 2);
        }

        setThroughput(0);
        waitForIndexQueryable(index);
    }

    @Test
    public void testStopThrottledBuild()
    {
        String index = startThrottledBuild();

        CompactionManager.instance.stopCompaction(OperationType.INDEX_BUILD.name());
        waitForAssert(() -> assertEquals(0, runningIndexBuilds()));
        assertTrue(getNotQueryableIndexes().contains(index));
    }

    @Test
    public void testDropIndexOfThrottledBuild()
    {
        String index = startThrottledBuild();

        dropIndex("DROP INDEX %s." + index);
        waitForAssert(() -> assertEquals(0, runningIndexBuilds()));
    }

    /**
     * Starts a build of one wide partition that would take about 40 seconds with its limit.
     */
    private String startThrottledBuild()
    {
        createTableWithCompression(UNCOMPRESSED);
        writeSSTable(0, 2560, 16 * KIB, 16 * KIB);
        setThroughput(1);
        return createThrottledIndex();
    }

    private String createThrottledIndex()
    {
        String index = createIndexAsync(CREATE_INDEX);
        waitForAssert(() -> assertEquals(1, runningIndexBuilds()));
        Uninterruptibles.sleepUninterruptibly(3, TimeUnit.SECONDS);
        assertEquals(1, runningIndexBuilds());
        return index;
    }

    private void createTableWithCompression(String compression)
    {
        createTable("CREATE TABLE %s (k int, c int, v int, data blob, PRIMARY KEY (k, c)) WITH compression = " + compression);
        disableCompaction();
    }

    private void writeSSTable(int partition, int rows, int rowSize, int randomBytes)
    {
        for (int c = 0; c < rows; c++)
            insert(partition, c, rowSize, randomBytes);
        flush();
    }

    private void insert(int k, int c, int rowSize, int randomBytes)
    {
        ByteBuffer data = ByteBuffer.allocate(rowSize);
        byte[] random = new byte[randomBytes];
        new Random(31L * k + c).nextBytes(random);
        data.duplicate().put(random);
        execute("INSERT INTO %s (k, c, v, data) VALUES (?, ?, ?, ?)", k, c, c, data);
    }

    private static void setThroughput(int mebibytesPerSec)
    {
        StorageService.instance.setIndexBuildThroughputMebibytesPerSec(mebibytesPerSec);
    }

    private long buildMillis()
    {
        long start = System.nanoTime();
        createIndex(CREATE_INDEX);
        return millisSince(start);
    }

    private static long millisSince(long startNanos)
    {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
    }

    /**
     * 8 MiB at 2 MiB/s take 3 seconds, as the limiter lets a second's worth through at once.
     */
    private static void assertThrottled(long millis)
    {
        Assertions.assertThat(millis).isBetween(2500L, 15000L);
    }

    static long runningIndexBuilds()
    {
        return CompactionManager.instance.active.getTableOperations()
                                                .stream()
                                                .filter(operation -> operation.getProgress().operationType() == OperationType.INDEX_BUILD)
                                                .count();
    }
}
