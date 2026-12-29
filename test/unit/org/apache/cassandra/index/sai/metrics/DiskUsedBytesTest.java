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

package org.apache.cassandra.index.sai.metrics;

import java.util.ArrayList;
import java.util.List;

import javax.management.ObjectName;

import org.junit.Test;

import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.PathUtils;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Tests the size of the indexes on disk, and that it doesn't take a request to the file system for each file each time.
 */
public class DiskUsedBytesTest extends AbstractMetricsTest
{
    private void createTableWithRows()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, i int, t text, a text, v vector<float, 2>)");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s (i) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s (t) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s (a) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        if (Version.current(KEYSPACE).onOrAfter(Version.JVECTOR_EARLIEST))
            createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'StorageAttachedIndex'");
        for (int sstable = 0; sstable < 3; sstable++)
            flushRows(sstable);
    }

    private void flushRows(int sstable)
    {
        for (int i = 0; i < 10; i++)
            execute("INSERT INTO %s (k, i, t, a, v) VALUES (?, ?, ?, ?, ?)", 10 * sstable + i, i, "t" + i, "some words " + i, vector(i + 1f, 1f));
        flush();
    }

    private long diskUsedBytes()
    {
        return ((Number) getMetricValue(objectNameNoIndex("DiskUsedBytes", KEYSPACE, currentTable(), TableStateMetrics.TABLE_STATE_METRIC_TYPE))).longValue();
    }

    private List<File> liveIndexFiles()
    {
        List<File> files = new ArrayList<>();
        for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
        {
            for (Component component : sstable.components())
            {
                if (component.name().startsWith(Version.SAI_DESCRIPTOR))
                    files.add(sstable.descriptor.fileFor(component));
            }
        }
        return files;
    }

    private long lengthOfFiles()
    {
        long length = 0;
        for (File file : liveIndexFiles())
            length += file.length();
        return length;
    }

    /**
     * The size is that of the files, and another read of it asks the file system for nothing.
     */
    private void assertSizeIsKept(Injections.Counter requests)
    {
        assertEquals(lengthOfFiles(), diskUsedBytes());
        requests.reset();
        long size = diskUsedBytes();
        assertEquals(0, requests.get());
        assertEquals(lengthOfFiles(), size);
    }

    /**
     * @return a counter of the requests to the file system for the files and directories of the table, whatever they ask for
     */
    static Injections.Counter countRequests(String table) throws Throwable
    {
        Injections.Counter.CounterBuilder requests = Injections.newCounter("requests_" + table);
        requests.lastActionBuilder().conditions().when("$1.toString().contains(\"" + table + "\")");
        for (String method : new String[]{ "exists", "isDirectory", "isFile", "size", "tryGetLength", "tryGetLastModified", "list", "tryList", "listPaths", "newReadChannel", "newReadWriteChannel" })
            requests.add(InvokePointBuilder.newInvokePoint().onClass(PathUtils.class).onMethod(method));
        Injections.Counter counter = requests.build();
        Injections.inject(counter);
        return counter;
    }

    @Test
    public void testLengthsAreReadOnce() throws Throwable
    {
        createTableWithRows();
        long length = lengthOfFiles();
        assertTrue(length > 0);
        assertEquals(length, diskUsedBytes());

        Injections.Counter reads = countRequests(currentTable());
        // the counter works
        assertTrue(liveIndexFiles().get(0).exists());
        assertEquals(1, reads.get());
        reads.reset();
        List<ObjectName> metrics = new ArrayList<>();
        metrics.add(objectNameNoIndex("DiskUsedBytes", KEYSPACE, currentTable(), TableStateMetrics.TABLE_STATE_METRIC_TYPE));
        metrics.add(objectNameNoIndex("DiskPercentageOfBaseTable", KEYSPACE, currentTable(), TableStateMetrics.TABLE_STATE_METRIC_TYPE));
        metrics.add(objectNameNoIndex("DiskUsedBytes", KEYSPACE, currentTable(), IndexGroupMetrics.INDEX_GROUP_METRICS_TYPE));
        getCurrentColumnFamilyStore().indexManager.listIndexes()
                                                  .forEach(index -> metrics.add(objectName("DiskUsedBytes", KEYSPACE, currentTable(), index.getIndexMetadata().name, "IndexMetrics")));
        for (ObjectName metric : metrics)
            assertTrue(metric.toString(), ((Number) getMetricValue(metric)).doubleValue() > 0);
        assertEquals(length, diskUsedBytes());
        assertEquals(0, reads.get());

        // only the files of the new sstable, and whether its empty completion marker exists
        int files = liveIndexFiles().size();
        flushRows(3);
        reads.reset();
        diskUsedBytes();
        assertEquals(liveIndexFiles().size() - files + 1, reads.get());
        assertEquals(lengthOfFiles(), diskUsedBytes());
    }

    @Test
    public void testChangesOfIndexes() throws Throwable
    {
        createTableWithRows();
        Injections.Counter requests = countRequests(currentTable());
        assertSizeIsKept(requests);

        rebuildTableIndexes();
        assertSizeIsKept(requests);

        createTable("CREATE TABLE %s (k int PRIMARY KEY, i int, t text, a text, v vector<float, 2>, empty int)");
        disableCompaction();
        flushRows(0);
        createIndex("CREATE CUSTOM INDEX ON %s (empty) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s (i) USING 'StorageAttachedIndex'");
        requests = countRequests(currentTable());
        assertSizeIsKept(requests);
        long ofOne = diskUsedBytes();
        String second = createIndex("CREATE CUSTOM INDEX ON %s (t) USING 'StorageAttachedIndex'");
        assertTrue(diskUsedBytes() > ofOne);
        assertSizeIsKept(requests);
        dropIndex("DROP INDEX %s." + second);
        assertEquals(ofOne, diskUsedBytes());

        flushRows(1);
        compact();
        waitForAssert(() -> assertEquals(lengthOfFiles(), diskUsedBytes()));
        assertSizeIsKept(requests);
    }

    @Test
    public void testFileThatCannotBeRead() throws Throwable
    {
        createTableWithRows();
        long length = lengthOfFiles();
        File file = null;
        for (File each : liveIndexFiles())
        {
            if (each.length() > 0)
                file = each;
        }
        long missing = file.length();
        File moved = new File(file.path() + ".moved");
        file.move(moved);
        assertEquals(length - missing, diskUsedBytes());
        moved.move(file);
        assertEquals(length, diskUsedBytes());
        assertSizeIsKept(countRequests(currentTable()));
    }
}
