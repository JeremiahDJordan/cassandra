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

package org.apache.cassandra.index.sai.json;

import java.util.Set;
import java.util.concurrent.TimeUnit;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterables;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.virtual.VirtualKeyspace;
import org.apache.cassandra.db.virtual.VirtualKeyspaceRegistry;
import org.apache.cassandra.db.virtual.VirtualTable;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.JsonSAITester;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.virtual.IndexesSystemView;
import org.apache.cassandra.index.sai.virtual.SSTablesSystemView;
import org.apache.cassandra.index.sai.virtual.StorageAttachedIndexTables;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.sstable.SSTableRewriter;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.PathUtils;

import static org.apache.cassandra.schema.SchemaConstants.VIRTUAL_VIEWS;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * JSON indexes in the virtual tables of attached indexes, alone and beside another index.
 */
public class JsonIndexSystemViewsTest extends SegmentsOfSSTablesTester
{
    private static final String INDEXES = "SELECT column_name, is_queryable, is_building, is_string, analyzer, indexed_sstable_count, sstable_count, cell_count, " +
                                          "per_table_disk_size, per_column_disk_size FROM system_views.indexes WHERE keyspace_name = '" + KEYSPACE + "' AND index_name = ?";
    private static final String COLUMN_INDEXES = "SELECT column_name, is_queryable, is_building, is_string, analyzer FROM system_views.sai_column_indexes " +
                                                 "WHERE keyspace_name = '" + KEYSPACE + "' AND index_name = ?";

    @BeforeClass
    public static void setUpClass()
    {
        JsonSAITester.setUpClass();
        VirtualKeyspaceRegistry.instance.register(new VirtualKeyspace(VIRTUAL_VIEWS, ImmutableList.<VirtualTable>builder()
                                                                                                    .add(new IndexesSystemView(VIRTUAL_VIEWS), new SSTablesSystemView(VIRTUAL_VIEWS))
                                                                                                    .addAll(StorageAttachedIndexTables.getAll(VIRTUAL_VIEWS))
                                                                                                    .build()));
    }

    @Before
    public void connectToMetrics() throws Exception
    {
        startJMXServer();
        createMBeanServerConnection();
    }

    private UntypedResultSet sstables(String table, String columns, String index)
    {
        return execute("SELECT " + columns + " FROM system_views." + table + " WHERE keyspace_name = '" + KEYSPACE + "' AND index_name = ?", index);
    }

    private void assertStatus(String index, String... expected)
    {
        Object[][] rows = new Object[expected.length][];
        for (int i = 0; i < expected.length; i++)
            rows[i] = row(expected[i]);
        assertRowsIgnoringOrder(sstables("sstable_indexes", "status", index), rows);
    }

    private long bytesOfFiles()
    {
        long bytes = 0;
        for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
        {
            for (File file : files())
            {
                if (file.name().startsWith(sstable.descriptor.filenamePart()) && file.name().contains('+' + index + '+'))
                    bytes += file.length();
            }
        }
        return bytes;
    }

    private void assertIndex(int sstables, long documents)
    {
        assertRows(execute(INDEXES, index), row("doc", true, false, null, null, sstables, sstables, documents, null, bytesOfFiles()));
    }

    @Test
    public void testIndexBesideAnother()
    {
        createTableWithSegments(0);
        String other = createIndex("CREATE CUSTOM INDEX ON %s (other) USING 'StorageAttachedIndex'");
        assertIndex(0, 0);
        assertRows(execute(COLUMN_INDEXES, index), row("doc", true, false, null, null));

        write(0, 2);
        assertIndex(0, 0);
        flush();
        assertIndex(1, ROWS / 2);
        write(1, 2);
        flush();
        assertIndex(2, ROWS);
        assertThat(bytesOfFiles()).isPositive();
        // an sstable without documents, and one without the other column, count as indexed and have no row
        execute("INSERT INTO %s (id, other) VALUES ('none', 'none')");
        flush();
        assertIndex(3, ROWS);
        assertStatus(index, "ready", "ready");
        assertStatus(other, "ready", "ready", "ready");
        execute("INSERT INTO %s (id, doc) VALUES ('only', '{}')");
        flush();
        assertRows(execute("SELECT indexed_sstable_count, sstable_count FROM system_views.indexes WHERE keyspace_name = '" + KEYSPACE + "' AND index_name = ?", other), row(4, 4));
        assertStatus(other, "ready", "ready", "ready");
        waitForAssert(() -> assertMetric("SSTablesWithoutIndex", other, 0));
        waitForAssert(() -> assertMetric("SSTablesWithoutIndex", index, 0));

        compact();
        assertIndex(1, ROWS + 1);
        waitForAssert(() -> assertMetric("SSTablesWithoutIndex", other, 0));
        assertMetric("SSTablesWithoutIndex", index, 0);
        assertEmpty(sstables("sstable_index_segments", "sstable_name", index));
        SSTableReader sstable = Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables());
        String version = Iterables.getOnlyElement(sstables("sstable_indexes", "format_version", other)).getString("format_version");
        for (String table : new String[]{ "sstable_indexes", "sai_sstable_indexes" })
        {
            assertRows(sstables(table, "sstable_name, table_name, column_name, format_version, cell_count, min_row_id, max_row_id, start_token, end_token, " +
                                       "per_table_disk_size, per_column_disk_size", index),
                       row(sstable.getFilename(), currentTable(), "doc", version, ROWS + 1L, null, null, sstable.getFirst().getToken().toString(), sstable.getLast().getToken().toString(),
                           null, bytesOfFiles()));
        }

        dropIndex("DROP INDEX %s." + index);
        assertEmpty(execute(INDEXES, index));
        assertEmpty(sstables("sstable_indexes", "status", index));
        assertStatus(other, "ready");
    }

    @Test
    public void testAnalyzersOfPaths()
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() +
                            "' WITH OPTIONS = {'text_paths': 'title, tags, body', 'index_analyzer': 'english', " +
                            "'index_analyzer.tags': 'whitespace', 'index_analyzer.body': 'standard', 'query_analyzer.body': 'english'}");
        for (String table : new String[]{ "indexes", "sai_column_indexes" })
            assertRows(sstables(table, "analyzer", index), row("english, body: standard, tags: whitespace"));
    }

    @Test
    public void testAnalyzerAndTruncate()
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text, other text)");
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'text', 'index_analyzer': 'whitespace'}");
        write(0, 1);
        flush();
        for (String table : new String[]{ "indexes", "sai_column_indexes" })
            assertRows(sstables(table, "analyzer", index), row("whitespace"));
        truncate(false);
        assertRows(execute("SELECT indexed_sstable_count, cell_count, per_column_disk_size FROM system_views.indexes WHERE keyspace_name = '" + KEYSPACE + "' AND index_name = ?", index),
                   row(0, 0L, 0L));
        assertEmpty(sstables("sstable_indexes", "status", index));
    }

    /**
     * An sstable has no index until the first build has made it.
     */
    @Test
    public void testSSTableThatIsMissing() throws Throwable
    {
        for (Class<?> type : new Class<?>[]{ JsonIndex.class, StorageAttachedIndex.class })
        {
            createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text, other text)");
            write(0, 1);
            flush();
            Injections.Barrier build = type == JsonIndex.class ? hold(JsonIndexGroup.class, "buildInitially") : hold(StorageAttachedIndex.class, "startInitialBuild");
            String building = createIndexAsync("CREATE CUSTOM INDEX ON %s (doc) USING '" + type.getName() + '\'');
            await(build);
            assertRows(execute("SELECT is_building, indexed_sstable_count, sstable_count, cell_count FROM system_views.indexes WHERE keyspace_name = '" + KEYSPACE + "' AND index_name = ?", building),
                       row(true, 0, 1, 0L));
            assertRows(sstables("sstable_indexes", "status, format_version, cell_count, per_column_disk_size", building), row("missing", null, null, null));
            // it has no status
            assertEmpty(sstables("sai_sstable_indexes", "sstable_name", building));
            assertMetric("SSTablesWithoutIndex", building, 1);
            build.countDown();
            waitForIndexQueryable(building);
            assertStatus(building, "ready");
            assertMetric("SSTablesWithoutIndex", building, 0);
        }
    }

    @Test
    public void testDamagedSSTable() throws Throwable
    {
        createTableWithSegments(2);
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        Injections.Barrier build = hold(JsonIndexBuilder.class, "build", "SSTableReader", "long");
        damage("JsonMeta.db", Damage.WRONG_FOOTER);
        // finds one at a time
        SSTableReader damaged = table.getLiveSSTables().iterator().next();
        assertThat(table.indexManager.validateSSTableAttachedIndexes(Set.of(damaged), false, true)).isFalse();
        await(build);
        assertStatus(index, "damaged", "ready");
        assertMetric("SSTablesWithoutIndex", index, 1);
        for (String views : new String[]{ "indexes", "sai_column_indexes" })
            assertRows(sstables(views, "is_building", index), row(true));
        assertRows(execute("SELECT indexed_sstable_count, sstable_count FROM system_views.indexes WHERE keyspace_name = '" + KEYSPACE + "' AND index_name = ?", index), row(1, 2));
        build.countDown();
        waitForAssert(() -> assertStatus(index, "ready", "ready"), 60, TimeUnit.SECONDS);
        waitForAssert(() -> assertRows(sstables("indexes", "is_building", index), row(false)));
    }

    /**
     * Searches read the sources until the compaction has ended.
     */
    @Test
    public void testCompactionThatOpensItsResultEarly() throws Throwable
    {
        int interval = DatabaseDescriptor.getSSTablePreemptiveOpenIntervalInMiB();
        DatabaseDescriptor.setSSTablePreemptiveOpenIntervalInMiB(1);
        try
        {
            createTableWithSegments(2);
            Injections.Barrier opened = Injections.newBarrier("hold_opened_result", 2, false)
                                                  .add(InvokePointBuilder.newInvokePoint().onClass(SSTableRewriter.class).onMethod("doPrepare").atInvoke("prepareToCommit"))
                                                  .build();
            Injections.inject(opened);
            Thread compaction = new Thread(this::compact);
            compaction.start();
            await(opened);
            assertRows(execute("SELECT indexed_sstable_count, sstable_count, cell_count FROM system_views.indexes WHERE keyspace_name = '" + KEYSPACE + "' AND index_name = ?", index),
                       row(2, 2, (long) ROWS));
            assertStatus(index, "ready", "ready");
            assertMetric("SSTablesWithoutIndex", index, 0);
            opened.countDown();
            compaction.join();
            assertIndex(1, ROWS);
        }
        finally
        {
            DatabaseDescriptor.setSSTablePreemptiveOpenIntervalInMiB(interval);
        }
    }

    @Test
    public void testSSTableThatIsRefused()
    {
        createTableWithSegments(2);
        int limit = SSTableSegmentWriter.maxRows;
        SSTableSegmentWriter.maxRows = ROWS - 1;
        try
        {
            compact();
            assertStatus(index, "refused");
            assertMetric("SSTablesWithoutIndex", index, 1);
        }
        finally
        {
            SSTableSegmentWriter.maxRows = limit;
        }
        rebuild();
        assertStatus(index, "ready");
        assertIndex(1, ROWS);
        assertMetric("SSTablesWithoutIndex", index, 0);
    }

    private long metric(String name, String index)
    {
        return ((Number) getMetricValue(objectName(name, KEYSPACE, currentTable(), index, "IndexMetrics"))).longValue();
    }

    private void assertMetric(String name, String index, long expected)
    {
        assertThat(metric(name, index)).as(name).isEqualTo(expected);
    }

    @Test
    public void testMetrics() throws Throwable
    {
        createTableWithSegments(0);
        String other = createIndex("CREATE CUSTOM INDEX ON %s (other) USING 'StorageAttachedIndex'");
        assertMetric("MemtableOnHeapIndexBytes", index, 0);
        write(0, 2);
        long half = metric("MemtableOnHeapIndexBytes", index) + metric("MemtableOffHeapIndexBytes", index);
        write(1, 2);
        // the bytes are at least those of the names, which are all different
        assertThat(half).isGreaterThan(ROWS * 2);
        assertThat(metric("MemtableOnHeapIndexBytes", index) + metric("MemtableOffHeapIndexBytes", index)).isGreaterThan(half);
        assertMetric("DiskUsedBytes", index, 0);

        flush();
        // the memtable is given back when nobody reads it any more
        waitForAssert(() -> assertThat(metric("MemtableOnHeapIndexBytes", index) + metric("MemtableOffHeapIndexBytes", index)).isZero());
        assertMetric("DiskUsedBytes", index, bytesOfFiles());
        // the size is known now
        Injections.Counter lengths = Injections.newCounter("lengths_of_files").add(InvokePointBuilder.newInvokePoint().onClass(PathUtils.class).onMethod("tryGetLength")).build();
        Injections.inject(lengths);
        lengths.reset();
        for (String name : new String[]{ "DiskUsedBytes", "SSTableCellCount", "SSTablesWithoutIndex" })
            metric(name, index);
        assertThat(lengths.get()).isZero();
        metric("DiskUsedBytes", other);
        assertThat(lengths.get()).isPositive();
        assertMetric("SSTableCellCount", index, ROWS);

        dropIndex("DROP INDEX %s." + index);
        for (String name : new String[]{ "DiskUsedBytes", "SSTableCellCount", "SSTablesWithoutIndex", "MemtableOnHeapIndexBytes", "MemtableOffHeapIndexBytes" })
        {
            assertMetricDoesNotExist(objectName(name, KEYSPACE, currentTable(), index, "IndexMetrics"));
            assertMetricExists(objectName(name, KEYSPACE, currentTable(), other, "IndexMetrics"));
        }
    }

    @Test
    public void testIndexThatIsCreatedAgain()
    {
        createTableWithSegments(1);
        String create = "CREATE CUSTOM INDEX " + index + " ON %s (doc) USING '" + JsonIndex.class.getName() + '\'';
        dropIndex("DROP INDEX %s." + index);
        createIndex(create);
        assertIndex(1, ROWS);
        assertMetric("DiskUsedBytes", index, bytesOfFiles());
        assertMetric("SSTableCellCount", index, ROWS);

        String table = currentTable();
        dropTable("DROP TABLE %s");
        assertEmpty(execute(INDEXES, index));
        assertEmpty(sstables("sstable_indexes", "status", index));
        assertMetricDoesNotExist(objectName("DiskUsedBytes", KEYSPACE, table, index, "IndexMetrics"));
    }

    @Test
    public void testWithoutMetrics()
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.SAI_INDEX_METRICS_ENABLED, false))
        {
            createTableWithSegments(1);
            assertMetricDoesNotExist(objectName("DiskUsedBytes", KEYSPACE, currentTable(), index, "IndexMetrics"));
            assertIndex(1, ROWS);
            dropIndex("DROP INDEX %s." + index);
            assertEmpty(execute(INDEXES, index));
        }
    }
}
