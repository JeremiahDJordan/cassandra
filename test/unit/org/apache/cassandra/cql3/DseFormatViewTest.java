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

package org.apache.cassandra.cql3;

import java.util.Arrays;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.view.DseFormatViews;
import org.apache.cassandra.db.view.View;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.ViewMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * CQL doesn't show the hidden columns of a view in DSE's format, and the reads of its rows query its hidden and required
 * columns, as DSE does.
 */
public class DseFormatViewTest extends ViewAbstractTest
{
    @Test
    public void testHiddenColumnsNotInCql() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v int, a int, PRIMARY KEY (k, c))");
        String view = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, c FROM %s WHERE k IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, k)");
        DseFormatViews.toDseFormat(KEYSPACE, view);
        assertThat(Schema.instance.getTableMetadata(KEYSPACE, view).getColumn(ColumnIdentifier.getInterned(".v", true)).isHidden()).isTrue();

        execute("INSERT INTO %s (k, c, v, a) VALUES (1, 2, 3, 4)");
        UntypedResultSet all = execute("SELECT * FROM " + KEYSPACE + '.' + view);
        assertRows(all, row(2, 1));
        assertColumnNames(all, "c", "k");
        assertRows(execute("SELECT JSON * FROM " + KEYSPACE + '.' + view), row("{\"c\": 2, \"k\": 1}"));
        for (String query : Arrays.asList("SELECT \".v\" FROM %s",
                                          "SELECT * FROM %s WHERE \".v\" = 3 ALLOW FILTERING",
                                          "SELECT * FROM %s WHERE c = 2 ORDER BY \".v\" DESC"))
            assertInvalidMessage("Undefined column name \".v\"", String.format(query, KEYSPACE + '.' + view));

        String create = Schema.instance.getKeyspaceMetadata(KEYSPACE).views.getNullable(view).toCqlString(false, false);
        assertThat(create).contains("AS\n    SELECT c, k\n    FROM " + KEYSPACE + '.' + currentTable() + "\n    WHERE k IS NOT NULL AND c IS NOT NULL\n")
                          .doesNotContain("\".");

        // a view loaded with its hidden columns builds its SELECT of the base table without them
        View loaded = new View(Schema.instance.getKeyspaceMetadata(KEYSPACE).views.getNullable(view), getCurrentColumnFamilyStore());
        assertThat(loaded.matchesViewFilter(Util.dk(ByteBufferUtil.bytes(1)), BTreeRow.emptyRow(Clustering.make(ByteBufferUtil.bytes(2))), FBUtilities.nowInSeconds())).isTrue();
    }

    @Test
    public void testColumnFilters() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v int, a int, b int, PRIMARY KEY (k, c))");
        String filtered;
        String filteredSelected;
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.MV_ALLOW_FILTERING_NONKEY_COLUMNS_UNSAFE, true))
        {
            filtered = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, c, v, b FROM %s WHERE k IS NOT NULL AND c IS NOT NULL AND a = 1 PRIMARY KEY (k, c)");
            filteredSelected = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, c, a, b FROM %s WHERE k IS NOT NULL AND c IS NOT NULL AND a = 1 PRIMARY KEY (c, k)");
        }
        String keyed = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, c, v, a, b FROM %s WHERE k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k, c)");
        // as a node that doesn't know the hidden columns builds it
        TableMetadata before = Schema.instance.getTableMetadata(KEYSPACE, filtered);
        ColumnFilter sent = ColumnFilter.selection(before, RegularAndStaticColumns.of(before.getColumn(ColumnIdentifier.getInterned("b", false))), false);
        for (String view : Arrays.asList(filtered, filteredSelected, keyed))
            DseFormatViews.toDseFormat(KEYSPACE, view);

        // a projection queries the hidden and required columns of the view
        assertThat(queried("SELECT b FROM %s", filtered)).containsExactlyInAnyOrder(".a", "b");
        assertThat(queried("SELECT b FROM %s WHERE k = 1", filtered)).containsExactlyInAnyOrder(".a", "b");
        assertThat(queried("SELECT b FROM %s", filteredSelected)).containsExactlyInAnyOrder("a", "b");
        assertThat(queried("SELECT a FROM %s", keyed)).containsExactlyInAnyOrder(".v", "a");

        // a key-only read and a count query every column
        assertThat(filter("SELECT k, c FROM %s", filtered).isWildcard()).isTrue();
        assertThat(filter("SELECT COUNT(*) FROM %s", keyed).isWildcard()).isTrue();

        // a filter received without them is used as sent
        TableMetadata metadata = Schema.instance.getTableMetadata(KEYSPACE, filtered);
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            ColumnFilter.serializer.serialize(sent, out, MessagingService.current_version);
            ColumnFilter received = ColumnFilter.serializer.deserialize(new DataInputBuffer(out.getData()), MessagingService.current_version, metadata);
            assertThat(names(received.queriedColumns())).containsExactly("b");
        }
    }

    /**
     * A view row that a read repair left without its required cell, with a tombstone and a cell with a TTL, compacted
     * with the sstable of the full row once the TTL has passed, keeps the tombstone, in a DSE mode and in NONE.
     */
    @Test
    public void testFragmentCompactedWithFullRow() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v int, a int, b int, PRIMARY KEY (k, c))");
        String view = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, c, v, a, b FROM %s WHERE k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL PRIMARY KEY (k, c, v)");
        DseFormatViews.toDseFormat(KEYSPACE, view);
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(view);
        cfs.disableAutoCompaction();
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        // the history table has DSE's columns in the DSE modes
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.COMPACTION_HISTORY_ENABLED, false))
        {
            int k = 0;
            for (StorageCompatibilityMode purgeMode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.DSE_6_8, StorageCompatibilityMode.NONE })
            {
                DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
                k++;
                execute("INSERT INTO %s (k, c, v, a, b) VALUES (?, 1, 1, 1, 1)", k);
                flush(KEYSPACE, view);
                writeFragment(cfs, k);
                flush(KEYSPACE, view);

                Thread.sleep(4000);
                DatabaseDescriptor.setStorageCompatibilityMode(purgeMode);
                CompactionManager.instance.submitUserDefined(cfs, cfs.getLiveSSTables().stream().map(sstable -> sstable.descriptor).collect(Collectors.toList()),
                                                             cfs.gcBefore(FBUtilities.nowInSeconds())).get();
                assertRows(execute("SELECT a, b FROM " + KEYSPACE + '.' + view + " WHERE k = ?", k), row(null, null));
            }
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
    }

    /**
     * The view builder gives a view in DSE's format the hidden cells of base columns it doesn't select, also those
     * older than the base row's marker.
     */
    @Test
    public void testBuildHiddenCellOlderThanRowMarker() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, a int, b int, PRIMARY KEY (k, c))");
        execute("INSERT INTO %s (k, c, a) VALUES (1, 1, 1) USING TIMESTAMP 10");
        execute("UPDATE %s USING TIMESTAMP 5 SET b = 1 WHERE k = 1 AND c = 1");
        flush();
        String view = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, c, a FROM %s WHERE k IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, k)");
        DseFormatViews.toDseFormat(KEYSPACE, view);

        Keyspace keyspace = Keyspace.open(KEYSPACE);
        ColumnFamilyStore viewCfs = keyspace.getColumnFamilyStore(view);
        viewCfs.truncateBlocking();
        SystemKeyspace.setViewRemoved(KEYSPACE, view);
        keyspace.viewManager.getByName(view).build();
        waitForViewBuild(view);
        Row row = Util.getOnlyRowUnfiltered(Util.cmd(viewCfs, 1).build());
        assertThat(row.getCell(viewCfs.metadata().getColumn(ColumnIdentifier.getInterned(".b", true)))).isNotNull();
    }

    /**
     * A row of a view in DSE's format with live cells and without its required cell, as a read repair writes it, once
     * the rest of its row is gone: reads in NONE leave it out; DSE, and this release in a DSE mode, return it.
     */
    @Test
    public void testRowWithoutRequiredCell() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v int, a int, b int, PRIMARY KEY (k, c))");
        String view = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, c, v, a, b FROM %s WHERE k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL PRIMARY KEY (k, c, v)");
        DseFormatViews.toDseFormat(KEYSPACE, view);
        TableMetadata metadata = Schema.instance.getTableMetadata(KEYSPACE, view);
        Row.Builder fragment = BTreeRow.unsortedBuilder();
        fragment.newRow(Clustering.make(Int32Type.instance.decompose(1), Int32Type.instance.decompose(1)));
        fragment.addCell(BufferCell.live(metadata.getColumn(ColumnIdentifier.getInterned("a", false)), FBUtilities.timestampMicros(), Int32Type.instance.decompose(2)));
        new Mutation(PartitionUpdate.singleRowUpdate(metadata, metadata.partitioner.decorateKey(Int32Type.instance.decompose(1)), fragment.build())).apply();

        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        try
        {
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
            assertEmpty(execute("SELECT * FROM " + KEYSPACE + '.' + view + " WHERE k = 1"));
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
            assertRows(execute("SELECT k, c, v, a FROM " + KEYSPACE + '.' + view + " WHERE k = 1"), row(1, 1, 1, 2));
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
    }

    /**
     * A view of DSE's format with two regular base columns in its key, in either order, has an entry for a base row
     * with both and none for a row without one of them, whatever the writes that led there.
     */
    @Test
    public void testTwoRegularColumnsInKey() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v int, a int, b int, PRIMARY KEY (k, c))");
        String va = createTwoKeyView("v", "a");
        String av = createTwoKeyView("a", "v");

        execute("INSERT INTO %s (k, c, v, a) VALUES (1, 1, 1, 1)");
        execute("INSERT INTO %s (k, c, v) VALUES (2, 1, 1)");
        execute("INSERT INTO %s (k, c, b) VALUES (3, 1, 1)");
        execute("INSERT INTO %s (k, c, v) VALUES (4, 1, 1)");
        execute("UPDATE %s SET v = 2 WHERE k = 4 AND c = 1");
        execute("INSERT INTO %s (k, c, a) VALUES (5, 1, 1)");
        execute("UPDATE %s SET a = 2 WHERE k = 5 AND c = 1");
        execute("INSERT INTO %s (k, c, v) VALUES (6, 1, 1)");
        execute("DELETE v FROM %s WHERE k = 6 AND c = 1");
        execute("INSERT INTO %s (k, c, a) VALUES (7, 1, 1)");
        execute("DELETE a FROM %s WHERE k = 7 AND c = 1");
        execute("INSERT INTO %s (k, c, v, a) VALUES (8, 1, 1, 1)");
        execute("DELETE a FROM %s WHERE k = 8 AND c = 1");
        execute("INSERT INTO %s (k, c, v, a) VALUES (9, 1, 1, 1)");
        execute("UPDATE %s SET v = 2 WHERE k = 9 AND c = 1");
        execute("INSERT INTO %s (k, c, v, a) VALUES (10, 1, 1, 1)");
        execute("UPDATE %s SET v = 2, a = null WHERE k = 10 AND c = 1");
        execute("INSERT INTO %s (k, c, v, a) VALUES (11, 1, 1, 1)");
        execute("UPDATE %s SET a = 2, v = null WHERE k = 11 AND c = 1");
        execute("INSERT INTO %s (k, c, v) VALUES (12, 1, 1)");
        execute("UPDATE %s SET a = 5, v = null WHERE k = 12 AND c = 1");
        execute("INSERT INTO %s (k, c, v) VALUES (13, 1, 1)");
        execute("UPDATE %s SET a = 5 WHERE k = 13 AND c = 1");
        execute("INSERT INTO %s (k, c, v) VALUES (14, 1, 1)");
        execute("UPDATE %s SET v = 2, a = 5 WHERE k = 14 AND c = 1");
        execute("INSERT INTO %s (k, c, v) VALUES (15, 1, 1)");
        execute("DELETE FROM %s WHERE k = 15 AND c = 1");
        execute("INSERT INTO %s (k, c, a) VALUES (16, 1, 1)");
        execute("DELETE FROM %s WHERE k = 16 AND c = 1");
        waitForViewMutations();

        assertRowsIgnoringOrder(execute("SELECT k, v, a FROM %s"),
                                row(1, 1, 1), row(2, 1, null), row(3, null, null), row(4, 2, null), row(5, null, 2),
                                row(6, null, null), row(7, null, null), row(8, 1, null), row(9, 2, 1), row(10, 2, null),
                                row(11, null, 2), row(12, null, 5), row(13, 1, 5), row(14, 2, 5));
        for (String view : Arrays.asList(va, av))
            assertRowsIgnoringOrder(execute("SELECT k, v, a FROM " + KEYSPACE + '.' + view),
                                    row(1, 1, 1), row(9, 2, 1), row(13, 1, 5), row(14, 2, 5));
    }

    /**
     * A view key column set to an empty value over its deleted or expired value, in a memtable or an sstable: in NONE
     * the view row gets every cell of the base row, as with another value; in a DSE mode, as on DSE, only the changed
     * ones.
     */
    @Test
    public void testEmptyKeyValueOverDeadKeyCell() throws Throwable
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        try
        {
            for (StorageCompatibilityMode writeMode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.NONE, StorageCompatibilityMode.DSE_6_8 })
            {
                DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
                createTable("CREATE TABLE %s (k int, c int, v text, b int, PRIMARY KEY (k, c))");
                String view = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, c, v, b FROM %s WHERE k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k, c)");
                DseFormatViews.toDseFormat(KEYSPACE, view);
                execute("INSERT INTO %s (k, c, b) VALUES (2, 1, 10) USING TIMESTAMP 10");
                execute("UPDATE %s USING TTL 1 AND TIMESTAMP 20 SET v = 'x' WHERE k = 2 AND c = 1");
                execute("INSERT INTO %s (k, c, v, b) VALUES (3, 1, 'x', 10) USING TIMESTAMP 10");
                execute("DELETE v FROM %s USING TIMESTAMP 20 WHERE k = 3 AND c = 1");
                execute("INSERT INTO %s (k, c, v, b) VALUES (4, 1, 'x', 10) USING TIMESTAMP 10");
                execute("DELETE v FROM %s USING TIMESTAMP 20 WHERE k = 4 AND c = 1");
                flush();
                execute("INSERT INTO %s (k, c, v, b) VALUES (1, 1, 'x', 10) USING TIMESTAMP 10");
                execute("DELETE v FROM %s USING TIMESTAMP 20 WHERE k = 1 AND c = 1");
                Thread.sleep(2000);

                DatabaseDescriptor.setStorageCompatibilityMode(writeMode);
                execute("UPDATE %s USING TIMESTAMP 30 SET v = '' WHERE k = 1 AND c = 1");
                execute("UPDATE %s USING TIMESTAMP 30 SET v = '' WHERE k = 2 AND c = 1");
                execute("UPDATE %s USING TIMESTAMP 30 SET v = 'y' WHERE k = 3 AND c = 1");
                execute("UPDATE %s USING TIMESTAMP 30 SET v = '' WHERE k = 4 AND c = 1");
                waitForViewMutations();
                Integer b = writeMode == StorageCompatibilityMode.NONE ? 10 : null;
                assertRowsIgnoringOrder(execute("SELECT v, k, c, b FROM " + KEYSPACE + '.' + view),
                                        row("", 1, 1, b), row("", 2, 1, b), row("y", 3, 1, 10), row("", 4, 1, b));
            }
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
    }

    // CQL doesn't create views with several regular base columns in their key
    private String createTwoKeyView(String first, String second) throws Throwable
    {
        String view = createViewName();
        TableMetadata base = currentTableMetadata();
        TableMetadata metadata = TableMetadata.builder(KEYSPACE, view)
                                              .kind(TableMetadata.Kind.VIEW)
                                              .addPartitionKeyColumn("k", Int32Type.instance)
                                              .addClusteringColumn("c", Int32Type.instance)
                                              .addClusteringColumn(first, Int32Type.instance)
                                              .addClusteringColumn(second, Int32Type.instance)
                                              .build();
        WhereClause where = WhereClause.parse("k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL AND a IS NOT NULL");
        ViewMetadata dse = DseFormatViews.dseFormat(base, new ViewMetadata(base.id, base.name, false, where, metadata));
        Schema.instance.transform(schema -> {
            KeyspaceMetadata keyspace = schema.getNullable(KEYSPACE);
            return schema.withAddedOrUpdated(keyspace.withSwapped(keyspace.views.with(dse)));
        });
        waitForViewBuild(view);
        return view;
    }

    // what a read repair writes when the replica missed a deletion of a and an update of b with a TTL of 3 seconds
    private static void writeFragment(ColumnFamilyStore cfs, int k)
    {
        TableMetadata metadata = cfs.metadata();
        long timestamp = FBUtilities.timestampMicros();
        long now = FBUtilities.nowInSeconds();
        Row.Builder fragment = BTreeRow.unsortedBuilder();
        fragment.newRow(Clustering.make(Int32Type.instance.decompose(1), Int32Type.instance.decompose(1)));
        fragment.addCell(BufferCell.tombstone(metadata.getColumn(ColumnIdentifier.getInterned("a", false)), timestamp, now));
        fragment.addCell(BufferCell.expiring(metadata.getColumn(ColumnIdentifier.getInterned("b", false)), timestamp, 3, now, Int32Type.instance.decompose(2)));
        new Mutation(PartitionUpdate.singleRowUpdate(metadata, metadata.partitioner.decorateKey(Int32Type.instance.decompose(k)), fragment.build())).apply();
    }

    private static Set<String> queried(String query, String view)
    {
        return names(filter(query, view).queriedColumns());
    }

    private static Set<String> names(RegularAndStaticColumns columns)
    {
        return StreamSupport.stream(columns.spliterator(), false).map(column -> column.name.toString()).collect(Collectors.toSet());
    }

    private static ColumnFilter filter(String query, String view)
    {
        SelectStatement select = (SelectStatement) QueryProcessor.parseStatement(String.format(query, KEYSPACE + '.' + view))
                                                                 .prepare(ClientState.forInternalCalls());
        return select.getQuery(QueryOptions.DEFAULT, FBUtilities.nowInSeconds()).columnFilter();
    }
}
