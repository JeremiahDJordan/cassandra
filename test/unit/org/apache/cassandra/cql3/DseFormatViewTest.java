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
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RegularAndStaticColumns;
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
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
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
