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

package org.apache.cassandra.index.json.search;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.BitSet;
import java.util.Collections;

import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexNotAvailableException;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.index.json.JsonCQLTester;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.JsonTableModel;
import org.apache.cassandra.index.json.ScanningJsonIndex;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A replica that can't use the index of a query has to say so. It must not return rows as if they matched.
 */
public class ReplicaWithoutIndexTest extends JsonCQLTester
{
    private static final String FILTER = "{\"filter\": {\"status\": \"new\"}}";
    private static final String SORT = "{\"filter\": {\"status\": \"new\"}, \"sort\": {\"price\": 1}}";

    private String index;

    @Before
    public void createTableWithIndex()
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + ScanningJsonIndex.class.getName() + '\'');
        execute("INSERT INTO %s (id, doc) VALUES ('a', '{\"status\": \"done\"}')");
    }

    private byte[] message(String expression) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            ReadCommand.serializer.serialize(parseReadCommand("SELECT * FROM %s WHERE expr(" + index + ", '" + expression + "')"), out,
                                             MessagingService.current_version);
            return out.toByteArray();
        }
    }

    private static PartitionRangeReadCommand received(byte[] message) throws IOException
    {
        return (PartitionRangeReadCommand) ReadCommand.serializer.deserialize(new DataInputBuffer(message), MessagingService.current_version);
    }

    private static boolean findsRows(ReadCommand command)
    {
        try (ReadExecutionController controller = command.executionController();
             UnfilteredPartitionIterator partitions = command.executeLocally(controller))
        {
            return partitions.hasNext();
        }
    }

    private void assertBothFail(byte[] filter, byte[] sort) throws IOException
    {
        PartitionRangeReadCommand filtered = received(filter);
        assertThatThrownBy(() -> findsRows(filtered)).isInstanceOf(IndexNotAvailableException.class);
        PartitionRangeReadCommand command = received(sort);
        SearchRequest sorted = new SearchRequest(command, Collections.singletonList(command.dataRange().keyRange()), null, null, NarrowSearch.NOT_FEW, SearchRequest.UNKNOWN_WORDS, 1, 0, new BitSet(), SearchRequest.ALL_ROWS, false, false);
        assertThatThrownBy(() -> ReplicaSearch.searchByPath(sorted, FBUtilities.getBroadcastAddressAndPort(), 0, Long.MAX_VALUE)).isInstanceOf(IndexNotAvailableException.class);
    }

    @Test
    public void testIndexIsNotRegistered() throws IOException
    {
        byte[] filter = message(FILTER);
        byte[] sort = message(SORT);
        assertThat(findsRows(received(filter))).isFalse();

        getCurrentColumnFamilyStore().indexManager.removeIndex(index);
        assertBothFail(filter, sort);
    }

    @Test
    public void testIndexIsNotBuilt() throws IOException
    {
        byte[] filter = message(FILTER);
        byte[] sort = message(SORT);
        SecondaryIndexManager indexes = getCurrentColumnFamilyStore().indexManager;
        indexes.makeIndexNonQueryable(indexes.getIndexByName(index), Index.Status.BUILD_FAILED);
        assertBothFail(filter, sort);
    }

    /**
     * Is dropped right after the expression of a query was made.
     */
    public static class DroppedJsonIndex extends ScanningJsonIndex
    {
        public DroppedJsonIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public JsonExpression customExpressionFor(TableMetadata table, ByteBuffer value)
        {
            JsonExpression expression = super.customExpressionFor(table, value);
            baseCfs.indexManager.removeIndex(getIndexMetadata().name);
            return expression;
        }
    }

    @Test
    public void testIndexIsDroppedDuringASortedQuery() throws Throwable
    {
        for (String query : new String[]{ "'" + SORT + "')", "'" + FILTER + "') ORDER BY embedding ANN OF [1, 2] LIMIT 5" })
        {
            createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text, embedding vector<float, 2>)");
            createIndex("CREATE CUSTOM INDEX ON %s (embedding) USING 'StorageAttachedIndex'");
            index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + DroppedJsonIndex.class.getName() + '\'');
            execute("INSERT INTO %s (id, doc, embedding) VALUES ('a', '{\"status\": \"new\"}', [1, 2])");
            assertInvalidMessage("index " + index + " not found", "SELECT * FROM %s WHERE expr(" + index + ", " + query);
        }
    }
}
