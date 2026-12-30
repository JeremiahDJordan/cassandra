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

package org.apache.cassandra.service.reads.trie;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import com.google.common.collect.Lists;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.EncodedRows;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.junit.Assert.assertEquals;

public class TrieRowsEncoderTest extends CQLTester
{
    @Test
    public void testPartitionsWithOnlyStaticRowInSeveralResponses() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        List<DecoratedKey> keys = new ArrayList<>();
        for (int pk = 0; pk < 4; pk++)
        {
            execute("INSERT INTO %s (pk, s) VALUES (?, ?)", pk, 10 * pk);
            keys.add(getCurrentColumnFamilyStore().decorateKey(Int32Type.instance.decompose(pk)));
        }
        Collections.sort(keys);

        TrieRowsEncoder encoder = encoder(false);
        PartitionPosition minimum = currentTableMetadata().partitioner.getMinimumToken().minKeyBound();
        encoder.add(read(new Range<>(minimum, keys.get(1))));
        encoder.add(read(new Range<>(keys.get(1), keys.get(3))));

        List<List<ByteBuffer>> expected = new ArrayList<>();
        for (DecoratedKey key : keys)
        {
            int pk = Int32Type.instance.compose(key.getKey());
            expected.add(Arrays.asList(key.getKey(), null, Int32Type.instance.decompose(10 * pk)));
        }
        assertEquals(expected, encoder.build(null));
    }

    @Test
    public void testEmptyAndMissingValuesOfFirstRow() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s text static, v text, w text, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        execute("INSERT INTO %s (pk, ck, v) VALUES (0, 0, '')");
        execute("INSERT INTO %s (pk, ck, w) VALUES (0, 1, '')");
        PartitionPosition minimum = currentTableMetadata().partitioner.getMinimumToken().minKeyBound();
        TrieRowsEncoder encoder = encoder(false);
        encoder.add(read(new Range<>(minimum, minimum)));
        EncodedRows rows = encoder.build(null);
        assertEquals(2, rows.size());
        ByteBuffer empty = ByteBufferUtil.EMPTY_BYTE_BUFFER;
        ByteBuffer pk = Int32Type.instance.decompose(0);
        assertEquals(Arrays.asList(pk, Int32Type.instance.decompose(0), null, empty, null), rows.get(0));
        assertEquals(Arrays.asList(pk, Int32Type.instance.decompose(1), null, null, empty), rows.get(1));
    }

    @Test
    public void testSizeBeforeLastRowInOtherOrder() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        execute("INSERT INTO %s (pk, ck, v) VALUES (0, 0, 'short')");
        execute("INSERT INTO %s (pk, ck, v) VALUES (0, 1, 'the value of this row is longer')");
        PartitionPosition minimum = currentTableMetadata().partitioner.getMinimumToken().minKeyBound();
        for (int[] rowOrder : new int[][]{ { 0, 1 }, { 1, 0 }, { 0 }, {} })
        {
            TrieRowsEncoder encoder = encoder(true);
            encoder.add(read(new Range<>(minimum, minimum)));
            EncodedRows rows = encoder.build(rowOrder);
            long sizeBeforeLastRow = 0;
            for (int i = 0; i < rows.size() - 1; i++)
            {
                for (ByteBuffer value : rows.get(i))
                    sizeBeforeLastRow += value.remaining();
            }
            assertEquals(sizeBeforeLastRow, rows.dataSizeBeforeLastRow());
        }
    }

    private TrieRowsEncoder encoder(boolean keepsRows)
    {
        TableMetadata metadata = currentTableMetadata();
        return new TrieRowsEncoder(metadata, Lists.newArrayList(metadata.allColumnsInSelectOrder()), ProtocolVersion.CURRENT, keepsRows);
    }

    private TrieReadResponse.TrieDataResponse read(Range<PartitionPosition> range)
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata metadata = cfs.metadata();
        ReadCommand command = PartitionRangeReadCommand.create(metadata, FBUtilities.nowInSeconds(), ColumnFilter.all(metadata), RowFilter.none(),
                                                               DataLimits.NONE, DataRange.forKeyRange(range));
        try (ReadExecutionController controller = command.executionController(false))
        {
            return TrieLocalReadExecutor.executeData(command, cfs, controller);
        }
    }
}
