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

import java.util.UUID;

import org.junit.Test;

import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;

public class TrieReadMergeResolverTest
{
    private static final TableId TABLE_ID = TableId.generate();

    /// As a node that restarted has it.
    private static final long STORED_DROP_TIME = 1700000000123000L;

    @Test
    public void testTableSchemaVersionHasDropTimesInMilliseconds()
    {
        for (long droppedTime : new long[]{ STORED_DROP_TIME + 1, STORED_DROP_TIME + 999 })
            assertEquals(version(STORED_DROP_TIME, false), version(droppedTime, false));
        for (long droppedTime : new long[]{ STORED_DROP_TIME - 1, STORED_DROP_TIME + 1000 })
            assertNotEquals(version(STORED_DROP_TIME, false), version(droppedTime, false));
    }

    @Test
    public void testTableSchemaVersionHasExactDropTimesOfColumnsAddedAgain()
    {
        assertEquals(version(STORED_DROP_TIME, true), version(STORED_DROP_TIME, true));
        for (long droppedTime : new long[]{ STORED_DROP_TIME - 1, STORED_DROP_TIME + 1, STORED_DROP_TIME + 999, STORED_DROP_TIME + 1000 })
            assertNotEquals(version(STORED_DROP_TIME, true), version(droppedTime, true));
    }

    private static UUID version(long droppedTime, boolean isAddedAgain)
    {
        TableMetadata.Builder table = TableMetadata.builder("ks", "tbl", TABLE_ID)
                                                   .partitioner(Murmur3Partitioner.instance)
                                                   .addPartitionKeyColumn("pk", Int32Type.instance)
                                                   .addRegularColumn("v", Int32Type.instance)
                                                   .recordColumnDrop(ColumnMetadata.regularColumn("ks", "tbl", "dropped", Int32Type.instance), droppedTime);
        if (isAddedAgain)
            table.addRegularColumn("dropped", Int32Type.instance);
        return TrieReadMergeResolver.tableSchemaVersion(table.build());
    }
}
