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
package org.apache.cassandra.index.sai.iterators;

import org.junit.Test;

import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.PartitionIterators;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterators;
import org.apache.cassandra.index.sai.SAITester;

public class KeyRangeTermIteratorTest extends SAITester
{
    /**
     * A caller that closes both the result and a filter over it doesn't make the index unusable for the next queries.
     */
    @Test
    public void testCloseTwice()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, a int)");
        createIndex("CREATE CUSTOM INDEX ON %s(a) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (k, a) VALUES (1, 1)");
        flush();

        String query = "SELECT k FROM %s WHERE a = 1";
        ReadCommand command = parseReadCommand(query);
        try (ReadExecutionController controller = command.executionController();
             UnfilteredPartitionIterator partitions = command.executeLocally(controller);
             PartitionIterator filtered = UnfilteredPartitionIterators.filter(partitions, command.nowInSec()))
        {
            PartitionIterators.consume(filtered);
        }

        assertRows(execute(query), row(1));
        execute("INSERT INTO %s (k, a) VALUES (2, 1)");
        flush();
        assertRowsIgnoringOrder(execute(query), row(1), row(2));
    }
}
