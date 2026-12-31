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

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.TreeSet;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.index.json.JsonCQLTester;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.service.reads.sorted.RowKey;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The rows of a table with a clustering column, whose keys come from the test.
 */
public class UnorderedRowsTest extends JsonCQLTester
{
    private static final int PARTITIONS = 3;
    private static final int ROWS = 20;

    private final TreeSet<RowKey> keys = new TreeSet<>();

    @Before
    public void writeRows()
    {
        createTable("CREATE TABLE %s (k int, c int, PRIMARY KEY (k, c))");
        for (int k = 0; k < PARTITIONS; k++)
        {
            for (int c = 0; c < ROWS; c++)
            {
                execute("INSERT INTO %s (k, c) VALUES (?, ?)", k, c);
                keys.add(RowKey.of(getCurrentColumnFamilyStore().decorateKey(Int32Type.instance.decompose(k)), Clustering.make(Int32Type.instance.decompose(c)),
                                   currentTableMetadata().comparator));
            }
        }
    }

    @After
    public void deleteInjections()
    {
        Injections.deleteAll();
    }

    /**
     * @param maxKeys the search fails when it wants more of them
     */
    private UnorderedRows rows(ReadCommand command, ReadExecutionController controller, int maxKeys)
    {
        Iterator<RowKey> next = keys.iterator();
        return new UnorderedRows(getCurrentColumnFamilyStore(), command, controller)
        {
            private int count;

            @Override
            protected Entry nextEntry()
            {
                assertThat(++count).isLessThanOrEqualTo(maxKeys);
                return next.hasNext() ? new Entry(next.next(), null) : null;
            }
        };
    }

    private static int clustering(UnfilteredRowIterator partition)
    {
        return Int32Type.instance.compose(partition.next().clustering().bufferAt(0));
    }

    /**
     * Each partition comes once, also when its rows aren't read to the end.
     */
    @Test
    public void testPartitionsThatAreClosedEarly() throws Throwable
    {
        for (boolean isSlow : new boolean[]{ false, true })
        {
            if (isSlow)
                SlowRows.inject();
            for (int taken = 0; taken <= ROWS; taken++)
            {
                List<Integer> partitions = new ArrayList<>();
                ReadCommand command = parseReadCommand("SELECT * FROM %s");
                try (ReadExecutionController controller = command.executionController(); UnorderedRows rows = rows(command, controller, Integer.MAX_VALUE))
                {
                    while (rows.hasNext())
                    {
                        try (UnfilteredRowIterator partition = rows.next())
                        {
                            partitions.add(Int32Type.instance.compose(partition.partitionKey().getKey()));
                            for (int c = 0; c < taken; c++)
                                assertThat(clustering(partition)).isEqualTo(c);
                        }
                    }
                }
                assertThat(partitions).hasSize(PARTITIONS).doesNotHaveDuplicates();
            }
        }
    }

    /**
     * A search that needs 10 rows of a large partition doesn't ask for the others.
     */
    @Test
    public void testRowsBehindTheLimit() throws Throwable
    {
        for (boolean isSlow : new boolean[]{ false, true })
        {
            if (isSlow)
                SlowRows.inject();
            ReadCommand command = parseReadCommand("SELECT * FROM %s LIMIT 10");
            try (ReadExecutionController controller = command.executionController(); UnorderedRows rows = rows(command, controller, 10);
                 UnfilteredRowIterator partition = rows.next())
            {
                for (int c = 0; c < 10; c++)
                    assertThat(clustering(partition)).isEqualTo(c);
            }
        }
    }
}
