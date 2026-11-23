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
package org.apache.cassandra.index.sai.cql;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.AbstractReadCommandBuilder;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.partitions.FilteredPartition;
import org.apache.cassandra.index.sai.SAITester;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Null elements of an IN filter. The coordinators of this version leave them out of the filter or reject them (see
 * SingleColumnRestriction and MultiColumnRestriction), but a coordinator of Apache Cassandra 5.0 sends them to the
 * replicas: a null element matches nothing, and doesn't hide the elements after it.
 */
public class InNullElementsTest extends SAITester
{
    private static final ByteBuffer ONE = Int32Type.instance.decompose(1);
    private static final ByteBuffer TWO = Int32Type.instance.decompose(2);

    /**
     * A filter with null elements, as a replica receives it from an Apache Cassandra 5.0 coordinator, on an indexed
     * and on an unindexed column, alone and with a restriction on another index.
     * <p>
     * With the other index the filter isn't strict: the replica relaxes it for that coordinator and returns a superset
     * of the matching rows, while strict filtering, when required, returns exactly the matching rows.
     */
    @Test
    public void testReplicaFilterWithNullElements() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int, u int, w int)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(w) USING 'StorageAttachedIndex'");
        for (int i = 0; i < 4; i++)
            execute("INSERT INTO %s (pk, v, u, w) VALUES (?, ?, ?, 1)", i, i, i);

        beforeAndAfterFlush(() -> {
            assertReplicaFilter(Arrays.asList(ONE, TWO), 1, 2);
            assertReplicaFilter(Arrays.asList(ONE, null), 1);
            assertReplicaFilter(Arrays.asList(null, ONE), 1);
            assertReplicaFilter(Arrays.asList(ONE, null, TWO), 1, 2);
            assertReplicaFilter(Arrays.asList(null, null, TWO), 2);
            assertReplicaFilter(Arrays.asList((ByteBuffer) null));
        });
    }

    private void assertReplicaFilter(List<ByteBuffer> elements, Integer... expected)
    {
        Set<Integer> expectedKeys = new TreeSet<>(Arrays.asList(expected));
        ByteBuffer packed = ListType.getInstance(Int32Type.instance, false).pack(elements);
        for (String column : new String[]{ "v", "u" })
        {
            for (boolean withOtherIndex : new boolean[]{ false, true })
            {
                String filter = String.format("%s IN %s%s", column, elements, withOtherIndex ? " AND w = 1" : "");
                for (boolean strict : new boolean[]{ true, false })
                {
                    AbstractReadCommandBuilder builder = Util.cmd(getCurrentColumnFamilyStore())
                                                             .filterOn(column, Operator.IN, packed.duplicate());
                    if (withOtherIndex)
                        builder.filterOn("w", Operator.EQ, 1);
                    ReadCommand command = builder.build();
                    assertEquals(filter, !withOtherIndex, command.rowFilter().isStrict());
                    if (strict)
                        command.requireStrictFiltering();
                    Set<Integer> keys = new TreeSet<>();
                    for (FilteredPartition partition : Util.getAll(command))
                        keys.add(Int32Type.instance.compose(partition.partitionKey().getKey()));
                    if (strict || !withOtherIndex)
                        assertEquals(filter, expectedKeys, keys);
                    else
                        assertTrue(filter + ": " + keys + " should contain " + expectedKeys, keys.containsAll(expectedKeys));
                }
            }
        }
    }
}
