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
package org.apache.cassandra.distributed.test.sai;

import java.io.IOException;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.net.Verb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Sorted reads whose replicas fail, with fewer replicas than nodes.
 */
public class SortedReadReplacementTest extends SortedReadTester
{
    /**
     * Two nodes have all ranges, and if one of them fails, its ranges need both of the others.
     */
    @Test
    public void testFailedReplicaWithTwoOthers() throws IOException
    {
        try (Cluster cluster = init(start(4), 2))
        {
            createTable(cluster, "NONE");
            Integer[] expected = new Integer[100];
            for (int i = 0; i < expected.length; i++)
            {
                cluster.coordinator(1).execute("INSERT INTO " + table + " (k, c, v, x) VALUES (?, ?, ?, 0)", org.apache.cassandra.distributed.api.ConsistencyLevel.ALL, i, i, i);
                expected[i] = i;
            }
            String query = "SELECT * FROM " + table + " ORDER BY v LIMIT 100";
            assertThat(keys(cluster, 1, query, ConsistencyLevel.ONE, 100)).containsExactly(expected);
            for (int failing = 1; failing <= 4; failing++)
            {
                failSortedReads(cluster, failing, true);
                for (int coordinator = 1; coordinator <= 4; coordinator++)
                {
                    for (int pageSize : new int[]{ 9, 100 })
                        assertThat(keys(cluster, coordinator, query, ConsistencyLevel.ONE, pageSize)).as("node %s fails, node %s asks", failing, coordinator).containsExactly(expected);
                    // the nodes that become replicas after the choice aren't asked, as they don't have the rows yet
                    assertThat(read(cluster, coordinator, query, ConsistencyLevel.ONE, 1000, RingChange.MORE_REPLICAS)).extracting(SortedReadTester::key).containsExactly(expected);
                }
                // a range has no replica left, which ends the query long before its timeout
                long started = System.nanoTime();
                int other = failing % 4 + 1;
                assertThatThrownBy(() -> keys(cluster, other, query, ConsistencyLevel.ALL, 100)).hasStackTraceContaining("Operation failed");
                assertThat(TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - started)).isLessThan(5);
                failSortedReads(cluster, failing, false);

                // the replicas may have removed the rows of the ranges that they had
                assertThatThrownBy(() -> read(cluster, other, query, ConsistencyLevel.ONE, 1000, RingChange.OTHER_REPLICAS)).hasStackTraceContaining("Cannot achieve consistency level ONE");
                assertStopped(cluster, query, other, failing);
            }
        }
    }

    /**
     * The rows that differ are asked for in the order of the query, and another node takes their token ranges.
     */
    @Test
    public void testFailedReadOfRows() throws IOException
    {
        try (Cluster cluster = init(start(4), 3))
        {
            createTable(cluster, "NONE");
            Integer[] expected = new Integer[100];
            for (int i = 0; i < expected.length; i++)
            {
                cluster.coordinator(1).execute("INSERT INTO " + table + " (k, c, v, x) VALUES (?, ?, ?, 0) USING TIMESTAMP 10", org.apache.cassandra.distributed.api.ConsistencyLevel.ALL, i, i, i);
                expected[i] = i;
            }
            for (int stale = 1; stale <= 4; stale++)
            {
                for (int i = stale; i < expected.length; i += 4)
                    cluster.get(stale).executeInternal("UPDATE " + table + " USING TIMESTAMP 20 SET note = 'new' WHERE k = ? AND c = ?", i, i);
            }
            String query = "SELECT * FROM " + table + " ORDER BY v LIMIT 100";
            for (int failing = 1; failing <= 4; failing++)
            {
                failSortedReads(cluster, failing, true, true);
                for (int coordinator = 1; coordinator <= 4; coordinator++)
                {
                    for (int pageSize : new int[]{ 9, 100 })
                        assertThat(keys(cluster, coordinator, query, ConsistencyLevel.QUORUM, pageSize)).as("node %s fails, node %s asks", failing, coordinator).containsExactly(expected);
                }
                failSortedReads(cluster, failing, false);
            }
        }
    }

    /**
     * The page ends when a node fails, and tells the others that haven't answered yet.
     */
    private static void assertStopped(Cluster cluster, String query, int coordinator, int failing)
    {
        // neither the one that asks nor the one that fails, whose number is the one before
        int silent = coordinator % 4 + 1;
        Set<Integer> stopped = ConcurrentHashMap.newKeySet();
        IMessageFilters.Filter answers = cluster.filters().outbound().verbs(Verb.SORTED_READ_RSP.id).from(silent).drop();
        IMessageFilters.Filter stops = cluster.filters().outbound().verbs(Verb.SORTED_READ_STOP.id).from(coordinator).messagesMatching((from, to, message) -> {
            stopped.add(to);
            return false;
        }).drop();
        failSortedReads(cluster, failing, true);
        assertThatThrownBy(() -> keys(cluster, coordinator, query, ConsistencyLevel.ALL, 100)).hasStackTraceContaining("Operation failed");
        assertThat(stopped).contains(silent);
        failSortedReads(cluster, failing, false);
        answers.off();
        stops.off();
    }
}
