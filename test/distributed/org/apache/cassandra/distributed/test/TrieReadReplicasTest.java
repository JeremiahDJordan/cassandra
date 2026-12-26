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

package org.apache.cassandra.distributed.test;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;

import com.google.common.collect.ImmutableMap;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryHandler;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.sstable.format.trie.TrieTableFormat;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.sensors.ActiveSensorsFactory;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SENSORS_FACTORY;
import static org.apache.cassandra.config.CassandraRelevantProperties.SENSORS_VIA_NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/// Tests of trie reads from several replicas, on one cluster.
public class TrieReadReplicasTest extends TestBaseImpl
{
    private static WithProperties properties;
    private static Cluster cluster;

    @BeforeClass
    public static void startCluster() throws IOException
    {
        properties = new WithProperties().set(SENSORS_FACTORY, ActiveSensorsFactory.class.getName())
                                         .set(SENSORS_VIA_NATIVE_PROTOCOL, true);
        cluster = init(Cluster.build(3)
                              .withConfig(cfg -> cfg.with(Feature.NETWORK, Feature.GOSSIP)
                                                    .set("storage_compatibility_mode", StorageCompatibilityMode.NONE.name())
                                                    .set("sstable.selected_format", TrieTableFormat.NAME)
                                                    .set("trie_read_path_enabled", true)
                                                    .set("dynamic_snitch", false))
                              .start());
    }

    @AfterClass
    public static void closeCluster()
    {
        if (cluster != null)
            cluster.close();
        properties.close();
    }

    @Test
    public void testReadsOfOnlyKeysRepairRowsWithoutLiveness()
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_keys (pk int, ck int, v int, PRIMARY KEY (pk, ck))"));
        // Only the cells tell that the rows exist.
        for (int pk = 1; pk <= 4; pk++)
            cluster.get(2).executeInternal(withKeyspace("UPDATE %s.t_keys USING TIMESTAMP 100 SET v = 1 WHERE pk = ? AND ck = 1"), pk);

        assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT pk, ck FROM %s.t_keys WHERE pk = 1"), ConsistencyLevel.ALL), row(1, 1));
        assertRows(cluster.get(1).executeInternal(withKeyspace("SELECT pk, ck, v FROM %s.t_keys WHERE pk = 1")), row(1, 1, 1));
        String ofClient = withKeyspace("SELECT pk, ck FROM %s.t_keys WHERE pk = 2");
        cluster.get(1).runOnInstance(() -> execute(ofClient, "ALL", true));
        assertRows(cluster.get(1).executeInternal(withKeyspace("SELECT pk, ck, v FROM %s.t_keys WHERE pk = 2")), row(2, 1, 1));

        String rangeOfClient = withKeyspace("SELECT pk, ck FROM %s.t_keys WHERE token(pk) = token(3)");
        cluster.get(1).runOnInstance(() -> execute(rangeOfClient, "ALL", true));
        assertRows(cluster.get(1).executeInternal(withKeyspace("SELECT pk, ck, v FROM %s.t_keys WHERE pk = 3")), row(3, 1, 1));
        assertEquals(4, cluster.coordinator(1).execute(withKeyspace("SELECT pk, ck FROM %s.t_keys"), ConsistencyLevel.ALL).length);
        assertRows(cluster.get(1).executeInternal(withKeyspace("SELECT pk, ck, v FROM %s.t_keys WHERE pk = 4")), row(4, 1, 1));
    }

    @Test
    public void testReadsOfElementsThatReplicasDisagreeOn()
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_elements (pk int, ck int, m map<text, int>, o map<text, int>, v int, PRIMARY KEY (pk, ck))"));
        // The elements of the maps of partition 2 are too large for one payload.
        for (int pk = 1; pk <= 2; pk++)
        {
            StringBuilder elements = new StringBuilder();
            for (int i = 10; i < (pk == 1 ? 15 : 60); i++)
                elements.append(elements.length() == 0 ? "" : ", ").append(String.format("'%0" + 100 * pk + "d': %d", i, i));
            String map = "{'a': 1, 'b': 2, 'c': 3, 'd': 4, " + elements + '}';
            for (int ck = 1; ck <= 6; ck++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t_elements (pk, ck, m, o, v) VALUES (?, ?, " + map + ", " + map + ", 1) USING TIMESTAMP 100"), ConsistencyLevel.ALL, pk, ck);
            // rows without a liveness
            cluster.coordinator(1).execute(withKeyspace("UPDATE %s.t_elements USING TIMESTAMP 100 SET m = m + " + map + " WHERE pk = ? AND ck = 7"), ConsistencyLevel.ALL, pk);
            cluster.get(2).executeInternal(withKeyspace("UPDATE %s.t_elements USING TIMESTAMP 100 SET o['z'] = 1 WHERE pk = ? AND ck = 8"), pk);
        }
        cluster.forEach(node -> node.flush(KEYSPACE));
        for (int pk = 1; pk <= 2; pk++)
        {
            cluster.get(1).executeInternal(withKeyspace("UPDATE %s.t_elements USING TIMESTAMP 200 SET m['b'] = 20 WHERE pk = ? AND ck = 1"), pk);
            cluster.get(2).executeInternal(withKeyspace("DELETE m['b'] FROM %s.t_elements USING TIMESTAMP 200 WHERE pk = ? AND ck = 2"), pk);
            cluster.get(3).executeInternal(withKeyspace("UPDATE %s.t_elements USING TIMESTAMP 200 SET m = {'c': 30} WHERE pk = ? AND ck = 3"), pk);
            // The row only exists because of an element that is not queried.
            cluster.get(1).executeInternal(withKeyspace("DELETE FROM %s.t_elements USING TIMESTAMP 200 WHERE pk = ? AND ck = 4"), pk);
            cluster.get(2).executeInternal(withKeyspace("UPDATE %s.t_elements USING TIMESTAMP 300 SET o['y'] = 1 WHERE pk = ? AND ck = 4"), pk);
            cluster.get(3).executeInternal(withKeyspace("DELETE FROM %s.t_elements USING TIMESTAMP 200 WHERE pk = ? AND ck >= 5 AND ck < 6"), pk);
            cluster.get(1).executeInternal(withKeyspace("DELETE m FROM %s.t_elements USING TIMESTAMP 200 WHERE pk = ? AND ck = 7"), pk);
        }
        for (boolean isFlushed : new boolean[]{ false, true })
        {
            if (isFlushed)
                cluster.forEach(node -> node.flush(KEYSPACE));
            // Reads that no longer find a difference are answered from digests.
            for (int pk = 1; pk <= 2; pk++)
            {
                Object[][] forward = { row(1, 20, ImmutableMap.of("b", 20, "c", 3), 1), row(2, null, ImmutableMap.of("c", 3), 1), row(3, null, ImmutableMap.of("c", 30), 1),
                                       row(4, null, null, null), row(6, 2, ImmutableMap.of("b", 2, "c", 3), 1), row(8, null, null, null) };
                String query = withKeyspace("SELECT ck, m['b'], m['b'..'c'], v FROM %s.t_elements WHERE pk = " + pk);
                assertRows(cluster.coordinator(1).execute(query, ConsistencyLevel.ALL), forward);
                assertRows(cluster.coordinator(2).execute(query + " AND ck IN (1, 4, 5, 8)", ConsistencyLevel.ALL), forward[0], forward[3], forward[5]);
                assertRows(cluster.coordinator(3).execute(query + " ORDER BY ck DESC", ConsistencyLevel.ALL),
                           forward[5], forward[4], forward[3], forward[2], forward[1], forward[0]);
            }
        }
        // The queried elements were repaired.
        for (int node = 1; node <= 3; node++)
            for (int pk = 1; pk <= 2; pk++)
                assertRows(cluster.get(node).executeInternal(withKeyspace("SELECT ck, m['b'] FROM %s.t_elements WHERE pk = ? AND ck IN (1, 2, 3, 6)"), pk),
                           row(1, 20), row(2, null), row(3, null), row(6, 2));
    }

    @Test
    public void testReplicasThatOnlyDifferInWhatIsNotQueried()
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_projected (pk int, ck int, m map<int, int>, o map<int, int>, v int, PRIMARY KEY (pk, ck)) WITH speculative_retry = 'NEVER'"));
        StringBuilder elements = new StringBuilder();
        for (int i = 10; i < 3000; i++)
            elements.append(", ").append(i).append(": ").append(i);
        for (int pk = 1; pk <= 2; pk++)
        {
            String map = "{1: 1, 2: 2" + (pk == 1 ? "" : elements) + '}';
            for (int ck = 1; ck <= 2; ck++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t_projected (pk, ck, m, o, v) VALUES (?, ?, " + map + ", " + map + ", 1) USING TIMESTAMP 100"), ConsistencyLevel.ALL, pk, ck);
            // This row has no liveness.
            cluster.coordinator(1).execute(withKeyspace("UPDATE %s.t_projected USING TIMESTAMP 100 SET m = m + " + map + " WHERE pk = ? AND ck = 3"), ConsistencyLevel.ALL, pk);
        }
        cluster.get(2).flush(KEYSPACE);
        for (int pk = 1; pk <= 2; pk++)
        {
            cluster.get(1).executeInternal(withKeyspace("UPDATE %s.t_projected USING TIMESTAMP 200 SET m[3] = 3, v = 3 WHERE pk = ? AND ck = 1"), pk);
            cluster.get(2).executeInternal(withKeyspace("DELETE m[2], o FROM %s.t_projected USING TIMESTAMP 200 WHERE pk = ? AND ck = 2"), pk);
            cluster.get(3).executeInternal(withKeyspace("DELETE m[2] FROM %s.t_projected USING TIMESTAMP 200 WHERE pk = ? AND ck = 3"), pk);
        }

        Object[][] expected = { row(1, 1), row(2, 1), row(3, 1) };
        for (int pk = 1; pk <= 2; pk++)
        {
            String query = withKeyspace("SELECT ck, m[1] FROM %s.t_projected WHERE pk = " + pk);
            for (ConsistencyLevel cl : new ConsistencyLevel[]{ ConsistencyLevel.ALL, ConsistencyLevel.QUORUM, ConsistencyLevel.LOCAL_QUORUM })
            {
                int others = cl == ConsistencyLevel.ALL ? 2 : 1;
                assertEquals(others, countReadRequests(() -> assertRows(cluster.coordinator(1).execute(query, cl), expected)));
                assertEquals(others, countReadRequests(() -> assertRows(cluster.coordinator(1).execute(query + " ORDER BY ck DESC", cl), expected[2], expected[1], expected[0])));
                assertEquals(others, countReadRequests(() -> assertRows(cluster.coordinator(1).execute(query + " AND ck IN (1, 3)", cl), expected[0], expected[2])));
                assertEquals(others, countReadRequests(() -> assertRows(cluster.coordinator(1).execute(query + " LIMIT 2", cl), expected[0], expected[1])));
            }
            assertEquals(2, countReadRequests(() -> assertRows(cluster.coordinator(1).execute(query.replace("pk =", "token(pk) = token(") + ')', ConsistencyLevel.ALL), expected)));
            // The other replicas are asked again if there is a difference in what is queried.
            assertEquals(4, countReadRequests(() -> assertRows(cluster.coordinator(1).execute(query.replace("m[1]", "m[1], m[2]") + " AND ck = 3", ConsistencyLevel.ALL), row(3, 1, null))));
            assertEquals(2, countReadRequests(() -> assertRows(cluster.coordinator(1).execute(query.replace("m[1]", "m[1], m[2]") + " AND ck = 3", ConsistencyLevel.ALL), row(3, 1, null))));
            // What is not queried counts towards the size of a page. In partition 2, that is more than the page in each row.
            int rowsInPage = cluster.get(1).callOnInstance(() -> ((ResultMessage.Rows) execute(query, "ALL", false, PageSize.inBytes(2048))).result.rows.size());
            assertEquals(pk == 1 ? 3 : 1, rowsInPage);
        }
    }

    private static int countReadRequests(Runnable read)
    {
        AtomicInteger count = new AtomicInteger();
        cluster.filters().outbound().from(1).verbs(Verb.TRIE_READ_REQ.id, Verb.TRIE_RANGE_REQ.id).messagesMatching((from, to, message) -> {
            count.incrementAndGet();
            return false;
        }).drop();
        try
        {
            read.run();
        }
        finally
        {
            cluster.filters().reset();
        }
        return count.get();
    }

    @Test
    public void testRowsThatSomeReplicasDeletedOrLack()
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_exists (pk int, ck int, m map<int, int>, o map<int, int>, s int static, r int static, PRIMARY KEY (pk, ck))"));
        String deleteRow = withKeyspace("DELETE FROM %s.t_exists USING TIMESTAMP 11 WHERE pk = ? AND ck = ?");
        String other = withKeyspace("UPDATE %s.t_exists USING TIMESTAMP 12 SET o[1] = 1 WHERE pk = ? AND ck = ?");
        for (int pk = 1; pk <= 4; pk++)
        {
            for (int ck = 1; ck <= 3; ck++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t_exists (pk, ck, m) VALUES (?, ?, {1: 1}) USING TIMESTAMP 10"), ConsistencyLevel.ALL, pk, ck);
            // Row 1 is only deleted in one replica, and another has a newer element.
            cluster.get(1).executeInternal(other, pk, 1);
            cluster.get(2).executeInternal(deleteRow, pk, 1);
            // Row 2 is deleted in all of them.
            cluster.coordinator(1).execute(deleteRow, ConsistencyLevel.ALL, pk, 2);
            cluster.get(3).executeInternal(other, pk, 2);
            // Row 3 is deleted in one, and nothing is newer.
            cluster.get(3).executeInternal(deleteRow, pk, 3);
            // Row 4 has a different element in each.
            for (int node = 1; node <= 3; node++)
                cluster.get(node).executeInternal(withKeyspace("UPDATE %s.t_exists USING TIMESTAMP 10 SET o[?] = 1 WHERE pk = ? AND ck = 4"), node, pk);
            // Row 5 has the queried element in one and is deleted in another.
            cluster.get(2).executeInternal(withKeyspace("UPDATE %s.t_exists USING TIMESTAMP 10 SET m[1] = 5, o[1] = 1 WHERE pk = ? AND ck = 5"), pk);
            cluster.get(1).executeInternal(withKeyspace("DELETE o[1] FROM %s.t_exists USING TIMESTAMP 11 WHERE pk = ? AND ck = 5"), pk);
            // One replica has the static value that is queried, and another a different one.
            cluster.get(1).executeInternal(withKeyspace("UPDATE %s.t_exists USING TIMESTAMP 10 SET s = 7 WHERE pk = ?"), pk);
            cluster.get(2).executeInternal(withKeyspace("UPDATE %s.t_exists USING TIMESTAMP 10 SET r = 8 WHERE pk = ?"), pk);
            if (pk % 2 == 0)
                cluster.forEach(node -> node.flush(KEYSPACE));
        }

        Object[][] expected = { row(1, null, 7), row(2, null, 7), row(4, null, 7), row(5, 5, 7) };
        for (int pk = 1; pk <= 2; pk++)
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT ck, m[1], s FROM %s.t_exists WHERE pk = ?"), ConsistencyLevel.ALL, pk), expected);
        for (int pk = 3; pk <= 4; pk++)
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT ck, m[1], s FROM %s.t_exists WHERE token(pk) = token(?)"), ConsistencyLevel.ALL, pk), expected);

        // The queried element, the static value and the deletions of the rows are repaired.
        for (int node = 1; node <= 3; node++)
        {
            for (int pk = 1; pk <= 4; pk++)
            {
                assertRows(cluster.get(node).executeInternal(withKeyspace("SELECT ck, m[1], s FROM %s.t_exists WHERE pk = ? AND ck IN (3, 5)"), pk), row(5, 5, 7));
                assertRows(cluster.get(node).executeInternal(withKeyspace("SELECT m[1] FROM %s.t_exists WHERE pk = ? AND ck IN (1, 2) AND m CONTAINS KEY 1 ALLOW FILTERING"), pk));
            }
        }
        // The other elements are once they are queried.
        cluster.coordinator(1).execute(withKeyspace("SELECT o[1] FROM %s.t_exists WHERE pk = 1"), ConsistencyLevel.ALL);
        for (int node = 1; node <= 3; node++)
            assertRows(cluster.get(node).executeInternal(withKeyspace("SELECT ck, o[1] FROM %s.t_exists WHERE pk = 1 AND ck IN (1, 2)")), row(1, 1), row(2, 1));
    }

    @Test
    public void testCoveringDeletionsAreRepairedByReadsOfOtherColumns()
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_covering (pk int, ck int, v int, o int, PRIMARY KEY (pk, ck))"));
        String[] deletions = { "ck = 1", "ck >= 1 AND ck < 5", null };
        for (int pk = 0; pk < deletions.length; pk++)
        {
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t_covering (pk, ck, v) VALUES (?, 1, 1) USING TIMESTAMP 12"), ConsistencyLevel.ALL, pk);
            cluster.get(1).executeInternal(withKeyspace("DELETE FROM %s.t_covering USING TIMESTAMP 11 WHERE pk = ?" + (deletions[pk] == null ? "" : " AND " + deletions[pk])), pk);
            cluster.get(2).executeInternal(withKeyspace("UPDATE %s.t_covering USING TIMESTAMP 10 SET o = 1 WHERE pk = ? AND ck = 1"), pk);
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT v FROM %s.t_covering WHERE pk = ? AND ck = 1"), ConsistencyLevel.ALL, pk), row(1));
            assertRows(cluster.get(2).executeInternal(withKeyspace("SELECT v, o FROM %s.t_covering WHERE pk = ? AND ck = 1"), pk), row(1, null));
        }
    }

    @Test
    public void testCoveringDeletionsAreRepairedIfAllReplicasSummarizeTheirs()
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_summarized (pk int, ck int, v int, o int, PRIMARY KEY (pk, ck))"));
        int budget = cluster.get(1).callOnInstance(DatabaseDescriptor::getTrieReadExactTombstoneBudget);
        cluster.forEach(node -> node.runOnInstance(() -> DatabaseDescriptor.setTrieReadExactTombstoneBudget(1)));
        try
        {
            for (int pk = 1; pk <= 2; pk++)
            {
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t_summarized (pk, ck, v) VALUES (?, 1, 1) USING TIMESTAMP 12"), ConsistencyLevel.ALL, pk);
                for (int ck = 2; ck <= 3; ck++)
                    cluster.coordinator(1).execute(withKeyspace("DELETE FROM %s.t_summarized USING TIMESTAMP 20 WHERE pk = ? AND ck = ?"), ConsistencyLevel.ALL, pk, ck);
                cluster.get(1).executeInternal(withKeyspace("DELETE FROM %s.t_summarized USING TIMESTAMP 11 WHERE pk = ? AND ck = 1"), pk);
                cluster.get(2).executeInternal(withKeyspace("UPDATE %s.t_summarized USING TIMESTAMP 10 SET o = 1 WHERE pk = ? AND ck = 1"), pk);
            }
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT v FROM %s.t_summarized WHERE pk = 1 AND ck IN (1, 2, 3)"), ConsistencyLevel.ALL), row(1));
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT v FROM %s.t_summarized WHERE token(pk) = token(2)"), ConsistencyLevel.ALL), row(1));
            for (int pk = 1; pk <= 2; pk++)
                assertRows(cluster.get(2).executeInternal(withKeyspace("SELECT v, o FROM %s.t_summarized WHERE pk = ? AND ck = 1"), pk), row(1, null));
        }
        finally
        {
            cluster.forEach(node -> node.runOnInstance(() -> DatabaseDescriptor.setTrieReadExactTombstoneBudget(budget)));
        }
    }

    @Test
    public void testPagesOfPartitionsWithElementsThatReplicasDisagreeOn()
    {
        int partitions = 5;
        int rows = 4;
        int budget = cluster.get(1).callOnInstance(DatabaseDescriptor::getTrieReadExactTombstoneBudget);
        for (int listed : new int[]{ budget, 1 })
        {
            String table = KEYSPACE + ".t_range_pages_" + listed;
            cluster.schemaChange("CREATE TABLE " + table + " (pk int, ck int, m map<int, int>, o map<int, int>, PRIMARY KEY (pk, ck))");
            cluster.forEach(node -> node.runOnInstance(() -> DatabaseDescriptor.setTrieReadExactTombstoneBudget(listed)));
            try
            {
                for (int pk = 0; pk < partitions; pk++)
                {
                    for (int ck = 0; ck < rows; ck++)
                        cluster.coordinator(1).execute("INSERT INTO " + table + " (pk, ck, m, o) VALUES (?, ?, {1: 1, 2: 2}, {1: 1}) USING TIMESTAMP 10", ConsistencyLevel.ALL, pk, ck);
                    cluster.get(2).executeInternal("UPDATE " + table + " USING TIMESTAMP 11 SET m[1] = 11, o[1] = 11 WHERE pk = ? AND ck = 1", pk);
                    cluster.get(3).executeInternal("DELETE m[1] FROM " + table + " USING TIMESTAMP 11 WHERE pk = ? AND ck = 2", pk);
                    // more deletions than are listed if that is one
                    for (int ck : new int[]{ 0, 5, 7 })
                        cluster.get(1).executeInternal("DELETE FROM " + table + " USING TIMESTAMP 11 WHERE pk = ? AND ck = ?", pk, ck);
                }

                for (int pageSize : new int[]{ 3, 100 })
                {
                    Map<Integer, List<String>> read = new TreeMap<>();
                    int[] requests = new int[2];
                    for (int i = 0; i < 2; i++)
                    {
                        read.clear();
                        requests[i] = countReadRequests(() -> cluster.coordinator(1).executeWithPaging("SELECT pk, ck, m[1] FROM " + table, ConsistencyLevel.ALL, pageSize)
                                                                     .forEachRemaining(r -> read.computeIfAbsent((int) r[0], pk -> new ArrayList<>()).add(r[1] + "=" + r[2])));
                        assertEquals(partitions, read.size());
                        for (List<String> ofPartition : read.values())
                            assertEquals(List.of("1=11", "2=null", "3=1"), ofPartition);
                    }
                    // The first read finds the differences and reads the replicas again.
                    if (listed == budget && pageSize == 3)
                        assertTrue(requests[0] + " and " + requests[1], requests[0] > requests[1]);
                }
            }
            finally
            {
                cluster.forEach(node -> node.runOnInstance(() -> DatabaseDescriptor.setTrieReadExactTombstoneBudget(budget)));
            }
        }
    }

    @Test
    public void testLimitsAndPagesOfElementsWithRowsDeletedInOneReplica()
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_element_pages (pk int, ck int, m map<int, int>, o int, PRIMARY KEY (pk, ck))"));
        for (int pk = 1; pk <= 3; pk++)
        {
            for (int ck = 1; ck <= 6; ck++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t_element_pages (pk, ck, m) VALUES (?, ?, {1: 1, 2: 2}) USING TIMESTAMP 10"), ConsistencyLevel.ALL, pk, ck);
            cluster.get(2).executeInternal(withKeyspace("DELETE FROM %s.t_element_pages USING TIMESTAMP 11 WHERE pk = ? AND ck <= 2"), pk);
            cluster.get(3).executeInternal(withKeyspace("DELETE FROM %s.t_element_pages USING TIMESTAMP 11 WHERE pk = ? AND ck = 4"), pk);
        }
        assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT ck, m[1] FROM %s.t_element_pages WHERE pk = 1 LIMIT 2"), ConsistencyLevel.ALL), row(3, 1), row(5, 1));
        assertRows(cluster.coordinator(1).executeWithPaging(withKeyspace("SELECT ck, m[1] FROM %s.t_element_pages WHERE pk = 2"), ConsistencyLevel.ALL, 1),
                   row(3, 1), row(5, 1), row(6, 1));
        assertRows(cluster.coordinator(1).executeWithPaging(withKeyspace("SELECT ck, m[1] FROM %s.t_element_pages WHERE pk = 3 ORDER BY ck DESC"), ConsistencyLevel.ALL, 2),
                   row(6, 1), row(5, 1), row(3, 1));
    }

    @Test
    public void testElementsAreReadFromAnotherReplicaIfOneDoesNotAnswer()
    {
        for (String retry : new String[]{ "50ms", "ALWAYS" })
        {
            String table = "t_speculative_" + retry;
            cluster.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (pk int PRIMARY KEY, m map<int, int>, o int) WITH speculative_retry = '" + retry + "'"));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s." + table + " (pk, m, o) VALUES (1, {1: 1, 2: 2}, 1) USING TIMESTAMP 10"), ConsistencyLevel.ALL);
            for (int isDropped = 2; isDropped <= 3; isDropped++)
            {
                cluster.get(1).executeInternal(withKeyspace("UPDATE %s." + table + " USING TIMESTAMP ? SET m[1] = ?, o = ? WHERE pk = 1"), 10L + isDropped, isDropped, isDropped);
                cluster.filters().verbs(Verb.TRIE_READ_REQ.id).to(isDropped).drop();
                try
                {
                    assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT m[1] FROM %s." + table + " WHERE pk = 1"), ConsistencyLevel.QUORUM), row(isDropped));
                }
                finally
                {
                    cluster.filters().reset();
                }
            }
        }
    }

    @Test
    public void testReadRepairIsAwaitedForReadTimeout()
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_timeout (pk int PRIMARY KEY, v int)"));
        cluster.get(1).executeInternal(withKeyspace("INSERT INTO %s.t_timeout (pk, v) VALUES (1, 1)"));

        long[] timeouts = cluster.get(1).callOnInstance(() -> new long[]{ DatabaseDescriptor.getReadRpcTimeout(MILLISECONDS), DatabaseDescriptor.getWriteRpcTimeout(MILLISECONDS) });
        cluster.get(1).runOnInstance(() -> {
            DatabaseDescriptor.setReadRpcTimeout(2000);
            DatabaseDescriptor.setWriteRpcTimeout(200);
        });
        cluster.filters().verbs(Verb.READ_REPAIR_RSP.id).to(1).drop();
        long start = System.nanoTime();
        try
        {
            cluster.coordinator(1).execute(withKeyspace("SELECT * FROM %s.t_timeout WHERE pk = 1"), ConsistencyLevel.ALL);
            fail("The read should time out");
        }
        catch (Exception e)
        {
            // The exception is of another class loader.
            assertTrue(e.toString(), e.getClass().toString().contains("ReadTimeoutException"));
            assertTrue(System.nanoTime() - start > MILLISECONDS.toNanos(1900));
        }
        finally
        {
            cluster.filters().reset();
            cluster.get(1).runOnInstance(() -> {
                DatabaseDescriptor.setReadRpcTimeout(timeouts[0]);
                DatabaseDescriptor.setWriteRpcTimeout(timeouts[1]);
            });
        }
    }

    @Test
    public void testReadRepairGoesToAnotherReplicaIfOneDoesNotAnswer()
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_lost (pk int PRIMARY KEY, v int) WITH speculative_retry = '50ms' AND additional_write_policy = '50ms'"));
        cluster.get(1).executeInternal(withKeyspace("INSERT INTO %s.t_lost (pk, v) VALUES (1, 1)"));

        cluster.filters().verbs(Verb.TRIE_READ_REQ.id).to(2).drop();
        cluster.filters().verbs(Verb.READ_REPAIR_REQ.id).to(3).drop();
        try
        {
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT * FROM %s.t_lost WHERE pk = 1"), ConsistencyLevel.QUORUM), row(1, 1));
        }
        finally
        {
            cluster.filters().reset();
        }
        assertRows(cluster.get(2).executeInternal(withKeyspace("SELECT * FROM %s.t_lost WHERE pk = 1")), row(1, 1));
        assertRows(cluster.get(3).executeInternal(withKeyspace("SELECT * FROM %s.t_lost WHERE pk = 1")));
    }

    @Test
    public void testAggregationOfRowsThatReplicasDisagreeOn()
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_aggregation (pk int, ck blob, v int, PRIMARY KEY (pk, ck))"));
        int rows = 100;
        for (int i = 0; i < rows; i++)
        {
            // Zeros take more space in the byte-comparable encoding.
            ByteBuffer ck = ByteBuffer.allocate(200);
            for (int j = 1; j < ck.capacity(); j += 2)
                ck.put(j, (byte) (i + 1));
            for (int pk = 1; pk <= 2; pk++)
            {
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t_aggregation (pk, ck, v) VALUES (?, ?, 0) USING TIMESTAMP 100"), ConsistencyLevel.ALL, pk, ck);
                cluster.get(2).executeInternal(withKeyspace("INSERT INTO %s.t_aggregation (pk, ck, v) VALUES (?, ?, 1) USING TIMESTAMP 200"), pk, ck);
            }
        }
        cluster.get(1).runOnInstance(() -> DatabaseDescriptor.setAggregationSubPageSize(PageSize.inBytes(4096)));

        assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT count(*), sum(v) FROM %s.t_aggregation WHERE pk = 1"), ConsistencyLevel.ALL),
                   row((long) rows, rows));
        String count = withKeyspace("SELECT count(*) FROM %s.t_aggregation WHERE pk = 2");
        assertEquals(rows, (long) cluster.get(1).callOnInstance(() -> {
            ResultMessage.Rows result = (ResultMessage.Rows) execute(count, "ALL", true);
            return LongType.instance.compose(result.result.rows.get(0).get(0));
        }));
    }

    @Test
    public void testResponsesOfSingleReplicaHaveOnlyWhatIsUsed()
    {
        cluster.schemaChange("CREATE KEYSPACE single_replica WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
        cluster.schemaChange("CREATE TABLE single_replica.t (pk int, ck int, v text, PRIMARY KEY (pk, ck))");
        String value = "v".repeat(100);
        for (int pk = 0; pk < 10; pk++)
        {
            for (int ck = 0; ck < 100; ck++)
                cluster.coordinator(1).execute("INSERT INTO single_replica.t (pk, ck, v) VALUES (?, ?, ?)", ConsistencyLevel.ONE, pk, ck, value);
            for (int ck = 1; ck < 50; ck++)
                cluster.coordinator(1).execute("DELETE FROM single_replica.t WHERE pk = ? AND ck = ?", ConsistencyLevel.ONE, pk, ck);
        }

        // node 1 has none of the partitions that others respond with
        AtomicInteger largest = new AtomicInteger();
        cluster.filters().inbound().to(1).verbs(Verb.TRIE_READ_RSP.id).messagesMatching((from, to, message) -> {
            largest.accumulateAndGet(message.bytes().length, Math::max);
            return false;
        }).drop();
        try
        {
            for (int pk = 0; pk < 10; pk++)
            {
                String count = "SELECT count(*) FROM single_replica.t WHERE pk = " + pk;
                assertEquals(51L, (long) cluster.get(1).callOnInstance(() -> LongType.instance.compose(((ResultMessage.Rows) execute(count, "ONE", true)).result.rows.get(0).get(0))));
            }
            assertTrue(largest.toString(), largest.get() > 0 && largest.get() < 1000);
            largest.set(0);
            for (int pk = 0; pk < 10; pk++)
                assertRows(cluster.coordinator(1).execute("SELECT ck FROM single_replica.t WHERE pk = ? AND ck < 50", ConsistencyLevel.ONE, pk), row(0));
            assertTrue(largest.toString(), largest.get() > 0 && largest.get() < 500);
        }
        finally
        {
            cluster.filters().reset();
        }
    }

    @Test
    public void testSensors()
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_sensors (pk int, ck int, v text, PRIMARY KEY (pk, ck))"));
        for (int ck = 0; ck < 10; ck++)
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t_sensors (pk, ck, v) VALUES (1, ?, 'value')"), ConsistencyLevel.ALL, ck);

        for (String select : List.of("SELECT * FROM %s.t_sensors WHERE pk = 1",
                                     "SELECT * FROM %s.t_sensors",
                                     "SELECT count(*) FROM %s.t_sensors WHERE pk = 1"))
        {
            String query = withKeyspace(select);
            for (boolean forClient : new boolean[]{ false, true })
            {
                double bytes = readSensor(query, "ONE", forClient, "READ_BYTES");
                assertTrue(query, bytes > 0);
                assertEquals(query, 3 * bytes, readSensor(query, "ALL", forClient, "READ_BYTES"), 0);
                assertTrue(query, readSensor(query, "ALL", forClient, "READ_EXECUTION_TIME") > 0);
            }
        }
    }

    private static double readSensor(String query, String consistency, boolean forClient, String type)
    {
        return cluster.get(1).callOnInstance(() -> {
            ByteBuffer value = execute(query, consistency, forClient).getCustomPayload().get(type + "_REQUEST." + KEYSPACE + ".t_sensors");
            return value == null ? 0 : ByteBufferUtil.toDouble(value);
        });
    }

    private static ResultMessage<?> execute(String query, String consistency, boolean forClient)
    {
        return execute(query, consistency, forClient, PageSize.inRows(100));
    }

    private static ResultMessage<?> execute(String query, String consistency, boolean forClient, PageSize pageSize)
    {
        QueryHandler.Prepared prepared = QueryProcessor.prepareInternal(query);
        SelectStatement select = (SelectStatement) prepared.statement;
        QueryOptions options = QueryOptions.create(org.apache.cassandra.db.ConsistencyLevel.valueOf(consistency),
                                                   null, false, pageSize, null, null,
                                                   ProtocolVersion.CURRENT, prepared.keyspace);
        Dispatcher.RequestTime requestTime = Dispatcher.RequestTime.forImmediateExecution();
        return forClient ? select.executeForClient(QueryProcessor.internalQueryState(), options, requestTime)
                         : select.execute(QueryProcessor.internalQueryState(), options, requestTime);
    }
}
