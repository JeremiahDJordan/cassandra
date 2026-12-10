/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.distributed.test;

import java.util.Arrays;
import java.util.UUID;

import org.junit.Assert;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.ICoordinator;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.SyntaxException;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.config.CassandraRelevantProperties.WAIT_FOR_TRACING_EVENTS_TIMEOUT_SECS;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.utils.LocalizeString.toLowerCaseLocalized;

public class ReadDigestConsistencyTest extends TestBaseImpl
{
    private final static Logger logger = LoggerFactory.getLogger(ReadDigestConsistencyTest.class);

    public static final String TABLE_NAME = "tbl";
    public static final String CREATE_TABLE = String.format("CREATE TABLE %s.%s (" +
                                                            "   k int, " +
                                                            "   c int, " +
                                                            "   s1 int static, " +
                                                            "   s2 set<int> static, " +
                                                            "   v1 int, " +
                                                            "   v2 set<int>, " +
                                                            "   PRIMARY KEY (k, c))", KEYSPACE, TABLE_NAME);

    public static final String INSERT = String.format("INSERT INTO %s.%s (k, c, s1, s2, v1, v2) VALUES (?, ?, ?, ?, ?, ?)", KEYSPACE, TABLE_NAME);


    public static final String SELECT_TRACE = "SELECT activity FROM system_traces.events where session_id = ? and source = ? ALLOW FILTERING;";

    @Test
    public void testDigestConsistency() throws Exception
    {
        try (Cluster cluster = init(builder().withNodes(2).start()))
        {
            cluster.schemaChange(CREATE_TABLE);
            insertData(cluster.coordinator(1));
            testDigestConsistency(cluster.coordinator(1));
            testDigestConsistency(cluster.coordinator(2));
        }
    }

    @Test
    public void testDigestConsistencyWithNotQueriedCellsOlderThanRowMarker() throws Exception
    {
        try (Cluster cluster = init(builder().withNodes(2).start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.older_cells (k int, c int, v int, x int, PRIMARY KEY (k, c)) WITH read_repair = 'NONE'"));
            cluster.coordinator(1).execute(withKeyspace("UPDATE %s.older_cells USING TIMESTAMP 1 SET v = 1 WHERE k = 1 AND c = 1"), ConsistencyLevel.ALL);
            cluster.forEach(i -> i.flush(KEYSPACE));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.older_cells (k, c) VALUES (1, 1) USING TIMESTAMP 10"), ConsistencyLevel.ALL);
            for (int node = 1; node <= 2; node++)
            {
                checkTraceForDigestMismatch(cluster.coordinator(node), withKeyspace("SELECT k, c, x FROM %s.older_cells WHERE k = 1"));
                checkTraceForDigestMismatch(cluster.coordinator(node), withKeyspace("SELECT k, c, x FROM %s.older_cells WHERE k = 1 AND c = 1"));
            }
        }
    }

    @Test
    public void testDigestConsistencyWithDataOlderThanQueriedDataOfReadByName() throws Exception
    {
        try (Cluster cluster = init(builder().withNodes(2).start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.older_data (k int, c int, v int, x int, s set<int>, PRIMARY KEY (k, c)) " +
                                              "WITH read_repair = 'NONE' AND compaction = {'class': 'SizeTieredCompactionStrategy', 'enabled': 'false'}"));
            cluster.coordinator(1).execute(withKeyspace("DELETE FROM %s.older_data USING TIMESTAMP 1 WHERE k = 1 AND c = 1"), ConsistencyLevel.ALL);
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.older_data (k, c, v, x, s) VALUES (1, 1, 1, 1, {1}) USING TIMESTAMP 2"), ConsistencyLevel.ALL);
            // node 1's sstable with the row has a max timestamp newer than the row's new value, node 2's doesn't
            cluster.get(1).executeInternal(withKeyspace("INSERT INTO %s.older_data (k, c, v) VALUES (2, 1, 1) USING TIMESTAMP 20"));
            cluster.forEach(i -> i.flush(KEYSPACE));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.older_data (k, c, v) VALUES (1, 1, 2) USING TIMESTAMP 10"), ConsistencyLevel.ALL);
            cluster.forEach(i -> i.flush(KEYSPACE));
            for (int node = 1; node <= 2; node++)
                checkTraceForDigestMismatch(cluster.coordinator(node), withKeyspace("SELECT v FROM %s.older_data WHERE k = 1 AND c = 1"));

            // a newer row marker that has expired
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.older_data (k, c, x) VALUES (1, 1, 2) USING TIMESTAMP 15 AND TTL 1"), ConsistencyLevel.ALL);
            cluster.forEach(i -> i.flush(KEYSPACE));
            Thread.sleep(2000);
            for (int node = 1; node <= 2; node++)
                checkTraceForDigestMismatch(cluster.coordinator(node), withKeyspace("SELECT v FROM %s.older_data WHERE k = 1 AND c = 1"));
        }
    }

    @Test
    public void testDigestConsistencyWithNotQueriedDataOlderThanRowMarkerOfReadByName() throws Exception
    {
        try (WithProperties properties = new WithProperties().set(WAIT_FOR_TRACING_EVENTS_TIMEOUT_SECS, 1);
             Cluster cluster = init(builder().withNodes(2).start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.older_not_queried (k int, c int, v int, w int, x int, PRIMARY KEY (k, c)) " +
                                              "WITH read_repair = 'NONE' AND compaction = {'class': 'SizeTieredCompactionStrategy', 'enabled': 'false'}"));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.older_not_queried (k, c, v, w) VALUES (1, 1, 1, 1) USING TIMESTAMP 1"), ConsistencyLevel.ALL);
            // node 1 has the older cells and the newer row marker in separate sstables, node 2 in one
            cluster.get(1).flush(KEYSPACE);
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.older_not_queried (k, c, x) VALUES (1, 1, 1) USING TIMESTAMP 2"), ConsistencyLevel.ALL);
            cluster.forEach(i -> i.flush(KEYSPACE));
            for (int node = 1; node <= 2; node++)
                checkTraceForDigestMismatch(cluster.coordinator(node), withKeyspace("SELECT v FROM %s.older_not_queried WHERE k = 1 AND c = 1"));
        }
    }

    @Test
    public void testDigestConsistencyWithCollectionDeletionAtTheTimeOfACoveringDeletion() throws Exception
    {
        try (WithProperties properties = new WithProperties().set(WAIT_FOR_TRACING_EVENTS_TIMEOUT_SECS, 1);
             Cluster cluster = init(builder().withNodes(2).start()))
        {
            String table = KEYSPACE + ".covered";
            cluster.schemaChange("CREATE TABLE " + table + " (k int, c int, v int, m map<int, int>, PRIMARY KEY (k, c)) " +
                                 "WITH read_repair = 'NONE' AND compaction = {'class': 'SizeTieredCompactionStrategy', 'enabled': 'false'}");
            String[] deletions = { "DELETE FROM " + table + " USING TIMESTAMP 10 WHERE k = ? AND c = 0",
                                   "DELETE FROM " + table + " USING TIMESTAMP 10 WHERE k = ?",
                                   "DELETE FROM " + table + " USING TIMESTAMP 10 WHERE k = ? AND c >= 0" };
            for (int k = 0; k < deletions.length; k++)
            {
                cluster.coordinator(1).execute("INSERT INTO " + table + " (k, c, v, m) VALUES (?, 0, 1, {1: 1}) USING TIMESTAMP 5", ConsistencyLevel.ALL, k);
                // a row newer than the deletions, so that reads don't skip the sstable of the older row
                cluster.coordinator(1).execute("INSERT INTO " + table + " (k, c, v) VALUES (?, 1, 1) USING TIMESTAMP 20", ConsistencyLevel.ALL, k);
            }
            // node 2 holds the older rows in an sstable, node 1 in its memtable with the newer writes
            cluster.get(2).flush(KEYSPACE);
            // the INSERT of the collection writes a collection deletion at timestamp 10, in the same mutation as the row,
            // partition or range deletion at 10
            for (int k = 0; k < deletions.length; k++)
                cluster.coordinator(1).execute("BEGIN UNLOGGED BATCH " + deletions[k] + "; INSERT INTO " + table + " (k, c, m) VALUES (?, 0, {2: 2}) USING TIMESTAMP 11; APPLY BATCH",
                                               ConsistencyLevel.ALL, k, k);
            // in memtables, then flushed, then with node 2's sstables compacted into one
            for (int step = 0; step < 3; step++)
            {
                if (step == 1)
                    cluster.forEach(i -> i.flush(KEYSPACE));
                if (step == 2)
                    cluster.get(2).forceCompact(KEYSPACE, "covered");
                for (int node = 1; node <= 2; node++)
                {
                    for (int k = 0; k < deletions.length; k++)
                        checkTraceForDigestMismatch(cluster.coordinator(node), "SELECT * FROM " + table + " WHERE k = ?", k);
                }
            }
        }
    }

    @Test
    public void testDigestConsistencyWithNotQueriedDataOlderThanRowMarkerOfSliceReads() throws Exception
    {
        try (WithProperties properties = new WithProperties().set(WAIT_FOR_TRACING_EVENTS_TIMEOUT_SECS, 1);
             Cluster cluster = init(builder().withNodes(2).start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.older_not_queried_slice (k int, c int, v int, w int, x int, PRIMARY KEY (k, c)) " +
                                              "WITH read_repair = 'NONE' AND compaction = {'class': 'SizeTieredCompactionStrategy', 'enabled': 'false'}"));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.older_not_queried_slice (k, c, v, w) VALUES (1, 1, 1, 1) USING TIMESTAMP 1"), ConsistencyLevel.ALL);
            // node 1 has the older cells and the newer row marker in separate sstables, node 2 in one
            cluster.get(1).flush(KEYSPACE);
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.older_not_queried_slice (k, c, x) VALUES (1, 1, 1) USING TIMESTAMP 2"), ConsistencyLevel.ALL);
            cluster.forEach(i -> i.flush(KEYSPACE));
            for (int node = 1; node <= 2; node++)
            {
                checkTraceForDigestMismatch(cluster.coordinator(node), withKeyspace("SELECT v FROM %s.older_not_queried_slice WHERE k = 1"));
                checkTraceForDigestMismatch(cluster.coordinator(node), withKeyspace("SELECT v FROM %s.older_not_queried_slice WHERE k = 1 AND c >= 1"));
            }
        }
    }

    public static void checkTraceForDigestMismatch(ICoordinator coordinator, String query, Object... boundValues)
    {
        UUID sessionId = TimeUUID.Generator.nextTimeUUID().asUUID();
        try
        {
            coordinator.executeWithTracing(sessionId, query, ConsistencyLevel.ALL, boundValues);
        }
        catch (RuntimeException ex)
        {
            if (Throwables.isCausedBy(ex, t -> t.getClass().getName().equals(SyntaxException.class.getName())))
            {
                if (coordinator.instance().getReleaseVersionString().startsWith("3.") && query.contains("["))
                {
                    logger.warn("Query {} is not supported on node {} version {}",
                                query,
                                coordinator.instance().broadcastAddress().getAddress().getHostAddress(),
                                coordinator.instance().getReleaseVersionString());

                    // we can forgive SyntaxException for C* < 4.0 if the query contains collection element selection
                    return;
                }
            }
            logger.error("Failing for coordinator {} and query {}", coordinator.instance().getReleaseVersionString(), query);
            throw ex;
        }
        Object[][] results = coordinator.execute(SELECT_TRACE,
                                                 ConsistencyLevel.ALL,
                                                 sessionId,
                                                 coordinator.instance().broadcastAddress().getAddress());
        for (Object[] result : results)
        {
            String activity = (String) result[0];
            Assert.assertFalse(String.format("Found Digest Mismatch while executing query: %s with bound values %s on %s/%s",
                                             query,
                                             Arrays.toString(boundValues),
                                             coordinator.instance().broadcastAddress(),
                                             coordinator.instance().getReleaseVersionString()),
                                             toLowerCaseLocalized(activity).contains("mismatch for key"));
        }
    }

    public static void insertData(ICoordinator coordinator)
    {
        coordinator.execute(String.format("INSERT INTO %s.%s (k, c, s1, s2, v1, v2) VALUES (1, 1, 2, {1, 2, 3, 4, 5}, 3, {6, 7, 8, 9, 10})", KEYSPACE, TABLE_NAME), ConsistencyLevel.ALL);
        coordinator.execute(String.format("INSERT INTO %s.%s (k, c, s1, s2, v1, v2) VALUES (1, 2, 3, {2, 3, 4, 5, 6}, 4, {7, 8, 9, 10, 11})", KEYSPACE, TABLE_NAME), ConsistencyLevel.ALL);
    }

    public static void testDigestConsistency(ICoordinator coordinator)
    {
        String queryPattern = "SELECT %s FROM %s.%s WHERE %s";
        String[] columnss1 = {
        "k, c",
        "*",
        "v1",
        "v2",
        "v1, s1",
        "v1, s2",
        "v2[3]",
        "v2[2..4]",
        "v1, s2[7]",
        "v1, s2[6..8]"
        };

        String[] columnss2 = {
        "s1",
        "s2",
        "s2[7]",
        "s2[6..8]"
        };

        for (String columns : columnss1)
        {
            checkTraceForDigestMismatch(coordinator, String.format(queryPattern, columns, KEYSPACE, TABLE_NAME, "k = 1"));
            checkTraceForDigestMismatch(coordinator, String.format(queryPattern, columns, KEYSPACE, TABLE_NAME, "k = 1 AND c = 2"));
        }
        for (String columns : columnss2)
        {
            checkTraceForDigestMismatch(coordinator, String.format(queryPattern, columns, KEYSPACE, TABLE_NAME, "k = 1"));
        }
    }

    @Test
    public void testReadByNameOfEmptyValueWithNotQueriedDataOlderThanRowMarker() throws Exception
    {
        try (Cluster cluster = init(builder().withNodes(2).start()))
        {
            // the node holding the empty value is node 1, then node 2, whichever one a coordinator reads data from
            for (int holder = 1; holder <= 2; holder++)
            {
                String table = KEYSPACE + ".empty_value_by_name_" + holder;
                int other = 3 - holder;
                cluster.schemaChange("CREATE TABLE " + table + " (k int, c int, v text, w text, x text, PRIMARY KEY (k, c)) " +
                                     "WITH read_repair = 'NONE' AND compaction = {'class': 'SizeTieredCompactionStrategy', 'enabled': 'false'}");
                // one node has an older not queried cell in an sstable, which the read has to read as it also holds newer
                // data, and an empty queried value under a newer row marker; the other the same row marker with a not
                // queried cell at the time of that value
                cluster.get(holder).executeInternal("INSERT INTO " + table + " (k, c, w) VALUES (1, 1, 'w') USING TIMESTAMP 1");
                cluster.get(holder).executeInternal("INSERT INTO " + table + " (k, c, w) VALUES (2, 1, 'w') USING TIMESTAMP 20");
                cluster.get(holder).flush(KEYSPACE);
                cluster.get(holder).executeInternal("INSERT INTO " + table + " (k, c, v) VALUES (1, 1, '') USING TIMESTAMP 2");
                cluster.get(other).executeInternal("INSERT INTO " + table + " (k, c, x) VALUES (1, 1, 'x') USING TIMESTAMP 2");
                for (int node = 1; node <= 2; node++)
                    assertRows(cluster.coordinator(node).execute("SELECT v FROM " + table + " WHERE k = 1 AND c = 1", ConsistencyLevel.ALL), row(""));
            }
        }
    }

    @Test
    public void testSliceReadOfEmptyValueWithNotQueriedDataOlderThanRowMarker() throws Exception
    {
        try (Cluster cluster = init(builder().withNodes(2).start()))
        {
            // the node holding the empty value is node 1, then node 2, whichever one a coordinator reads data from
            for (int holder = 1; holder <= 2; holder++)
            {
                String table = KEYSPACE + ".empty_value_slice_" + holder;
                int other = 3 - holder;
                cluster.schemaChange("CREATE TABLE " + table + " (k int, c int, v text, w text, x text, PRIMARY KEY (k, c)) " +
                                     "WITH read_repair = 'NONE' AND compaction = {'class': 'SizeTieredCompactionStrategy', 'enabled': 'false'}");
                // one node has an older not queried cell in an sstable and an empty queried value under a newer row marker,
                // the other the same row marker with a not queried cell at the time of that value
                cluster.get(holder).executeInternal("INSERT INTO " + table + " (k, c, w) VALUES (1, 1, 'w') USING TIMESTAMP 1");
                cluster.get(holder).flush(KEYSPACE);
                cluster.get(holder).executeInternal("INSERT INTO " + table + " (k, c, v) VALUES (1, 1, '') USING TIMESTAMP 2");
                cluster.get(other).executeInternal("INSERT INTO " + table + " (k, c, x) VALUES (1, 1, 'x') USING TIMESTAMP 2");
                for (int node = 1; node <= 2; node++)
                    assertRows(cluster.coordinator(node).execute("SELECT v FROM " + table + " WHERE k = 1", ConsistencyLevel.ALL), row(""));
            }
        }
    }
}
