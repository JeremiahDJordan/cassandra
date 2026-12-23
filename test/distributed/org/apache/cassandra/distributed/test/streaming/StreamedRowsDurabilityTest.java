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
package org.apache.cassandra.distributed.test.streaming;

import java.io.IOException;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.batchlog.BatchlogManager;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.net.Verb;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.ClusterUtils.stopAbrupt;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;

/**
 * Rows that are streamed to a table with a view are on disk once the stream has succeeded.
 */
public class StreamedRowsDurabilityTest extends TestBaseImpl
{
    private static final int ROWS = 100;

    /**
     * Node 2 stops without a flush.
     */
    @Test
    public void testStopAfterRepairOfTableWithView() throws IOException
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(config -> config.with(GOSSIP, NETWORK).set("materialized_views_enabled", true))
                                           .start()))
        {
            createTableWithView(cluster);
            for (int i = 0; i < ROWS; i++)
                cluster.get(1).executeInternal(withKeyspace("INSERT INTO %s.tbl (id, v) VALUES (?, ?)"), i, i);
            cluster.get(1).flush(KEYSPACE);
            cluster.get(1).nodetoolResult("repair", "-full", KEYSPACE, "tbl").asserts().success();

            stopAbrupt(cluster, cluster.get(2));
            cluster.get(2).startup();
            assertEquals(ROWS, cluster.get(2).executeInternal(withKeyspace("SELECT id FROM %s.tbl")).length);
            assertEquals(ROWS, cluster.get(2).executeInternal(withKeyspace("SELECT id FROM %s.mv")).length);
        }
    }

    /**
     * Node 2 stops without a flush, and its view updates for the other nodes are only in its batchlog.
     */
    @Test
    public void testStopAfterRepairWithPendingViewUpdates() throws IOException
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withConfig(config -> config.with(GOSSIP, NETWORK)
                                                                       .set("materialized_views_enabled", true)
                                                                       .set("hinted_handoff_enabled", false))
                                           .start(), 2))
        {
            createTableWithView(cluster);
            cluster.filters().verbs(Verb.MUTATION_REQ.id).to(2).drop();
            // v differs from id, so that the view rows can be on other nodes than the rows of the table
            for (int i = 0; i < ROWS; i++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (id, v) VALUES (?, ?)"), ConsistencyLevel.ONE, i, i + ROWS);
            cluster.filters().reset();

            // a replay would write the updates it can't send as hints
            cluster.get(2).runOnInstance(() -> stopBatchlogReplay());
            cluster.filters().verbs(Verb.MUTATION_REQ.id).from(2).drop();
            cluster.get(2).nodetoolResult("repair", "-full", KEYSPACE, "tbl").asserts().success();
            stopAbrupt(cluster, cluster.get(2));
            cluster.filters().reset();
            cluster.get(2).startup();

            await().atMost(1, TimeUnit.MINUTES).pollInterval(1, TimeUnit.SECONDS).untilAsserted(() -> {
                cluster.forEach(instance -> instance.nodetoolResult("replaybatchlog").asserts().success());
                assertEquals(2 * ROWS, cluster.stream().mapToInt(instance -> instance.executeInternal(withKeyspace("SELECT id FROM %s.mv")).length).sum());
            });
        }
    }

    private static void stopBatchlogReplay()
    {
        try
        {
            BatchlogManager.instance.shutdownAndWait(1, TimeUnit.MINUTES);
        }
        catch (Exception e)
        {
            throw new RuntimeException(e);
        }
    }

    private static void createTableWithView(Cluster cluster)
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (id int PRIMARY KEY, v int)"));
        cluster.schemaChange(withKeyspace("CREATE MATERIALIZED VIEW %s.mv AS SELECT * FROM %<s.tbl WHERE id IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, id)"));
        // the build of the view would write its rows to the commit log
        await().atMost(1, TimeUnit.MINUTES).until(() -> cluster.get(2).callOnInstance(() -> SystemKeyspace.isViewBuilt(KEYSPACE, "mv")));
    }
}
