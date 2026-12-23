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

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.impl.Instance;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.repair.messages.RepairMessage;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.snapshot.SnapshotManager;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;

/**
 * Repairs that validate a snapshot and are limited to some of the nodes. The ranges of node 1 have different neighbours,
 * so each repair has several sessions.
 */
public class SnapshotRepairTest extends TestBaseImpl
{
    private static final int ROWS = 24;
    private static final String[] TABLES = { "tbl1", "tbl2" };

    private static Cluster cluster;

    @BeforeClass
    public static void setUpCluster() throws IOException
    {
        cluster = init(Cluster.build(4).withConfig(config -> config.with(GOSSIP, NETWORK)).start(), 3);
        for (String table : TABLES)
            cluster.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (id int PRIMARY KEY) WITH compaction = {'class': 'SizeTieredCompactionStrategy', 'enabled': false}"));
    }

    @AfterClass
    public static void tearDownCluster()
    {
        if (cluster != null)
            cluster.close();
    }

    @Test
    public void testSequentialInLocalDatacenter()
    {
        testRepair("-seq", "-local");
    }

    @Test
    public void testDatacenterParallelInLocalDatacenter()
    {
        testRepair("-dcpar", "-local");
    }

    @Test
    public void testSequentialInDatacenter()
    {
        testRepair("-seq", "-dc", "datacenter0");
    }

    @Test
    public void testSequentialOnHosts()
    {
        testRepair("-seq", "-hosts", "127.0.0.1", "-hosts", "127.0.0.2", "-hosts", "127.0.0.3", "-hosts", "127.0.0.4");
    }

    /**
     * When the last table is validated, both have the snapshot of the repair. It is cleared after the repair.
     */
    @Test
    public void testSnapshotOfEachTable()
    {
        Set<String> tags = ConcurrentHashMap.newKeySet();
        Set<String> tagsOfBothTables = ConcurrentHashMap.newKeySet();
        IMessageFilters.Filter validations = cluster.filters().inbound().verbs(Verb.VALIDATION_REQ.id).to(2).messagesMatching((from, to, message) -> {
            String tag = cluster.get(2).callOnInstance(() -> ((RepairMessage) Instance.deserializeMessage(message).payload).desc.parentSessionId.toString());
            tags.add(tag);
            if (tablesWithSnapshot(cluster.get(2), tag) == TABLES.length)
                tagsOfBothTables.add(tag);
            return false;
        }).drop();
        try
        {
            cluster.get(1).nodetoolResult("repair", "-full", "-seq", KEYSPACE).asserts().success();
        }
        finally
        {
            validations.off();
        }
        assertEquals(1, tags.size());
        assertEquals(tags, tagsOfBothTables);
        String tag = tags.iterator().next();
        cluster.forEach(instance -> await().atMost(1, TimeUnit.MINUTES).until(() -> tablesWithSnapshot(instance, tag) == 0));
    }

    private static int tablesWithSnapshot(IInvokableInstance instance, String tag)
    {
        return instance.callOnInstance(() -> {
            int tables = 0;
            for (String table : TABLES)
                if (!SnapshotManager.instance.getSnapshots(snapshot -> snapshot.getTableName().equals(table) && snapshot.getTag().equals(tag)).isEmpty())
                    tables++;
            return tables;
        });
    }

    private static void testRepair(String... options)
    {
        for (String table : TABLES)
        {
            cluster.coordinator(1).execute(withKeyspace("TRUNCATE %s." + table), ConsistencyLevel.ALL);
            // each row is on one of its replicas, in an sstable of its own
            for (int id = 0; id < ROWS; id++)
            {
                List<IInvokableInstance> replicas = replicas(id);
                IInvokableInstance replica = replicas.get(id % replicas.size());
                replica.executeInternal(withKeyspace("INSERT INTO %s." + table + " (id) VALUES (?)"), id);
                replica.flush(KEYSPACE);
            }
        }

        List<String> command = new ArrayList<>(Arrays.asList("repair", "-full"));
        command.addAll(Arrays.asList(options));
        command.add(KEYSPACE);
        cluster.get(1).nodetoolResult(command.toArray(new String[0])).asserts().success();

        for (String table : TABLES)
        {
            List<Integer> missing = new ArrayList<>();
            for (int id = 0; id < ROWS; id++)
            {
                List<IInvokableInstance> replicas = replicas(id);
                if (!replicas.contains(cluster.get(1)))
                    continue;
                for (IInvokableInstance replica : replicas)
                    if (replica.executeInternal(withKeyspace("SELECT id FROM %s." + table + " WHERE id = ?"), id).length == 0)
                        missing.add(id);
            }
            assertEquals("Rows of " + table + " that aren't on all replicas", Collections.emptyList(), missing);
        }
    }

    private static List<IInvokableInstance> replicas(int id)
    {
        List<String> endpoints = cluster.get(1).callOnInstance(() -> StorageService.instance.getNaturalEndpointsWithPort(KEYSPACE, TABLES[0], String.valueOf(id)));
        List<IInvokableInstance> replicas = new ArrayList<>();
        cluster.forEach(instance -> {
            if (endpoints.contains(instance.config().broadcastAddress().getAddress().getHostAddress() + ':' + instance.config().broadcastAddress().getPort()))
                replicas.add(instance);
        });
        return replicas;
    }
}
