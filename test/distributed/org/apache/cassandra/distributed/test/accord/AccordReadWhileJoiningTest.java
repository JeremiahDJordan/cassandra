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
package org.apache.cassandra.distributed.test.accord;

import java.util.concurrent.TimeUnit;

import org.awaitility.Awaitility;
import org.junit.Test;

import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.ReadCommand.PotentialTxnConflicts;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.MultiStepOperation;
import org.apache.cassandra.tcm.Transformation;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;

@RequiresClusterMetadataService
public class AccordReadWhileJoiningTest extends TestBaseImpl
{
    private static final int KEYS = 20;
    private static final String[] MODES = { "mixed_reads", "test_interop_read" };

    /**
     * Accord has no data on node 3 yet, so it can answer neither reads nor read repairs. The other two nodes are the
     * replicas of all keys.
     */
    @Test
    public void testReadsWhileNodeJoins() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(3))
                                           .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(3, "dc0", "rack0"))
                                           .withConfig(c -> c.with(NETWORK, GOSSIP))
                                           .start(), 2))
        {
            // the first one repairs through Accord, and the second one also reads at a consistency level through Accord
            for (String mode : MODES)
            {
                cluster.schemaChange(withKeyspace("CREATE TABLE %s." + mode + "_tbl (k int PRIMARY KEY, v int) WITH transactional_mode='" + mode + '\''));
                for (int k = 0; k < KEYS; k++)
                    cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s." + mode + "_tbl (k, v) VALUES (?, ?)"), ConsistencyLevel.ALL, k, k);
            }

            IMessageFilters.Filter filter = cluster.filters().verbs(Verb.ACCORD_FETCH_DATA_REQ.id).from(3).drop();
            IInstanceConfig config = cluster.newInstanceConfig().set("auto_bootstrap", true);
            IInvokableInstance newNode = cluster.bootstrap(config);
            Thread startup = new Thread(() -> newNode.startup(cluster));
            startup.start();
            try
            {
                // node 3 is a pending replica from then on, and stays one until it gets the data from Accord
                Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> cluster.get(1).callOnInstance(() -> {
                    for (MultiStepOperation<?> sequence : ClusterMetadata.current().inProgressSequences)
                    {
                        if (sequence.nextStep() == Transformation.Kind.MID_JOIN)
                            return true;
                    }
                    return false;
                }));

                for (String mode : MODES)
                {
                    String table = mode + "_tbl";
                    String select = withKeyspace("SELECT k, v FROM %s." + table + " WHERE k = ?");
                    for (int k = 0; k < KEYS; k++)
                    {
                        assertRows(cluster.coordinator(1).execute(select, ConsistencyLevel.SERIAL, k), row(k, k));

                        // only node 1 has the new value, so that the read has to repair node 2
                        int key = k;
                        cluster.get(1).runOnInstance(() -> new Mutation(new RowUpdateBuilder(Schema.instance.getTableMetadata(KEYSPACE, table), Long.MAX_VALUE / 2, key).add("v", -key).buildUpdate(), PotentialTxnConflicts.ALLOW).apply());
                        assertRows(cluster.coordinator(1).execute(select, ConsistencyLevel.QUORUM, k), row(k, -k));
                        assertRows(cluster.get(2).executeInternal(select, k), row(k, -k));
                    }
                }
            }
            finally
            {
                filter.off();
                startup.join();
            }
        }
    }
}
