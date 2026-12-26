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

import org.assertj.core.api.Assertions;
import org.junit.Test;

import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;

@RequiresClusterMetadataService
public class AccordMigrationPartitionsTest extends TestBaseImpl
{
    private static final TokenSupplier TOKENS = TokenSupplier.evenlyDistributedTokens(3);
    private static final String SELECT = withKeyspace("SELECT k, v FROM %s.tbl WHERE k IN (?, ?)");

    /**
     * SERIAL reads of several partitions while only a part of the table can be read through Accord
     */
    @Test
    public void testSerialReadOfSeveralPartitions() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withTokenSupplier(TOKENS)
                                           .withConfig(c -> c.with(NETWORK, GOSSIP).set("paxos_variant", "v2")).start(), 3))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int)"));
            int repaired1 = keyAfter(0, 1), repaired2 = keyAfter(repaired1, 1), other = keyAfter(repaired1, 2);
            for (int k : new int[]{ repaired1, repaired2, other })
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (?, 7)"), ConsistencyLevel.ALL, k);
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl WITH transactional_mode='full'"));
            cluster.get(1).nodetoolResult("repair", "-full", "-skip-paxos", "-skip-accord", "-st", Long.toString(token(1)), "-et", Long.toString(token(2)), KEYSPACE, "tbl").asserts().success();

            assertRows(cluster.coordinator(1).execute(SELECT, ConsistencyLevel.SERIAL, repaired1, repaired2), row(repaired1, 7), row(repaired2, 7));
            Assertions.assertThatThrownBy(() -> cluster.coordinator(1).execute(SELECT, ConsistencyLevel.SERIAL, repaired1, other))
                      .hasMessageContaining("may only be requested for one partition at a time");
        }
    }

    // a key between the tokens of this node and the next one
    private static int keyAfter(int key, int node)
    {
        for (int k = key + 1; ; k++)
        {
            long token = Murmur3Partitioner.instance.getToken(Int32Type.instance.decompose(k)).getLongValue();
            if (token > token(node) && token <= token(node + 1))
                return k;
        }
    }

    private static long token(int node)
    {
        return Long.parseLong(TOKENS.tokens(node).iterator().next());
    }
}
