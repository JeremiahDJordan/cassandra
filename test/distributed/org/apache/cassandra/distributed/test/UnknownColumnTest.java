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

import org.apache.commons.lang3.StringUtils;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.tcm.ClusterMetadata;

import static org.apache.cassandra.Util.spinUntilTrue;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A replica gets a request that contains a column or table which it doesn't know yet
 */
public class UnknownColumnTest extends TestBaseImpl
{
    @Test
    public void testReplicaCatchesUp() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2).withConfig(c -> c.with(NETWORK, GOSSIP)).start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int)"));

            assertRefusedOnce(cluster, "ALTER TABLE %s.tbl ADD a text", "SELECT * FROM %s.tbl WHERE k = 0");
            // messages of several frames
            String large = StringUtils.repeat('a', 200_000);
            assertRefusedOnce(cluster, "ALTER TABLE %s.tbl ADD b text", "INSERT INTO %s.tbl (k, b) VALUES (0, '" + large + "')");
            assertRefusedOnce(cluster, "CREATE TABLE %s.tbl2 (k int PRIMARY KEY, v text)", "INSERT INTO %s.tbl2 (k, v) VALUES (0, '" + large + "')");

            assertRows(cluster.coordinator(2).execute(withKeyspace("SELECT b FROM %s.tbl WHERE k = 0"), ConsistencyLevel.ALL), row(large));
        }
    }

    private static void assertRefusedOnce(Cluster cluster, String schemaChange, String statement)
    {
        // node 2 only learns of the change if it fetches it
        cluster.filters()
               .inbound()
               .verbs(Verb.TCM_REPLICATION.id, Verb.TCM_NOTIFY_REQ.id, Verb.GOSSIP_DIGEST_SYN.id, Verb.GOSSIP_DIGEST_ACK.id, Verb.GOSSIP_DIGEST_ACK2.id)
               .to(2)
               .drop();
        cluster.coordinator(1).execute(withKeyspace(schemaChange), ConsistencyLevel.ONE);
        assertThatThrownBy(() -> cluster.coordinator(1).execute(withKeyspace(statement), ConsistencyLevel.ALL)).hasMessageContaining("INCOMPATIBLE_SCHEMA");

        long epoch = cluster.get(1).callOnInstance(() -> ClusterMetadata.current().epoch.getEpoch());
        cluster.get(2).runOnInstance(() -> spinUntilTrue(() -> ClusterMetadata.current().epoch.getEpoch() >= epoch, 10));
        cluster.filters().reset();
        cluster.coordinator(1).execute(withKeyspace(statement), ConsistencyLevel.ALL);
    }
}
