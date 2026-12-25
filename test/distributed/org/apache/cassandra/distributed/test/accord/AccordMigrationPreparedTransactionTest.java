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

import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.Session;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.test.JavaDriverUtils;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.schema.Schema;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

@RequiresClusterMetadataService
public class AccordMigrationPreparedTransactionTest extends TestBaseImpl
{
    /**
     * The transactions are prepared while the table migrates to Accord, and executed again once it has finished
     */
    @Test
    public void testExecuteAfterMigration() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2).withConfig(c -> c.with(NETWORK, GOSSIP, NATIVE_PROTOCOL).set("paxos_variant", "v2")).start());
             com.datastax.driver.core.Cluster driver = JavaDriverUtils.create(cluster);
             Session session = driver.connect())
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int)"));
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl WITH transactional_mode='full'"));
            cluster.get(1).nodetoolResult("repair", "-skip-paxos", "-skip-accord", KEYSPACE, "tbl").asserts().success();
            assertTrue(isMigrating(cluster));

            PreparedStatement write = prepare(session, "BEGIN TRANSACTION INSERT INTO %s.tbl (k, v) VALUES (1, ?); COMMIT TRANSACTION");
            PreparedStatement read = prepare(session, "BEGIN TRANSACTION SELECT v FROM %s.tbl WHERE k = 1; COMMIT TRANSACTION");
            session.execute(write.bind(1));
            assertEquals(1, session.execute(read.bind()).one().getInt("v"));

            for (int i = 1; i <= 2; i++)
                cluster.get(i).nodetoolResult("repair", "-full", KEYSPACE, "tbl").asserts().success();
            assertFalse(isMigrating(cluster));

            // the driver alternates between the nodes, so that both coordinate each of them
            for (int i = 2; i < 6; i++)
                session.execute(write.bind(i));
            for (int i = 2; i < 6; i++)
                assertEquals(5, session.execute(read.bind()).one().getInt("v"));
        }
    }

    private static PreparedStatement prepare(Session session, String query)
    {
        return session.prepare(withKeyspace(query)).setConsistencyLevel(ConsistencyLevel.QUORUM);
    }

    private static boolean isMigrating(Cluster cluster)
    {
        return cluster.get(1).callOnInstance(() -> Schema.instance.getTableMetadata(KEYSPACE, "tbl").params.transactionalMigrationFrom.isMigrating());
    }
}
