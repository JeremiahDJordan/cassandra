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

import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.net.Verb;

import static org.apache.cassandra.Util.spinAssertEquals;
import static org.apache.cassandra.Util.spinUntilTrue;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.ClusterUtils.getNextEpoch;
import static org.apache.cassandra.distributed.shared.ClusterUtils.pauseBeforeEnacting;
import static org.apache.cassandra.distributed.shared.ClusterUtils.unpauseEnactment;
import static org.apache.cassandra.distributed.shared.ClusterUtils.waitForCMSToQuiesce;

/**
 * A replica gets writes before the schema change that they need
 */
public class AccordWriteBeforeSchemaChangeTest extends TestBaseImpl
{
    private static final int ROWS = 5;

    private static final String CREATE_ADDED = "CREATE TABLE %s.added (k int PRIMARY KEY, v int) WITH transactional_mode='full'";

    @Test
    public void testNewTable() throws Throwable
    {
        test(CREATE_ADDED,
             "INSERT INTO %s.added (k, v) VALUES (%s, 1)",
             "SELECT * FROM %s.added");
    }

    @Test
    public void testExistingAndNewTable() throws Throwable
    {
        test(CREATE_ADDED,
             "BEGIN TRANSACTION\n" +
             "  INSERT INTO %1$s.existing (k, v) VALUES (100, 1);\n" +
             "  INSERT INTO %1$s.added (k, v) VALUES (%2$s, 1);\n" +
             "COMMIT TRANSACTION",
             "SELECT * FROM %s.added");
    }

    @Test
    public void testNewColumn() throws Throwable
    {
        test("ALTER TABLE %s.existing ADD added int",
             "INSERT INTO %s.existing (k, added) VALUES (%s, 1)",
             "SELECT * FROM %s.existing WHERE added = 1 ALLOW FILTERING");
    }

    @Test
    public void testNewColumnWithReference() throws Throwable
    {
        test("ALTER TABLE %s.existing ADD added int",
             "BEGIN TRANSACTION\n" +
             "  LET read = (SELECT v FROM %1$s.existing WHERE k = %2$s);\n" +
             "  UPDATE %1$s.existing SET added = read.v WHERE k = %2$s;\n" +
             "COMMIT TRANSACTION",
             "SELECT * FROM %s.existing WHERE added = 1 ALLOW FILTERING");
    }

    private static void test(String schemaChange, String write, String read) throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3).withConfig(c -> c.with(NETWORK, GOSSIP)).start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.existing (k int PRIMARY KEY, v int) WITH transactional_mode='full'"));
            for (int k = 0; k < ROWS; k++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.existing (k, v) VALUES (?, 1)"), ConsistencyLevel.QUORUM, k);
            waitForCMSToQuiesce(cluster, cluster.get(1));
            Callable<?> paused = pauseBeforeEnacting(cluster.get(3), getNextEpoch(cluster.get(1)));
            cluster.get(1).schemaChangeInternal(withKeyspace(schemaChange));
            paused.call();

            try
            {
                AtomicInteger applies = new AtomicInteger();
                cluster.filters().inbound().verbs(Verb.ACCORD_APPLY_REQ.id).to(3).messagesMatching((from, to, message) -> applies.incrementAndGet() < 0).drop();
                for (int k = 0; k < ROWS; k++)
                    cluster.coordinator(1).execute(String.format(write, KEYSPACE, k), ConsistencyLevel.QUORUM);
                spinUntilTrue(() -> applies.get() >= ROWS, 60);
            }
            finally
            {
                unpauseEnactment(cluster.get(3));
            }
            waitForCMSToQuiesce(cluster, cluster.get(1));

            spinAssertEquals(ROWS, 60, () -> cluster.get(3).executeInternal(withKeyspace(read)).length);
        }
    }
}
