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

import java.io.IOException;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.api.SimpleQueryResult;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.consensus.TransactionalMode;

import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.junit.Assert.assertEquals;

@RequiresClusterMetadataService
public class AccordEmptyBranchRecoveryTest extends TestBaseImpl
{
    private static Cluster cluster;

    @BeforeClass
    public static void setUp() throws IOException
    {
        cluster = init(Cluster.build(3)
                              .withoutVNodes()
                              .withConfig(c ->
                                          c.with(Feature.GOSSIP, Feature.NETWORK)
                                           .set("accord.recover_txn", "100ms")
                                           .set("accord.command_store_shard_count", "1"))
                              .start());
        cluster.schemaChange("CREATE KEYSPACE ks WITH replication={'class':'SimpleStrategy', 'replication_factor': 1}");
    }

    @AfterClass
    public static void tearDown()
    {
        if (cluster != null)
            cluster.close();
    }

    @After
    public void reset()
    {
        cluster.filters().reset();
        setRecoveryDelay("100ms");
    }

    private static void setRecoveryDelay(String delay)
    {
        cluster.forEach(instance -> instance.runOnInstance(() -> DatabaseDescriptor.setAccordRecoverTxnDelay(delay)));
    }

    @Test
    public void emptyBranchWithRecovery()
    {
        // Node 1 owns key 1, node 2 owns key 4, we simulate a case where on recovery we are forced
        // to rebuild the txn by merging. Previously there was a bug where a condition could be dropped
        // because TxnUpdate.select did not include conditions that did not have a fragment (DELETE WHERE pk=0 AND c < 0 AND c > 0).
        // This resulted in recovery running the else branch rather than performing the no-op.

        cluster.schemaChange("CREATE TABLE ks.tbl (k int, c int, v int, primary key (k, c)) WITH " + TransactionalMode.full.asCqlParam());

        String query = "BEGIN TRANSACTION\n" +
                       "  LET row1 = (SELECT * FROM ks.tbl WHERE k = 1 AND c = 0);\n" +
                       "  IF row1 IS NULL THEN\n" +
                       "    DELETE FROM ks.tbl WHERE k = 1 AND c < 0 AND c > 0;\n" +
                       "  ELSE\n" +
                       "    UPDATE ks.tbl SET v = 1 WHERE k = 1 AND c = 0;\n" +
                       "    UPDATE ks.tbl SET v = 2 WHERE k = 4 AND c = 0;\n" +
                       "  END IF\n" +
                       "COMMIT TRANSACTION";

        cluster.filters().outbound().from(3).verbs(Verb.ACCORD_APPLY_REQ.id).drop();
        cluster.coordinator(3).executeWithResult(query, ConsistencyLevel.SERIAL);

        String read = "BEGIN TRANSACTION\n" +
                      "  SELECT * FROM ks.tbl WHERE k = 1 AND c = 0;\n" +
                      "COMMIT TRANSACTION";

        SimpleQueryResult result = cluster.coordinator(3).executeWithResult(read, ConsistencyLevel.SERIAL);
        assertEquals(0, result.toObjectArrays().length);

        read = "BEGIN TRANSACTION\n" +
               "  SELECT * FROM ks.tbl WHERE k = 4 AND c = 0;\n" +
               "COMMIT TRANSACTION";

        result = cluster.coordinator(3).executeWithResult(read, ConsistencyLevel.SERIAL);
        assertEquals(0, result.toObjectArrays().length);
    }

    /**
     * Recovery merges the parts of the transaction that node 1 and node 2 have, each with the read of its own key.
     */
    @Test
    public void readsOfSeveralKeysWithRecovery()
    {
        cluster.schemaChange("CREATE TABLE ks.tbl2 (k int, c int, v int, primary key (k, c)) WITH " + TransactionalMode.full.asCqlParam());
        // recovery must not preempt these writes
        setRecoveryDelay("10s");
        cluster.coordinator(1).execute("INSERT INTO ks.tbl2 (k, c, v) VALUES (1, 0, 1)", ConsistencyLevel.QUORUM);
        cluster.coordinator(1).execute("INSERT INTO ks.tbl2 (k, c, v) VALUES (4, 0, 1)", ConsistencyLevel.QUORUM);
        setRecoveryDelay("1s");

        String query = "BEGIN TRANSACTION\n" +
                       "  LET row1 = (SELECT * FROM ks.tbl2 WHERE k = 1 AND c = 0);\n" +
                       "  LET row2 = (SELECT * FROM ks.tbl2 WHERE k = 4 AND c = 0);\n" +
                       "  SELECT row1.v, row2.v;\n" +
                       "  IF row1.v = 1 AND row2.v = 1 THEN\n" +
                       "    UPDATE ks.tbl2 SET v = 2 WHERE k = 1 AND c = 0;\n" +
                       "    UPDATE ks.tbl2 SET v = 2 WHERE k = 4 AND c = 0;\n" +
                       "  END IF\n" +
                       "COMMIT TRANSACTION";

        cluster.filters().outbound().from(3).verbs(Verb.ACCORD_APPLY_REQ.id).drop();
        // no other node may recover the transaction before its coordinator answers
        IMessageFilters.Filter recovery = cluster.filters().verbs(Verb.ACCORD_BEGIN_RECOVER_REQ.id).drop();
        assertRows(cluster.coordinator(3).execute(query, ConsistencyLevel.SERIAL), row(1, 1));
        recovery.off();

        assertRows(cluster.coordinator(3).execute("SELECT v FROM ks.tbl2 WHERE k = 1 AND c = 0", ConsistencyLevel.SERIAL), row(2));
        assertRows(cluster.coordinator(3).execute("SELECT v FROM ks.tbl2 WHERE k = 4 AND c = 0", ConsistencyLevel.SERIAL), row(2));
    }

    @Test
    public void letThatCannotMatchWithRecovery()
    {
        // Node 3 has no replica of key 1, so node 1 has to finish the txn
        String[] restrictions = { "k = 1 AND c = 9", "k IN () AND c = 0", "k = 1 AND c IN () LIMIT 1" };
        for (int i = 0; i < restrictions.length; i++)
            cluster.schemaChange("CREATE TABLE ks.unmatched" + i + " (k int, c int, v int, primary key (k, c)) WITH " + TransactionalMode.full.asCqlParam());

        // recovery must not preempt the coordinator
        setRecoveryDelay("1s");
        IMessageFilters.Filter lostApply = cluster.filters().outbound().from(3).verbs(Verb.ACCORD_APPLY_REQ.id).drop();
        for (int i = 0; i < restrictions.length; i++)
        {
            String table = "ks.unmatched" + i;
            String query = "BEGIN TRANSACTION\n" +
                           "  LET row1 = (SELECT * FROM " + table + " WHERE " + restrictions[i] + ");\n" +
                           "  IF row1 IS NULL THEN\n" +
                           "    INSERT INTO " + table + " (k, c, v) VALUES (1, 0, 1);\n" +
                           "  ELSE\n" +
                           "    INSERT INTO " + table + " (k, c, v) VALUES (1, 0, 2);\n" +
                           "  END IF\n" +
                           "COMMIT TRANSACTION";
            cluster.coordinator(3).execute(query, ConsistencyLevel.SERIAL);

            assertRows(cluster.coordinator(1).execute("SELECT c, v FROM " + table + " WHERE k = 1", ConsistencyLevel.SERIAL), row(0, 1));
        }
        lostApply.off();
    }
}
