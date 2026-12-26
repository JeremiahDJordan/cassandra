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

import org.junit.Test;

import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.statements.ModificationStatement;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.SimpleQueryResult;
import org.apache.cassandra.distributed.impl.RowUtil;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.distributed.test.sai.SAIUtil;
import org.apache.cassandra.distributed.util.QueryResultUtil;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.service.consensus.TransactionalMode;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;

@RequiresClusterMetadataService
public class AccordInteropReadTest extends TestBaseImpl
{

    private static void localWrite(String s)
    {
        ModificationStatement stmt = (ModificationStatement) QueryProcessor.parseStatement(s).prepare(ClientState.forInternalCalls());
        stmt.executeLocally(QueryState.forInternalCalls(), QueryOptions.DEFAULT);
    }

    private static SimpleQueryResult localRead(String s)
    {
        SelectStatement stmt = (SelectStatement) QueryProcessor.parseStatement(s).prepare(ClientState.forInternalCalls());
        return RowUtil.toQueryResult(stmt.executeLocally(QueryState.forInternalCalls(), QueryOptions.DEFAULT));
    }

    private static Object[] obj(Object... values)
    {
        return values;
    }

    @Test
    public void serialReadTest() throws Throwable
    {
        try (Cluster cluster = builder().withNodes(3)
                                        .withConfig(config -> config.with(GOSSIP).with(NETWORK)).start())
        {
            cluster.schemaChange("CREATE KEYSPACE ks WITH REPLICATION={'class':'SimpleStrategy', 'replication_factor':3}");
            cluster.schemaChange("CREATE TABLE ks.tbl (k int, c int, v int, PRIMARY KEY (k, c)) WITH " + TransactionalMode.test_unsafe_writes.asCqlParam());

            cluster.get(1).runOnInstance(() -> localWrite("INSERT INTO ks.tbl (k, c, v) VALUES (1, 1, 1)"));
            cluster.get(2).runOnInstance(() -> localWrite("INSERT INTO ks.tbl (k, c, v) VALUES (1, 1, 2)"));
            cluster.get(3).shutdown();
            cluster.get(1).runOnInstance(() -> QueryResultUtil.assertThat(localRead("SELECT * FROM ks.tbl WHERE k=1")).isEqualTo(obj(obj(1, 1, 1))));
            cluster.get(2).runOnInstance(() -> QueryResultUtil.assertThat(localRead("SELECT * FROM ks.tbl WHERE k=1")).isEqualTo(obj(obj(1, 1, 2))));


            String query = "BEGIN TRANSACTION\n" +
                           "  LET row1 = (SELECT v FROM ks.tbl WHERE k=0 AND c=0);\n" +
                           "  SELECT row1.v;\n" +
                           "  IF row1 IS NULL THEN\n" +
                           "    INSERT INTO ks.tbl (k, c, v) VALUES (0, 0, 1);\n" +
                           "  END IF\n" +
                           "COMMIT TRANSACTION";

            SimpleQueryResult result = cluster.coordinator(1).executeWithResult("SELECT * FROM ks.tbl WHERE k=1", ConsistencyLevel.SERIAL);
            QueryResultUtil.assertThat(result).isEqualTo(obj(obj(1, 1, 2)));
            cluster.get(1).runOnInstance(() -> QueryResultUtil.assertThat(localRead("SELECT * FROM ks.tbl WHERE k=1")).isEqualTo(obj(obj(1, 1, 2))));
            cluster.get(2).runOnInstance(() -> QueryResultUtil.assertThat(localRead("SELECT * FROM ks.tbl WHERE k=1")).isEqualTo(obj(obj(1, 1, 2))));
        }
    }

    /**
     * The replicas that are read have different values of the static column.
     */
    @Test
    public void staticConditionTest() throws Throwable
    {
        try (Cluster cluster = builder().withNodes(3)
                                        .withConfig(config -> config.with(GOSSIP).with(NETWORK)).start())
        {
            cluster.schemaChange("CREATE KEYSPACE ks WITH REPLICATION={'class':'SimpleStrategy', 'replication_factor':3}");
            cluster.schemaChange("CREATE TABLE ks.tbl (k int, c int, s int static, v int, PRIMARY KEY (k, c)) WITH " + TransactionalMode.test_interop_read.asCqlParam());

            cluster.get(1).runOnInstance(() -> localWrite("INSERT INTO ks.tbl (k, s) VALUES (1, 1) USING TIMESTAMP 1"));
            cluster.get(2).runOnInstance(() -> localWrite("INSERT INTO ks.tbl (k, s) VALUES (1, 2) USING TIMESTAMP 2"));
            cluster.get(1).runOnInstance(() -> localWrite("INSERT INTO ks.tbl (k, s) VALUES (2, 1) USING TIMESTAMP 1"));
            cluster.get(2).runOnInstance(() -> localWrite("DELETE s FROM ks.tbl USING TIMESTAMP 2 WHERE k = 2"));
            cluster.get(3).shutdown();

            for (int i = 1; i <= 2; i++)
            {
                String update = "UPDATE ks.tbl SET v = 1 WHERE k = %d AND c = " + i + " IF s = %s AND v = null";
                assertRows(cluster.coordinator(i).execute(String.format(update, 1, 2), ConsistencyLevel.QUORUM), row(true));
                assertRows(cluster.coordinator(i).execute(String.format(update, 2, "null"), ConsistencyLevel.QUORUM), row(true));
            }
        }
    }

    /**
     * The replicas return the rows that match in one of the columns, and are asked for more if these turn out not to match in both
     */
    @Test
    public void filteringReadWithLimitTest() throws Throwable
    {
        try (Cluster cluster = builder().withNodes(2)
                                        .withConfig(config -> config.with(GOSSIP).with(NETWORK)).start())
        {
            cluster.schemaChange("CREATE KEYSPACE ks WITH REPLICATION={'class':'SimpleStrategy', 'replication_factor':2}");
            cluster.schemaChange("CREATE TABLE ks.tbl (k int, c int, a int, b int, PRIMARY KEY (k, c)) WITH read_repair = 'NONE' AND " + TransactionalMode.test_interop_read.asCqlParam());
            cluster.schemaChange("CREATE INDEX ON ks.tbl (a) USING 'sai'");
            cluster.schemaChange("CREATE INDEX ON ks.tbl (b) USING 'sai'");
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, "ks");
            SAIUtil.setNonStrictReplicaFiltering(cluster, true);
            cluster.get(1).runOnInstance(() -> localWrite("INSERT INTO ks.tbl (k, c, a) VALUES (1, 1, 1)"));
            cluster.get(2).runOnInstance(() -> localWrite("INSERT INTO ks.tbl (k, c, a) VALUES (1, 1, 1)"));
            cluster.get(1).runOnInstance(() -> localWrite("INSERT INTO ks.tbl (k, c, a) VALUES (1, 2, 1)"));
            cluster.get(2).runOnInstance(() -> localWrite("INSERT INTO ks.tbl (k, c, b) VALUES (1, 2, 1)"));

            for (String key : new String[]{ "k = 1 AND ", "" })
            {
                String query = "SELECT c FROM ks.tbl WHERE " + key + "a = 1 AND b = 1 LIMIT 1 ALLOW FILTERING";
                assertRows(cluster.coordinator(1).execute(query, ConsistencyLevel.QUORUM), row(2));
            }
        }
    }
}
