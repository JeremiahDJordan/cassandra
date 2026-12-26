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

package org.apache.cassandra.distributed.test.sai;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.net.Verb;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;

public class ProbeSerialSaiReadTest extends TestBaseImpl
{
    private static String read(Cluster cluster, String query, ConsistencyLevel cl)
    {
        try
        {
            Object[][] rows = cluster.coordinator(1).execute(query, cl);
            return rows.length == 1 ? "d = " + rows[0][0] : rows.length + " rows";
        }
        catch (Throwable e)
        {
            return e.getClass().getSimpleName() + ": " + e.getMessage();
        }
    }

    @Test
    public void probe() throws Throwable
    {
        StringBuilder sb = new StringBuilder("PROBE\n");
        for (String variant : new String[]{ "v1", "v2" })
        {
            try (Cluster cluster = init(builder().withNodes(4).withConfig(c -> c.with(GOSSIP).with(NETWORK)
                                                                                .set("paxos_variant", variant)
                                                                                .set("hinted_handoff_enabled", false)).start(), 3))
            {
                cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int, c int, a int, b int, d int, PRIMARY KEY (k, c)) WITH read_repair = 'NONE'"));
                cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.t (a) USING 'sai'"));
                cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.t (b) USING 'sai'"));
                SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);
                int k = 0;
                for (boolean loose : new boolean[]{ false, true })
                {
                    SAIUtil.setNonStrictReplicaFiltering(cluster, loose);
                    for (String filter : new String[]{ "", " AND a = 1", " AND a = 1 AND b = 1" })
                        for (ConsistencyLevel cl : new ConsistencyLevel[]{ ConsistencyLevel.SERIAL, ConsistencyLevel.LOCAL_SERIAL })
                        {
                            // node 4 has no replica of the key, so it commits nothing locally
                            do
                            {
                                k++;
                                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, c, a, b, d) VALUES (?, 1, 1, 1, 1)"), ConsistencyLevel.ALL, k);
                            }
                            while (cluster.get(4).executeInternal(withKeyspace("SELECT * FROM %s.t WHERE k = ?"), k).length != 0);

                            cluster.filters().verbs(Verb.PAXOS_COMMIT_REQ.id, Verb.PAXOS2_COMMIT_REMOTE_REQ.id).drop();
                            String update;
                            try { update = cluster.coordinator(4).execute(withKeyspace("UPDATE %s.t SET d = 2 WHERE k = ? AND c = 1 IF d = 1"), ConsistencyLevel.QUORUM, k)[0][0].toString(); }
                            catch (Throwable e) { update = e.getClass().getSimpleName(); }
                            cluster.filters().reset();
                            StringBuilder local = new StringBuilder();
                            for (int n = 1; n <= 3; n++)
                                local.append(cluster.get(n).executeInternal(withKeyspace("SELECT d FROM %s.t WHERE k = ?"), k)[0][0]).append(' ');

                            String first = read(cluster, withKeyspace("SELECT d FROM %s.t WHERE k = " + k + filter), cl);
                            String then = read(cluster, withKeyspace("SELECT d FROM %s.t WHERE k = " + k), ConsistencyLevel.SERIAL);
                            sb.append("SERIALPROBE paxos ").append(variant).append(" loose=").append(loose).append(' ').append(cl).append(" [k").append(filter).append("] update ").append(update)
                              .append(", on the replicas ").append(local).append("-> ").append(first).append("; then a read by key: ").append(then).append('\n');
                        }
                }
            }
        }
        throw new AssertionError(sb.toString());
    }
}
