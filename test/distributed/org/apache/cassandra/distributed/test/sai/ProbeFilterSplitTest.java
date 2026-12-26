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

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;

public class ProbeFilterSplitTest extends TestBaseImpl
{
    @Test
    public void probe() throws Throwable
    {
        StringBuilder sb = new StringBuilder("PROBE\n");
        try (Cluster cluster = init(builder().withNodes(2).withConfig(c -> c.with(GOSSIP).with(NETWORK).set("hinted_handoff_enabled", false)).start(), 2))
        {
            String[] indexed = { "", "c", "a", "a b", "c a b", "z" };
            for (int i = 0; i < indexed.length; i++)
            {
                String t = "t" + i;
                cluster.schemaChange(withKeyspace("CREATE TABLE %s." + t + " (k int, c int, s int static, a int, b int, z int, PRIMARY KEY (k, c)) WITH read_repair = 'NONE'"));
                if (!indexed[i].isEmpty())
                    for (String col : indexed[i].split(" "))
                        cluster.schemaChange(withKeyspace("CREATE INDEX ON %s." + t + " (" + col + ") USING 'sai'"));
                SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);
                cluster.get(1).executeInternal(withKeyspace("INSERT INTO %s." + t + " (k, c, a) VALUES (1, 1, 1)"));
                cluster.get(2).executeInternal(withKeyspace("INSERT INTO %s." + t + " (k, c, b) VALUES (1, 1, 1)"));
                cluster.get(1).executeInternal(withKeyspace("INSERT INTO %s." + t + " (k, s) VALUES (1, 1)"));
                for (boolean nonStrict : new boolean[]{ false, true })
                {
                    SAIUtil.setNonStrictReplicaFiltering(cluster, nonStrict);
                    for (String where : new String[]{ "k = 1 AND a = 1 AND b = 1", "k = 1 AND c > 0 AND a = 1 AND b = 1", "c > 0 AND a = 1 AND b = 1", "k = 1 AND s = 1 AND b = 1", "k = 1 AND c > 0 AND s = 1 AND b = 1" })
                    {
                        String res;
                        try { res = cluster.coordinator(1).execute(withKeyspace("SELECT c FROM %s." + t + " WHERE " + where + " ALLOW FILTERING"), ConsistencyLevel.ALL).length + " rows"; }
                        catch (Throwable e) { res = e.getClass().getSimpleName() + ": " + e.getMessage(); }
                        sb.append("SPLIT index on [").append(indexed[i]).append("] loose=").append(nonStrict).append(" [").append(where).append("] ").append(res).append('\n');
                    }
                }
            }
        }
        throw new AssertionError(sb.toString());
    }
}
