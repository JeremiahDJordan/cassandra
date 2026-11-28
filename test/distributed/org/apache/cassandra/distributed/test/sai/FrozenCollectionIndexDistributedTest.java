/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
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
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;

/**
 * SAI indexes on the keys, values and entries of frozen collections (CASSANDRA-18492) are built and queried on every
 * node, also after a restart.
 */
public class FrozenCollectionIndexDistributedTest extends TestBaseImpl
{
    @Test
    public void testIndexesOnFrozenCollectionElements() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(config -> config.with(GOSSIP, NETWORK)
                                                                       .set("storage_compatibility_mode", "NONE"))
                                           .start(), 2))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (pk int PRIMARY KEY, m frozen<map<int, text>>, l frozen<list<int>>)"));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (pk, m, l) VALUES (0, {1: 'a'}, [2, 3])"), ConsistencyLevel.ALL);
            cluster.forEach(instance -> instance.flush(KEYSPACE));

            cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.t(KEYS(m)) USING 'sai'"));
            cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.t(VALUES(m)) USING 'sai'"));
            cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.t(ENTRIES(m)) USING 'sai'"));
            cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.t(VALUES(l)) USING 'sai'"));
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (pk, m, l) VALUES (1, {4: 'b'}, [5])"), ConsistencyLevel.ALL);
            assertQueries(cluster);

            cluster.forEach(instance -> instance.flush(KEYSPACE));
            assertQueries(cluster);

            for (IInvokableInstance instance : cluster)
            {
                instance.shutdown().get();
                instance.startup();
            }
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);
            assertQueries(cluster);
        }
    }

    private static void assertQueries(Cluster cluster)
    {
        for (int node = 1; node <= cluster.size(); node++)
        {
            String query = withKeyspace("SELECT pk FROM %s.t WHERE ");
            assertRows(cluster.coordinator(node).execute(query + "m CONTAINS KEY 1", ConsistencyLevel.ONE), row(0));
            assertRows(cluster.coordinator(node).execute(query + "m CONTAINS 'b'", ConsistencyLevel.ONE), row(1));
            assertRows(cluster.coordinator(node).execute(query + "m[1] = 'a'", ConsistencyLevel.ONE), row(0));
            assertRows(cluster.coordinator(node).execute(query + "l CONTAINS 3", ConsistencyLevel.ONE), row(0));
            assertRows(cluster.coordinator(node).execute(query + "l CONTAINS 5", ConsistencyLevel.ONE), row(1));
        }
    }
}
