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

import java.util.concurrent.TimeUnit;

import org.awaitility.Awaitility;
import org.junit.Test;

import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.schema.SchemaTransformation;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.transformations.AlterSchema;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A full SAI index of a non-frozen collection, which Apache Cassandra commits to the metadata log and DataStax SAI can't
 * serve, is unavailable on every node, which tells its peers so, also after a restart.
 */
@RequiresClusterMetadataService
public class UnavailableIndexTest extends TestBaseImpl
{
    @Test
    public void testFullIndexOnNonFrozenCollection() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2).withConfig(config -> config.with(GOSSIP, NETWORK)).start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (pk int PRIMARY KEY, s set<int>)"));
            String index = withKeyspace("CREATE INDEX s_idx ON %s.t(FULL(s)) USING 'sai'");
            String keyspace = KEYSPACE;
            cluster.get(2).runOnInstance(() -> {
                SchemaTransformation transformation = (SchemaTransformation) QueryProcessor.getStatement(index, ClientState.forInternalCalls(keyspace));
                ClusterMetadataService.instance().commit(new AlterSchema(transformation));
            });
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (pk, s) VALUES (0, {1})"), ConsistencyLevel.ALL);
            assertUnavailable(cluster);

            for (IInvokableInstance instance : cluster)
            {
                instance.shutdown().get();
                instance.startup();
            }
            assertUnavailable(cluster);
            cluster.forEach(instance -> instance.flush(KEYSPACE));
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT pk FROM %s.t WHERE s CONTAINS 1 ALLOW FILTERING"),
                                                      ConsistencyLevel.ALL),
                       row(0));
        }
    }

    private static void assertUnavailable(Cluster cluster)
    {
        for (IInvokableInstance node : cluster)
            node.runOnInstance(() -> assertThat(Keyspace.open(KEYSPACE).getColumnFamilyStore("t").indexManager.getIndexByName("s_idx")).isNull());
        Awaitility.await().dontCatchUncaughtExceptions().atMost(60, TimeUnit.SECONDS).untilAsserted(() -> {
            for (IInvokableInstance coordinator : cluster)
                for (IInvokableInstance replica : cluster)
                    SAIUtil.assertIndexBuildFailed(coordinator, replica, KEYSPACE, "s_idx");
        });
    }
}
