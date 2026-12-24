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

package org.apache.cassandra.distributed.test.log;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.schema.Schema;

import static org.junit.Assert.assertEquals;

public class AlterKeyspaceReplayTest extends TestBaseImpl
{
    @Test
    public void testReplicationFactorIsExpandedToAllDatacenters() throws Exception
    {
        testRestart("ks", "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
    }

    @Test
    public void testAuthKeyspace() throws Exception
    {
        testRestart("system_auth", null);
    }

    private static void testRestart(String keyspace, String create) throws Exception
    {
        try (Cluster cluster = Cluster.build().withRacks(2, 1, 1).start())
        {
            if (create != null)
                cluster.schemaChange(create);
            cluster.schemaChange("ALTER KEYSPACE " + keyspace + " WITH replication = " +
                                 "{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}");

            for (IInvokableInstance node : cluster)
            {
                String before = replication(node, keyspace);
                node.shutdown().get();
                node.startup();
                assertEquals(before, replication(node, keyspace));
            }
        }
    }

    private static String replication(IInvokableInstance node, String keyspace)
    {
        return node.callOnInstance(() -> Schema.instance.getKeyspaceMetadata(keyspace).params.replication.toString());
    }
}
