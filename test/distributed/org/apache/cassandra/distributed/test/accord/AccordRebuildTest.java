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

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.assertj.core.api.Assertions.assertThat;

@RequiresClusterMetadataService
public class AccordRebuildTest extends TestBaseImpl
{
    @Test
    public void testTablesLeftOut() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2).withConfig(c -> c.with(Feature.GOSSIP, Feature.NETWORK).set("paxos_variant", "v2")).start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.with_accord (k int PRIMARY KEY, v int) WITH transactional_mode = 'full'"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.without_accord (k int PRIMARY KEY, v int)"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.migrating (k int PRIMARY KEY, v int)"));
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.migrating WITH transactional_mode = 'full'"));
            cluster.schemaChange("CREATE KEYSPACE other WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");
            cluster.schemaChange("CREATE TABLE other.t (k int PRIMARY KEY, v int)");

            String message = withKeyspace("A rebuild doesn't stream tables that use Accord: %s.with_accord. ");
            assertThat(rebuild(cluster, 1, "-ks", KEYSPACE)).contains(message);
            assertThat(cluster.get(1).logs().grep(message).getResult()).hasSize(1);
            assertThat(rebuild(cluster, 1, "-ks", "other")).doesNotContain("Accord");

            // node 1 has streamed the ranges of these keyspaces already
            assertThat(rebuild(cluster, 2)).contains(message);
        }
    }

    private static String rebuild(Cluster cluster, int node, String... options)
    {
        String[] command = new String[options.length + 1];
        command[0] = "rebuild";
        System.arraycopy(options, 0, command, 1, options.length);
        NodeToolResult result = cluster.get(node).nodetoolResult(command);
        result.asserts().success();
        return result.getStdout();
    }
}
