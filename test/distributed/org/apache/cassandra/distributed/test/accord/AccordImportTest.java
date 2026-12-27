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

import java.util.ArrayList;
import java.util.List;

import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.net.Verb;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;

@RequiresClusterMetadataService
public class AccordImportTest extends TestBaseImpl
{
    private static final int KEYS = 20;
    private static final String SNAPSHOT = "import";

    @Test
    public void testImport() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withConfig(config -> config.set("hinted_handoff_enabled", false).with(NETWORK, GOSSIP))
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.source (k int PRIMARY KEY, v int)"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.ordinary (k int PRIMARY KEY, v int)"));
            cluster.schemaChange("CREATE KEYSPACE accord WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}");
            cluster.schemaChange("CREATE TABLE accord.t (k int PRIMARY KEY, v int) WITH transactional_mode = 'full'");

            // node 3 misses the writes
            IMessageFilters.Filter filter = cluster.filters().verbs(Verb.MUTATION_REQ.id).to(3).drop();
            for (int k = 0; k < KEYS; k++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.source (k, v) VALUES (?, ?)"), ConsistencyLevel.QUORUM, k, k);
            filter.off();
            cluster.forEach(node -> node.nodetoolResult("snapshot", "-t", SNAPSHOT, "-cf", "source", KEYSPACE).asserts().success());

            for (IInvokableInstance node : cluster.get(1, 2))
            {
                assertThat(importInto(node, KEYSPACE, "ordinary").getStdout()).doesNotContain("nodetool repair");
                assertThat(importInto(node, "accord", "t").getStdout()).contains("nodetool repair --full accord t");
                assertThat(node.logs().grep("/ordinary uses Accord").getResult()).isEmpty();
                assertThat(node.logs().grep("accord/t uses Accord").getResult()).hasSize(1);
            }

            cluster.get(1).nodetoolResult("repair", "--full", "accord", "t").asserts().success();
            for (int k = 0; k < KEYS; k++)
                assertRows(cluster.coordinator(3).execute("SELECT k, v FROM accord.t WHERE k = ?", ConsistencyLevel.QUORUM, k), row(k, k));
        }
    }

    private static NodeToolResult importInto(IInvokableInstance node, String keyspace, String table)
    {
        String[] directories = node.callOnInstance(() -> {
            List<String> paths = new ArrayList<>();
            for (File directory : ColumnFamilyStore.getIfExists(KEYSPACE, "source").getDirectories().getCFDirectories())
                paths.add(Directories.getSnapshotDirectory(directory, SNAPSHOT).absolutePath());
            return paths.toArray(new String[0]);
        });
        List<String> command = new ArrayList<>(List.of("import", "--copy-data", keyspace, table));
        command.addAll(List.of(directories));
        NodeToolResult result = node.nodetoolResult(command.toArray(new String[0]));
        result.asserts().success();
        return result;
    }
}
