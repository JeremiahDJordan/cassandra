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

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import com.google.common.collect.Iterables;

import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.service.snapshot.SnapshotManager;
import org.apache.cassandra.service.snapshot.TableSnapshot;
import org.apache.cassandra.tcm.CMSOperations;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.shared.ClusterUtils.start;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertFalse;

@RequiresClusterMetadataService
public class MissingTableSnapshotTest extends TestBaseImpl
{
    /**
     * A cluster is started with a dump of the cluster metadata that is older than a table. The other node drops the table,
     * but keeps its data in a snapshot, from which it can be restored.
     */
    @Test
    public void testStartWithOlderDump() throws Exception
    {
        try (Cluster cluster = init(builder().withNodes(2)
                                             .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                               .set("accord.enabled", false)
                                                               .set("auto_snapshot", false)
                                                               .set("auto_snapshot_ttl", "1h"))
                                             .start()))
        {
            String filename = cluster.get(1).callOnInstance(() -> {
                try
                {
                    return CMSOperations.instance.dumpClusterMetadata();
                }
                catch (IOException e)
                {
                    throw new RuntimeException(e);
                }
            });
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, v int, dropped int) WITH allow_auto_snapshot = false"));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, v, dropped) VALUES (1, 1, 1)"), ConsistencyLevel.ALL);
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.t DROP dropped"));
            cluster.forEach(i -> i.flush(KEYSPACE));
            cluster.get(2).shutdown().get();
            cluster.get(1).nodetoolResult("drain").asserts().success();
            cluster.get(1).shutdown().get();

            start(cluster.get(1), props -> props.set(CassandraRelevantProperties.TCM_UNSAFE_BOOT_WITH_CLUSTERMETADATA, filename));
            cluster.get(2).startup();
            await().atMost(1, TimeUnit.MINUTES)
                   .until(() -> !cluster.get(2).logs().grep(withKeyspace("The tables \\[%s.t\\] are missing")).getResult().isEmpty());
            await().atMost(1, TimeUnit.MINUTES)
                   .until(() -> cluster.get(2).callOnInstance(() -> !SnapshotManager.instance.getSnapshots(s -> s.getTableName().equals("t")).isEmpty()));
            List<String> directories = cluster.get(2).callOnInstance(() -> {
                TableSnapshot snapshot = Iterables.getOnlyElement(SnapshotManager.instance.getSnapshots(s -> s.getTableName().equals("t")));
                assertFalse(snapshot.isExpiring());
                return snapshot.getDirectories().stream().map(File::path).collect(Collectors.toList());
            });

            for (String statement : Files.readString(Path.of(directories.get(0), "schema.cql")).split(";\\s*"))
                cluster.schemaChange(statement);
            for (String directory : directories)
                cluster.get(2).nodetoolResult("import", "--copy-data", KEYSPACE, "t", directory).asserts().success();
            assertRows(cluster.get(2).executeInternal(withKeyspace("SELECT * FROM %s.t")), row(1, 1));
        }
    }
}
