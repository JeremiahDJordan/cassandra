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

package org.apache.cassandra.distributed.test;

import java.io.File;
import java.nio.file.Files;

import org.junit.Test;

import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;

public class ViewBuildRestartTest extends TestBaseImpl
{
    /**
     * After a power loss, the end of the commit log that wasn't synced is missing.
     */
    @Test
    public void testRowsOfBuiltViewAfterLossOfCommitLog() throws Throwable
    {
        try (Cluster cluster = Cluster.build(1).withConfig(config -> config.with(NETWORK, GOSSIP).set("materialized_views_enabled", true)).start())
        {
            IInvokableInstance node = cluster.get(1);
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, v int)"));
            for (int k = 0; k < 100; k++)
                node.executeInternal(withKeyspace("INSERT INTO %s.t (k, v) VALUES (?, ?)"), k, k);
            node.flush(KEYSPACE);

            cluster.schemaChange(withKeyspace("CREATE MATERIALIZED VIEW %1$s.mv AS SELECT * FROM %1$s.t WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k)"));
            await().atMost(60, SECONDS).until(() -> node.callOnInstance(() -> SystemKeyspace.isViewBuilt(KEYSPACE, "mv")));

            node.flush("system_schema");
            node.flush("system");
            node.shutdown(false).get();
            for (File segment : new File(node.config().getString("commitlog_directory")).listFiles())
                Files.deleteIfExists(segment.toPath());
            node.startup();

            assertEquals(100, node.executeInternal(withKeyspace("SELECT * FROM %s.mv")).length);
        }
    }
}
