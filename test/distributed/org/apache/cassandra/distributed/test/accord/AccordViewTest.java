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
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.awaitility.Awaitility.await;

/**
 * Materialized views of tables with a {@code transactional_mode}.
 */
@RequiresClusterMetadataService
public class AccordViewTest extends TestBaseImpl
{
    private static final String CREATE_VIEW = "CREATE MATERIALIZED VIEW %1$s.v AS SELECT * FROM %1$s.t WHERE a IS NOT NULL AND k IS NOT NULL PRIMARY KEY (a, k)";

    @Test
    public void testUpdates() throws Exception
    {
        try (Cluster cluster = cluster(3))
        {
            createTable(cluster, "full");
            cluster.schemaChange(withKeyspace(CREATE_VIEW));
            execute(cluster, "INSERT INTO %s.t (k, a) VALUES (1, 1)");
            awaitView(cluster, row(1, 1));
            execute(cluster, "UPDATE %s.t SET a = 2 WHERE k = 1");
            awaitView(cluster, row(2, 1));
            execute(cluster, "UPDATE %s.t SET a = 3 WHERE k = 1 IF a = 2");
            awaitView(cluster, row(3, 1));
            execute(cluster, "DELETE FROM %s.t WHERE k = 1");
            awaitView(cluster);
        }
    }

    @Test
    public void testBuild() throws Exception
    {
        try (Cluster cluster = cluster(3))
        {
            createTable(cluster, "full");
            execute(cluster, "INSERT INTO %s.t (k, a) VALUES (1, 1)");
            cluster.schemaChange(withKeyspace(CREATE_VIEW));
            awaitView(cluster, row(1, 1));
        }
    }

    private static Cluster cluster(int nodes) throws Exception
    {
        return init(Cluster.build(nodes)
                           .withConfig(c -> c.with(Feature.GOSSIP, Feature.NETWORK).set("materialized_views_enabled", "true"))
                           .start());
    }

    private static void createTable(Cluster cluster, String mode)
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, a int) WITH transactional_mode = '" + mode + "'"));
    }

    private static void execute(Cluster cluster, String query)
    {
        cluster.coordinator(1).execute(withKeyspace(query), ConsistencyLevel.QUORUM);
    }

    private static void awaitView(Cluster cluster, Object[]... rows)
    {
        await().untilAsserted(() -> assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT a, k FROM %s.v"), ConsistencyLevel.ALL), rows));
    }
}
