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
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;

/**
 * The rows that a repair streams to a table with a materialized view or CDC are written like mutations.
 */
@RequiresClusterMetadataService
public class AccordStreamThroughWritePathTest extends TestBaseImpl
{
    @Test
    public void testRepair() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(c -> c.with(Feature.GOSSIP, Feature.NETWORK)
                                                             .set("materialized_views_enabled", true)
                                                             .set("cdc_enabled", true)
                                                             .set("paxos_variant", "v2"))
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.with_view (k int PRIMARY KEY, v int) WITH transactional_mode = 'mixed_reads'"));
            cluster.schemaChange(withKeyspace("CREATE MATERIALIZED VIEW %1$s.mv AS SELECT * FROM %1$s.with_view WHERE v IS NOT NULL AND k IS NOT NULL PRIMARY KEY (v, k)"));
            repairMissingRow(cluster, "with_view");
            assertRows(cluster.get(2).executeInternal(withKeyspace("SELECT v, k FROM %s.mv")), row(2, 1));

            cluster.schemaChange(withKeyspace("CREATE TABLE %s.with_cdc (k int PRIMARY KEY, v int) WITH cdc = true AND transactional_mode = 'full'"));
            repairMissingRow(cluster, "with_cdc");

            cluster.schemaChange(withKeyspace("CREATE TABLE %s.migrating (k int PRIMARY KEY, v int) WITH cdc = true"));
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.migrating WITH transactional_mode = 'full'"));
            repairMissingRow(cluster, "migrating");
        }
    }

    private static void repairMissingRow(Cluster cluster, String table)
    {
        cluster.get(1).executeInternal(withKeyspace("INSERT INTO %s." + table + " (k, v) VALUES (1, 2)"));
        cluster.get(1).nodetoolResult("repair", "--full", KEYSPACE, table).asserts().success();
        assertRows(cluster.get(2).executeInternal(withKeyspace("SELECT k, v FROM %s." + table)), row(1, 2));
    }
}
