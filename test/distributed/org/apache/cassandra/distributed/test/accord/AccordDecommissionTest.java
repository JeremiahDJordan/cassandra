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
import org.apache.cassandra.service.accord.AccordService;

import static org.junit.Assert.assertTrue;

public class AccordDecommissionTest extends AccordDecommissionTestBase
{
    @Test
    public void testTwoDecommissionsRF2() throws Throwable
    {
        testTwoDecommissions(5, 2);
    }

    @Test
    public void testTwoDecommissionsRF3() throws Throwable
    {
        testTwoDecommissions(6, 3);
    }

    private static void testTwoDecommissions(int nodes, int rf) throws Throwable
    {
        try (Cluster cluster = start(nodes, rf))
        {
            // only the replicas of tables that use Accord matter
            cluster.schemaChange("CREATE KEYSPACE ks_rf1 WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
            cluster.schemaChange("CREATE TABLE ks_rf1.tbl (k int PRIMARY KEY, v int)");

            cluster.get(2).nodetoolResult("decommission").asserts().success();
            assertTrue(isStale(cluster, 2));
            int value = assertReadsAndWrites(cluster, 3, 0);
            long epoch = epoch(cluster.get(1));

            cluster.get(3).nodetoolResult("decommission").asserts().success();
            assertReadsAndWrites(cluster, 4, value);
            for (int i = 1; i <= nodes; i++)
            {
                if (i == 2 || i == 3) continue;
                long minEpoch = cluster.get(i).callOnInstance(() -> AccordService.instance().topology().minEpoch());
                assertTrue(minEpoch + " <= " + epoch, minEpoch > epoch);
            }
            sync(cluster.get(1));
        }
    }
}
