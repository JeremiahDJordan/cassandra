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

import com.google.common.collect.Iterators;

import org.junit.Assert;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.ICoordinator;
import org.apache.cassandra.distributed.api.TokenSupplier;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.QUORUM;

public class GroupByFunctionTest extends TestBaseImpl
{
    @Test
    public void testGroupByFunctionWithConcurrentLocalReads() throws Throwable
    {
        // node 1 has several ranges that the other nodes don't replicate, so it reads them locally at the same time
        try (Cluster cluster = init(builder().withNodes(3)
                                             .withTokenCount(16)
                                             .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(3, 16))
                                             .start(), 1))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int, time timestamp, PRIMARY KEY (pk, time))"));
            ICoordinator coordinator = cluster.coordinator(1);
            for (int pk = 0; pk < 60; pk++)
                for (int minute = 0; minute < 60; minute++)
                    coordinator.execute(withKeyspace("INSERT INTO %s.tbl (pk, time) VALUES (?, ?)"), QUORUM, pk, minute * 60000L);

            String query = withKeyspace("SELECT pk, count(*) FROM %s.tbl GROUP BY pk, floor(time, 10m)");
            for (int i = 0; i < 20; i++)
            {
                assertGroupsOfTenRows(360, coordinator.execute(query, ConsistencyLevel.ONE));
                assertGroupsOfTenRows(360, Iterators.toArray(coordinator.executeWithPaging(query, ConsistencyLevel.ONE, 100), Object[].class));
            }
        }
    }

    private static void assertGroupsOfTenRows(int groups, Object[][] rows)
    {
        for (Object[] row : rows)
            Assert.assertEquals(10L, row[1]);
        Assert.assertEquals(groups, rows.length);
    }
}
