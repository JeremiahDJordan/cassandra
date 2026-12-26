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
import java.util.Collections;
import java.util.List;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.junit.Assert.assertEquals;

@RequiresClusterMetadataService
public class AccordRangeReadTest extends TestBaseImpl
{
    private static final int ROWS = 50;

    @Test
    public void testScansWithoutEphemeralReads() throws Throwable
    {
        try (Cluster cluster = init(builder().withNodes(5)
                                             .withoutVNodes()
                                             .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                         .set("accord.ephemeral_reads", false))
                                             .start(), 3))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY) WITH transactional_mode = 'full'"));
            List<Integer> expected = new ArrayList<>(ROWS);
            for (int k = 0; k < ROWS; k++)
            {
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k) VALUES (?)"), ConsistencyLevel.QUORUM, k);
                expected.add(k);
            }

            for (int i = 0; i < 6; i++)
            {
                for (int coordinator = 1; coordinator <= cluster.size(); coordinator++)
                {
                    List<Integer> keys = new ArrayList<>(ROWS);
                    for (Object[] row : cluster.coordinator(coordinator).execute(withKeyspace("SELECT k FROM %s.t"), ConsistencyLevel.QUORUM))
                        keys.add((Integer) row[0]);
                    Collections.sort(keys);
                    assertEquals(expected, keys);
                }
            }
        }
    }
}
