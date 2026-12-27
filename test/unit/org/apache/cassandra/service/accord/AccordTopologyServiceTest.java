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

package org.apache.cassandra.service.accord;

import org.junit.Test;

import accord.local.Node;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.service.accord.topology.AccordTopologyService;
import org.apache.cassandra.tcm.ClusterMetadata;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class AccordTopologyServiceTest extends CQLTester
{
    @Test
    public void testIsRemoved() throws Throwable
    {
        AccordTopologyService service = new AccordTopologyService(new Node.Id(1), SimpleAccordEndpointMap.INSTANCE);
        createTable("CREATE TABLE %s (k int PRIMARY KEY)");
        TokenRange range = TokenRange.fullRange(currentTableMetadata().id, currentTableMetadata().partitioner);
        assertFalse(service.isRemoved(range, epoch()));

        dropTable("DROP TABLE %s");
        assertTrue(service.isRemoved(range, epoch()));
        // a later epoch could have added it
        assertFalse(service.isRemoved(range, epoch() + 1));
    }

    private static long epoch()
    {
        return ClusterMetadata.current().epoch.getEpoch();
    }
}
