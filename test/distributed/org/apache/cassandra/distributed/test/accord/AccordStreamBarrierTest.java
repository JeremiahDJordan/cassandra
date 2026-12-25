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

import org.apache.cassandra.Util;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.net.Verb;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;

@RequiresClusterMetadataService
public class AccordStreamBarrierTest extends TestBaseImpl
{
    private static final String SELECT = withKeyspace("SELECT k, v FROM %s.tbl");

    /**
     * Node 3 can't take part in transactions, so it doesn't know whether it has applied those that the data of the other
     * nodes contains
     */
    @Test
    public void testRepairedDataWaitsForAccord() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                             .set("paxos_variant", "v2")
                                                             .set("accord.range_syncpoint_timeout", "10s"))
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int)"));
            for (int i = 1; i <= 2; i++)
                cluster.get(i).executeInternal(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (1, 1)"));
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl WITH transactional_mode='full'"));

            IMessageFilters.Filter to = dropAccord(cluster).to(3).drop();
            IMessageFilters.Filter from = dropAccord(cluster).from(3).drop();
            cluster.get(1).nodetoolResult("repair", "-full", "-skip-accord", "-skip-paxos", KEYSPACE, "tbl").asserts().failure();
            assertRows(cluster.get(3).executeInternal(SELECT));
            Util.spinAssertEquals(0, () -> cluster.get(3).callOnInstance(AccordStreamBarrierTest::filesOnDisk), 30);

            to.off();
            from.off();
            cluster.get(1).nodetoolResult("repair", "-full", "-skip-accord", "-skip-paxos", KEYSPACE, "tbl").asserts().success();
            assertRows(cluster.get(3).executeInternal(SELECT), row(1, 1));
        }
    }

    private static int filesOnDisk()
    {
        int files = 0;
        for (File directory : Keyspace.open(KEYSPACE).getColumnFamilyStore("tbl").getDirectories().getCFDirectories())
            files += directory.tryList(File::isFile).length;
        return files;
    }

    private static IMessageFilters.Builder dropAccord(Cluster cluster)
    {
        return cluster.filters().allVerbs().messagesMatching((from, to, message) -> Verb.fromId(message.verb()).name().startsWith("ACCORD_"));
    }
}
