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

package org.apache.cassandra.distributed.upgrade;

import org.junit.Test;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IInvokableInstance;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

public class ClusterMetadataUpgradeDiskBoundariesTest extends UpgradeTestBase
{
    @Test
    public void testSSTablesAreInCorrectLocationAfterGossipModeStart() throws Throwable
    {
        new TestCase()
        .nodes(1)
        .nodesToUpgrade(1)
        .withConfig((cfg) -> cfg.with(Feature.NETWORK, Feature.GOSSIP))
        .withBuilder((builder) -> builder.withDataDirCount(3))
        .upgradesToCurrentFrom(v50)
        .setup((cluster) -> {
            cluster.schemaChange(withKeyspace("ALTER KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor':1}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int) WITH compaction = {'class': 'SizeTieredCompactionStrategy', 'enabled': 'false'}"));
            // left in the commit log, replayed by the upgraded node
            for (int i = 0; i < 1000; i++)
                cluster.get(1).executeInternal(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (?, ?)"), i, i);
        })
        .runAfterClusterUpgrade((cluster) -> {
            IInvokableInstance node = (IInvokableInstance) cluster.get(1);
            long directories = node.callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore("tbl").getLiveSSTables().stream()
                                                              .map(sstable -> sstable.descriptor.directory)
                                                              .distinct()
                                                              .count());
            assertEquals(3, directories);
            assertFalse(node.callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore("tbl").hasMisplacedSSTables()));
        }).run();
    }
}
