/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.distributed.test;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.TreeMap;
import java.util.stream.Collectors;

import com.google.common.collect.ImmutableMap;
import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.dsecompat.DseFixtures.DseNode;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.apache.cassandra.distributed.test.DseModeUpgradeTest.cluster;
import static org.apache.cassandra.distributed.test.DseModeUpgradeTest.restart;
import static org.apache.cassandra.distributed.test.DseModeUpgradeTest.testRollingRestarts;
import static org.apache.cassandra.distributed.test.DseModeUpgradeTest.testUpgrade;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The tests of {@link DseModeUpgradeTest} from DSE 5.1, in a class of their own to stay within the in-JVM dtest timeout.
 */
public class Dse51ModeUpgradeTest extends TestBaseImpl
{
    /**
     * As {@link DseModeUpgradeTest#testDse68()}, on the files a DSE 5.1.51 node left, its system.local included, with its secondary index,
     * legacy views and grants: the views are maintained, and the node fills in NONE the reverse index of grants it owed
     * since DSE_5_1.
     */
    @Test
    public void testDse51() throws Throwable
    {
        testUpgrade(DseNode.DSE_5_1_51, "DSE_5_1");
    }

    /**
     * As {@link DseModeUpgradeTest#testRollingRestarts()}, from DSE_5_1.
     */
    @Test
    public void testRollingRestartsDse51() throws Throwable
    {
        testRollingRestarts("DSE_5_1", "DSE 5.1");
    }

    /**
     * A node starts in DSE_5_1 with dse_table_features_enabled on the files of a DSE 5.1.51 node that ran Analytics and
     * Graph, whose CFS sblocks tables are on DSE's CFSCompactionStrategy. It compacts them as size-tiered, keeps DSE's
     * class and options, and moves to UPGRADING and NONE.
     */
    @Test
    public void testDse51Cfs() throws Throwable
    {
        DseNode dse = DseNode.DSE_5_1_51_FEATURES;
        try (Cluster cluster = cluster(dse, "DSE_5_1", c -> c.set("sstable", ImmutableMap.of("selected_format", "big"))
                                                             .set("cluster_name", "Test Cluster")
                                                             .set("dse_table_features_enabled", true)))
        {
            IInvokableInstance node = cluster.get(1);
            node.startup();
            assertThat(node.callOnInstance(() -> Schema.instance.getVersion())).isEqualTo(dse.schemaVersion);
            assertCfs(node, "me");
            node.executeInternal("INSERT INTO cfs.sblocks (key, column1, value) VALUES (0x01, 0x01, 0x01)");
            node.flush("cfs");
            node.forceCompact("cfs", "sblocks");
            assertCfs(node, "me");

            restart(node, "UPGRADING");
            assertCfs(node, "me");
            restart(node, "NONE");
            node.forceCompact("cfs", "sblocks");
            assertCfs(node, node.callOnInstance(() -> BigFormat.getInstance().getLatestVersion().version));
        }
    }

    /**
     * Asserts that cfs.sblocks has the block of the file CFS wrote and one sstable of {@code version}, and runs on DSE's
     * CFSCompactionStrategy with DSE's options.
     */
    private static void assertCfs(IInvokableInstance node, String version)
    {
        // the start of the block of /etc/hosts, which CFS compressed
        assertThat(Arrays.stream(node.executeInternal("SELECT value FROM cfs.sblocks")).map(row -> ByteBufferUtil.bytesToHex((ByteBuffer) row[0])))
        .anyMatch(value -> value.startsWith("8802543132372e302e302e31"));
        assertThat(node.callOnInstance(() -> {
            ColumnFamilyStore cfs = Keyspace.open("cfs").getColumnFamilyStore("sblocks");
            return cfs.getLiveSSTables().stream().map(sstable -> sstable.descriptor.version.version).collect(Collectors.toList())
                   + " " + cfs.getCompactionStrategyContainer().getStrategies().get(0).getClass().getName()
                   + " " + new TreeMap<>(cfs.metadata().params.compaction.asMap());
        })).isEqualTo("[" + version + "] com.datastax.bdp.hadoop.cfs.compaction.CFSCompactionStrategy " +
                      "{class=com.datastax.bdp.hadoop.cfs.compaction.CFSCompactionStrategy, max_threshold=64, min_threshold=2}");
    }
}
