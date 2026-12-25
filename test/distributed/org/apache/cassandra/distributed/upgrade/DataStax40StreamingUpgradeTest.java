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

package org.apache.cassandra.distributed.upgrade;

import java.util.Arrays;
import java.util.Comparator;

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.Versions.Version;

import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.junit.Assert.assertEquals;

/**
 * Streaming between a DataStax 4.0 node and a node of this release in HCD_1, as they share a cluster during the
 * upgrade, in both directions, by entire sstables and by sections of uncompressed sstables. DataStax 4.0 sends entire
 * sstables without their index files.
 */
public class DataStax40StreamingUpgradeTest extends DataStaxUpgradeTestBase
{
    private static final int ROWS = 1000;

    @Test
    public void testStreamingFrom40() throws Throwable
    {
        testStreaming(true, false);
    }

    @Test
    public void testStreamingTo40() throws Throwable
    {
        testStreaming(false, false);
    }

    @Test
    public void testUncompressedStreamingFrom40() throws Throwable
    {
        testStreaming(true, true);
    }

    @Test
    public void testUncompressedStreamingTo40() throws Throwable
    {
        testStreaming(false, true);
    }

    /**
     * Node 1 runs DataStax 4.0 and node 2 this release. The source node has rows that the target node lacks, which the
     * target node streams with a rebuild.
     */
    private static void testStreaming(boolean from40, boolean uncompressed) throws Throwable
    {
        Version v40 = dataStax40Version();
        try (UpgradeableCluster cluster = builder(2, v40, config -> config.set("stream_entire_sstables", !uncompressed)).start())
        {
            String compression = uncompressed ? " AND compression = {'enabled': 'false'}" : "";
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.cf (k text PRIMARY KEY, c1 text, c2 text) WITH compaction = {'class': 'LeveledCompactionStrategy'}" + compression));
            cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX cf_c1 ON %s.cf (c1) USING 'StorageAttachedIndex'"));
            restart(cluster, 2, CURRENT_VERSION, "HCD_1");
            cluster.forEach(ClusterUtils::awaitRingHealthy);

            IUpgradeableInstance source = cluster.get(from40 ? 1 : 2);
            IUpgradeableInstance target = cluster.get(from40 ? 2 : 1);
            for (int i = 0; i < ROWS; i++)
                source.executeInternal(withKeyspace("INSERT INTO %s.cf (k, c1, c2) VALUES (?, 'value1', 'value2')"), Integer.toString(i));
            source.flush(KEYSPACE);

            target.executeInternal("TRUNCATE system.available_ranges");
            assertEquals(0, target.executeInternal(withKeyspace("SELECT k FROM %s.cf")).length);
            long mark = target.logs().mark();
            target.nodetoolResult("rebuild", "-ks", KEYSPACE).asserts().success();
            // the receiver reads entire sstables, or sections of them, as the sender streams them
            assertEquals(!uncompressed, !target.logs().grep(mark, "CassandraEntireSSTableStreamReader").getResult().isEmpty());
            assertEquals(uncompressed, !target.logs().grep(mark, "CassandraStreamReader").getResult().isEmpty());

            Object[][] rows = target.executeInternal(withKeyspace("SELECT k, c1, c2 FROM %s.cf"));
            assertEquals(ROWS, rows.length);
            Arrays.sort(rows, Comparator.comparingInt(row -> Integer.parseInt((String) row[0])));
            for (int i = 0; i < ROWS; i++)
                assertEquals(Arrays.asList(Integer.toString(i), "value1", "value2"), Arrays.asList(rows[i]));
            assertEquals(ROWS, target.executeInternal(withKeyspace("SELECT k FROM %s.cf WHERE c1 = 'value1'")).length);
        }
    }
}
