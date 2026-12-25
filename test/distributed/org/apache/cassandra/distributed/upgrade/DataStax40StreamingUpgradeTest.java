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

import java.util.ArrayList;
import java.util.List;

import org.junit.Test;

import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.distributed.shared.Versions.Version;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.apache.cassandra.config.CassandraRelevantProperties.BOOTSTRAP_SKIP_SCHEMA_CHECK;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;

/**
 * Rebuilds in both directions between a DataStax 4.0 node and a 5.0 node in HCD_1, and a bootstrap from the 4.0 node.
 */
public class DataStax40StreamingUpgradeTest extends DataStax40UpgradeTestBase
{
    private static final String[] TABLES = { "compressed", "uncompressed" };
    private static final int PARTITIONS = 10;
    private static final int ROWS_PER_PARTITION = 10;

    @Test
    public void testRebuildEntireSSTables() throws Throwable
    {
        testRebuild(true);
    }

    @Test
    public void testRebuildSSTableSections() throws Throwable
    {
        testRebuild(false);
    }

    @Test
    public void testBootstrapFromDataStax40Node() throws Throwable
    {
        UpgradeableCluster.Builder builder = clusterBuilder(2, dataStax40Version()).withTokenSupplier(TokenSupplier.evenlyDistributedTokens(3))
                                                                                   .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(3, "dc0", "rack0"));
        try (UpgradeableCluster cluster = builder.start())
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v text)"));
            cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX tbl_v ON %s.tbl (v) USING 'StorageAttachedIndex'"));
            restart(cluster, 2, CURRENT_VERSION, "HCD_1");

            // node 3 takes over the range after node 2's token from node 1
            IUpgradeableInstance source = cluster.get(1);
            long start = Long.parseLong(cluster.get(2).config().getString("initial_token"));
            List<Integer> keys = new ArrayList<>();
            IInstanceConfig config = cluster.newInstanceConfig();
            long end = Long.parseLong(config.getString("initial_token"));
            for (int pk = 0; keys.size() < PARTITIONS; pk++)
            {
                long token = Murmur3Partitioner.instance.getToken(ByteBufferUtil.bytes(pk)).token;
                if (token > start && token <= end)
                {
                    source.executeInternal(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (?, ?)"), pk, value(pk, 0));
                    keys.add(pk);
                }
            }
            source.flush(KEYSPACE);

            config.set("storage_compatibility_mode", "HCD_1").set("auto_bootstrap", true);
            IUpgradeableInstance joining = cluster.bootstrap(config, CURRENT_VERSION);
            // a 5.0 node doesn't pull the schema of a 4.0 node, and waits for it unless told not to
            try (WithProperties properties = new WithProperties().set(BOOTSTRAP_SKIP_SCHEMA_CHECK, true))
            {
                joining.startup(cluster);
            }

            for (int pk : keys)
                assertRows(joining.executeInternal(withKeyspace("SELECT pk FROM %s.tbl WHERE v = ?"), value(pk, 0)), row(pk));
        }
    }

    private static void testRebuild(boolean entireSSTables) throws Throwable
    {
        Version v40 = dataStax40Version();
        UpgradeableCluster.Builder builder = clusterBuilder(2, v40).appendConfig(config -> config.set("stream_entire_sstables", entireSSTables));
        try (UpgradeableCluster cluster = init(builder.start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.compressed (pk int, ck int, v text, PRIMARY KEY (pk, ck))"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.uncompressed (pk int, ck int, v text, PRIMARY KEY (pk, ck)) " +
                                              "WITH compression = {'enabled': 'false'}"));
            for (String table : TABLES)
                cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX " + table + "_v ON %s." + table + " (v) USING 'StorageAttachedIndex'"));
            restart(cluster, 1, CURRENT_VERSION, "HCD_1");

            writeAndRebuild(cluster.get(2), cluster.get(1), 0);
            writeAndRebuild(cluster.get(1), cluster.get(2), PARTITIONS);
        }
    }

    private static void writeAndRebuild(IUpgradeableInstance source, IUpgradeableInstance target, int firstPartition)
    {
        for (String table : TABLES)
        {
            for (int pk = firstPartition; pk < firstPartition + PARTITIONS; pk++)
            {
                for (int ck = 0; ck < ROWS_PER_PARTITION; ck++)
                    source.executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk, ck, v) VALUES (?, ?, ?)"),
                                           pk, ck, value(pk, ck));
            }
        }

        target.nodetoolResult("rebuild", "--keyspace", KEYSPACE).asserts().success();

        for (String table : TABLES)
        {
            for (int pk = firstPartition; pk < firstPartition + PARTITIONS; pk++)
            {
                Object[][] expected = new Object[ROWS_PER_PARTITION][];
                for (int ck = 0; ck < ROWS_PER_PARTITION; ck++)
                    expected[ck] = row(ck, value(pk, ck));
                assertRows(target.executeInternal(withKeyspace("SELECT ck, v FROM %s." + table + " WHERE pk = ?"), pk), expected);
                for (int ck = 0; ck < ROWS_PER_PARTITION; ck++)
                    assertRows(target.executeInternal(withKeyspace("SELECT pk, ck FROM %s." + table + " WHERE v = ?"), value(pk, ck)), row(pk, ck));
            }
        }
    }

    private static String value(int pk, int ck)
    {
        return "value " + pk + ':' + ck;
    }
}
