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

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.Versions.Version;

import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;

/**
 * Rebuilds in both directions between a DataStax 4.0 node and a 5.0 node in HCD_1.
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

    private static void testRebuild(boolean entireSSTables) throws Throwable
    {
        Version v40 = dataStax40Version();
        UpgradeableCluster.Builder builder = clusterBuilder(2, v40).appendConfig(config -> config.set("stream_entire_sstables", entireSSTables));
        try (UpgradeableCluster cluster = init(builder.start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.compressed (pk int, ck int, v text, PRIMARY KEY (pk, ck))"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.uncompressed (pk int, ck int, v text, PRIMARY KEY (pk, ck)) " +
                                              "WITH compression = {'enabled': 'false'}"));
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
            }
        }
    }

    private static String value(int pk, int ck)
    {
        return "value " + pk + ':' + ck;
    }
}
