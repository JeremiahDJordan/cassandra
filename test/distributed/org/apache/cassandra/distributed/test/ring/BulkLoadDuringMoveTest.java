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

package org.apache.cassandra.distributed.test.ring;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.Future;
import java.util.stream.Stream;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.transformations.PrepareMove;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.ClusterUtils.pauseBeforeCommit;
import static org.apache.cassandra.distributed.shared.ClusterUtils.unpauseCommits;
import static org.apache.cassandra.distributed.shared.ClusterUtils.waitForCMSToQuiesce;
import static org.junit.Assert.assertEquals;

public class BulkLoadDuringMoveTest extends TestBaseImpl
{
    // node 2 moves from the second token to NEW_TOKEN. Nodes 2, 3 and 4 keep the range up to NEW_TOKEN, and nodes 3, 4 and 5
    // have the rest of its old range
    private static final long[] TOKENS = { -4_000_000_000_000_000_000L, -2_000_000_000_000_000_000L, 0L, 2_000_000_000_000_000_000L, 4_000_000_000_000_000_000L };
    private static final long NEW_TOKEN = -3_000_000_000_000_000_000L;
    private static final int ROWS = 5;

    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    @Test
    public void testBulkLoadDuringMove() throws Throwable
    {
        try (Cluster cluster = init(builder().withNodes(5)
                                             .withTokenSupplier(node -> TOKENS[node - 1])
                                             .withTokenCount(1)
                                             .withDataDirCount(1)
                                             .withConfig(config -> config.with(NETWORK, GOSSIP))
                                             .start(), 3))
        {
            List<Integer> left = keysBetween(TOKENS[0], NEW_TOKEN);
            List<Integer> right = keysBetween(NEW_TOKEN, TOKENS[1]);
            Path afterStreams = createTables(cluster, "after_streams", left, right);
            Path beforeLastStep = createTables(cluster, "before_last_step", left, right);

            IInvokableInstance cms = cluster.get(1);
            Callable<?> midMove = pauseBeforeCommit(cms, e -> e instanceof PrepareMove.MidMove);
            Future<?> move = cluster.get(2).asyncRunsOnInstance(() -> StorageService.instance.move(Long.toString(NEW_TOKEN))).call();
            midMove.call();
            waitForCMSToQuiesce(cluster, cms);
            bulkLoad(cluster, afterStreams);

            Callable<?> finishMove = pauseBeforeCommit(cms, e -> e instanceof PrepareMove.FinishMove);
            unpauseCommits(cms);
            finishMove.call();
            waitForCMSToQuiesce(cluster, cms);
            bulkLoad(cluster, beforeLastStep);

            unpauseCommits(cms);
            move.get();

            for (String table : new String[]{ "after_streams", "before_last_step" })
            {
                for (int node : new int[]{ 2, 3, 4 })
                    assertHasRows(cluster, node, table, left);
                for (int node : new int[]{ 3, 4, 5 })
                    assertHasRows(cluster, node, table, right);
            }
        }
    }

    /**
     * @return a directory with the sstables to load, taken from a table in another keyspace
     */
    private Path createTables(Cluster cluster, String table, List<Integer> left, List<Integer> right) throws Throwable
    {
        cluster.schemaChange("CREATE KEYSPACE IF NOT EXISTS source WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 5}");
        cluster.schemaChange("CREATE TABLE source." + table + " (k int PRIMARY KEY)");
        cluster.schemaChange("CREATE TABLE " + KEYSPACE + '.' + table + " (k int PRIMARY KEY)");
        for (List<Integer> keys : List.of(left, right))
            for (int k : keys)
                cluster.coordinator(1).execute("INSERT INTO source." + table + " (k) VALUES (?)", ALL, k);
        cluster.get(1).flush("source");

        Path directory = Files.createDirectories(temporaryFolder.getRoot().toPath().resolve(KEYSPACE).resolve(table));
        Path data = Path.of(((String[]) cluster.get(1).config().getParams().get("data_file_directories"))[0], "source");
        try (Stream<Path> files = Files.walk(data, 2))
        {
            for (Path file : (Iterable<Path>) files.filter(Files::isRegularFile)::iterator)
                if (file.getParent().getFileName().toString().startsWith(table + '-'))
                    Files.copy(file, directory.resolve(file.getFileName()));
        }
        return directory;
    }

    private static void bulkLoad(Cluster cluster, Path path)
    {
        String directory = path.toString();
        cluster.get(4).runOnInstance(() -> StorageService.instance.bulkLoad(directory));
    }

    private static void assertHasRows(Cluster cluster, int node, String table, List<Integer> keys)
    {
        for (int k : keys)
            assertEquals("node " + node + " key " + k + " in " + table, 1,
                         cluster.get(node).executeInternal("SELECT k FROM " + KEYSPACE + '.' + table + " WHERE k = ?", k).length);
    }

    private static List<Integer> keysBetween(long left, long right)
    {
        List<Integer> keys = new ArrayList<>(ROWS);
        for (int k = 0; keys.size() < ROWS; k++)
        {
            long token = Murmur3Partitioner.instance.getToken(Int32Type.instance.decompose(k)).getLongValue();
            if (token > left && token <= right)
                keys.add(k);
        }
        return keys;
    }
}
