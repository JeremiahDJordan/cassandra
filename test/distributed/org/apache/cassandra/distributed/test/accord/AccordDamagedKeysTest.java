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

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import com.google.common.base.Throwables;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

public class AccordDamagedKeysTest extends TestBaseImpl
{
    private static final int ROWS = 20;

    @Test
    public void testRebootstrapReplacesDamagedKeys() throws Throwable
    {
        try (Cluster cluster = init(builder().withNodes(3)
                                             .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                               .set("accord.enabled", true)
                                                               .set("storage_compatibility_mode", "NONE")
                                                               .set("accord.catchup_on_start_fail_latency", "5s")
                                                               .set("accord.shutdown_grace_period", "10s"))
                                             .start()))
        {
            cluster.setUncaughtExceptionsFilter(AccordDamagedKeysTest::isFailedRead);
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int) WITH transactional_mode = 'full'"));
            IInvokableInstance node = cluster.get(1);
            write(cluster, 1);
            AccordLostJournalTest.awaitShardBounds(node);
            write(cluster, 2);

            ClusterUtils.stopUnchecked(node);
            List<Path> files = keyFiles(node);
            assertFalse(files.isEmpty());
            for (Path file : files)
                damage(file);

            node.startup();
            assertThatThrownBy(() -> read(cluster, 0)).isInstanceOf(RuntimeException.class);
            assertFalse(node.logs().grep("Accord can't load its state of some keys because .*commands_for_key.*Data.db is damaged. To rebuild it from the other replicas, " +
                                         "stop this node, empty accord.journal_directory and start once with accord.journal.replay: REBOOTSTRAP_INCOMPLETE").getResult().isEmpty());

            ClusterUtils.stopUnchecked(node);
            cluster.setUncaughtExceptionsFilter(t -> false);
            ClusterUtils.getJournalDirectory(node).deleteRecursive();
            node.config().set("accord.journal.replay", "REBOOTSTRAP_INCOMPLETE");
            node.startup();
            for (int k = 0; k < ROWS; k++)
                assertEquals(2, read(cluster, k));
        }
    }

    // the damaged file fails tasks in the background too
    private static boolean isFailedRead(Throwable t)
    {
        return Throwables.getCausalChain(t).stream()
                         .flatMap(cause -> Stream.of(cause.getStackTrace()))
                         .anyMatch(element -> element.getClassName().endsWith(".AbstractSSTableIterator"));
    }

    private static void write(Cluster cluster, int v)
    {
        for (int k = 0; k < ROWS; k++)
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (?, ?)"), ConsistencyLevel.QUORUM, k, v);
    }

    private static Object read(Cluster cluster, int k)
    {
        return cluster.coordinator(1).execute(withKeyspace("SELECT v FROM %s.tbl WHERE k = ?"), ConsistencyLevel.SERIAL, k)[0][0];
    }

    private static List<Path> keyFiles(IInvokableInstance node) throws Exception
    {
        List<Path> result = new ArrayList<>();
        for (String directory : (String[]) node.config().get("data_file_directories"))
        {
            try (Stream<Path> files = Files.walk(Paths.get(directory)))
            {
                result.addAll(files.filter(file -> file.toString().contains("commands_for_key") && file.toString().endsWith("Data.db")).collect(Collectors.toList()));
            }
        }
        return result;
    }

    private static void damage(Path file) throws Exception
    {
        byte[] bytes = Files.readAllBytes(file);
        for (int i = 0; i < bytes.length; i++)
            bytes[i] ^= 0x5a;
        Files.write(file, bytes);
    }
}
