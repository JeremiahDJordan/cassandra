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

package org.apache.cassandra.distributed.test.sai;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.stream.Collectors;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.utils.Throwables;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * One of three replicas has a damaged segment, and builds it again.
 */
public class DamagedJsonIndexTest extends JsonIndexTestBase
{
    private static final int ROWS = 500;
    private static final String UNORDERED = "SELECT id FROM %s.t WHERE expr(t_idx, '{\"filter\": {\"kind\": 1}}') LIMIT 500";
    private static final String SORTED = "SELECT id FROM %s.t WHERE expr(t_idx, '{\"filter\": {\"kind\": 1}, \"sort\": {\"n\": 1}}') LIMIT 500";

    /** What the searches of the damaged replica log. */
    private static final Set<String> EXPECTED = Set.of("CorruptSSTableException", "IndexNotAvailableException");

    private static Cluster cluster;

    /** Each instance has its own. */
    public static final IndexBuildInterceptor.Hold BUILD = new IndexBuildInterceptor.Hold();

    public static class BuildInterceptor
    {
        @SuppressWarnings("unused")
        public static void build(SSTableReader sstable, long before, @SuperCall Callable<Void> zuper) throws Exception
        {
            BUILD.reach(sstable.descriptor.cfname);
            zuper.call();
        }

        private static void install(ClassLoader loader)
        {
            try
            {
                new ByteBuddy().rebase(Class.forName("org.apache.cassandra.index.sai.json.JsonIndexBuilder"))
                               .method(named("build").and(takesArguments(2)))
                               .intercept(MethodDelegation.to(BuildInterceptor.class))
                               .make()
                               .load(loader, ClassLoadingStrategy.Default.INJECTION);
            }
            catch (ClassNotFoundException e)
            {
                throw new AssertionError(e);
            }
        }
    }

    @BeforeClass
    public static void setupCluster() throws IOException
    {
        cluster = init(Cluster.build(3)
                              .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                          // the damaged replica also reads for its own coordinator when it is slow
                                                          .set("dynamic_snitch", false)
                                                          .set("dynamic_snitch_badness_threshold", Double.MAX_VALUE))
                              .withInstanceInitializer((loader, number) -> BuildInterceptor.install(loader))
                              .start());
        cluster.disableAutoCompaction(KEYSPACE);
        cluster.setUncaughtExceptionsFilter(t -> Throwables.anyCauseMatches(t, cause -> EXPECTED.contains(cause.getClass().getSimpleName())));
    }

    @AfterClass
    public static void closeCluster()
    {
        if (cluster != null)
            cluster.close();
    }

    /**
     * Only the first searches without an order can fail, until the coordinators know that the index of the replica isn't queryable.
     */
    @Test
    public void testSearches()
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (id int PRIMARY KEY, doc text)"));
        cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX t_idx ON %s.t (doc) USING 'org.apache.cassandra.index.sai.json.JsonIndex'"));
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE, "t_idx");
        List<Integer> expectedIds = new ArrayList<>();
        for (int i = 0; i < ROWS; i++)
        {
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (id, doc) VALUES (?, ?)"), ConsistencyLevel.ALL, i, "{\"kind\": " + i % 5 + ", \"n\": " + i + '}');
            if (i % 5 == 1)
                expectedIds.add(i);
        }
        cluster.forEach(node -> node.flush(KEYSPACE));
        cluster.get(1).runOnInstance(() -> {
            BUILD.hold("t");
            damage("t", "Rows.db");
        });
        try
        {
            for (int coordinator = 1; coordinator <= 3; coordinator++)
                assertFound(SORTED, ConsistencyLevel.LOCAL_QUORUM, coordinator, expectedIds, true);
            await().until(() -> cluster.get(1).callOnInstance(() -> BUILD.isHeld()));
            waitForStatus("BUILD_FAILED");
            assertAllAnswer(expectedIds);
        }
        finally
        {
            cluster.get(1).runOnInstance(() -> BUILD.release());
        }
        waitForStatus("BUILD_SUCCEEDED");
        assertAllAnswer(expectedIds);
        List<Integer> local = Arrays.stream(cluster.get(1).executeInternal(withKeyspace(UNORDERED))).map(row -> (int) row[0]).collect(Collectors.toList());
        assertThat(local).containsExactlyInAnyOrderElementsOf(expectedIds);
    }

    /**
     * Waits until all nodes know the status of the index on the first one.
     */
    private static void waitForStatus(String status)
    {
        InetSocketAddress first = cluster.get(1).broadcastAddress();
        cluster.forEach(node -> await().until(() -> node.callOnInstance(() -> IndexStatusManager.instance.getIndexStatus(InetAddressAndPort.getByAddressOverrideDefaults(first.getAddress(), first.getPort()), KEYSPACE, "t_idx").name()).equals(status)));
    }

    private static void assertAllAnswer(List<Integer> expectedIds)
    {
        for (boolean isSorted : new boolean[]{ false, true })
        {
            String query = isSorted ? SORTED : UNORDERED;
            for (ConsistencyLevel level : new ConsistencyLevel[]{ ConsistencyLevel.LOCAL_QUORUM, ConsistencyLevel.ONE })
            {
                for (int coordinator = 1; coordinator <= 3; coordinator++)
                {
                    for (int i = 0; i < 2; i++)
                        assertFound(query, level, coordinator, expectedIds, isSorted);
                }
            }
        }
    }

    private static void assertFound(String query, ConsistencyLevel level, int coordinator, List<Integer> expectedIds, boolean isSorted)
    {
        List<Integer> found = Arrays.stream(cluster.coordinator(coordinator).execute(withKeyspace(query), level))
                                    .map(row -> (int) row[0])
                                    .collect(Collectors.toList());
        if (isSorted)
            assertThat(found).as("%s at %s from node %d", query, level, coordinator).containsExactlyElementsOf(expectedIds);
        else
            assertThat(found).as("%s at %s from node %d", query, level, coordinator).containsExactlyInAnyOrderElementsOf(expectedIds);
    }

    /**
     * Changes a byte in each page of the file of one SSTable, in place, as it is mapped.
     */
    private static void damage(String table, String name)
    {
        for (File directory : Keyspace.open(KEYSPACE).getColumnFamilyStore(table).getDirectories().getCFDirectories())
        {
            for (File file : directory.tryList())
            {
                if (!file.name().endsWith("+" + name))
                    continue;
                try (FileChannel channel = FileChannel.open(file.toPath(), StandardOpenOption.READ, StandardOpenOption.WRITE))
                {
                    for (long position = 100; position < channel.size(); position += 4096)
                    {
                        ByteBuffer one = ByteBuffer.allocate(1);
                        channel.read(one, position);
                        one.put(0, (byte) (one.get(0) ^ 0x55)).rewind();
                        channel.write(one, position);
                    }
                }
                catch (IOException e)
                {
                    throw new UncheckedIOException(e);
                }
                return;
            }
        }
        throw new AssertionError("No file " + name);
    }
}
