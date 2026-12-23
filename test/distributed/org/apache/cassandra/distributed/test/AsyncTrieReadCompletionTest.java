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

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import com.datastax.driver.core.SimpleStatement;
import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import com.datastax.driver.core.exceptions.ReadTimeoutException;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.io.sstable.format.trie.TrieTableFormat;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.reads.trie.RefCountedTrieBuffer;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * Runs the tests of {@link AsyncReadCompletionTest} on the trie read path. Every test checks that the pooled buffers of
 * its responses are released.
 */
public class AsyncTrieReadCompletionTest extends AsyncReadCompletionTest
{
    @BeforeClass
    public static void setupCluster() throws Throwable
    {
        // the budget lets replicas count the deletions they read, so that the tombstone thresholds apply
        setupCluster(Verb.TRIE_READ_REQ, config -> config.set("storage_compatibility_mode", StorageCompatibilityMode.NONE.name())
                                                         .set("trie_read_exact_tombstone_budget", 64)
                                                         .set("sstable.selected_format", TrieTableFormat.NAME)
                                                         .set("trie_read_path_enabled", true));
    }

    @After
    public void checkBuffersReleased()
    {
        cluster.filters().reset();
        for (int node = 1; node <= 3; node++)
        {
            int n = node;
            await().atMost(30, TimeUnit.SECONDS)
                   .untilAsserted(() -> assertThat(cluster.get(n).callOnInstance(() -> RefCountedTrieBuffer.activePooledCount())).isZero());
        }
    }

    @Test
    @Override
    public void testReadRepairReadTimeout()
    {
        // the metric that the overridden test checks doesn't count trie reads
        writeMismatch(5, 2, 3);
        dropDataReadsOfReadRepair();

        assertThatThrownBy(() -> session().execute(read("SELECT abs(v) AS v FROM %s.t WHERE k = 5", ConsistencyLevel.QUORUM)))
            .isInstanceOfSatisfying(ReadTimeoutException.class,
                                    e -> assertThat(e.getConsistencyLevel()).isEqualTo(com.datastax.driver.core.ConsistencyLevel.QUORUM));
    }

    @Test
    public void testTakesTriePath()
    {
        insert(20, 0, 20);

        SimpleStatement statement = read("SELECT abs(v) AS v FROM %s.t WHERE k = 20", ConsistencyLevel.QUORUM);
        assertTakesTriePath(() -> assertThat(session().execute(statement).one().getInt("v")).isEqualTo(20));
    }

    private static void assertTakesTriePath(Runnable read)
    {
        assertThat(countRequests(Verb.TRIE_READ_REQ, read)).isPositive();
        assertThat(countRequests(Verb.READ_REQ, read)).isZero();
    }

    /**
     * Runs the read, and returns how many requests of the given verb node 1 sends for it.
     */
    private static int countRequests(Verb verb, Runnable read)
    {
        AtomicInteger requests = new AtomicInteger();
        IMessageFilters.Filter count = cluster.filters().outbound().verbs(verb.id).from(1).messagesMatching((from, to, message) -> {
            requests.incrementAndGet();
            return false;
        }).drop();
        read.run();
        count.off();
        return requests.get();
    }

    @Test
    public void testTableThatCachesRowsTakesOrdinaryPath()
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_row_cache (k int PRIMARY KEY, v int) WITH caching = {'keys': 'ALL', 'rows_per_partition': 'ALL'}"));
        cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t_row_cache (k, v) VALUES (1, 1)"), ConsistencyLevel.ALL);

        SimpleStatement statement = read("SELECT v FROM %s.t_row_cache WHERE k = 1", ConsistencyLevel.QUORUM);
        Runnable read = () -> assertThat(session().execute(statement).one().getInt("v")).isEqualTo(1);
        assertThat(countRequests(Verb.READ_REQ, read)).isPositive();
        assertThat(countRequests(Verb.TRIE_READ_REQ, read)).isZero();
        assertThat(countOverLimit(read)).isOne();
    }
}
