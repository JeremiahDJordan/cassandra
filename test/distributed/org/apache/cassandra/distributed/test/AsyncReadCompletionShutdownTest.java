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

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import com.datastax.driver.core.ResultSetFuture;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.exceptions.OverloadedException;
import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.QueryInfoTrackerTest.TestQueryInfoTracker;
import org.apache.cassandra.service.StorageProxy;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.test.AsyncReadCompletionTest.driver;
import static org.apache.cassandra.distributed.test.AsyncReadCompletionTest.read;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests that a single-partition read that completes from the replica responses fails as overloaded when its timeout
 * finds the native transport request executor shut down.
 */
public class AsyncReadCompletionShutdownTest extends TestBaseImpl
{
    @Test
    public void testCompletesAfterRequestExecutorShutdown() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(config -> config.with(GOSSIP, NETWORK, NATIVE_PROTOCOL)
                                                                       .set("native_transport_async_read_completion_enabled", true)
                                                                       .set("read_request_timeout", "2s")
                                                                       .set("native_transport_timeout", "30s"))
                                           .start());
             com.datastax.driver.core.Cluster driver = driver(cluster);
             Session session = driver.connect())
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int, c int, v int, PRIMARY KEY (k, c))"));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, c, v) VALUES (0, 0, 0)"), ConsistencyLevel.ALL);

            cluster.get(1).runOnInstance(() -> StorageProxy.instance.registerQueryTracker(new TestQueryInfoTracker(KEYSPACE)));

            CountDownLatch dropped = new CountDownLatch(1);
            cluster.filters().verbs(Verb.READ_REQ.id).from(1).to(2).messagesMatching((from, to, message) -> {
                dropped.countDown();
                return true;
            }).drop();
            ResultSetFuture waiting = session.executeAsync(read("SELECT v FROM %s.t WHERE k = 0", ConsistencyLevel.ALL));
            assertThat(dropped.await(30, TimeUnit.SECONDS)).isTrue();
            // the expiry of the dropped request would otherwise time out the read before the deadline timer
            cluster.get(1).runOnInstance(() -> {
                MessagingService.instance().callbacks.unsafeClear();
                Stage.NATIVE_TRANSPORT_REQUESTS.executor().shutdown();
            });

            assertThatThrownBy(() -> waiting.getUninterruptibly(1, TimeUnit.MINUTES)).isInstanceOf(OverloadedException.class);
            assertThat(cluster.get(1).callOnInstance(() -> ((TestQueryInfoTracker) StorageProxy.queryTracker()).errorReads.get())).isEqualTo(1);
        }
    }
}
