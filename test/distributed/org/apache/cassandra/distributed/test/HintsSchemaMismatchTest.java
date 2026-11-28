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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Collections;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.Test;

import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.hints.Hint;
import org.apache.cassandra.hints.HintsService;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.StorageService;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.net.Verb.HINT_REQ;
import static org.apache.cassandra.net.Verb.MUTATION_REQ;
import static org.apache.cassandra.net.Verb.SCHEMA_PULL_REQ;
import static org.apache.cassandra.net.Verb.SCHEMA_PUSH_REQ;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class HintsSchemaMismatchTest extends TestBaseImpl
{
    @Test
    public void testHintsWaitForSchemaAgreement() throws IOException, TimeoutException
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                       .set("write_request_timeout_in_ms", 1000L))
                                           .start(), 2))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v int)"));

            IMessageFilters.Filter noSchema = cluster.filters().verbs(SCHEMA_PUSH_REQ.id, SCHEMA_PULL_REQ.id).drop();
            cluster.coordinator(1).execute(withKeyspace("CREATE TABLE %s.other (pk int PRIMARY KEY)"), ConsistencyLevel.ONE);
            cluster.filters().verbs(MUTATION_REQ.id).from(1).to(2).drop();
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (1, 1)"), ConsistencyLevel.ONE);

            cluster.get(1).logs().watchFor(Duration.ofMinutes(1), "Not delivering hints to endpoint");
            assertEquals(0, cluster.get(2).executeInternal(withKeyspace("SELECT v FROM %s.tbl WHERE pk = 1")).length);

            noSchema.off();
            cluster.get(2).nodetoolResult("resetlocalschema").asserts().success();
            await().atMost(1, TimeUnit.MINUTES).until(() -> cluster.get(2).executeInternal(withKeyspace("SELECT v FROM %s.tbl WHERE pk = 1")).length == 1);
        }
    }

    @Test
    public void testFileQueuedDuringDispatchWaitsForSchemaAgreement() throws IOException, InterruptedException
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                       .set("max_hints_file_size_in_mb", 1)
                                                                       .set("hints_request_timeout_in_ms", 60000L))
                                           .start(), 2))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v blob)"));
            UUID hostId = cluster.get(2).callOnInstance(() -> StorageService.instance.getLocalHostUUID());

            // the dispatch of the first file is held at its first hint, sent while the schemas still agree
            CountDownLatch sending = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            AtomicBoolean first = new AtomicBoolean(true);
            cluster.filters().outbound().verbs(HINT_REQ.id).from(1).to(2).messagesMatching((from, to, message) -> {
                if (first.compareAndSet(true, false))
                {
                    sending.countDown();
                    Uninterruptibles.awaitUninterruptibly(release);
                }
                return false;
            }).drop();

            // the first hint fills a file, so one flush closes that file and writes the second hint to another one,
            // which the trigger that dispatches the first file closes
            cluster.get(1).runOnInstance(() -> {
                TableMetadata table = Schema.instance.getTableMetadata(KEYSPACE, "tbl");
                for (int pk = 1; pk <= 2; pk++)
                {
                    ByteBuffer value = ByteBuffer.allocate(pk == 1 ? 1 << 20 : 1);
                    PartitionUpdate.SimpleBuilder update = PartitionUpdate.simpleBuilder(table, pk);
                    update.row().add("v", value);
                    HintsService.instance.write(hostId, Hint.create(update.buildAsMutation(), System.currentTimeMillis()));
                }
                HintsService.instance.flushAndFsyncBlockingly(Collections.singleton(hostId));
            });
            assertTrue(sending.await(1, TimeUnit.MINUTES));
            await().atMost(1, TimeUnit.MINUTES).until(() -> cluster.get(1).callOnInstance(() -> HintsService.instance.getTotalFilesNum()) == 1);

            IMessageFilters.Filter noSchema = cluster.filters().verbs(SCHEMA_PUSH_REQ.id, SCHEMA_PULL_REQ.id).drop();
            cluster.coordinator(1).execute(withKeyspace("CREATE TABLE %s.other (pk int PRIMARY KEY)"), ConsistencyLevel.ONE);
            release.countDown();

            await().atMost(1, TimeUnit.MINUTES).until(() -> cluster.get(2).executeInternal(withKeyspace("SELECT v FROM %s.tbl WHERE pk = 1")).length == 1);
            await().atMost(1, TimeUnit.MINUTES).until(() -> !cluster.get(1).logs().grep("Not delivering hints to endpoint").getResult().isEmpty()
                                                            || cluster.get(2).executeInternal(withKeyspace("SELECT v FROM %s.tbl WHERE pk = 2")).length == 1);
            assertEquals(0, cluster.get(2).executeInternal(withKeyspace("SELECT v FROM %s.tbl WHERE pk = 2")).length);

            noSchema.off();
            cluster.get(2).nodetoolResult("resetlocalschema").asserts().success();
            await().atMost(1, TimeUnit.MINUTES).until(() -> cluster.get(2).executeInternal(withKeyspace("SELECT v FROM %s.tbl WHERE pk = 2")).length == 1);
        }
    }
}
