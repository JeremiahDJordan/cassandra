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

package org.apache.cassandra.distributed.test;

import java.nio.ByteBuffer;
import java.util.List;

import org.apache.cassandra.batchlog.Batch;
import org.apache.cassandra.batchlog.BatchlogManager;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.TimeUUID;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.service.StorageService;

import static java.util.concurrent.TimeUnit.DAYS;
import static org.apache.cassandra.cql3.QueryProcessor.executeInternal;
import static org.apache.cassandra.db.SystemKeyspace.BootstrapState.COMPLETED;
import static org.apache.cassandra.db.SystemKeyspace.BootstrapState.DECOMMISSIONED;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.service.StorageService.Mode.DECOMMISSION_FAILED;
import static org.apache.cassandra.service.StorageService.Mode.NORMAL;
import static org.apache.cassandra.utils.Clock.Global.currentTimeMillis;
import static org.apache.cassandra.utils.FBUtilities.getBroadcastAddressAndPort;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class DecommissionBatchlogTest extends DecommissionTester
{
    @Test
    public void testDecommissionFailsWhileBatchesAreKept() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(config -> config.with(GOSSIP)
                                                                       .with(NETWORK))
                                           .start()))
        {
            cluster.get(1).runOnInstance(() -> {
                // a batch at a messaging version above the highest this node knows is kept, not replayed
                TimeUUID id = TimeUUID.Generator.atUnixMillis(currentTimeMillis() - DAYS.toMillis(1), 0);
                executeInternal("INSERT INTO system.batches (id, mutations, version) VALUES (?, ?, ?)",
                                id, List.of(ByteBuffer.wrap(new byte[]{ 1 })), MessagingService.maximum_version + 1);

                // the decommission fails before the node starts leaving the ring, with no replay before it
                try
                {
                    StorageService.instance.decommission(true);
                    fail("the decommission should fail while the batch is kept");
                }
                catch (Throwable t)
                {
                    assertTrue(t.getMessage(), t.getMessage().contains(id.toString()));
                }
                assertFalse(StorageService.instance.getTokenMetadata().isLeaving(getBroadcastAddressAndPort()));
                assertEquals(NORMAL.name(), StorageService.instance.getOperationMode());
                assertEquals(COMPLETED.name(), StorageService.instance.getBootstrapState());

                // once the row is deleted, the decommission completes
                executeInternal("DELETE FROM system.batches WHERE id = ?", id);
                try
                {
                    StorageService.instance.decommission(true);
                }
                catch (InterruptedException e)
                {
                    throw new RuntimeException(e);
                }
                assertEquals(DECOMMISSIONED.name(), StorageService.instance.getBootstrapState());
            });
        }
    }

    @Test
    public void testDecommissionFailsAtUndecodableBatch() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(config -> config.with(GOSSIP)
                                                                       .with(NETWORK))
                                           .start()))
        {
            // the batchlog replay task of node 1 also reports its failure as uncaught
            cluster.setUncaughtExceptionsFilter((node, t) -> node == 1 && t.getMessage() != null &&
                                                             t.getMessage().contains("cannot be decoded"));
            cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".tbl (pk int PRIMARY KEY, v int)");
            cluster.get(1).runOnInstance(() -> {
                // a batch naming a column this node does not have cannot be decoded
                TableMetadata withAdded = Schema.instance.getTableMetadata(KEYSPACE, "tbl")
                                                         .unbuild()
                                                         .addRegularColumn("added", Int32Type.instance)
                                                         .build();
                DecoratedKey key = withAdded.partitioner.decorateKey(ByteBufferUtil.bytes(0));
                Mutation.SimpleBuilder mutation = Mutation.simpleBuilder(KEYSPACE, key);
                mutation.update(withAdded).row().add("added", 1);
                // fresh, not backdated: no replay before the store can pass it, and the decommission sleeps at least
                // the batchlog timeout before its own replay
                TimeUUID id = TimeUUID.Generator.nextTimeUUID();
                BatchlogManager.store(Batch.createLocal(id, FBUtilities.timestampMicros(), List.of(mutation.build())));

                // the decommission fails at the batchlog replay, with the decoding error of the batch
                try
                {
                    StorageService.instance.decommission(true);
                    fail("the decommission should fail at the batch");
                }
                catch (Throwable t)
                {
                    assertTrue(t.getMessage(), t.getMessage().contains(id.toString()));
                    assertTrue(t.getMessage(), t.getMessage().contains("Unknown column added"));
                }
                assertEquals(DECOMMISSION_FAILED.name(), StorageService.instance.getOperationMode());
                // the batch is kept
                assertFalse(executeInternal("SELECT id FROM system.batches WHERE id = ?", id).isEmpty());

                // once the row is deleted, the decommission completes
                executeInternal("DELETE FROM system.batches WHERE id = ?", id);
                try
                {
                    StorageService.instance.decommission(true);
                }
                catch (InterruptedException e)
                {
                    throw new RuntimeException(e);
                }
                assertEquals(DECOMMISSIONED.name(), StorageService.instance.getBootstrapState());
            });
        }
    }
}
