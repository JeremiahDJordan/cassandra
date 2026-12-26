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

package org.apache.cassandra.service.accord.execution;

import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiFunction;

import org.junit.BeforeClass;
import org.junit.Test;

import accord.api.Key;
import accord.api.RoutingKey;
import accord.impl.SizeOfIntersectionSorter;
import accord.local.Command;
import accord.local.Commands;
import accord.local.ExecutionContext;
import accord.local.Node;
import accord.local.SafeCommandStore;
import accord.local.StoreParticipants;
import accord.messages.Accept;
import accord.messages.BeginRecovery;
import accord.primitives.Ballot;
import accord.primitives.FullRoute;
import accord.primitives.PartialDeps;
import accord.primitives.Range;
import accord.primitives.Ranges;
import accord.primitives.Routable;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import accord.topology.Shard;
import accord.topology.Topologies;
import accord.topology.Topology;
import accord.utils.SortedArrays.SortedArrayList;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.accord.AccordCommandStore;
import org.apache.cassandra.service.accord.TokenRange;

import static com.google.common.collect.Sets.newHashSet;
import static org.apache.cassandra.cql3.statements.schema.CreateTableStatement.parse;
import static org.apache.cassandra.service.accord.AccordService.getBlocking;
import static org.apache.cassandra.service.accord.AccordTestUtils.ballot;
import static org.apache.cassandra.service.accord.AccordTestUtils.createAccordCommandStore;
import static org.apache.cassandra.service.accord.AccordTestUtils.createTxn;
import static org.apache.cassandra.service.accord.AccordTestUtils.createWriteTxn;
import static org.apache.cassandra.service.accord.AccordTestUtils.txnId;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * A replica that takes part in the recovery of a write reports a later range transaction that was accepted without
 * the write as a dependency, as the write can't have been decided on the fast path then.
 */
public class AccordRangeTxnRecoveryTest
{
    private enum State { CACHED, SHRUNK, EVICTED, LOADING }

    private static final AtomicLong clock = new AtomicLong(0);

    @BeforeClass
    public static void beforeClass() throws Throwable
    {
        SchemaLoader.prepareServer();
        SchemaLoader.createKeyspace("ks", KeyspaceParams.simple(1),
                                    parse("CREATE TABLE tbl (k int, c int, v int, primary key (k, c)) WITH transactional_mode='full'", "ks"));
        StorageService.instance.initServer();
    }

    @Test
    public void testCached() throws Exception
    {
        testRecovery(State.CACHED);
    }

    @Test
    public void testShrunk() throws Exception
    {
        testRecovery(State.SHRUNK);
    }

    @Test
    public void testEvicted() throws Exception
    {
        testRecovery(State.EVICTED);
    }

    @Test
    public void testLoading() throws Exception
    {
        testRecovery(State.LOADING);
    }

    private static void testRecovery(State state) throws Exception
    {
        for (Txn.Kind kind : new Txn.Kind[]{ Txn.Kind.Read, Txn.Kind.ExclusiveSyncPoint })
        {
            try (Recovery recovery = new Recovery(kind))
            {
                recovery.acceptRangeTxn(false);
                recovery.moveRangeTxnTo(state);
                assertTrue(recovery.recoverWrite().supersedingRejects);
            }

            try (Recovery recovery = new Recovery(kind))
            {
                recovery.acceptRangeTxn(true);
                recovery.moveRangeTxnTo(state);
                assertFalse(recovery.recoverWrite().supersedingRejects);
            }
        }

        // it has no dependencies yet, and the recovery has to wait until it is decided
        try (Recovery recovery = new Recovery(Txn.Kind.ExclusiveSyncPoint))
        {
            recovery.preacceptRangeTxn();
            recovery.moveRangeTxnTo(state);
            BeginRecovery.RecoverOk reply = recovery.recoverWrite();
            assertFalse(reply.supersedingRejects);
            assertTrue(reply.simpleWait.contains(recovery.rangeTxnId));
        }
    }

    private static class Recovery implements AutoCloseable
    {
        final AccordCommandStore commandStore = createAccordCommandStore(clock::incrementAndGet, "ks", "tbl");
        final Range range;
        final Txn write = createWriteTxn(1);
        final RoutingKey key = ((Key) write.keys().get(0)).toUnseekable();
        final TxnId writeId = txnId(1, clock.incrementAndGet(), 1, Txn.Kind.Write, Routable.Domain.Key);
        final TxnId rangeTxnId;
        final FullRoute<?> rangeRoute;

        Recovery(Txn.Kind kind)
        {
            TableMetadata metadata = Schema.instance.getTableMetadata("ks", "tbl");
            range = TokenRange.fullRange(metadata.id, metadata.partitioner);
            rangeRoute = Ranges.of(range).toRoute(range.end());
            rangeTxnId = txnId(1, clock.incrementAndGet(), 1, kind, Routable.Domain.Range);
        }

        void preacceptRangeTxn() throws Exception
        {
            Txn txn = createTxn(rangeTxnId.kind(), Ranges.of(range));
            update((safeStore, participants) -> Commands.preaccept(safeStore, safeStore.get(rangeTxnId, participants), participants, rangeTxnId, txn, null, false));
        }

        void acceptRangeTxn(boolean dependsOnWrite) throws Exception
        {
            PartialDeps deps;
            try (PartialDeps.Builder builder = PartialDeps.builder(rangeRoute, true))
            {
                if (dependsOnWrite)
                    builder.add(key, writeId);
                deps = builder.build();
            }
            update((safeStore, participants) -> Commands.accept(safeStore, safeStore.get(rangeTxnId, participants), participants, rangeTxnId, Accept.Kind.SLOW, Ballot.ZERO, rangeRoute, rangeTxnId, deps));
        }

        private void update(BiFunction<SafeCommandStore, StoreParticipants, Commands.AcceptOutcome> update) throws Exception
        {
            getBlocking(commandStore.execute(ExecutionContext.unsequenced(rangeTxnId, "Test"), safeStore -> {
                assertEquals(Commands.AcceptOutcome.Success, update.apply(safeStore, StoreParticipants.update(safeStore, rangeRoute, 1, rangeTxnId, 1)));
            }));
        }

        void moveRangeTxnTo(State state)
        {
            try (AccordCommandStore.ExclusiveCaches caches = commandStore.lockCaches())
            {
                AccordCacheEntry<TxnId, Command, ?> entry = caches.commands().getUnsafe(rangeTxnId);
                if (state == State.CACHED)
                    return;

                if (state == State.SHRUNK)
                {
                    assertEquals(AccordCache.Adapter.Shrink.DONE, entry.tryShrink());
                    return;
                }

                caches.global().tryEvict(entry);
                assertNull(caches.commands().getUnsafe(rangeTxnId));
                if (state == State.LOADING)
                {
                    caches.commands().acquire(rangeTxnId);
                    assertFalse(caches.commands().getUnsafe(rangeTxnId).isLoaded());
                }
            }
        }

        BeginRecovery.RecoverOk recoverWrite() throws Exception
        {
            Node.Id node = new Node.Id(1);
            Topology topology = new Topology(1, Shard.create(range, new SortedArrayList<>(new Node.Id[]{ node }), newHashSet(node)));
            BeginRecovery recovery = new BeginRecovery(node, new Topologies.Single(SizeOfIntersectionSorter.SUPPLIER, topology), writeId, null, 0,
                                                       write, write.keys().toRoute(key), ballot(1, clock.incrementAndGet(), 1));
            return (BeginRecovery.RecoverOk) getBlocking(commandStore.submit(recovery, recovery::apply));
        }

        @Override
        public void close()
        {
            commandStore.executor().shutdown();
        }
    }
}
