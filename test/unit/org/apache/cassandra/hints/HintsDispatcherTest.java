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
package org.apache.cassandra.hints;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import javax.annotation.Nullable;

import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.RateLimiter;
import com.google.common.util.concurrent.Uninterruptibles;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.Util;
import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.IMutation;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.WriteType;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.exceptions.RequestFailure;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.exceptions.RetryOnDifferentSystemException;
import org.apache.cassandra.exceptions.WriteTimeoutException;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.MockMessagingService;
import org.apache.cassandra.net.MockMessagingSpy;
import org.apache.cassandra.net.NoPayload;
import org.apache.cassandra.net.RequestCallbacks;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaTestUtil;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.AccordTimestamps;
import org.apache.cassandra.service.accord.IAccordService.IAccordResult;
import org.apache.cassandra.service.accord.txn.TxnDataResult;
import org.apache.cassandra.service.accord.txn.TxnResult;
import org.apache.cassandra.service.consensus.migration.ConsensusMigrationMutationHelper;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.hints.HintsDispatcher.Callback.Outcome.FAILURE;
import static org.apache.cassandra.hints.HintsDispatcher.Callback.Outcome.RETRY_DIFFERENT_SYSTEM;
import static org.apache.cassandra.hints.HintsDispatcher.Callback.Outcome.SUCCESS;
import static org.apache.cassandra.hints.HintsDispatcher.Callback.Outcome.TIMEOUT;
import static org.apache.cassandra.hints.HintsTestUtil.assertHintsEqual;
import static org.apache.cassandra.net.MockMessagingService.verb;
import static org.apache.cassandra.net.Verb.HINT_REQ;
import static org.apache.cassandra.net.Verb.HINT_RSP;
import static org.apache.cassandra.utils.ByteBufferUtil.bytes;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

public class HintsDispatcherTest
{
    private static final String KEYSPACE = "hints_dispatcher_test";
    private static final String DROPPED_KEYSPACE = "hints_dispatcher_test_dropped";
    private static final String MATCHING_VERSION_TABLE = "matching_version";
    private static final String DIFFERENT_VERSION_TABLE = "different_version";
    private static final String STORED_VERSION_TABLE = "stored_version";
    private static final String LIVE_TABLE = "live_table";
    private static final String RETRY_DROPPED_TABLE = "retry_dropped";
    private static final String RETRY_UNKNOWN_TABLE = "retry_unknown";
    private static final String RETRY_TRUNCATED_TABLE = "retry_truncated";
    private static final String TRUNCATED_TABLE = "truncated";
    private static final String REHINT_TRUNCATED_TABLE = "rehint_truncated";
    private static final String ROUTE_DROPPED_TABLE = "route_dropped";
    private static final UUID HOST_ID = UUID.randomUUID();
    private static InetAddressAndPort address;

    @BeforeClass
    public static void defineSchema()
    {
        SchemaLoader.prepareServer();
        address = FBUtilities.getBroadcastAddressAndPort();
        SchemaLoader.createKeyspace(KEYSPACE,
                                    KeyspaceParams.simple(1),
                                    SchemaLoader.standardCFMD(KEYSPACE, MATCHING_VERSION_TABLE),
                                    SchemaLoader.standardCFMD(KEYSPACE, DIFFERENT_VERSION_TABLE),
                                    SchemaLoader.standardCFMD(KEYSPACE, STORED_VERSION_TABLE),
                                    SchemaLoader.standardCFMD(KEYSPACE, LIVE_TABLE),
                                    SchemaLoader.standardCFMD(KEYSPACE, RETRY_DROPPED_TABLE),
                                    SchemaLoader.standardCFMD(KEYSPACE, RETRY_UNKNOWN_TABLE),
                                    SchemaLoader.standardCFMD(KEYSPACE, RETRY_TRUNCATED_TABLE),
                                    SchemaLoader.standardCFMD(KEYSPACE, TRUNCATED_TABLE),
                                    SchemaLoader.standardCFMD(KEYSPACE, REHINT_TRUNCATED_TABLE),
                                    SchemaLoader.standardCFMD(KEYSPACE, ROUTE_DROPPED_TABLE));
        SchemaLoader.createKeyspace(DROPPED_KEYSPACE, KeyspaceParams.simple(1), SchemaLoader.standardCFMD(DROPPED_KEYSPACE, LIVE_TABLE));
    }

    @After
    public void cleanup()
    {
        MockMessagingService.cleanup();
        ConsensusMigrationMutationHelper.resetInstanceForTest();
    }

    @Test
    public void dispatchesEncodedHintForDroppedTableWhenVersionsMatch() throws Exception
    {
        File directory = new File(Files.createTempDirectory(null));
        try
        {
            File file = writeHint(directory, MATCHING_VERSION_TABLE);
            SchemaTestUtil.announceTableDrop(KEYSPACE, MATCHING_VERSION_TABLE);
            MockMessagingSpy spy = respondingSpy();

            try (HintsDispatcher dispatcher = dispatcher(file, MessagingService.VERSION_DS_12))
            {
                assertTrue(dispatcher.dispatch());
            }

            Message<?> message = spy.captureMessageOut().get(1, TimeUnit.SECONDS);
            assertTrue(message.payload instanceof HintMessage.Encoded);
        }
        finally
        {
            directory.deleteRecursive();
        }
    }

    @Test
    public void skipsDroppedTableHintWhenVersionsDiffer() throws Exception
    {
        File directory = new File(Files.createTempDirectory(null));
        try
        {
            File file = writeHint(directory, DIFFERENT_VERSION_TABLE);
            SchemaTestUtil.announceTableDrop(KEYSPACE, DIFFERENT_VERSION_TABLE);
            MockMessagingSpy spy = respondingSpy();

            try (HintsDispatcher dispatcher = dispatcher(file, MessagingService.VERSION_DS_11))
            {
                assertTrue(dispatcher.dispatch());
            }

            spy.interceptNoMsg(100, TimeUnit.MILLISECONDS).get(1, TimeUnit.SECONDS);
        }
        finally
        {
            directory.deleteRecursive();
        }
    }

    @Test
    public void dispatchesDecodedHintWhenVersionsDiffer() throws Exception
    {
        File directory = new File(Files.createTempDirectory(null));
        try
        {
            File file = writeHint(directory, LIVE_TABLE);
            MockMessagingSpy spy = respondingSpy();

            try (HintsDispatcher dispatcher = dispatcher(file, MessagingService.VERSION_DS_11))
            {
                assertTrue(dispatcher.dispatch());
            }

            Message<?> message = spy.captureMessageOut().get(1, TimeUnit.SECONDS);
            assertTrue(message.payload instanceof HintMessage);
            assertNotNull(((HintMessage) message.payload).hint());
        }
        finally
        {
            directory.deleteRecursive();
        }
    }

    @Test
    public void dispatchesEncodedHintWhenSerializationVersionsMatch() throws Exception
    {
        File directory = new File(Files.createTempDirectory(null));
        try
        {
            File file = writeHint(directory, LIVE_TABLE, HintsDescriptor.VERSION_DS_20);
            MockMessagingSpy spy = respondingSpy();

            try (HintsDispatcher dispatcher = dispatcher(file, MessagingService.VERSION_DS_22))
            {
                assertTrue(dispatcher.dispatch());
            }

            Message<?> message = spy.captureMessageOut().get(1, TimeUnit.SECONDS);
            assertTrue(message.payload instanceof HintMessage.Encoded);
        }
        finally
        {
            directory.deleteRecursive();
        }
    }

    @Test
    public void dispatchesEncodedHintStoredBelowTheCurrentVersion() throws Exception
    {
        File directory = new File(Files.createTempDirectory(null));
        try
        {
            File file = writeHint(directory, LIVE_TABLE, HintsDescriptor.VERSION_DS_20);
            MockMessagingSpy spy = respondingSpy();

            try (HintsDispatcher dispatcher = dispatcher(file, MessagingService.VERSION_DS_30))
            {
                assertTrue(dispatcher.dispatch());
            }

            Message<?> message = spy.captureMessageOut().get(1, TimeUnit.SECONDS);
            assertTrue(message.payload instanceof HintMessage.Encoded);
            TableId tableId = Schema.instance.getTableMetadata(KEYSPACE, LIVE_TABLE).id;
            assertEquals(tableId, received(message, MessagingService.VERSION_DS_30).hint().mutation().getTableIds().iterator().next());
        }
        finally
        {
            directory.deleteRecursive();
        }
    }

    @Test
    public void dispatchesEncodedHintForDroppedTableStoredBelowTheCurrentVersion() throws Exception
    {
        File directory = new File(Files.createTempDirectory(null));
        try
        {
            File file = writeHint(directory, STORED_VERSION_TABLE, HintsDescriptor.VERSION_DS_20);
            TableId tableId = Schema.instance.getTableMetadata(KEYSPACE, STORED_VERSION_TABLE).id;
            SchemaTestUtil.announceTableDrop(KEYSPACE, STORED_VERSION_TABLE);
            MockMessagingSpy spy = respondingSpy();

            try (HintsDispatcher dispatcher = dispatcher(file, MessagingService.VERSION_DS_30))
            {
                assertTrue(dispatcher.dispatch());
            }

            Message<?> message = spy.captureMessageOut().get(1, TimeUnit.SECONDS);
            assertTrue(message.payload instanceof HintMessage.Encoded);
            assertEquals(tableId, received(message, MessagingService.VERSION_DS_30).unknownTableID());
        }
        finally
        {
            directory.deleteRecursive();
        }
    }

    @Test
    public void dispatchesDecodedHintToApachePeer() throws Exception
    {
        File directory = new File(Files.createTempDirectory(null));
        try
        {
            File file = writeHint(directory, LIVE_TABLE, HintsDescriptor.VERSION_DS_30);
            MockMessagingSpy spy = respondingSpy();

            try (HintsDispatcher dispatcher = dispatcher(file, MessagingService.VERSION_60))
            {
                assertTrue(dispatcher.dispatch());
            }

            Message<?> message = spy.captureMessageOut().get(1, TimeUnit.SECONDS);
            assertTrue(message.payload instanceof HintMessage);
            assertNotNull(((HintMessage) message.payload).hint());
        }
        finally
        {
            directory.deleteRecursive();
        }
    }

    @Test
    public void dispatchesEncodedHintForTableThisNodeDoesNotKnow() throws Exception
    {
        File directory = new File(Files.createTempDirectory(null));
        try
        {
            TableMetadata table = SchemaLoader.standardCFMD(KEYSPACE, "unknown_to_sender").build();
            long now = System.currentTimeMillis();
            Hint hint = Hint.create(new RowUpdateBuilder(table, TimeUnit.MILLISECONDS.toMicros(now), bytes("key"))
                                    .clustering("column")
                                    .add("val", "value")
                                    .build(), now);
            File file = writeHints(directory, HintsDescriptor.VERSION_DS_20, hint);
            MockMessagingSpy spy = respondingSpy();

            try (HintsDispatcher dispatcher = dispatcher(file, MessagingService.VERSION_DS_30))
            {
                assertTrue(dispatcher.dispatch());
            }

            Message<?> message = spy.captureMessageOut().get(1, TimeUnit.SECONDS);
            assertTrue(message.payload instanceof HintMessage.Encoded);
            // the receiver knows the table
            SchemaTestUtil.announceNewTable(table);
            assertHintsEqual(hint, received(message, MessagingService.VERSION_DS_30).hint());
        }
        finally
        {
            directory.deleteRecursive();
        }
    }

    @Test
    public void dispatchesDecodedHintStoredAtVersionDS30ToDataStax50Peer() throws Exception
    {
        File directory = new File(Files.createTempDirectory(null));
        try
        {
            long now = System.currentTimeMillis();
            File file = writeHints(directory, HintsDescriptor.VERSION_DS_30, hint(LIVE_TABLE, "a", now, 3600));
            MockMessagingSpy spy = respondingSpy();

            try (HintsDispatcher dispatcher = dispatcher(file, MessagingService.VERSION_DS_22))
            {
                assertTrue(dispatcher.dispatch());
            }

            Message<?> message = spy.captureMessageOut().get(1, TimeUnit.SECONDS);
            assertTrue(message.payload instanceof HintMessage);
            assertEquals("a", keyOf(received(message, MessagingService.VERSION_DS_22)));
        }
        finally
        {
            directory.deleteRecursive();
        }
    }

    @Test
    public void dispatchesThePageAgainAtTheNewVersionOfThePeer() throws Exception
    {
        File directory = new File(Files.createTempDirectory(null));
        try
        {
            long now = System.currentTimeMillis();
            File file = writeHints(directory, HintsDescriptor.VERSION_DS_20, hint(LIVE_TABLE, "a", now, 3600));
            // the peer was at VERSION_DS_30 when the dispatch started, the connection is at VERSION_60 now
            MockMessagingSpy spy = MockMessagingService.when(verb(HINT_REQ)).respond((message, to) -> {
                try
                {
                    HintMessage.serializer.serialize((SerializableHintMessage) message.payload, new DataOutputBuffer(), MessagingService.VERSION_60);
                    return Message.internalResponse(HINT_RSP, NoPayload.noPayload);
                }
                catch (IllegalArgumentException | IOException e)
                {
                    MessagingService.instance().callbacks.remove(message.id(), to).callback.onFailure(to, RequestFailure.forReason(RequestFailureReason.UNKNOWN));
                    return null;
                }
            });

            InputPosition position;
            try (HintsDispatcher dispatcher = dispatcher(file, MessagingService.VERSION_DS_30))
            {
                assertFalse(dispatcher.dispatch());
                position = dispatcher.dispatchPosition();
            }
            assertEquals(0, position.subtract(firstPagePosition(file)));

            try (HintsDispatcher dispatcher = dispatcher(file, MessagingService.VERSION_60))
            {
                dispatcher.seek(position);
                assertTrue(dispatcher.dispatch());
            }

            List<Message<?>> messages = spy.captureMessageOut(2).get(1, TimeUnit.SECONDS);
            assertTrue(messages.get(0).payload instanceof HintMessage.Encoded);
            assertTrue(messages.get(1).payload instanceof HintMessage);
            assertEquals("a", keyOf(received(messages.get(1), MessagingService.VERSION_60)));
        }
        finally
        {
            directory.deleteRecursive();
        }
    }

    @Test
    public void retriesTheRejectedHintAfterAHintForADroppedTable() throws Exception
    {
        File directory = new File(Files.createTempDirectory(null));
        try
        {
            long now = System.currentTimeMillis();
            File file = writeHints(directory, HintsDescriptor.VERSION_DS_20,
                                   hint(RETRY_DROPPED_TABLE, "a", now, 3600),
                                   hint(LIVE_TABLE, "b", now, 3600),
                                   hint(LIVE_TABLE, "c", now, 3600));
            SchemaTestUtil.announceTableDrop(KEYSPACE, RETRY_DROPPED_TABLE);
            AtomicInteger rejections = new AtomicInteger(1);
            List<HintMessage> sent = new CopyOnWriteArrayList<>();
            rejectingSpy(m -> "b".equals(keyOf(m)) && rejections.getAndDecrement() > 0, sent, m -> {});

            try (HintsDispatcher dispatcher = dispatcher(file, MessagingService.VERSION_DS_30))
            {
                assertTrue(dispatcher.dispatch());
            }

            assertRetried(sent, Arrays.asList(null, "b", "c"), "b");
        }
        finally
        {
            directory.deleteRecursive();
        }
    }

    @Test
    public void retriesTheRejectedHintAfterAHintThatExpired() throws Exception
    {
        File directory = new File(Files.createTempDirectory(null));
        try
        {
            long now = System.currentTimeMillis();
            File file = writeHints(directory, HintsDescriptor.VERSION_DS_20,
                                   hint(LIVE_TABLE, "a", now - 1000, 2),
                                   hint(LIVE_TABLE, "b", now, 3600),
                                   hint(LIVE_TABLE, "c", now, 3600));
            AtomicInteger rejections = new AtomicInteger(1);
            List<HintMessage> sent = new CopyOnWriteArrayList<>();
            // "a" expires a second from now, before the rejected hint is sent again
            rejectingSpy(m -> "b".equals(keyOf(m)) && rejections.getAndDecrement() > 0, sent, m -> {
                if ("a".equals(keyOf(m)))
                    Uninterruptibles.sleepUninterruptibly(Math.max(0, now + 1100 - System.currentTimeMillis()), TimeUnit.MILLISECONDS);
            });

            try (HintsDispatcher dispatcher = dispatcher(file, MessagingService.VERSION_DS_30))
            {
                assertTrue(dispatcher.dispatch());
            }

            assertRetried(sent, Arrays.asList("a", "b", "c"), "b");
        }
        finally
        {
            directory.deleteRecursive();
        }
    }

    @Test
    public void keepsThePageWhenTheRejectedHintIsForATableThisNodeDoesNotKnow() throws Exception
    {
        File directory = new File(Files.createTempDirectory(null));
        try
        {
            long now = System.currentTimeMillis();
            TableId unknown = Schema.instance.getTableMetadata(KEYSPACE, RETRY_UNKNOWN_TABLE).id;
            File file = writeHints(directory, HintsDescriptor.VERSION_DS_20,
                                   hint(LIVE_TABLE, "a", now, 3600),
                                   hint(RETRY_UNKNOWN_TABLE, "b", now, 3600));
            SchemaTestUtil.announceTableDrop(KEYSPACE, RETRY_UNKNOWN_TABLE);
            List<HintMessage> sent = new CopyOnWriteArrayList<>();
            rejectingSpy(m -> unknown.equals(m.unknownTableID()), sent, m -> {});

            try (HintsDispatcher dispatcher = dispatcher(file, MessagingService.VERSION_DS_30))
            {
                assertFalse(dispatcher.dispatch());
                assertEquals(0, dispatcher.dispatchPosition().subtract(firstPagePosition(file)));
            }
            assertEquals(2, sent.size());
        }
        finally
        {
            directory.deleteRecursive();
        }
    }

    @Test
    public void keepsThePageWhenTheRetriedHintIsRejectedAgain() throws Exception
    {
        File directory = new File(Files.createTempDirectory(null));
        try
        {
            long now = System.currentTimeMillis();
            File file = writeHints(directory, HintsDescriptor.VERSION_DS_30, hint(LIVE_TABLE, "a", now, 3600));
            List<HintMessage> sent = new CopyOnWriteArrayList<>();
            rejectingSpy(m -> true, sent, m -> {});

            try (HintsDispatcher dispatcher = dispatcher(file, MessagingService.VERSION_DS_30))
            {
                assertFalse(dispatcher.dispatch());
                assertEquals(0, dispatcher.dispatchPosition().subtract(firstPagePosition(file)));
            }
            assertEquals(Arrays.asList("a", "a"), keysOf(sent));
        }
        finally
        {
            directory.deleteRecursive();
        }
    }

    @Test
    public void dropsTheUpdatesOfATableTruncatedBeforeTheRetryThroughAccord() throws Exception
    {
        File directory = new File(Files.createTempDirectory(null));
        try
        {
            long now = System.currentTimeMillis();
            File file = writeHints(directory, HintsDescriptor.VERSION_DS_20, hint(RETRY_TRUNCATED_TABLE, "a", now, 3600));
            List<Mutation> accordMutations = new CopyOnWriteArrayList<>();
            // the table's writes go through Accord once the receiver rejects the hint
            ConsensusMigrationMutationHelper.replaceInstanceForTest(new ConsensusMigrationMutationHelper()
            {
                @Override
                public <T extends IMutation> SplitMutation<T> splitMutationIntoAccordAndNormal(T mutation, ClusterMetadata cm)
                {
                    return new SplitMutation<>(mutation, null);
                }

                @Override
                public IAccordResult<TxnResult> mutateWithAccordAsync(ClusterMetadata cm, Mutation mutation, @Nullable ConsistencyLevel consistencyLevel, Dispatcher.RequestTime requestTime, AccordTimestamps accordTimestamps)
                {
                    accordMutations.add(mutation);
                    return succeeded();
                }
            });
            List<HintMessage> sent = new CopyOnWriteArrayList<>();
            rejectingSpy(m -> true, sent, m -> Keyspace.open(KEYSPACE).getColumnFamilyStore(RETRY_TRUNCATED_TABLE).truncateBlocking());

            try (HintsDispatcher dispatcher = dispatcher(file, MessagingService.VERSION_DS_30))
            {
                assertTrue(dispatcher.dispatch());
            }

            assertEquals(Arrays.asList("a"), keysOf(sent));
            assertEquals(Collections.emptyList(), accordMutations);
        }
        finally
        {
            directory.deleteRecursive();
        }
    }

    @Test
    public void dispatchesDecodedHintForATableTruncatedSinceTheHint() throws Exception
    {
        File directory = new File(Files.createTempDirectory(null));
        try
        {
            File file = writeHints(directory, HintsDescriptor.VERSION_DS_30, hint(TRUNCATED_TABLE, "a", System.currentTimeMillis(), 3600));
            // the receiver checks the hint against its own truncation of the table
            Keyspace.open(KEYSPACE).getColumnFamilyStore(TRUNCATED_TABLE).truncateBlocking();
            MockMessagingSpy spy = respondingSpy();

            try (HintsDispatcher dispatcher = dispatcher(file, MessagingService.VERSION_60))
            {
                assertTrue(dispatcher.dispatch());
            }

            Message<?> message = spy.captureMessageOut().get(1, TimeUnit.SECONDS);
            assertTrue(message.payload instanceof HintMessage);
            assertEquals("a", keyOf((HintMessage) message.payload));
        }
        finally
        {
            directory.deleteRecursive();
        }
    }

    @Test
    public void dropsTheLocalUpdatesOfATableTruncatedBeforeTheRehintIsApplied() throws Exception
    {
        File directory = new File(Files.createTempDirectory(null));
        try
        {
            long now = System.currentTimeMillis();
            File file = writeHints(directory, HintsDescriptor.VERSION_DS_30, hint(REHINT_TRUNCATED_TABLE, "a", now, 3600), hint(LIVE_TABLE, "b", now, 3600));
            ColumnFamilyStore truncated = Keyspace.open(KEYSPACE).getColumnFamilyStore(REHINT_TRUNCATED_TABLE);
            TableId accordTable = Schema.instance.getTableMetadata(KEYSPACE, LIVE_TABLE).id;
            // the first hint is rehinted and applied locally after the page, and the table is truncated while the
            // second hint goes through Accord
            ConsensusMigrationMutationHelper.replaceInstanceForTest(new ConsensusMigrationMutationHelper()
            {
                @Override
                public <T extends IMutation> SplitMutation<T> splitMutationIntoAccordAndNormal(T mutation, ClusterMetadata cm)
                {
                    return mutation.getTableIds().contains(accordTable) ? new SplitMutation<>(mutation, null) : new SplitMutation<>(null, mutation);
                }

                @Override
                public IAccordResult<TxnResult> mutateWithAccordAsync(ClusterMetadata cm, Mutation mutation, @Nullable ConsistencyLevel consistencyLevel, Dispatcher.RequestTime requestTime, AccordTimestamps accordTimestamps)
                {
                    truncated.truncateBlocking();
                    return succeeded();
                }
            });

            try (HintsDispatcher dispatcher = batchlogDispatcher(file, () -> false))
            {
                assertTrue(dispatcher.dispatch());
            }

            // the local apply of the rehinted hint runs on the mutation stage
            Util.spinUntilTrue(() -> Stage.MUTATION.getPendingTaskCount() == 0 && Stage.MUTATION.getActiveTaskCount() == 0);
            Util.assertEmpty(Util.cmd(truncated).build());
        }
        finally
        {
            directory.deleteRecursive();
        }
    }

    @Test
    public void keepsThePageWhenATableIsDroppedBeforeItsHintIsRouted() throws Exception
    {
        File directory = new File(Files.createTempDirectory(null));
        try
        {
            long now = System.currentTimeMillis();
            File file = writeHints(directory, HintsDescriptor.VERSION_DS_30,
                                   hint(ROUTE_DROPPED_TABLE, "a", now, 3600),
                                   hint(LIVE_TABLE, "b", now, 3600));
            TableId accordTable = Schema.instance.getTableMetadata(KEYSPACE, LIVE_TABLE).id;
            List<Mutation> accordMutations = new CopyOnWriteArrayList<>();
            ConsensusMigrationMutationHelper.replaceInstanceForTest(new ConsensusMigrationMutationHelper()
            {
                @Override
                public <T extends IMutation> SplitMutation<T> splitMutationIntoAccordAndNormal(T mutation, ClusterMetadata cm)
                {
                    return mutation.getTableIds().contains(accordTable) ? new SplitMutation<>(mutation, null) : super.splitMutationIntoAccordAndNormal(mutation, cm);
                }

                @Override
                public IAccordResult<TxnResult> mutateWithAccordAsync(ClusterMetadata cm, Mutation mutation, @Nullable ConsistencyLevel consistencyLevel, Dispatcher.RequestTime requestTime, AccordTimestamps accordTimestamps)
                {
                    accordMutations.add(mutation);
                    return succeeded();
                }
            });

            // whether to abort is asked first once a hint has been read
            AtomicBoolean dropped = new AtomicBoolean();
            BooleanSupplier dropTable = () -> {
                if (dropped.compareAndSet(false, true))
                    SchemaTestUtil.announceTableDrop(KEYSPACE, ROUTE_DROPPED_TABLE);
                return false;
            };
            try (HintsDispatcher dispatcher = batchlogDispatcher(file, dropTable))
            {
                assertFalse(dispatcher.dispatch());
                assertEquals(0, dispatcher.dispatchPosition().subtract(firstPagePosition(file)));
            }

            accordMutations.clear();
            try (HintsDispatcher dispatcher = batchlogDispatcher(file, () -> false))
            {
                assertTrue(dispatcher.dispatch());
            }
            assertEquals(1, accordMutations.size());
            assertTrue(accordMutations.get(0).getTableIds().contains(accordTable));
        }
        finally
        {
            directory.deleteRecursive();
        }
    }

    @Test
    public void skipsTheRehintOfAKeyspaceDroppedDuringThePage() throws Exception
    {
        File directory = new File(Files.createTempDirectory(null));
        try
        {
            long now = System.currentTimeMillis();
            File file = writeHints(directory, HintsDescriptor.VERSION_DS_30,
                                   hint(DROPPED_KEYSPACE, LIVE_TABLE, "a", now, 3600),
                                   hint(LIVE_TABLE, "b", now, 3600));
            // the first hint is rehinted after the page, and its keyspace is dropped while the second hint goes through Accord
            List<Mutation> accordMutations = new CopyOnWriteArrayList<>();
            ConsensusMigrationMutationHelper.replaceInstanceForTest(new ConsensusMigrationMutationHelper()
            {
                @Override
                public <T extends IMutation> SplitMutation<T> splitMutationIntoAccordAndNormal(T mutation, ClusterMetadata cm)
                {
                    return mutation.getKeyspaceName().equals(KEYSPACE) ? new SplitMutation<>(mutation, null) : new SplitMutation<>(null, mutation);
                }

                @Override
                public IAccordResult<TxnResult> mutateWithAccordAsync(ClusterMetadata cm, Mutation mutation, @Nullable ConsistencyLevel consistencyLevel, Dispatcher.RequestTime requestTime, AccordTimestamps accordTimestamps)
                {
                    accordMutations.add(mutation);
                    SchemaTestUtil.dropKeyspaceIfExist(DROPPED_KEYSPACE, true);
                    return succeeded();
                }
            });

            try (HintsDispatcher dispatcher = batchlogDispatcher(file, () -> false))
            {
                assertTrue(dispatcher.dispatch());
            }
            assertEquals(1, accordMutations.size());
        }
        finally
        {
            directory.deleteRecursive();
        }
    }

    @Test
    public void splitHintFailsWhenOneLegFails()
    {
        assertEquals(FAILURE, splitHintOutcome(RETRY_DIFFERENT_SYSTEM, new RuntimeException()));
        assertEquals(TIMEOUT, splitHintOutcome(RETRY_DIFFERENT_SYSTEM, new WriteTimeoutException(WriteType.SIMPLE, ConsistencyLevel.ONE, 0, 1)));
        assertEquals(FAILURE, splitHintOutcome(FAILURE, new RetryOnDifferentSystemException()));
        assertEquals(RETRY_DIFFERENT_SYSTEM, splitHintOutcome(SUCCESS, new RetryOnDifferentSystemException()));
    }

    /** The outcome of a hint split between Accord and the normal write path, with the given outcome of each leg. */
    private static HintsDispatcher.Callback.Outcome splitHintOutcome(HintsDispatcher.Callback.Outcome normal, Throwable accordFailure)
    {
        AtomicReference<BiConsumer<? super TxnResult, Throwable>> accordCallback = new AtomicReference<>();
        IAccordResult<TxnResult> accordResult = new IAccordResult<>()
        {
            public TxnResult success() { return null; }
            public Throwable fail() { return accordFailure; }
            public TxnResult awaitAndGet() { throw new UnsupportedOperationException(); }
            public IAccordResult<TxnResult> addCallback(BiConsumer<? super TxnResult, Throwable> callback)
            {
                accordCallback.set(callback);
                return this;
            }
        };
        HintsDispatcher.Callback callback = new HintsDispatcher.Callback(address, System.currentTimeMillis(), accordResult);
        if (normal == SUCCESS)
            callback.onResponse(null);
        else
            callback.onFailure(address, RequestFailure.forReason(normal == FAILURE ? RequestFailureReason.UNKNOWN : RequestFailureReason.RETRY_ON_DIFFERENT_TRANSACTION_SYSTEM));
        accordCallback.get().accept(null, accordFailure);
        return callback.await();
    }

    private static IAccordResult<TxnResult> succeeded()
    {
        return new IAccordResult<>()
        {
            public TxnResult success() { return null; }
            public Throwable fail() { return null; }
            public TxnResult awaitAndGet() { throw new UnsupportedOperationException(); }
            public IAccordResult<TxnResult> addCallback(BiConsumer<? super TxnResult, Throwable> callback)
            {
                callback.accept(new TxnDataResult(0), null);
                return this;
            }
        };
    }

    private static Hint hint(String tableName, String key, long creationTime, int gcgs)
    {
        return hint(KEYSPACE, tableName, key, creationTime, gcgs);
    }

    private static Hint hint(String keyspace, String tableName, String key, long creationTime, int gcgs)
    {
        TableMetadata table = Schema.instance.getTableMetadata(keyspace, tableName);
        Mutation mutation = new RowUpdateBuilder(table, TimeUnit.MILLISECONDS.toMicros(creationTime), bytes(key))
                            .clustering("column")
                            .add("val", "value")
                            .build();
        return Hint.create(mutation, creationTime, gcgs);
    }

    private static File writeHints(File directory, int version, Hint... hints) throws Exception
    {
        HintsDescriptor descriptor = new HintsDescriptor(HOST_ID, version, System.currentTimeMillis(), ImmutableMap.of());
        try (HintsWriter writer = HintsWriter.create(directory, descriptor);
             HintsWriter.Session session = writer.newSession(ByteBuffer.allocate(1024)))
        {
            for (Hint hint : hints)
                session.append(hint);
        }
        return new File(directory, descriptor.fileName());
    }

    private static InputPosition firstPagePosition(File file)
    {
        try (HintsReader reader = HintsReader.open(file))
        {
            return reader.iterator().next().position;
        }
    }

    /**
     * Answers every hint with success, except the hints {@code rejected} selects, which are asked to retry on the other
     * transaction system. Each hint, as the peer reads it, is added to {@code sent} and passed to {@code beforeResponse}.
     */
    private static MockMessagingSpy rejectingSpy(Predicate<HintMessage> rejected, List<HintMessage> sent, Consumer<HintMessage> beforeResponse)
    {
        return MockMessagingService.when(verb(HINT_REQ)).respond((message, to) -> {
            HintMessage hint = receivedUnchecked(message);
            sent.add(hint);
            beforeResponse.accept(hint);
            if (!rejected.test(hint))
                return Message.internalResponse(HINT_RSP, NoPayload.noPayload);

            RequestCallbacks.CallbackInfo info = MessagingService.instance().callbacks.remove(message.id(), to);
            info.callback.onFailure(to, RequestFailure.forReason(RequestFailureReason.RETRY_ON_DIFFERENT_TRANSACTION_SYSTEM));
            return null;
        });
    }

    private static HintMessage receivedUnchecked(Message<?> message)
    {
        try
        {
            return received(message, MessagingService.VERSION_DS_30);
        }
        catch (Exception e)
        {
            throw new RuntimeException(e);
        }
    }

    private static String keyOf(HintMessage message)
    {
        try
        {
            return message.hint() == null ? null : ByteBufferUtil.string(message.hint().mutation().key().getKey());
        }
        catch (CharacterCodingException e)
        {
            throw new RuntimeException(e);
        }
    }

    /** The first pass sends {@code page} in any order, then {@code retried} is sent again. */
    private static void assertRetried(List<HintMessage> sent, List<String> page, String retried)
    {
        List<String> keys = keysOf(sent);
        assertEquals(keys.toString(), page.size() + 1, keys.size());
        assertEquals(new HashSet<>(page), new HashSet<>(keys.subList(0, page.size())));
        assertEquals(retried, keys.get(page.size()));
    }

    private static List<String> keysOf(List<HintMessage> messages)
    {
        return messages.stream().map(HintsDispatcherTest::keyOf).collect(Collectors.toList());
    }

    private static HintMessage received(Message<?> message, int version) throws Exception
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            HintMessage.serializer.serialize((SerializableHintMessage) message.payload, out, version);
            return HintMessage.serializer.deserialize(new DataInputBuffer(out.buffer(), false), version);
        }
    }

    private static File writeHint(File directory, String tableName) throws Exception
    {
        return writeHint(directory, tableName, HintsDescriptor.VERSION_DS_12);
    }

    private static File writeHint(File directory, String tableName, int version) throws Exception
    {
        HintsDescriptor descriptor = new HintsDescriptor(HOST_ID,
                                                         version,
                                                         System.currentTimeMillis(),
                                                         ImmutableMap.of());
        return writeHint(directory, descriptor, tableName);
    }

    private static File writeHint(File directory, HintsDescriptor descriptor, String tableName) throws Exception
    {
        TableMetadata table = Schema.instance.getTableMetadata(KEYSPACE, tableName);
        long now = System.currentTimeMillis();
        Mutation mutation = new RowUpdateBuilder(table, TimeUnit.MILLISECONDS.toMicros(now), bytes("key"))
                            .clustering("column")
                            .add("val", "value")
                            .build();

        try (HintsWriter writer = HintsWriter.create(directory, descriptor);
             HintsWriter.Session session = writer.newSession(ByteBuffer.allocate(1024)))
        {
            session.append(Hint.create(mutation, now));
        }
        return new File(directory, descriptor.fileName());
    }

    private static HintsDispatcher dispatcher(File file, int messagingVersion)
    {
        return HintsDispatcher.create(file,
                                      RateLimiter.create(1_000_000_000),
                                      address,
                                      HOST_ID,
                                      messagingVersion,
                                      () -> false);
    }

    /** The dispatcher of the hints for no host in particular, routed hint by hint. */
    private static HintsDispatcher batchlogDispatcher(File file, BooleanSupplier abortRequested)
    {
        return HintsDispatcher.create(file,
                                      RateLimiter.create(1_000_000_000),
                                      null,
                                      HintsService.RETRY_ON_DIFFERENT_SYSTEM_UUID,
                                      MessagingService.current_version,
                                      abortRequested);
    }

    private static MockMessagingSpy respondingSpy()
    {
        return MockMessagingService.when(verb(HINT_REQ))
                                   .respond(Message.internalResponse(HINT_RSP, NoPayload.noPayload));
    }

    /**
     * In the DSE 5.1 storage mode a hints file is of version 1, its hints at messaging version 11: a DSE 5.1 target, at
     * 11, gets the stored bytes as they are; a target of this software, whose dispatch version the storage mode caps at
     * 12, gets each hint decoded at 11 and encoded again.
     */
    @Test
    public void inTheDse51ModeAFileOfVersion1IsSentAsStoredAt11AndDecodedFor12() throws Exception
    {
        StorageCompatibilityMode storageBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
        File directory = new File(Files.createTempDirectory(null));
        try
        {
            HintsDescriptor descriptor = new HintsDescriptor(HOST_ID, System.currentTimeMillis());
            assertEquals(HintsDescriptor.VERSION_30, descriptor.version);
            File file = writeHint(directory, descriptor, LIVE_TABLE);

            MockMessagingSpy stored = respondingSpy();
            try (HintsDispatcher dispatcher = dispatcher(file, MessagingService.VERSION_3014))
            {
                assertTrue(dispatcher.dispatch());
            }
            // the stored hint, as its entry in the file holds it
            byte[] record = DseFixtures.hintsRecords(file.toPath()).get(0);
            Message<?> atEleven = stored.captureMessageOut().get(1, TimeUnit.SECONDS);
            assertTrue(atEleven.payload instanceof HintMessage.Encoded);
            // the message carries the host id, the size of the hint and its bytes as stored
            byte[] sent;
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                HintMessage.serializer.serialize((HintMessage.Encoded) atEleven.payload, out,
                                                 MessagingService.VERSION_3014);
                sent = out.toByteArray();
            }
            assertArrayEquals(record, Arrays.copyOfRange(sent, sent.length - record.length, sent.length));
            MockMessagingService.cleanup();

            MockMessagingSpy decoded = respondingSpy();
            try (HintsDispatcher dispatcher = dispatcher(file, MessagingService.VERSION_40))
            {
                assertTrue(dispatcher.dispatch());
            }
            Message<?> atTwelve = decoded.captureMessageOut().get(1, TimeUnit.SECONDS);
            assertTrue(atTwelve.payload instanceof HintMessage);
            Hint hint = ((HintMessage) atTwelve.payload).hint();
            assertNotNull(hint);
            // decoded from the bytes stored at 11: the same hint, encoded again when sent at 12
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                Hint.serializer.serialize(hint, out, MessagingService.VERSION_3014);
                assertArrayEquals(record, out.toByteArray());
            }
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(storageBefore);
            directory.deleteRecursive();
        }
    }
}