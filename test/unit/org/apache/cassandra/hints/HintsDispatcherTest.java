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

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

import javax.annotation.Nullable;

import com.google.common.util.concurrent.RateLimiter;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import accord.primitives.Keys;
import accord.primitives.TxnId;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.IMutation;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaTestUtil;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.AccordTimestamps;
import org.apache.cassandra.service.accord.AccordResult;
import org.apache.cassandra.service.accord.AccordTestUtils;
import org.apache.cassandra.service.accord.IAccordService.IAccordResult;
import org.apache.cassandra.service.accord.TimeOnlyRequestBookkeeping.LatencyRequestBookkeeping;
import org.apache.cassandra.service.accord.txn.TxnDataResult;
import org.apache.cassandra.service.accord.txn.TxnResult;
import org.apache.cassandra.service.consensus.migration.ConsensusMigrationMutationHelper;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.transport.Dispatcher;

import static org.apache.cassandra.utils.ByteBufferUtil.bytes;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class HintsDispatcherTest
{
    private static final String KEYSPACE = "hints_dispatcher_test";
    private static final String DROPPED_KEYSPACE = "hints_dispatcher_test_dropped";
    private static final String LIVE_TABLE = "live_table";
    private static final String ROUTE_DROPPED_TABLE = "route_dropped";

    @BeforeClass
    public static void defineSchema()
    {
        SchemaLoader.prepareServer();
        SchemaLoader.createKeyspace(KEYSPACE,
                                    KeyspaceParams.simple(1),
                                    SchemaLoader.standardCFMD(KEYSPACE, LIVE_TABLE),
                                    SchemaLoader.standardCFMD(KEYSPACE, ROUTE_DROPPED_TABLE));
        SchemaLoader.createKeyspace(DROPPED_KEYSPACE,
                                    KeyspaceParams.simple(1),
                                    SchemaLoader.standardCFMD(DROPPED_KEYSPACE, LIVE_TABLE));
    }

    @After
    public void cleanup()
    {
        ConsensusMigrationMutationHelper.resetInstanceForTest();
    }

    @Test
    public void testTableDroppedBeforeItsHintIsRouted() throws Exception
    {
        File directory = new File(Files.createTempDirectory(null));
        try
        {
            long now = System.currentTimeMillis();
            File file = writeHints(directory,
                                   hint(KEYSPACE, ROUTE_DROPPED_TABLE, "a", now, 3600),
                                   hint(KEYSPACE, LIVE_TABLE, "b", now, 3600));
            TableId accordTable = Schema.instance.getTableMetadata(KEYSPACE, LIVE_TABLE).id;
            List<Mutation> accordMutations = new ArrayList<>();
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
                    return succeeded(requestTime);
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

            assertTrue(accordMutations.isEmpty());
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
    public void testKeyspaceDroppedBeforeItsHintIsRehinted() throws Exception
    {
        File directory = new File(Files.createTempDirectory(null));
        try
        {
            long now = System.currentTimeMillis();
            File file = writeHints(directory,
                                   hint(DROPPED_KEYSPACE, LIVE_TABLE, "a", now, 3600),
                                   hint(KEYSPACE, LIVE_TABLE, "b", now, 3600));
            // the first hint is rehinted after the page, its keyspace is dropped while the second one goes through Accord
            List<Mutation> accordMutations = new ArrayList<>();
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
                    return succeeded(requestTime);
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

    private static IAccordResult<TxnResult> succeeded(Dispatcher.RequestTime requestTime)
    {
        TxnId txnId = AccordTestUtils.txnId(42, 43, 44);
        AccordResult<TxnResult> result = new AccordResult<>(txnId, Keys.EMPTY, new LatencyRequestBookkeeping(null), requestTime.startedAtNanos(), requestTime.startedAtNanos(), true, null);
        result.accept(new TxnDataResult(txnId.hlc()), null);
        return result;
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

    private static File writeHints(File directory, Hint... hints) throws Exception
    {
        HintsDescriptor descriptor = new HintsDescriptor(HintsService.RETRY_ON_DIFFERENT_SYSTEM_UUID, System.currentTimeMillis());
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

    private static HintsDispatcher batchlogDispatcher(File file, BooleanSupplier abortRequested)
    {
        return HintsDispatcher.create(file, RateLimiter.create(1_000_000_000), null, HintsService.RETRY_ON_DIFFERENT_SYSTEM_UUID, abortRequested);
    }
}
