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

package org.apache.cassandra.transport;

import java.util.Collection;
import java.util.Collections;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.DurationSpec;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.statements.BatchStatement;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.partitions.Partition;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.service.reads.thresholds.CoordinatorWarnings;
import org.apache.cassandra.service.writes.thresholds.CoordinatorWriteWarnings;
import org.apache.cassandra.service.writes.thresholds.WriteThresholdCounter;
import org.apache.cassandra.service.writes.thresholds.WriteWarningsSnapshot;
import org.apache.cassandra.transport.messages.BatchMessage;
import org.apache.cassandra.transport.messages.ExecuteMessage;
import org.apache.cassandra.transport.messages.QueryMessage;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.triggers.ITrigger;
import org.apache.cassandra.utils.ByteArrayUtil;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.apache.cassandra.config.CassandraRelevantProperties.NATIVE_TRANSPORT_ASYNC_READ_WRITE_ENABLED;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Coordinator write warnings of a write that the native transport executes on the coordinator's mutation stage, for
 * each request message that can do so: they are reported from the stage thread, and the thread that dispatched the
 * request keeps no state of the request.
 */
public class AsyncStageWriteWarningsTest extends CQLTester
{
    @BeforeClass
    public static void setUpNetwork()
    {
        // no driver: no request goes through the Dispatcher's threads
        requireNetworkWithoutDriver();
    }

    @Test
    public void testQueryMessage() throws Throwable
    {
        createWarningTable();
        assertWarningsOnMutationStage(new QueryMessage(formatQuery("INSERT INTO %s (k, v) VALUES (1, 1)"), QueryOptions.DEFAULT));
    }

    @Test
    public void testExecuteMessage() throws Throwable
    {
        createWarningTable();
        ResultMessage.Prepared prepared = QueryProcessor.instance.prepare(formatQuery("INSERT INTO %s (k, v) VALUES (1, 1)"), ClientState.forInternalCalls());
        assertWarningsOnMutationStage(new ExecuteMessage(prepared.statementId, prepared.resultMetadataId, QueryOptions.DEFAULT));
    }

    @Test
    public void testBatchMessage() throws Throwable
    {
        createWarningTable();
        assertWarningsOnMutationStage(new BatchMessage(BatchStatement.Type.UNLOGGED,
                                                       Collections.singletonList(formatQuery("INSERT INTO %s (k, v) VALUES (1, 1)")),
                                                       Collections.singletonList(ByteArrayUtil.EMPTY_ARRAY_OF_BYTE_ARRAYS),
                                                       QueryOptions.DEFAULT));
    }

    private void createWarningTable() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        execute("CREATE TRIGGER warn ON %s USING '" + WarningTrigger.class.getName() + "'");
        DatabaseDescriptor.setCoordinatorWriteWarnInterval(new DurationSpec.LongMillisecondsBound("0ms"));
    }

    private void assertWarningsOnMutationStage(Message.Request request) throws Throwable
    {
        try (WithProperties properties = new WithProperties().set(NATIVE_TRANSPORT_ASYNC_READ_WRITE_ENABLED, true))
        {
            // as the Dispatcher does on its thread
            ClientWarn.instance.captureWarnings();
            CoordinatorWarnings.init();
            CoordinatorWriteWarnings.init();

            request.execute(QueryState.forInternalCalls(), Dispatcher.RequestTime.forImmediateExecution()).get();
            assertThat(ClientWarn.instance.getWarnings()).hasSize(1);

            // a warning for the request on this thread is dropped
            TableMetadata table = currentTableMetadata();
            WarningTrigger.warn(new Mutation(PartitionUpdate.emptyUpdate(table, table.partitioner.decorateKey(ByteBufferUtil.bytes(1)))));
            assertThat(ClientWarn.instance.getWarnings()).hasSize(1);
        }
        finally
        {
            ClientWarn.instance.resetWarnings();
            CoordinatorWarnings.reset();
            CoordinatorWriteWarnings.reset();
        }
    }

    /** Reports a write size warning for each update, as a coordinator does for the warnings of its replicas. */
    public static class WarningTrigger implements ITrigger
    {
        public Collection<Mutation> augment(Partition partition)
        {
            warn(new Mutation(PartitionUpdate.emptyUpdate(partition.metadata(), partition.partitionKey())));
            // as the Dispatcher's callback does on the stage thread, which runs no callback here
            CoordinatorWarnings.done();
            return null;
        }

        static void warn(Mutation mutation)
        {
            WriteThresholdCounter size = WriteThresholdCounter.create(Collections.singletonMap(mutation.getTableIds().iterator().next(), 1L << 30));
            CoordinatorWriteWarnings.update(mutation, WriteWarningsSnapshot.create(size, WriteThresholdCounter.empty()));
            CoordinatorWriteWarnings.done();
        }
    }
}
