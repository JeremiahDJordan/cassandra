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
package org.apache.cassandra.service.reads.sorted;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.UnknownHostException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.RepairedDataInfo;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.SortedReadCommand;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.metrics.TableQueryMetrics;
import org.apache.cassandra.index.sai.plan.ColumnOrder;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.transport.Dispatcher;

import static org.apache.cassandra.inject.InvokePointBuilder.newInvokePoint;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class SortedReadStopTest extends SAITester
{
    private final List<Message<?>> answers = new CopyOnWriteArrayList<>();
    private long nextPage = 100;
    private PartitionRangeReadCommand query;

    @Before
    public void createRows()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        for (int i = 0; i < 10; i++)
            execute("INSERT INTO %s (k, v) VALUES (?, ?)", i, i);
        query = (PartitionRangeReadCommand) parseReadCommand("SELECT * FROM %s ORDER BY v LIMIT 10");
        MessagingService.instance().outboundSink.add((message, to) -> {
            answers.add(message);
            return false;
        });
    }

    @After
    public void clearSinks()
    {
        MessagingService.instance().outboundSink.clear();
    }

    /**
     * The message that stops a read overtakes it when no thread is free.
     */
    @Test
    public void testStopBeforeRead() throws UnknownHostException
    {
        InetAddressAndPort coordinator = InetAddressAndPort.getByName("127.0.0.7");
        InetAddressAndPort other = InetAddressAndPort.getByName("127.0.0.8");
        SortedReadVerbHandler.instance.stop(coordinator, 5);
        read(coordinator, 5);
        assertThat(answers).isEmpty();
        read(coordinator, 6);
        read(other, 5);
        assertThat(answers).hasSize(2).allMatch(answer -> answer.verb() == Verb.SORTED_READ_RSP);
    }

    /**
     * It ends as if it had never been asked for, but the rows that it has read are counted.
     */
    @Test
    public void testStopOfRunningRead() throws Throwable
    {
        assertStops(newInvokePoint().onClass(SinglePartitionReadCommand.class).onMethod("queryMemtableAndDisk"), 0);
        assertStops(newInvokePoint().onClass(ColumnOrder.class).onMethod("place"), 1);
    }

    /**
     * @param point where the read is when the message comes
     * @param reads how many reads of rows the metrics of the table have then
     */
    private void assertStops(InvokePointBuilder point, int reads) throws Throwable
    {
        InetAddressAndPort coordinator = InetAddressAndPort.getByName("127.0.0.9");
        long readsBefore = scannedReads();
        long timeoutsBefore = perTableMetrics().totalQueryTimeouts.getCount();
        Map<String, Integer> droppedBefore = MessagingService.instance().metrics.getDroppedMessages();
        answers.clear();
        Injections.Hold hold = Injections.newHold("running_read").add(point).build();
        Injections.inject(hold);
        try
        {
            long page = nextPage++;
            CompletableFuture<Void> read = CompletableFuture.runAsync(() -> read(coordinator, page));
            hold.awaitHeld();
            SortedReadVerbHandler.instance.stop(coordinator, page);
            hold.release();
            read.get(1, TimeUnit.MINUTES);
        }
        finally
        {
            Injections.deleteAll();
        }
        assertThat(answers).isEmpty();
        assertThat(perTableMetrics().totalQueryTimeouts.getCount()).isEqualTo(timeoutsBefore);
        assertThat(MessagingService.instance().metrics.getDroppedMessages()).isEqualTo(droppedBefore);
        assertThat(scannedReads() - readsBefore).isEqualTo(reads);
    }

    private TableQueryMetrics.PerTable perTableMetrics()
    {
        return StorageAttachedIndexGroup.getIndexGroup(getCurrentColumnFamilyStore())
                                        .queryMetrics()
                                        .perTableMetrics.get(TableQueryMetrics.QueryKind.ALL);
    }

    private long scannedReads()
    {
        return getCurrentColumnFamilyStore().metric.liveScannedHistogram.tableOrKeyspaceHistogram().getCount();
    }

    @Test
    public void testStoppedReadEnds()
    {
        SortedReadCommand hits = command(1);
        hits.stop();
        assertThatThrownBy(() -> run(hits)).isInstanceOf(AbortedOperationException.class);

        RowKey key = RowKey.of(query.metadata().partitioner.decorateKey(Int32Type.instance.decompose(1)), Clustering.EMPTY, query.metadata().comparator);
        SortedReadCommand rows = SortedReadCommand.rows(query, List.of(key), 0, 1);
        rows.stop();
        assertThatThrownBy(() -> run(rows)).isInstanceOf(AbortedOperationException.class);
        assertThat(rows.complete()).isFalse();
    }

    private void read(InetAddressAndPort coordinator, long page)
    {
        Message<ReadCommand> message = Message.builder(command(page).createMessage(false, Dispatcher.RequestTime.forImmediateExecution())).from(coordinator).build();
        try
        {
            SortedReadVerbHandler.instance.doVerb(message);
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    private SortedReadCommand command(long page)
    {
        return SortedReadCommand.hitsOfRanges(query, query.dataRange(), null, null, 10, null, 0, 0, page);
    }

    private static void run(SortedReadCommand command)
    {
        try (ReadExecutionController controller = command.executionController();
             UnfilteredPartitionIterator partitions = command.executeLocally(controller))
        {
            command.createResponse(partitions, RepairedDataInfo.NO_OP_REPAIRED_DATA_INFO);
        }
    }
}
