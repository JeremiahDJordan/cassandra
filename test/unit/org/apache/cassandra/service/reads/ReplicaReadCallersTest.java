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

package org.apache.cassandra.service.reads;

import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadResponse;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadSizeAbortException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.exceptions.RequestExecutionException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.locator.Endpoints;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.locator.ReplicaPlans;
import org.apache.cassandra.locator.ReplicaUtils;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.sensors.ExecutionTimeSensorAccumulator;
import org.apache.cassandra.service.QueryInfoTracker;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.reads.range.EndpointGroupingCoordinator;
import org.apache.cassandra.service.reads.repair.NoopReadRepair;
import org.apache.cassandra.service.reads.thresholds.CoordinatorWarnings;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.config.CassandraRelevantProperties.RANGE_READ_LOCAL_GROUPING_ENABLED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * What a coordinator gets, and this node counts and logs, for each way to run a read on it: by the handler of a message,
 * as a local read, and as a local read of several ranges.
 */
@RunWith(BMUnitRunner.class)
public class ReplicaReadCallersTest extends CQLTester
{
    private static final int ROWS = 10;
    private static final AtomicInteger latencies = new AtomicInteger();
    private static WithProperties properties;

    private final ListAppender<ILoggingEvent> log = new ListAppender<>();
    private boolean isTracking;
    private DataStorageSpec.LongBytesBound localReadFailThreshold;
    private int tombstoneWarnThreshold;
    private int tombstoneFailureThreshold;
    private long rangeTimeout;
    private long readTimeout;

    private enum Caller
    {
        MESSAGE, LOCAL, LOCAL_RANGES
    }

    private static final class Outcome
    {
        private int rows;
        private RequestExecutionException failure;
        private int latencies;
        private int dropped;
        private boolean isAnswered;
        private long cancellations;
        private List<String> errors;
    }

    @BeforeClass
    public static void setUpClass()
    {
        properties = new WithProperties().set(RANGE_READ_LOCAL_GROUPING_ENABLED, true);
        CQLTester.setUpClass();
        MessagingService.instance().latencySubscribers.subscribe((address, latency, unit) -> latencies.incrementAndGet());
    }

    @AfterClass
    public static void restoreProperties()
    {
        properties.close();
    }

    @Before
    public void setUp()
    {
        isTracking = DatabaseDescriptor.getReadThresholdsEnabled();
        localReadFailThreshold = DatabaseDescriptor.getLocalReadSizeFailThreshold();
        tombstoneWarnThreshold = StorageService.instance.getTombstoneWarnThreshold();
        tombstoneFailureThreshold = StorageService.instance.getTombstoneFailureThreshold();
        rangeTimeout = DatabaseDescriptor.getRangeRpcTimeout(TimeUnit.MILLISECONDS);
        readTimeout = DatabaseDescriptor.getReadRpcTimeout(TimeUnit.MILLISECONDS);
        log.start();
        rootLogger().addAppender(log);

        createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c))");
        for (int c = 0; c < ROWS; c++)
            execute("INSERT INTO %s (k, c, v) VALUES (0, ?, ?)", c, c);
    }

    @After
    public void restore()
    {
        rootLogger().detachAppender(log);
        DatabaseDescriptor.setReadThresholdsEnabled(isTracking);
        DatabaseDescriptor.setLocalReadSizeFailThreshold(localReadFailThreshold);
        StorageService.instance.setTombstoneFailureThreshold(tombstoneFailureThreshold);
        StorageService.instance.setTombstoneWarnThreshold(tombstoneWarnThreshold);
        DatabaseDescriptor.setRangeRpcTimeout(rangeTimeout);
        DatabaseDescriptor.setReadRpcTimeout(readTimeout);
    }

    private static Logger rootLogger()
    {
        return (Logger) LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME);
    }

    @Test
    public void testRows() throws Exception
    {
        for (Caller caller : Caller.values())
        {
            for (Outcome outcome : read(caller, false))
            {
                assertThat(outcome.failure).as("%s", caller).isNull();
                assertThat(outcome.rows).as("%s", caller).isEqualTo(ROWS);
                assertThat(outcome.dropped).as("%s", caller).isZero();
                assertThat(outcome.errors).as("%s", caller).isEmpty();
                // the one who sends a message records the latency when the response comes
                assertThat(outcome.latencies).as("%s", caller).isEqualTo(caller == Caller.MESSAGE ? 0 : 1);
            }
        }
    }

    @Test
    public void testTooLargeRead() throws Exception
    {
        DatabaseDescriptor.setLocalReadSizeFailThreshold(new DataStorageSpec.LongBytesBound(1, DataStorageSpec.DataStorageUnit.BYTES));
        for (Caller caller : Caller.values())
        {
            for (Outcome outcome : read(caller, true))
            {
                assertThat(outcome.failure).as("%s", caller).isInstanceOf(ReadSizeAbortException.class);
                assertThat(outcome.dropped).as("%s", caller).isZero();
                assertThat(outcome.latencies).as("%s", caller).isZero();
                if (caller == Caller.LOCAL)
                    assertThat(outcome.errors).isEmpty();
                else
                    assertThat(outcome.errors).as("%s", caller).hasSize(1).allMatch(error -> error.contains("local_read_size_fail_threshold"));
            }
        }
    }

    @Test
    public void testTooManyTombstones() throws Exception
    {
        for (int c = 1; c < ROWS; c++)
            execute("DELETE FROM %s WHERE k = 0 AND c = ?", c);
        StorageService.instance.setTombstoneWarnThreshold(2);
        StorageService.instance.setTombstoneFailureThreshold(3);
        for (boolean isTracking : new boolean[]{ false, true })
        {
            for (Caller caller : Caller.values())
            {
                for (Outcome outcome : read(caller, isTracking))
                {
                    assertFailure(caller, outcome, RequestFailureReason.READ_TOO_MANY_TOMBSTONES);
                    assertThat(outcome.dropped).as("%s", caller).isZero();
                    assertThat(outcome.latencies).as("%s", caller).isZero();
                }
            }
        }
    }

    @Test
    @BMRule(name = "Abort reads when they begin",
            targetClass = "org.apache.cassandra.db.ReadCommand",
            targetMethod = "executeLocally",
            condition = "$0.metadata().keyspace.startsWith(\"cql_test_keyspace\")",
            action = "$0.abort()")
    public void testCancelledRead() throws Exception
    {
        shortenTimeouts();
        for (Caller caller : Caller.values())
        {
            for (Outcome outcome : read(caller, false))
            {
                assertThat(outcome.failure).as("%s", caller).isInstanceOf(ReadTimeoutException.class);
                assertThat(outcome.cancellations).as("%s", caller).isEqualTo(1);
                assertUnfinished(caller, outcome);
            }
        }
    }

    @Test
    @BMRule(name = "Abort reads that have their response",
            targetClass = "org.apache.cassandra.db.ReadExecutionController",
            targetMethod = "close",
            condition = "$0.metadata().keyspace.startsWith(\"cql_test_keyspace\")",
            action = "$0.command.abort()")
    public void testReadThatEndsTooLate() throws Exception
    {
        shortenTimeouts();
        for (Caller caller : Caller.values())
        {
            for (Outcome outcome : read(caller, false))
            {
                if (caller == Caller.LOCAL)
                    assertFailure(caller, outcome, RequestFailureReason.UNKNOWN);
                else
                    assertThat(outcome.failure).as("%s", caller).isInstanceOf(ReadTimeoutException.class);
                assertThat(outcome.cancellations).as("%s", caller).isZero();
                assertUnfinished(caller, outcome);
            }
        }
    }

    /**
     * The coordinator of a message waits until its timeout, as it gets no answer.
     */
    private static void shortenTimeouts()
    {
        DatabaseDescriptor.setRangeRpcTimeout(2000);
        DatabaseDescriptor.setReadRpcTimeout(2000);
    }

    private static void assertUnfinished(Caller caller, Outcome outcome)
    {
        assertThat(outcome.isAnswered).as("%s", caller).isEqualTo(caller != Caller.MESSAGE);
        assertThat(outcome.dropped).as("%s", caller).isEqualTo(1);
        assertThat(outcome.errors).as("%s", caller).isEmpty();
        assertThat(outcome.latencies).as("%s", caller).isEqualTo(caller == Caller.MESSAGE ? 0 : 1);
    }

    @Test
    @BMRule(name = "Reject reads",
            targetClass = "org.apache.cassandra.db.ReadCommand",
            targetMethod = "executeLocally",
            condition = "$0.metadata().keyspace.startsWith(\"cql_test_keyspace\")",
            action = "throw new org.apache.cassandra.db.filter.LocalReadSizeTooLargeException(\"Injected rejection\")")
    public void testRejectionWithoutTracking() throws Exception
    {
        for (Caller caller : Caller.values())
        {
            for (Outcome outcome : read(caller, false))
            {
                assertFailure(caller, outcome, RequestFailureReason.UNKNOWN);
                assertThat(outcome.dropped).as("%s", caller).isZero();
                assertThat(outcome.latencies).as("%s", caller).isZero();
                assertThat(outcome.errors).as("%s", caller).anyMatch(error -> error.contains("Injected rejection"));
            }
        }
    }

    @Test
    @BMRule(name = "Fail reads",
            targetClass = "org.apache.cassandra.db.ReadCommand",
            targetMethod = "executeLocally",
            condition = "$0.metadata().keyspace.startsWith(\"cql_test_keyspace\")",
            action = "throw new java.lang.IllegalStateException(\"Injected failure\")")
    public void testException() throws Exception
    {
        testFailedRead("Injected failure", false);
    }

    @Test
    @BMRule(name = "Fail reads with an assertion",
            targetClass = "org.apache.cassandra.db.ReadCommand",
            targetMethod = "executeLocally",
            condition = "$0.metadata().keyspace.startsWith(\"cql_test_keyspace\")",
            action = "throw new java.lang.AssertionError(false)")
    public void testAssertionError() throws Exception
    {
        testFailedRead("false", true);
    }

    private void testFailedRead(String message, boolean isAssertion) throws Exception
    {
        for (Caller caller : Caller.values())
        {
            for (Outcome outcome : read(caller, true))
            {
                assertFailure(caller, outcome, RequestFailureReason.UNKNOWN);
                assertThat(outcome.dropped).as("%s", caller).isZero();
                assertThat(outcome.latencies).as("%s", caller).isZero();
                assertThat(outcome.errors).as("%s", caller).anyMatch(error -> error.contains(message));
                // only the handler adds the query to an assertion
                assertThat(outcome.errors.stream().anyMatch(error -> error.contains("while trying to process the command: SELECT")))
                    .as("%s", caller).isEqualTo(caller == Caller.MESSAGE && isAssertion);
            }
        }
    }

    private static void assertFailure(Caller caller, Outcome outcome, RequestFailureReason reason)
    {
        assertThat(outcome.failure).as("%s", caller).isInstanceOf(ReadFailureException.class);
        assertThat(((ReadFailureException) outcome.failure).failureReasonByEndpoint).as("%s", caller)
                                                                                    .containsOnlyKeys(FBUtilities.getBroadcastAddressAndPort())
                                                                                    .containsValue(reason);
    }

    /**
     * Reads the table, and its partition as well if the caller can read one.
     */
    private List<Outcome> read(Caller caller, boolean isTracking) throws Exception
    {
        DatabaseDescriptor.setReadThresholdsEnabled(isTracking);
        String query = "SELECT * FROM %s";
        PartitionRangeReadCommand range = (PartitionRangeReadCommand) parseReadCommand(query);
        Replica self = ReplicaUtils.full(FBUtilities.getBroadcastAddressAndPort());
        Keyspace keyspace = Keyspace.open(range.metadata().keyspace);
        Outcome ofRange = read(caller, isTracking, query, range, ReplicaPlan.shared(ReplicaPlans.forSingleReplicaRead(keyspace, range.dataRange().keyRange(), self, 1)));
        if (caller == Caller.LOCAL_RANGES)
            return List.of(ofRange);
        query = "SELECT * FROM %s WHERE k = 0";
        SinglePartitionReadCommand partition = (SinglePartitionReadCommand) parseReadCommand(query);
        return List.of(ofRange, read(caller, isTracking, query, partition, ReplicaPlan.shared(ReplicaPlans.forSingleReplicaRead(keyspace, partition.partitionKey().getToken(), self))));
    }

    private <E extends Endpoints<E>, P extends ReplicaPlan.ForRead<E, P>> Outcome read(Caller caller, boolean isTracking, String query, ReadCommand command, ReplicaPlan.Shared<E, P> plan) throws Exception
    {
        if (isTracking)
            command.trackWarnings();
        Dispatcher.RequestTime requestTime = Dispatcher.RequestTime.forImmediateExecution();
        DataResolver<E, P> resolver = new DataResolver<>(command, plan, NoopReadRepair.instance, requestTime, QueryInfoTracker.ReadTracker.NOOP);
        Outcome outcome = new Outcome();
        ReadCallback<E, P> callback = new ReadCallback<>(resolver, command, plan, requestTime)
        {
            @Override
            public void onResponse(Message<ReadResponse> message)
            {
                outcome.isAnswered = true;
                super.onResponse(message);
            }

            @Override
            public void onFailure(InetAddressAndPort from, RequestFailureReason reason)
            {
                outcome.isAnswered = true;
                super.onFailure(from, reason);
            }
        };
        Verb verb = caller == Caller.LOCAL_RANGES ? Verb.MULTI_RANGE_REQ : command.verb();

        loggedEvents();
        int latenciesBefore = latencies.get();
        int droppedBefore = dropped(verb);
        long completed = Stage.READ.getCompletedTaskCount();
        start(caller, query, command, callback, requestTime);
        // an exception that a reader doesn't catch is logged
        await().dontCatchUncaughtExceptions().until(() -> Stage.READ.getCompletedTaskCount() > completed && Stage.READ.getActiveTaskCount() == 0);
        outcome.latencies = latencies.get() - latenciesBefore;
        outcome.dropped = dropped(verb) - droppedBefore;
        List<ILoggingEvent> events = loggedEvents();
        outcome.cancellations = events.stream().filter(event -> event.getFormattedMessage().equals("Query cancelled (timeout)")).count();
        outcome.errors = events.stream()
                             .filter(event -> event.getLevel().isGreaterOrEqual(Level.ERROR))
                             .map(event -> event.getFormattedMessage() + (event.getThrowableProxy() == null ? "" : causes(event)))
                             .collect(Collectors.toList());
        CoordinatorWarnings.init();
        try
        {
            callback.awaitResults();
            try (PartitionIterator partitions = resolver.resolve())
            {
                while (partitions.hasNext())
                {
                    try (RowIterator partition = partitions.next())
                    {
                        for (; partition.hasNext(); partition.next())
                            outcome.rows++;
                    }
                }
            }
        }
        catch (RequestExecutionException e)
        {
            outcome.failure = e;
        }
        finally
        {
            CoordinatorWarnings.reset();
        }
        return outcome;
    }

    /**
     * @return the events since the last call. Other threads log as well, so they are taken under the lock of the appender
     */
    private List<ILoggingEvent> loggedEvents()
    {
        synchronized (log)
        {
            List<ILoggingEvent> events = List.copyOf(log.list);
            log.list.clear();
            return events;
        }
    }

    private static String causes(ILoggingEvent event)
    {
        StringBuilder messages = new StringBuilder();
        for (var cause = event.getThrowableProxy(); cause != null; cause = cause.getCause())
            messages.append(' ').append(cause.getMessage());
        return messages.toString();
    }

    private static int dropped(Verb verb)
    {
        return MessagingService.instance().metrics.getDroppedMessages().getOrDefault(verb.toString(), 0);
    }

    private void start(Caller caller, String query, ReadCommand command, ReadCallback<?, ?> callback, Dispatcher.RequestTime requestTime)
    {
        switch (caller)
        {
            case MESSAGE:
                // a replica only knows from the message whether to track warnings
                Message<ReadCommand> message = Message.builder(command.createMessage(false, requestTime)).withPayload(parseReadCommand(query)).build();
                MessagingService.instance().outboundSink.add((response, to) -> {
                    if (response.id() != message.id())
                        return true;
                    if (response.payload instanceof RequestFailureReason)
                        callback.onFailure(to, (RequestFailureReason) response.payload);
                    else
                        callback.onResponse((Message) response);
                    return false;
                });
                Stage.READ.execute(() -> {
                    try
                    {
                        MessagingService.instance().inboundSink.accept(message);
                    }
                    finally
                    {
                        MessagingService.instance().outboundSink.clear();
                    }
                });
                return;
            case LOCAL:
                Stage.READ.execute(new StorageProxy.LocalReadRunnable(command, callback, requestTime));
                return;
            case LOCAL_RANGES:
                EndpointGroupingCoordinator.EndpointQueryContext context =
                    new EndpointGroupingCoordinator.EndpointQueryContext(FBUtilities.getBroadcastAddressAndPort(), command.createLimitedCounter(false), requestTime);
                context.setExecTimeAccumulator(new ExecutionTimeSensorAccumulator(1));
                context.add(callback);
                context.queryReplica();
                return;
            default:
                throw new AssertionError(caller);
        }
    }
}
