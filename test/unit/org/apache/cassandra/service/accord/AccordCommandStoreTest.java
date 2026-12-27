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

package org.apache.cassandra.service.accord;

import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Function;

import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import accord.api.Key;
import accord.api.LocalListeners;
import accord.api.ProgressLog;
import accord.api.Result.PersistableResult;
import accord.api.RoutingKey;
import accord.impl.DefaultLocalListeners;
import accord.local.CheckedCommands;
import accord.local.Command;
import accord.local.ExecutionContext;
import accord.local.LoadKeys;
import accord.local.Node;
import accord.local.SafeCommand;
import accord.local.SafeCommandStore;
import accord.local.StoreParticipants;
import accord.local.cfk.CommandsForKey;
import accord.primitives.Ballot;
import accord.primitives.FullRoute;
import accord.primitives.PartialDeps;
import accord.primitives.PartialTxn;
import accord.primitives.Participants;
import accord.primitives.Range;
import accord.primitives.Ranges;
import accord.primitives.Routable;
import accord.primitives.Route;
import accord.primitives.RoutingKeys;
import accord.primitives.SaveStatus;
import accord.primitives.Timestamp;
import accord.primitives.Txn;
import accord.primitives.TxnId;
import accord.primitives.Unseekables;
import accord.primitives.Writes;
import accord.utils.ImmutableBitSet;
import accord.utils.LargeBitSet;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.journal.Descriptor;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.accord.AccordKeyspace.CommandsForKeyAccessor;
import org.apache.cassandra.service.accord.api.AccordAgent;
import org.apache.cassandra.service.accord.api.PartitionKey;
import org.apache.cassandra.service.accord.api.TokenKey;
import org.apache.cassandra.service.accord.execution.ExclusiveExecutor;
import org.apache.cassandra.service.accord.execution.SaferCommand;
import org.apache.cassandra.service.accord.execution.SaferCommandsForKey;
import org.apache.cassandra.service.accord.execution.Unstoppable;
import org.apache.cassandra.service.accord.journal.ReplayMarkers;
import org.apache.cassandra.service.accord.serializers.CommandsForKeySerializerTest.TestSafeCommandStore;
import org.apache.cassandra.service.accord.txn.TxnDataResult;
import org.apache.cassandra.service.accord.txn.TxnUpdate;
import org.apache.cassandra.service.consensus.TransactionalMode;
import org.apache.cassandra.utils.Pair;

import static accord.primitives.Status.Durability.AllQuorums;
import static com.google.common.collect.Iterables.getOnlyElement;
import static org.apache.cassandra.cql3.statements.schema.CreateTableStatement.parse;
import static org.apache.cassandra.service.accord.AccordService.getBlocking;
import static org.apache.cassandra.service.accord.AccordTestUtils.Commands.preaccepted;
import static org.apache.cassandra.service.accord.AccordTestUtils.ballot;
import static org.apache.cassandra.service.accord.AccordTestUtils.createAccordCommandStore;
import static org.apache.cassandra.service.accord.AccordTestUtils.createPartialTxn;
import static org.apache.cassandra.service.accord.AccordTestUtils.createTxn;
import static org.apache.cassandra.service.accord.AccordTestUtils.fullRange;
import static org.apache.cassandra.service.accord.AccordTestUtils.timestamp;
import static org.apache.cassandra.service.accord.AccordTestUtils.txnId;
import static org.apache.cassandra.service.accord.execution.AccordExecutionTestUtils.loaded;
import static org.apache.cassandra.service.accord.execution.AccordExecutionTestUtils.preExecute;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class AccordCommandStoreTest
{
    private static final Logger logger = LoggerFactory.getLogger(AccordCommandStoreTest.class);

    @BeforeClass
    public static void beforeClass() throws Throwable
    {
        SchemaLoader.prepareServer();
        SchemaLoader.createKeyspace("ks", KeyspaceParams.simple(1),
                                    parse("CREATE TABLE tbl (k int, c int, v int, primary key (k, c)) WITH transactional_mode='full'", "ks"));
        TableMetadata tbl = Schema.instance.getTableMetadata("ks", "tbl");
        Assert.assertEquals(TransactionalMode.full, tbl.params.transactionalMode);
        StorageService.instance.initServer();
    }

    @Before
    public void setUp() throws Exception
    {
        Keyspace.open(SchemaConstants.ACCORD_KEYSPACE_NAME).getColumnFamilyStores().forEach(ColumnFamilyStore::truncateBlocking);
    }

    @Test
    public void commandLoadSave() throws Throwable
    {
        AtomicLong clock = new AtomicLong(0);
        PartialTxn depTxn = createPartialTxn(0);
        Key key = (Key) depTxn.keys().get(0);
        Range range = key.toUnseekable().asRange();
        AccordCommandStore commandStore = createAccordCommandStore(clock::incrementAndGet, "ks", "tbl");

        QueryProcessor.executeInternal("INSERT INTO ks.tbl (k, c, v) VALUES (0, 0, 1)");
        TableId tableId = Schema.instance.getTableMetadata("ks", "tbl").id;
        TxnId oldTxnId1 = txnId(1, clock.incrementAndGet(), 1, Txn.Kind.Write, Routable.Domain.Range);
        TxnId oldTxnId2 = txnId(1, clock.incrementAndGet(), 1, Txn.Kind.Write, Routable.Domain.Range);
        TxnId txnId = txnId(1, clock.incrementAndGet(), 1, Txn.Kind.Write, Routable.Domain.Range);

        PartialDeps dependencies;
        try (PartialDeps.Builder builder = PartialDeps.builder(Ranges.of(range), true))
        {
            builder.add(range, oldTxnId1);
            builder.add(range, oldTxnId2);
            dependencies = builder.build();
        }

        PartialTxn txn = createPartialTxn(0);
        Route<?> route = RoutingKeys.of(key.toUnseekable()).toRoute(key.toUnseekable());
        Ballot promised = ballot(1, clock.incrementAndGet(), 1);
        Ballot accepted = ballot(1, clock.incrementAndGet(), 1);
        Timestamp executeAt = timestamp(1, clock.incrementAndGet(), 1);
        LargeBitSet waitingOnApply = new LargeBitSet(3);
        waitingOnApply.set(1);
        Command.WaitingOn waitingOn = new Command.WaitingOn(dependencies.keyDeps.keys(), dependencies.rangeDeps, new ImmutableBitSet(waitingOnApply), new ImmutableBitSet(2));
        Pair<Writes, PersistableResult> result = getBlocking(AccordTestUtils.processTxnResult(commandStore, txnId, txn, executeAt));

        Command expected = Command.Executed.executed(txnId, SaveStatus.Applied, AllQuorums, StoreParticipants.all(route),
                                                     promised, executeAt, txn, dependencies, accepted,
                                                     waitingOn, result.left, TxnDataResult.PERSISTABLE);
        SaferCommand safeCommand = new SaferCommand(loaded(txnId, null));
        preExecute(safeCommand);
        safeCommand.set(expected);
        // In practice we should never need to save it with the condition boolean set
        // Not sure why this test does that
        ((TxnUpdate)txn.update()).unsafeResetCondition();
        AccordTestUtils.appendCommandsBlocking(commandStore, null, expected);

        logger.info("E: {}", expected);
        Command actual = commandStore.loadCommand(txnId);
        logger.info("A: {}", actual);

        Assert.assertEquals(expected, actual);
    }

    @Test
    public void commandsForKeyLoadSave()
    {
        AtomicLong clock = new AtomicLong(0);
        AccordCommandStore commandStore = createAccordCommandStore(clock::incrementAndGet, "ks", "tbl");

        PartialTxn txn = createPartialTxn(1);
        TokenKey key = ((PartitionKey) getOnlyElement(txn.keys())).toUnseekable();
        TxnId txnId1 = txnId(1, clock.incrementAndGet(), 1);
        TxnId txnId2 = txnId(1, clock.incrementAndGet(), 1);

        Command command1 = preaccepted(txnId1, txn, timestamp(1, clock.incrementAndGet(), 1));
        Command command2 = preaccepted(txnId2, txn, timestamp(1, clock.incrementAndGet(), 1));

        SaferCommandsForKey cfk = new SaferCommandsForKey(loaded(key, null));
        preExecute(cfk);

        cfk.set(cfk.current().update(new TestSafeCommandStore(ExecutionContext.unsequenced(command1.txnId(), "Test")), command1).cfk());
        cfk.set(cfk.current().update(new TestSafeCommandStore(ExecutionContext.unsequenced(command1.txnId(), "Test")), command2).cfk());

        CommandsForKeyAccessor.systemTableUpdater(commandStore.id(), (TokenKey)cfk.key(), cfk.current(), null).run();
        logger.info("E: {}", cfk);
        CommandsForKey actual = CommandsForKeyAccessor.load(commandStore.id(), key);
        logger.info("A: {}", actual);

        Assert.assertEquals(cfk.current(), actual);
    }

    /**
     * A stable transaction depends on one that the store doesn't know, and the store stops before it has looked for it
     */
    @Test
    public void asksForMissingDependencyWhileStopping()
    {
        AtomicLong clock = new AtomicLong(0);
        Set<TxnId> askedFor = ConcurrentHashMap.newKeySet();
        ProgressLog progressLog = new ProgressLog.NoOpProgressLog()
        {
            @Override
            public void waiting(BlockedUntil blockedUntil, SafeCommandStore safeStore, SafeCommand blockedBy, Route<?> blockedOnRoute, Participants<?> blockedOnParticipants, StoreParticipants participants)
            {
                askedFor.add(blockedBy.txnId());
            }
        };
        AccordAgent agent = new AccordAgent();
        agent.setup(Node.Id.NONE);
        AccordCommandStore commandStore = createAccordCommandStore(clock::incrementAndGet, "ks", "tbl", agent, ignore -> progressLog);

        TxnId missing = txnId(1, clock.incrementAndGet(), 1, Txn.Kind.ExclusiveSyncPoint, Routable.Domain.Range);
        TxnId txnId = txnId(1, clock.incrementAndGet(), 1);
        PartialTxn txn = createPartialTxn(0);
        RoutingKey key = ((Key) txn.keys().get(0)).toUnseekable();
        FullRoute<?> route = txn.keys().toRoute(key);

        stableThenStop(commandStore, ExecutionContext.unsequencedReadWrite(txnId, route, "Test"), txnId, txn, route, dependsOn(txn, key, missing), ExclusiveExecutor::stop);

        assertTrue(askedFor.contains(missing));
        List<LocalListeners.TxnListener> saved = getBlocking(commandStore.chain((Unstoppable) () -> "Test", (Function<SafeCommandStore, List<LocalListeners.TxnListener>>)
                                                                                safeStore -> ((DefaultLocalListeners) commandStore.unsafeGetListeners()).snapshot()));
        assertTrue(saved.stream().anyMatch(listener -> listener.waitingOn.equals(missing) && listener.waiter.equals(txnId)));
    }

    /**
     * A stable sync point waits for writes to more keys than it registers with at once, and the store stops before it has done so
     */
    @Test
    public void registersSyncPointWithKeysWhileStopping()
    {
        AtomicLong clock = new AtomicLong(0);
        AccordCommandStore commandStore = createAccordCommandStore(clock::incrementAndGet, "ks", "tbl");

        TxnId write = txnId(1, clock.incrementAndGet(), 1);
        TxnId syncId = txnId(1, clock.incrementAndGet(), 1, Txn.Kind.ExclusiveSyncPoint, Routable.Domain.Range);
        RoutingKey[] keys = new RoutingKey[100];
        for (int i = 0; i < keys.length; i++)
            keys[i] = ((Key) createPartialTxn(i).keys().get(0)).toUnseekable();
        RoutingKeys waitsFor = RoutingKeys.of(keys);
        Ranges ranges = fullRange(createPartialTxn(0));
        PartialTxn txn = createTxn(Txn.Kind.ExclusiveSyncPoint, ranges).slice(ranges, true);
        FullRoute<?> route = ranges.toRoute(ranges.get(0).end());
        PartialDeps deps;
        try (PartialDeps.Builder builder = PartialDeps.builder(ranges, true))
        {
            for (RoutingKey key : waitsFor)
                builder.add(key, write);
            deps = builder.build();
        }

        stableThenStop(commandStore, ExecutionContext.unsequenced(syncId, "Test"), syncId, txn, route, deps, ExclusiveExecutor::stop);

        ExecutionContext context = ExecutionContext.unstoppable(ExecutionContext.unsequencedReadWrite(waitsFor, "Test"));
        int registered = getBlocking(commandStore.chain(context, (Function<SafeCommandStore, Integer>) safeStore -> {
            int count = 0;
            for (RoutingKey key : waitsFor)
                count += safeStore.get(key).current().unmanagedCount();
            return count;
        }));
        assertEquals(keys.length, registered);
    }

    /**
     * The store has terminated before the transaction is registered with its dependency
     */
    @Test
    public void doesNotSaveStateWithoutRegistration()
    {
        doesNotSaveStateWithoutRegistration(true);
    }

    @Test
    public void doesNotSaveStateWithoutRegistrationAndFlush()
    {
        doesNotSaveStateWithoutRegistration(false);
    }

    private static void doesNotSaveStateWithoutRegistration(boolean isFlushed)
    {
        AtomicLong clock = new AtomicLong(0);
        AccordCommandStore commandStore = createAccordCommandStore(clock::incrementAndGet, "ks", "tbl");

        TxnId missing = txnId(1, clock.incrementAndGet(), 1, Txn.Kind.ExclusiveSyncPoint, Routable.Domain.Range);
        TxnId txnId = txnId(1, clock.incrementAndGet(), 1);
        PartialTxn txn = createPartialTxn(0);
        RoutingKey key = ((Key) txn.keys().get(0)).toUnseekable();
        FullRoute<?> route = txn.keys().toRoute(key);

        stableThenStop(commandStore, ExecutionContext.unsequencedReadWrite(txnId, route, "Test"), txnId, txn, route, dependsOn(txn, key, missing), ExclusiveExecutor::fullStop);

        File earlierSavePoint = new File(ReplayMarkers.saveDirectory(), String.format("%s_%d/1", commandStore.tableId().toShortString(""), commandStore.id()));
        assertTrue(earlierSavePoint.tryCreateDirectories());
        assertFalse(getBlocking(commandStore.saveState(Descriptor.fromFile(new File(DatabaseDescriptor.getAccordJournalDirectory(), "log-2-1-1-1.data")), isFlushed)));
        assertFalse(earlierSavePoint.exists());
    }

    /**
     * The changes of the failed task are discarded, so there is nothing to register
     */
    @Test
    public void failureOfTaskLosesNoUpdate()
    {
        AccordCommandStore commandStore = createAccordCommandStore(new AtomicLong(0)::incrementAndGet, "ks", "tbl");
        commandStore.execute((Unstoppable) () -> "Test", (Consumer<SafeCommandStore>) safeStore -> {
            commandStore.execute(waiting(txnId(1, 1, 1)), (Consumer<SafeCommandStore>) ignore -> {}, commandStore.agent());
            throw new RuntimeException("Test");
        }, commandStore.agent());
        assertFalse(hasLostUpdate(commandStore));
    }

    /**
     * The journal has the change of the failed task, but what it started is cancelled
     */
    @Test
    public void failureOfPersistedTaskLosesUpdate()
    {
        PartialTxn txn = createPartialTxn(0);
        FullRoute<?> route = txn.keys().toRoute(((Key) txn.keys().get(0)).toUnseekable());
        TxnId txnId = txnId(1, 1, 1);
        assertTrue(hasLostUpdateAfterFailureAtEnd(ExecutionContext.unsequencedReadWrite(txnId, route, "Test"),
                                                  safeStore -> CheckedCommands.preaccept(safeStore, txnId, txn, route)));
    }

    /**
     * A calculation of dependencies changes nothing, also not in the last batch of its keys
     */
    @Test
    public void failureOfCalculationLosesNoUpdate()
    {
        RoutingKeys keys = RoutingKeys.of(((Key) createPartialTxn(0).keys().get(0)).toUnseekable());
        ExecutionContext calculation = new ExecutionContext()
        {
            @Override public TxnId primaryTxnId() { return null; }
            @Override public Unseekables<?> keys() { return keys; }
            @Override public LoadKeys loadKeys() { return LoadKeys.INCR; }
            @Override public boolean abandonPartialSuccess() { return true; }
            @Override public String reason() { return "Test"; }
        };
        assertFalse(hasLostUpdateAfterFailureAtEnd(calculation, safeStore -> {}));
    }

    /**
     * Runs a task that fails when it notifies the progress log, after its changes were written to the journal
     */
    private static boolean hasLostUpdateAfterFailureAtEnd(ExecutionContext context, Consumer<SafeCommandStore> run)
    {
        AtomicBoolean isFailing = new AtomicBoolean();
        ProgressLog progressLog = new ProgressLog.NoOpProgressLog()
        {
            @Override
            public void maybeNotify()
            {
                if (isFailing.compareAndSet(true, false))
                    throw new RuntimeException("Test");
            }
        };
        AccordAgent agent = new AccordAgent();
        agent.setup(Node.Id.NONE);
        AccordCommandStore commandStore = createAccordCommandStore(new AtomicLong(1)::incrementAndGet, "ks", "tbl", agent, ignore -> progressLog);
        commandStore.execute(context, (Consumer<SafeCommandStore>) safeStore -> {
            run.accept(safeStore);
            isFailing.set(true);
        }, agent);
        boolean hasLostUpdate = hasLostUpdate(commandStore);
        assertFalse(isFailing.get());
        return hasLostUpdate;
    }

    @Test
    public void failureOfFollowUpLosesUpdate()
    {
        AccordCommandStore commandStore = createAccordCommandStore(new AtomicLong(0)::incrementAndGet, "ks", "tbl");
        failFollowUp(commandStore, txnId(1, 1, 1, Txn.Kind.ExclusiveSyncPoint, Routable.Domain.Range));
        assertTrue(hasLostUpdate(commandStore));
    }

    /**
     * An ephemeral read isn't in the journal, so a replay couldn't repeat its registration
     */
    @Test
    public void failureOfEphemeralReadLosesNoUpdate()
    {
        AccordCommandStore commandStore = createAccordCommandStore(new AtomicLong(0)::incrementAndGet, "ks", "tbl");
        failFollowUp(commandStore, txnId(1, 1, 1, Txn.Kind.EphemeralRead, Routable.Domain.Key));
        assertFalse(hasLostUpdate(commandStore));
    }

    private static ExecutionContext waiting(TxnId txnId)
    {
        return ExecutionContext.unstoppable(ExecutionContext.unsequenced(txnId, "Test"));
    }

    private static void failFollowUp(AccordCommandStore commandStore, TxnId txnId)
    {
        commandStore.execute((Unstoppable) () -> "Test", (Consumer<SafeCommandStore>) safeStore ->
            commandStore.execute(waiting(txnId), (Consumer<SafeCommandStore>) ignore -> { throw new RuntimeException("Test"); }, commandStore.agent()), commandStore.agent());
    }

    private static boolean hasLostUpdate(AccordCommandStore commandStore)
    {
        commandStore.executor().waitForQuiescence();
        return getBlocking(commandStore.chain((Unstoppable) () -> "Test", (Function<SafeCommandStore, Boolean>) safeStore -> commandStore.exclusiveExecutor().hasRejectedConsequence()));
    }

    private static PartialDeps dependsOn(PartialTxn txn, RoutingKey key, TxnId rangeTxnId)
    {
        try (PartialDeps.Builder builder = PartialDeps.builder(fullRange(txn), true))
        {
            builder.add(key.asRange(), rangeTxnId);
            return builder.build();
        }
    }

    private static void stableThenStop(AccordCommandStore commandStore, ExecutionContext context, TxnId txnId, PartialTxn txn, FullRoute<?> route, PartialDeps deps, Consumer<ExclusiveExecutor> stop)
    {
        getBlocking(commandStore.chain(context, (Consumer<SafeCommandStore>) safeStore -> {
            CheckedCommands.preaccept(safeStore, txnId, txn, route);
            CheckedCommands.commit(safeStore, SaveStatus.Stable, Ballot.ZERO, txnId, route, txn, txnId, deps);
            stop.accept(commandStore.exclusiveExecutor());
        }));
        commandStore.executor().waitForQuiescence();
    }
}
