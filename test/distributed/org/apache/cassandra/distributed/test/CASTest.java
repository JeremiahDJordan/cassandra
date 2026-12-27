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

import java.io.IOException;
import java.util.Collections;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

import com.google.common.collect.Iterators;

import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.ICoordinator;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInstanceConfig.ParameterizedClass;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper;
import org.apache.cassandra.exceptions.CasWriteTimeoutException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.SimpleSeedProvider;
import org.apache.cassandra.metrics.ClientRequestsMetricsProvider;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.paxos.PaxosRepair;
import org.apache.cassandra.service.paxos.PaxosState;
import org.apache.cassandra.service.paxos.uncommitted.UncommittedPaxosKey;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.config.CassandraRelevantProperties.PAXOS_USE_SELF_EXECUTION;
import static org.apache.cassandra.config.CassandraRelevantProperties.TCM_SKIP_CMS_RECONFIGURATION_AFTER_TOPOLOGY_CHANGE;
import static org.apache.cassandra.config.CassandraRelevantProperties.TCM_USE_ATOMIC_LONG_PROCESSOR;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ANY;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.LOCAL_QUORUM;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.QUORUM;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.SERIAL;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.net.Verb.PAXOS2_COMMIT_AND_PREPARE_REQ;
import static org.apache.cassandra.net.Verb.PAXOS2_PREPARE_REFRESH_REQ;
import static org.apache.cassandra.net.Verb.PAXOS2_PREPARE_REQ;
import static org.apache.cassandra.net.Verb.PAXOS2_PROPOSE_REQ;
import static org.apache.cassandra.net.Verb.PAXOS2_PROPOSE_RSP;
import static org.apache.cassandra.net.Verb.PAXOS2_REPAIR_REQ;
import static org.apache.cassandra.net.Verb.PAXOS_COMMIT_REQ;
import static org.apache.cassandra.net.Verb.PAXOS_PREPARE_REQ;
import static org.apache.cassandra.net.Verb.PAXOS_PROPOSE_REQ;
import static org.apache.cassandra.net.Verb.READ_REQ;
import static org.apache.cassandra.service.paxos.MessageHelper.electorateMismatchChecker;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

@RequiresClusterMetadataService
public class CASTest extends CASCommonTestCases
{

    /**
     * The {@code cas_contention_timeout} used during the tests
     */
    private static final String CONTENTION_TIMEOUT = "1000ms";

    /**
     * The {@code write_request_timeout} used during the tests
     */
    private static final String REQUEST_TIMEOUT = "1000ms";

    private static Cluster THREE_NODES;
    private static Cluster FOUR_NODES;

    @BeforeClass
    public static void beforeClass() throws Throwable
    {
        PAXOS_USE_SELF_EXECUTION.setBoolean(false);
        TCM_SKIP_CMS_RECONFIGURATION_AFTER_TOPOLOGY_CHANGE.setBoolean(true);
        TCM_USE_ATOMIC_LONG_PROCESSOR.setBoolean(true);
        TestBaseImpl.beforeClass();
        // At times during these tests, node1 is going to be blocked from appending entries to its local metadata
        // log in order to induce divergent views of cluster topology between instances. This precludes it from
        // acting as the sole CMS member for the cluster. Instead, we make node2 the single CMS member by we
        // configuring it with auto_bootstrap: true to ensure that it is the first instance to start up. This
        // also means that it needs to be the seed for the other nodes so that they can discover it when they
        // startup.
        ParameterizedClass seeds = new ParameterizedClass(SimpleSeedProvider.class.getName(),
                                                          Collections.singletonMap("seeds", "127.0.0.2"));

        // TODO: This currently requires the accord service to be disabled as some tests remove a node from the
        //  cluster and re-join it using the same broadcast address. See CASSANDRA-21026
        Consumer<IInstanceConfig> conf = config -> config
                                                   .set("paxos_variant", "v2")
                                                   .set("write_request_timeout", REQUEST_TIMEOUT)
                                                   .set("cas_contention_timeout", CONTENTION_TIMEOUT)
                                                   .set("request_timeout", REQUEST_TIMEOUT)
                                                   .set("seed_provider", seeds)
                                                   .set("auto_bootstrap", config.num() == 2)
                                                   .set("accord.enabled", false);

        // TODO: fails with vnode enabled
        THREE_NODES = init(Cluster.build(3).withConfig(conf).withoutVNodes().start());
        FOUR_NODES = init(Cluster.build(4).withConfig(conf).withoutVNodes().start(), 3);
    }

    @AfterClass
    public static void afterClass()
    {
        if (THREE_NODES != null)
            THREE_NODES.close();
        if (FOUR_NODES != null)
            FOUR_NODES.close();
    }

    @Before
    public void before()
    {
        THREE_NODES.filters().reset();
        FOUR_NODES.filters().reset();
        // tests add/remove nodes from the ring, so attempt to add them back
        for (int i = 1 ; i <= 4 ; ++i)
        {
            for (int j = 1; j <= 4; j++)
            {
                FOUR_NODES.get(i).acceptsOnInstance(CASTestBase::addToRingNormal).accept(FOUR_NODES.get(j));
            }
        }
    }

    /**
     * A write and a read that are able to witness different (i.e. non-linearizable) histories
     * See CASSANDRA-12126
     *
     *  - A Promised by {1, 2, 3}
     *  - A Acccepted by {1}
     *  - B (=>!A) Promised and Proposed to {2, 3}
     *  - Read from (or attempt C (=>!B)) to {1, 2} -> witness either A or B, not both
     */
    @Test
    public void testIncompleteWriteSupersededByConflictingRejectedCondition() throws Throwable
    {
        String tableName = tableName("tbl");
        THREE_NODES.schemaChange("CREATE TABLE " + KEYSPACE + "." + tableName + " (pk int, ck int, v int, PRIMARY KEY (pk, ck))");

        IMessageFilters.Filter drop1 = THREE_NODES.filters().verbs(PAXOS2_PROPOSE_REQ.id, PAXOS_PROPOSE_REQ.id).from(1).to(2, 3).drop();
        try
        {
            THREE_NODES.coordinator(1).execute("INSERT INTO " + KEYSPACE + "." + tableName + " (pk, ck, v) VALUES (1, 1, 1) IF NOT EXISTS", QUORUM);
            fail();
        }
        catch (Throwable t)
        {
            if (!t.getClass().getName().equals(CasWriteTimeoutException.class.getName()))
                throw t;
        }
        drop(THREE_NODES, 2, to(1), to(1), to());
        assertRows(THREE_NODES.coordinator(2).execute("UPDATE " + KEYSPACE + "." + tableName + " SET v = 2 WHERE pk = 1 and ck = 1 IF v = 1", QUORUM),
                   row(false));
        drop1.off();
        drop(THREE_NODES, 1, to(2), to(), to());
        assertRows(THREE_NODES.coordinator(1).execute("SELECT * FROM " + KEYSPACE + "." + tableName + " WHERE pk = 1", SERIAL));
    }

    /**
     * Two reads that are able to witness different (i.e. non-linearizable) histories
     *  - A Promised by {1, 2, 3}
     *  - A Accepted by {1}
     *  - Read from {2, 3} -> do not witness A?
     *  - Read from {1, 2} -> witnesses A?
     * See CASSANDRA-12126
     */
    @Ignore
    @Test
    public void testIncompleteWriteSupersededByRead() throws Throwable
    {
        String tableName = tableName();
        String fullTableName = KEYSPACE + "." + tableName;
        THREE_NODES.schemaChange("CREATE TABLE " + fullTableName + " (pk int, ck int, v int, PRIMARY KEY (pk, ck))");

        IMessageFilters.Filter drop1 = THREE_NODES.filters().verbs(PAXOS2_PROPOSE_REQ.id, PAXOS_PROPOSE_REQ.id).from(1).to(2, 3).drop();
        try
        {
            THREE_NODES.coordinator(1).execute("INSERT INTO " + fullTableName + " (pk, ck, v) VALUES (1, 1, 1) IF NOT EXISTS", QUORUM);
            fail();
        }
        catch (Throwable t)
        {
            if (!t.getClass().getName().equals(CasWriteTimeoutException.class.getName()))
                throw t;
        }
        drop(THREE_NODES, 2, to(1), to(), to());
        assertRows(THREE_NODES.coordinator(2).execute("SELECT * FROM " + fullTableName + " WHERE pk = 1", SERIAL));
        drop1.off();

        drop(THREE_NODES, 1, to(2), to(), to());
        assertRows(THREE_NODES.coordinator(1).execute("SELECT * FROM " + fullTableName + " WHERE pk = 1", SERIAL));
    }

    /**
     * A read that skips its proposal must not miss a write that can still be completed:
     *  - A Promised by {1, 2}, Accepted by {1}
     *  - Read B Promised by {2, 3}, proposes empty, Accepted by {2}
     *  - Read C Promised by {2, 3} -> witnesses B on 2 only, not A
     *  - Read D Promised by {1, 3} -> must not witness A
     */
    @Test
    public void testReadAfterMinorityEmptyProposalSeesNoOlderWrite() throws Throwable
    {
        String fullTableName = KEYSPACE + "." + tableName();
        THREE_NODES.schemaChange("CREATE TABLE " + fullTableName + " (pk int, ck int, v int, PRIMARY KEY (pk, ck))");

        try (AutoCloseable drop = drop(THREE_NODES, 1, to(3), to(2, 3), to()))
        {
            THREE_NODES.coordinator(1).execute("INSERT INTO " + fullTableName + " (pk, ck, v) VALUES (1, 1, 1) IF NOT EXISTS", QUORUM);
            fail();
        }
        catch (Throwable t)
        {
            if (!t.getClass().getName().equals(CasWriteTimeoutException.class.getName()))
                throw t;
        }

        try (AutoCloseable drop = drop(THREE_NODES, 2, to(1), to(1, 3), to()))
        {
            THREE_NODES.coordinator(2).execute("SELECT * FROM " + fullTableName + " WHERE pk = 1", SERIAL);
            fail();
        }
        catch (Throwable t)
        {
            if (!t.getClass().getName().equals(ReadTimeoutException.class.getName()))
                throw t;
        }

        try (AutoCloseable drop = drop(THREE_NODES, 3, to(1), to(), to()))
        {
            assertRows(THREE_NODES.coordinator(3).execute("SELECT * FROM " + fullTableName + " WHERE pk = 1", SERIAL));
        }

        try (AutoCloseable drop = drop(THREE_NODES, 1, to(2), to(), to()))
        {
            assertRows(THREE_NODES.coordinator(1).execute("SELECT * FROM " + fullTableName + " WHERE pk = 1", SERIAL));
        }
    }

    /**
     * A read whose prepare quorum all accepted the same empty proposal skips its own proposal:
     *  - A Promised by {1, 2, 3}, Accepted by none
     *  - Read B Promised by {1, 2, 3}, proposes empty, Accepted by {1, 2}
     *  - Read C Promised by {1, 2} -> proposes nothing
     */
    @Test
    public void testReadAfterQuorumEmptyProposalSkipsProposal() throws Throwable
    {
        String fullTableName = KEYSPACE + "." + tableName();
        THREE_NODES.schemaChange("CREATE TABLE " + fullTableName + " (pk int, ck int, v int, PRIMARY KEY (pk, ck))");

        try (AutoCloseable drop = drop(THREE_NODES, 1, to(), to(1, 2, 3), to()))
        {
            THREE_NODES.coordinator(1).execute("INSERT INTO " + fullTableName + " (pk, ck, v) VALUES (1, 1, 1) IF NOT EXISTS", QUORUM);
            fail();
        }
        catch (Throwable t)
        {
            if (!t.getClass().getName().equals(CasWriteTimeoutException.class.getName()))
                throw t;
        }

        try (AutoCloseable drop = drop(THREE_NODES, 2, to(), to(3), to()))
        {
            assertRows(THREE_NODES.coordinator(2).execute("SELECT * FROM " + fullTableName + " WHERE pk = 1", SERIAL));
        }

        AtomicInteger proposals = new AtomicInteger();
        // when they are sent, as a proposal of the read before can still be on its way to node 3
        IMessageFilters.Filter countProposals = THREE_NODES.filters().outbound().verbs(PAXOS2_PROPOSE_REQ.id).from(3).messagesMatching((from, to, message) -> {
            proposals.incrementAndGet();
            return false;
        }).drop();
        try (AutoCloseable drop = drop(THREE_NODES, 3, to(3), to(), to()))
        {
            assertRows(THREE_NODES.coordinator(3).execute("SELECT * FROM " + fullTableName + " WHERE pk = 1", SERIAL));
        }
        countProposals.off();
        Assert.assertEquals(0, proposals.get());
    }

    private static int[] paxosAndReadVerbs()
    {
        return new int[] {
            PAXOS_PREPARE_REQ.id,
            PAXOS2_PREPARE_REQ.id,
            PAXOS2_PREPARE_REFRESH_REQ.id,
            PAXOS2_COMMIT_AND_PREPARE_REQ.id,
            PAXOS_PROPOSE_REQ.id,
            PAXOS2_PROPOSE_REQ.id,
            PAXOS_COMMIT_REQ.id,
            READ_REQ.id
        };
    }

    /**
     * Tests that if a write timeouts and a following serial read does not see that write, then no following reads sees
     * it, even if some nodes still have the write in their paxos state.
     *
     * <p>This specifically test for the inconsistency described/fixed by CASSANDRA-12126.
     */
    @Test
    public void readConsistencyAfterWriteTimeoutTest() throws IOException
    {
        BiConsumer<String, ICoordinator> operation =
                (table, coordinator) -> assertRows(coordinator.execute("SELECT * FROM " + table + " WHERE k=0",
                        SERIAL));

        consistencyAfterWriteTimeoutTest(operation, operation, false, THREE_NODES);
        consistencyAfterWriteTimeoutTest(operation, operation, true, THREE_NODES);
    }

    /**
     * Tests that a sequence of reads exploit the fast read optimisation, as does a fail write, but that
     * a read after a failed write that does not propose successfully does not
     */
    @Test
    public void fastReadsAndFailedWrites() throws IOException
    {
        String tableName = tableName("t");
        String table = KEYSPACE + "." + tableName;
        THREE_NODES.schemaChange("CREATE TABLE " + table + " (k int PRIMARY KEY, v int)");

        // We do a CAS insertion, but have with the PROPOSE message dropped on node 1 and 2. The CAS will not get
        // through and should timeout. Importantly, node 3 does receive and answer the PROPOSE.
        IMessageFilters.Filter dropProposeFilter = THREE_NODES.filters()
                                                              .verbs(PAXOS_PROPOSE_REQ.id, PAXOS2_PROPOSE_REQ.id,
                                                                     PAXOS_COMMIT_REQ.id, PAXOS2_COMMIT_AND_PREPARE_REQ.id)
                                                              .to(1, 2)
                                                              .drop();

        try
        {
            // shouldn't timeout
            THREE_NODES.coordinator(1).execute("SELECT * FROM " + table + " WHERE k = 1", SERIAL);
            THREE_NODES.coordinator(1).execute("SELECT * FROM " + table + " WHERE k = 1", SERIAL);
            THREE_NODES.coordinator(1).execute("SELECT * FROM " + table + " WHERE k = 1", SERIAL);
            THREE_NODES.coordinator(1).execute("UPDATE " + table + " SET v = 1 WHERE k = 1 IF EXISTS", ANY);
            try
            {
                THREE_NODES.coordinator(1).execute("SELECT * FROM " + table + " WHERE k = 1", SERIAL);
                Assert.fail();
            }
            catch (AssertionError propagate)
            {
                throw propagate;
            }
            catch (Throwable maybeIgnore)
            {
                if (!maybeIgnore.getClass().getSimpleName().equals("ReadTimeoutException"))
                    throw maybeIgnore;
            }
        }
        finally
        {
            dropProposeFilter.off();
        }

        THREE_NODES.coordinator(1).execute("SELECT * FROM " + table + " WHERE k = 1", SERIAL);

        try
        {
            dropProposeFilter.on();
            // shouldn't timeout
            THREE_NODES.coordinator(1).execute("SELECT * FROM " + table + " WHERE k = 1", SERIAL);
            THREE_NODES.coordinator(1).execute("SELECT * FROM " + table + " WHERE k = 1", SERIAL);
            THREE_NODES.coordinator(1).execute("SELECT * FROM " + table + " WHERE k = 1", SERIAL);
        }
        finally
        {
            dropProposeFilter.off();
        }
    }

    /**
     * Tests that if a write timeouts, then a following CAS succeed but does not apply in a way that indicate the write
     * has not applied, then no following CAS can see that initial insert , even if some nodes still have the write in
     * their paxos state.
     *
     * <p>This specifically test for the inconsistency described/fixed by CASSANDRA-12126.
     */
    @Test
    public void nonApplyingCasConsistencyAfterWriteTimeout() throws IOException
    {
        // Note: we use CL.ANY so that the operation don't timeout in the case where we "lost" the operation1 commits.
        // The commit CL shouldn't have impact on this test anyway, so this doesn't diminishes the test.
        BiConsumer<String, ICoordinator> operation =
                (table, coordinator) -> assertCasNotApplied(coordinator.execute("UPDATE " + table + " SET v = 1 WHERE k = 0 IF v = 0",
                        ANY));
        consistencyAfterWriteTimeoutTest(operation, operation, false, THREE_NODES);
        consistencyAfterWriteTimeoutTest(operation, operation, true, THREE_NODES);
    }

    /**
     * Tests that if a write timeouts and a following serial read does not see that write, then no following CAS see
     * that initial insert, even if some nodes still have the write in their paxos state.
     *
     * <p>This specifically test for the inconsistency described/fixed by CASSANDRA-12126.
     */
    @Test
    public void mixedReadAndNonApplyingCasConsistencyAfterWriteTimeout() throws IOException
    {
        BiConsumer<String, ICoordinator> operation1 =
                (table, coordinator) -> assertRows(coordinator.execute("SELECT * FROM " + table + " WHERE k=0",
                        SERIAL));
        BiConsumer<String, ICoordinator> operation2 =
                (table, coordinator) -> assertCasNotApplied(coordinator.execute("UPDATE " + table + " SET v = 1 WHERE k = 0 IF v = 0",
                        QUORUM));
        consistencyAfterWriteTimeoutTest(operation1, operation2, false, THREE_NODES);
        consistencyAfterWriteTimeoutTest(operation1, operation2, true, THREE_NODES);
    }

    /**
     * Tests that if a write timeouts and a following CAS succeed but does not apply in a way that indicate the write
     * has not applied, then following serial reads do no see that write, even if some nodes still have the write in
     * their paxos state.
     *
     * <p>This specifically test for the inconsistency described/fixed by CASSANDRA-12126.
     */
    @Test
    public void mixedNonApplyingCasAndReadConsistencyAfterWriteTimeout() throws IOException
    {
        // Note: we use CL.ANY so that the operation don't timeout in the case where we "lost" the operation1 commits.
        // The commit CL shouldn't have impact on this test anyway, so this doesn't diminishes the test.
        BiConsumer<String, ICoordinator> operation1 =
                (table, coordinator) -> assertCasNotApplied(coordinator.execute("UPDATE " + table + " SET v = 1 WHERE k = 0 IF v = 0",
                        ANY));
        BiConsumer<String, ICoordinator> operation2 =
                (table, coordinator) -> assertRows(coordinator.execute("SELECT * FROM " + table + " WHERE k=0",
                        SERIAL));
        consistencyAfterWriteTimeoutTest(operation1, operation2, false, THREE_NODES);
        consistencyAfterWriteTimeoutTest(operation1, operation2, true, THREE_NODES);
    }

    // TODO: this shoud probably be moved into the dtest API.
    private void assertCasNotApplied(Object[][] resultSet)
    {
        assertFalse("Expected a CAS resultSet (with at least application result) but got an empty one.",
                resultSet.length == 0);
        assertFalse("Invalid empty first row in CAS resultSet.", resultSet[0].length == 0);
        Object wasApplied = resultSet[0][0];
        assertTrue("Expected 1st column of CAS resultSet to be a boolean, but got a " + wasApplied.getClass(),
                wasApplied instanceof Boolean);
        assertFalse("Expected CAS to not be applied, but was applied.", (Boolean)wasApplied);
    }


    private static Object[][] executeWithRetry(int attempts, ICoordinator coordinator, String query, ConsistencyLevel consistencyLevel, Object... boundValues)
    {
        while (--attempts > 0)
        {
            try
            {
                return coordinator.execute(query, consistencyLevel, boundValues);
            }
            catch (Throwable t)
            {
                if (!t.getClass().getName().equals(CasWriteTimeoutException.class.getName()))
                    throw t;
                FBUtilities.sleepQuietly(100);
            }
        }
        return coordinator.execute(query, consistencyLevel, boundValues);
    }

    private static Object[][] executeWithRetry(ICoordinator coordinator, String query, ConsistencyLevel consistencyLevel, Object... boundValues)
    {
        return executeWithRetry(2, coordinator, query, consistencyLevel, boundValues);
    }

    // failed write (by node that did not yet witness a range movement via gossip) is witnessed later as successful
    // conflicting with another successful write performed by a node that did witness the range movement
    // A Promised, Accepted and Committed by {1, 2}
    // Range moves to {2, 3, 4}
    // B (=> !A) Promised and Proposed to {3, 4}
    @Test
    public void testSuccessfulWriteBeforeRangeMovement() throws Throwable
    {
        String tableName = tableName("tbl");
        FOUR_NODES.schemaChange("CREATE TABLE " + KEYSPACE + "." + tableName + " (pk int, ck int, v1 int, v2 int, PRIMARY KEY (pk, ck))");

        // make it so {1} is unaware (yet) that {4} is an owner of the token
        removeFromRing(FOUR_NODES.get(4));
        // This is the epoch of the START_JOIN transform. We'll make {1} ignore any entry from here on
        Epoch targetEpoch = ClusterUtils.getCurrentEpoch(FOUR_NODES.get(2)).nextEpoch().nextEpoch(); // +prepare +start
        ClusterUtils.dropAllEntriesBeginningAt(FOUR_NODES.get(1), targetEpoch);
        joinFully(FOUR_NODES, 4);

        int pk = pk(FOUR_NODES, 1, 2);

        // {1} promises and accepts on !{3} => {1, 2}; commits on !{2,3} => {1}
        drop(FOUR_NODES, 1, to(3), to(3), to(2, 3));
        FOUR_NODES.get(1).acceptsOnInstance(CASTestBase::assertNotVisibleInRing).accept(FOUR_NODES.get(4));
        // Allow {1} to append entries into its log again
        ClusterUtils.clearEntryFilters(FOUR_NODES.get(1));

        assertRows(executeWithRetry(FOUR_NODES.coordinator(1), "INSERT INTO " + KEYSPACE + "." + tableName + " (pk, ck, v1) VALUES (?, 1, 1) IF NOT EXISTS", ONE, pk),
                   row(true));
        FOUR_NODES.get(1).acceptsOnInstance(CASTestBase::assertVisibleInRing).accept(FOUR_NODES.get(4));

        for (int i = 1; i <= 3; ++i)
            FOUR_NODES.get(i).acceptsOnInstance(CASTestBase::assertVisibleInRing).accept(FOUR_NODES.get(4));

        // {4} reads from !{2} => {3, 4}
        drop(FOUR_NODES, 4, to(2), to(2), to());
        assertRows(executeWithRetry(FOUR_NODES.coordinator(4), "INSERT INTO " + KEYSPACE + "." + tableName + " (pk, ck, v2) VALUES (?, 1, 2) IF NOT EXISTS", ONE, pk),
                   row(false, pk, 1, 1, null));
    }

    /**
     * Failed write (by node that did not yet witness a range movement via gossip) is witnessed later as successful
     * conflicting with another successful write performed by a node that did witness the range movement
     *  - Range moves from {1, 2, 3} to {2, 3, 4}, witnessed by X (not by !X)
     *  -  X: A Promised, Accepted and Committed by {3, 4}
     *  - !X: B (=>!A) Promised and Proposed to {1, 2}
     */
    @Test
    public void testConflictingWritesWithStaleRingInformation() throws Throwable
    {
        String tableName = tableName("tbl");
        FOUR_NODES.schemaChange("CREATE TABLE " + KEYSPACE + "." + tableName + " (pk int, ck int, v1 int, v2 int, PRIMARY KEY (pk, ck))");

        // make it so {1} is unaware (yet) that {4} is an owner of the token
        removeFromRing(FOUR_NODES.get(4));
        // This is the epoch of the START_JOIN transform. We'll make {1} ignore any entry from here on
        Epoch targetEpoch = ClusterUtils.getCurrentEpoch(FOUR_NODES.get(2)).nextEpoch().nextEpoch(); // +prepare +start
        ClusterUtils.dropAllEntriesBeginningAt(FOUR_NODES.get(1), targetEpoch);
        joinFully(FOUR_NODES, 4);

        // {4} promises, accepts and commits on !{2} => {3, 4}
        int pk = pk(FOUR_NODES, 1, 2);
        drop(FOUR_NODES, 4, to(2), to(2), to(2));
        assertRows(executeWithRetry(FOUR_NODES.coordinator(4), "INSERT INTO " + KEYSPACE + "." + tableName + " (pk, ck, v1) VALUES (?, 1, 1) IF NOT EXISTS", ONE, pk),
                   row(true));

        FOUR_NODES.get(1).acceptsOnInstance(CASTestBase::assertNotVisibleInRing).accept(FOUR_NODES.get(4));
        // Allow {1} to append entries into its log again
        ClusterUtils.clearEntryFilters(FOUR_NODES.get(1));

        // {1} promises, accepts and commmits on !{3} => {1, 2}
        drop(FOUR_NODES, 1, to(3), to(3), to(3));
        assertRows(executeWithRetry(FOUR_NODES.coordinator(1), "INSERT INTO " + KEYSPACE + "." + tableName + " (pk, ck, v2) VALUES (?, 1, 2) IF NOT EXISTS", ONE, pk),
                   row(false, pk, 1, 1, null));

        FOUR_NODES.get(1).acceptsOnInstance(CASTestBase::assertVisibleInRing).accept(FOUR_NODES.get(4));
    }

    /**
     * Successful write during range movement, not witnessed by read after range movement.
     * Very similar to {@link #testConflictingWritesWithStaleRingInformation}.
     *
     *  - Range moves from {1, 2, 3} to {2, 3, 4}; witnessed by X (not by !X)
     *  -  !X: Promised and Accepted by {1, 2}
     *  - Range movement witnessed by !X
     *  - Any: Promised and Read from {3, 4}
     */
    @Test
    public void testSucccessfulWriteDuringRangeMovementFollowedByRead() throws Throwable
    {
        String tableName = tableName("tbl");
        FOUR_NODES.schemaChange("CREATE TABLE " + KEYSPACE + "." + tableName + " (pk int, ck int, v int, PRIMARY KEY (pk, ck))");

        // make it so {4} is bootstrapping, and this has propagated to only a quorum of other nodes
        removeFromRing(FOUR_NODES.get(4));
        // This is the epoch of the START_JOIN transform. We'll make {1} ignore any entry from here on
        Epoch targetEpoch = ClusterUtils.getCurrentEpoch(FOUR_NODES.get(2)).nextEpoch().nextEpoch(); // +prepare +start
        ClusterUtils.dropAllEntriesBeginningAt(FOUR_NODES.get(1), targetEpoch);
        // Now bring {4} to the mid join point
        joinPartially(FOUR_NODES, 4);

        for (int i = 2; i <= 4; ++i)
            FOUR_NODES.get(i).acceptsOnInstance(CASTestBase::assertVisibleInRing).accept(FOUR_NODES.get(4));

        int pk = pk(FOUR_NODES, 1, 2);

        FOUR_NODES.get(1).acceptsOnInstance(CASTestBase::assertNotVisibleInRing).accept(FOUR_NODES.get(4));

        // Allow {1} to append entries into its log again
        ClusterUtils.clearEntryFilters(FOUR_NODES.get(1));

        // {1} promises and accepts on !{3} => {1, 2}; commmits on !{2, 3} => {1}
        drop(FOUR_NODES, 1, to(3), to(3), to(2, 3));
        assertRows(executeWithRetry(FOUR_NODES.coordinator(1), "INSERT INTO " + KEYSPACE + "." + tableName + " (pk, ck, v) VALUES (?, 1, 1) IF NOT EXISTS", ONE, pk),
                   row(true));
        FOUR_NODES.get(1).acceptsOnInstance(CASTestBase::assertVisibleInRing).accept(FOUR_NODES.get(4));

        // finish topology change
        finishJoin(FOUR_NODES, 4);

        // {3} reads from !{2} => {3, 4}
        drop(FOUR_NODES, 3, to(2), to(), to());
        assertRows(FOUR_NODES.coordinator(3).execute("SELECT * FROM " + KEYSPACE + "." + tableName + " WHERE pk = ?", SERIAL, pk),
                   row(pk, 1, 1));
    }

    /**
     * Successful write during range movement not witnessed by write after range movement
     *
     *  - Range moves from {1, 2, 3} to {2, 3, 4}; witnessed by X (not by !X)
     *  -  !X: Promised and Accepted by {1, 2}
     *  - Range movement witnessed by !X
     *  - Any: Promised and Propose to {3, 4}
     */
    @Test
    public void testSuccessfulWriteDuringRangeMovementFollowedByConflicting() throws Throwable
    {
        FOUR_NODES.schemaChange("CREATE TABLE " + KEYSPACE + ".tbl (pk int, ck int, v1 int, v2 int, PRIMARY KEY (pk, ck))");

        // make it so {4} is bootstrapping, and this has propagated to only a quorum of other nodes
        removeFromRing(FOUR_NODES.get(4));
        // This is the epoch of the START_JOIN transform. We'll make {1} ignore any entry from here on
        Epoch targetEpoch = ClusterUtils.getCurrentEpoch(FOUR_NODES.get(2)).nextEpoch().nextEpoch(); // +prepare +start
        ClusterUtils.dropAllEntriesBeginningAt(FOUR_NODES.get(1), targetEpoch);
        // Now bring {4} to the mid join point
        joinPartially(FOUR_NODES, 4);

        for (int i = 2 ; i <= 4 ; ++i)
            FOUR_NODES.get(i).acceptsOnInstance(CASTestBase::assertVisibleInRing).accept(FOUR_NODES.get(4));

        int pk = pk(FOUR_NODES, 1, 2);

        FOUR_NODES.get(1).acceptsOnInstance(CASTestBase::assertNotVisibleInRing).accept(FOUR_NODES.get(4));

        // Allow {1} to append entries into its log again
        ClusterUtils.clearEntryFilters(FOUR_NODES.get(1));

        // {1} promises and accepts on !{3} => {1, 2}; commits on !{2, 3} => {1}
        drop(FOUR_NODES, 1, to(3), to(3), to(2, 3));
        assertRows(executeWithRetry(FOUR_NODES.coordinator(1), "INSERT INTO " + KEYSPACE + ".tbl (pk, ck, v1) VALUES (?, 1, 1) IF NOT EXISTS", ONE, pk),
                   row(true));
        FOUR_NODES.get(1).acceptsOnInstance(CASTestBase::assertVisibleInRing).accept(FOUR_NODES.get(4));

        // finish topology change
        finishJoin(FOUR_NODES, 4);

        // {3} reads from !{2} => {3, 4}
        drop(FOUR_NODES, 3, to(2), to(), to());
        assertRows(FOUR_NODES.coordinator(3).execute("INSERT INTO " + KEYSPACE + ".tbl (pk, ck, v2) VALUES (?, 1, 2) IF NOT EXISTS", ONE, pk),
                   row(false, pk, 1, 1, null));

        // TODO: repair and verify base table state
    }

    /**
     * During a range movement, a CAS may fail leaving side effects that are not witnessed by another operation
     * being performed with stale ring information.
     * This is a particular special case of stale ring information sequencing, which probably would be resolved
     * by fixing each of the more isolated cases (but is unique, so deserving of its own test case).
     * See CASSANDRA-15745
     *
     *  - Range moves from {1, 2, 3} to {2, 3, 4}; witnessed by X (not by !X)
     *  -   X: Promised by {2, 3, 4}
     *  -   X: Accepted by {4}
     *  -  !X: Promised and Accepted by {1, 2}
     *  - Range move visible by !X
     *  - Any: Promised and Propose to {3, 4}
     */
    @Test
    public void testIncompleteWriteFollowedBySuccessfulWriteWithStaleRingDuringRangeMovementFollowedByRead() throws Throwable
    {
        String tableName = tableName("tbl");
        FOUR_NODES.schemaChange("CREATE TABLE " + KEYSPACE + "." + tableName + " (pk int, ck int, v1 int, v2 int, PRIMARY KEY (pk, ck))");

        // make it so {4} is bootstrapping, and this has propagated to only a quorum of other nodes
        removeFromRing(FOUR_NODES.get(4));
        // This is the epoch of the START_JOIN transform. We'll make {1} ignore any entry from here on
        Epoch targetEpoch = ClusterUtils.getCurrentEpoch(FOUR_NODES.get(2)).nextEpoch().nextEpoch(); // +prepare +start
        ClusterUtils.dropAllEntriesBeginningAt(FOUR_NODES.get(1), targetEpoch);
        // Now bring {4} to the mid join point
        joinPartially(FOUR_NODES, 4);

        for (int i = 2; i <= 4; ++i)
            FOUR_NODES.get(i).acceptsOnInstance(CASTestBase::assertVisibleInRing).accept(FOUR_NODES.get(4));

        int pk = pk(FOUR_NODES, 1, 2);

        // {4} promises !{1} => {2, 3, 4}, accepts on !{1, 2, 3} => {4}
        try (AutoCloseable drop = drop(FOUR_NODES, 4, to(1), to(1, 2, 3), to()))
        {
            FOUR_NODES.coordinator(4).execute("INSERT INTO " + KEYSPACE + "." + tableName + " (pk, ck, v1) VALUES (?, 1, 1) IF NOT EXISTS", QUORUM, pk);
            Assert.assertTrue(false);
        }
        catch (Throwable t)
        {
            if (!t.getClass().getName().equals(CasWriteTimeoutException.class.getName()))
                throw t;
        }

        // {1} promises and accepts on !{3} => {1, 2}; commits on !{2, 3} => {1}
        drop(FOUR_NODES, 1, to(3), to(3), to(2, 3));
        // two options: either we can invalidate the previous operation and succeed, or we can complete the previous operation
        FOUR_NODES.get(1).acceptsOnInstance(CASTestBase::assertNotVisibleInRing).accept(FOUR_NODES.get(4));

        // Allow {1} to append entries into its log again
        ClusterUtils.clearEntryFilters(FOUR_NODES.get(1));
        Object[][] result = executeWithRetry(FOUR_NODES.coordinator(1), "INSERT INTO " + KEYSPACE + "." + tableName + " (pk, ck, v2) VALUES (?, 1, 2) IF NOT EXISTS", ONE, pk);
        Object[] expectRow;
        if (result[0].length == 1)
        {
            assertRows(result, row(true));
            expectRow = row(pk, 1, null, 2);
        }
        else
        {
            assertRows(result, row(false, pk, 1, 1, null));
            expectRow = row(pk, 1, 1, null);
        }
        FOUR_NODES.get(1).acceptsOnInstance(CASTestBase::assertVisibleInRing).accept(FOUR_NODES.get(4));

        // finish topology change
        finishJoin(FOUR_NODES, 4);

        // {3} reads from !{2} => {3, 4}
        drop(FOUR_NODES, 3, to(2), to(2), to());
        assertRows(FOUR_NODES.coordinator(3).execute("SELECT * FROM " + KEYSPACE + "." + tableName + " WHERE pk = ?", SERIAL, pk),
                   expectRow);
    }

    /**
     * During a range movement, a CAS may fail leaving side effects that are not witnessed by another operation
     * being performed with stale ring information.
     * This is a particular special case of stale ring information sequencing, which probably would be resolved
     * by fixing each of the more isolated cases (but is unique, so deserving of its own test case).
     * See CASSANDRA-15745
     *
     *  - Range moves from {1, 2, 3} to {2, 3, 4}; witnessed by X (not by !X)
     *  -   X: Promised by {2, 3, 4}
     *  -   X: Accepted by {4}
     *  -  !X: Promised and Accepted by {1, 2}
     *  - Range move visible by !X
     *  - Any: Promised and Propose to {3, 4}
     */
    @Test
    public void testIncompleteWriteFollowedBySuccessfulWriteWithStaleRingDuringRangeMovementFollowedByWrite() throws Throwable
    {
        String tableName = tableName("tbl");
        FOUR_NODES.schemaChange("CREATE TABLE " + KEYSPACE + "." + tableName + " (pk int, ck int, v1 int, v2 int, PRIMARY KEY (pk, ck))");

        // make it so {4} is bootstrapping, and this has propagated to only a quorum of other nodes
        removeFromRing(FOUR_NODES.get(4));
        // This is the epoch of the START_JOIN transform. We'll make {1} ignore any entry from here on
        Epoch targetEpoch = ClusterUtils.getCurrentEpoch(FOUR_NODES.get(2)).nextEpoch().nextEpoch(); // +prepare +start
        ClusterUtils.dropAllEntriesBeginningAt(FOUR_NODES.get(1), targetEpoch);
        // Now bring {4} to the mid join point
        joinPartially(FOUR_NODES, 4);

        for (int i = 2; i <= 4; ++i)
            FOUR_NODES.get(i).acceptsOnInstance(CASTestBase::assertVisibleInRing).accept(FOUR_NODES.get(4));

        int pk = pk(FOUR_NODES, 1, 2);

        // {4} promises and accepts on !{1} => {2, 3, 4}; commits on !{1, 2, 3} => {4}
        drop(FOUR_NODES, 4, to(1), to(1, 2, 3), to());
        try
        {
            FOUR_NODES.coordinator(4).execute("INSERT INTO " + KEYSPACE + "." + tableName + " (pk, ck, v1) VALUES (?, 1, 1) IF NOT EXISTS", QUORUM, pk);
            Assert.assertTrue(false);
        }
        catch (Throwable t)
        {
            if (!t.getClass().getName().equals(CasWriteTimeoutException.class.getName()))
                throw t;
        }

        // {1} promises and accepts on !{3} => {1, 2}; commits on !{2, 3} => {1}
        drop(FOUR_NODES, 1, to(3), to(3), to(2, 3));
        // two options: either we can invalidate the previous operation and succeed, or we can complete the previous operation
        FOUR_NODES.get(1).acceptsOnInstance(CASTestBase::assertNotVisibleInRing).accept(FOUR_NODES.get(4));

        // Allow {1} to append entries into its log again
        ClusterUtils.clearEntryFilters(FOUR_NODES.get(1));
        Object[][] result = executeWithRetry(FOUR_NODES.coordinator(1), "INSERT INTO " + KEYSPACE + "." + tableName + " (pk, ck, v2) VALUES (?, 1, 2) IF NOT EXISTS", ONE, pk);
        Object[] expectRow;
        if (result[0].length == 1)
        {
            assertRows(result, row(true));
            expectRow = row(false, pk, 1, null, 2);
        }
        else
        {
            assertRows(result, row(false, pk, 1, 1, null));
            expectRow = row(false, pk, 1, 1, null);
        }
        FOUR_NODES.get(1).acceptsOnInstance(CASTestBase::assertVisibleInRing).accept(FOUR_NODES.get(4));

        // finish topology change
        finishJoin(FOUR_NODES, 4);

        // {3} reads from !{2} => {3, 4}
        FOUR_NODES.filters().verbs(PAXOS2_PREPARE_REQ.id, PAXOS_PREPARE_REQ.id, READ_REQ.id).from(3).to(2).drop();
        FOUR_NODES.filters().verbs(PAXOS2_PROPOSE_REQ.id, PAXOS_PROPOSE_REQ.id).from(3).to(2).drop();
        assertRows(FOUR_NODES.coordinator(3).execute("INSERT INTO " + KEYSPACE + "." + tableName + " (pk, ck, v2) VALUES (?, 1, 2) IF NOT EXISTS", ONE, pk),
                   expectRow);

    }

    /**
     *  - Promised by {3}
     *  - W accepted by {1, 2} at a newer ballot, not committed
     *  - {1} truncates, {2} has yet to truncate
     *  - {3} repairs the key without reaching {2}
     *  - Read from {2, 3} doesn't complete W
     */
    @Test
    public void testPaxosRepairOfProposalAcceptedBeforeTruncate() throws Throwable
    {
        String tableName = tableName("tbl");
        THREE_NODES.schemaChange("CREATE TABLE " + KEYSPACE + "." + tableName + " (pk int, ck int, v int, PRIMARY KEY (pk, ck))");

        try (AutoCloseable drop = drop(THREE_NODES, 3, to(1, 2), to(), to()))
        {
            THREE_NODES.coordinator(3).execute("INSERT INTO " + KEYSPACE + "." + tableName + " (pk, ck, v) VALUES (1, 1, 1) IF NOT EXISTS", QUORUM);
            fail();
        }
        catch (Throwable t)
        {
            if (!t.getClass().getName().equals(CasWriteTimeoutException.class.getName()))
                throw t;
        }

        IMessageFilters.Filter dropAccept = THREE_NODES.filters().verbs(PAXOS2_PROPOSE_RSP.id).to(1).drop();
        try (AutoCloseable drop = drop(THREE_NODES, 1, to(3), to(3), to()))
        {
            THREE_NODES.coordinator(1).execute("INSERT INTO " + KEYSPACE + "." + tableName + " (pk, ck, v) VALUES (1, 1, 2) IF NOT EXISTS", QUORUM);
            fail();
        }
        catch (Throwable t)
        {
            if (!t.getClass().getName().equals(CasWriteTimeoutException.class.getName()))
                throw t;
        }
        finally
        {
            dropAccept.off();
        }
        UUID tableId = THREE_NODES.get(3).callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore(tableName).metadata.id.asUUID());
        String selectBallot = "SELECT proposal_ballot FROM system.paxos WHERE row_key = ? AND cf_id = ?";
        Object ballot = THREE_NODES.get(2).executeInternal(selectBallot, Int32Type.instance.decompose(1), tableId)[0][0];
        Assert.assertNotNull(ballot);
        Assert.assertEquals(ballot, THREE_NODES.get(1).executeInternal(selectBallot, Int32Type.instance.decompose(1), tableId)[0][0]);
        THREE_NODES.get(1).runOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore(tableName).truncateBlocking());

        IMessageFilters.Filter dropTo2 = THREE_NODES.filters().verbs(PAXOS2_REPAIR_REQ.id, PAXOS2_PREPARE_REQ.id, PAXOS2_PROPOSE_REQ.id).from(3).to(2).drop();
        try
        {
            THREE_NODES.get(3).runOnInstance(() -> {
                TableMetadata table = Keyspace.open(KEYSPACE).getColumnFamilyStore(tableName).metadata();
                try (CloseableIterator<UncommittedPaxosKey> keys = PaxosState.uncommittedTracker().uncommittedKeyIterator(table.id, null))
                {
                    UncommittedPaxosKey key = Iterators.getOnlyElement(keys);
                    assertTrue(PaxosRepair.create(key.getConsistencyLevel(), key.getKey(), key.ballot(), table).start().await().wasSuccessful());
                }
                catch (InterruptedException e)
                {
                    throw new AssertionError(e);
                }
            });
        }
        finally
        {
            dropTo2.off();
        }

        // {3} holds the repair's no-op at a ballot other than W's
        Object repairBallot = THREE_NODES.get(3).executeInternal(selectBallot, Int32Type.instance.decompose(1), tableId)[0][0];
        Assert.assertNotNull(repairBallot);
        Assert.assertNotEquals(ballot, repairBallot);

        try (AutoCloseable drop = drop(THREE_NODES, 2, to(1), to(1), to(1)))
        {
            assertRows(THREE_NODES.coordinator(2).execute("SELECT * FROM " + KEYSPACE + "." + tableName + " WHERE pk = 1", SERIAL));
        }
    }

    // TODO: RF changes
    // TODO: Aborted range movements
    // TODO: Leaving ring

    static void consistencyAfterWriteTimeoutTest(BiConsumer<String, ICoordinator> postTimeoutOperation1, BiConsumer<String, ICoordinator> postTimeoutOperation2, boolean loseCommitOfOperation1, Cluster cluster)
    {
        String tableName = tableName("t");
        String table = KEYSPACE + "." + tableName;
        cluster.schemaChange("CREATE TABLE " + table + " (k int PRIMARY KEY, v int)");

        // We do a CAS insertion, but have with the PROPOSE message dropped on node 1 and 2. The CAS will not get
        // through and should timeout. Importantly, node 3 does receive and answer the PROPOSE.
        IMessageFilters.Filter dropProposeFilter = cluster.filters()
                                                          .verbs(PAXOS_PROPOSE_REQ.id, PAXOS2_PROPOSE_REQ.id)
                                                          .to(1, 2)
                                                          .drop();

        // Prepare A to {1, 2, 3}
        // Propose A to {3}
        // Timeout
        try
        {
            // NOTE: the consistency below is the "commit" one, so it doesn't matter at all here.
            cluster.coordinator(1)
                   .execute("INSERT INTO " + table + "(k, v) VALUES (0, 0) IF NOT EXISTS", ONE);
            Assert.fail("The insertion should have timed-out");
        }
        catch (Throwable t)
        {
            if (!t.getClass().getName().equals(CasWriteTimeoutException.class.getName()))
                throw t;
        }
        finally
        {
            dropProposeFilter.off();
        }

        // Prepare and Propose to {1, 2}
        // Commit(?) to either {1, 2, 3} or {3}
        // Isolates node 3 and executes the SERIAL operation. As neither node 1 or 2 got the initial insert proposal,
        // there is nothing to "replay" and the operation should assert the table is still empty.
        IMessageFilters.Filter ignoreNode3Filter = cluster.filters().verbs(paxosAndReadVerbs()).to(3).drop();
        IMessageFilters.Filter dropCommitFilter = null;
        if (loseCommitOfOperation1)
        {
            dropCommitFilter = cluster.filters().verbs(PAXOS_COMMIT_REQ.id).to(1, 2).drop();
        }
        try
        {
            postTimeoutOperation1.accept(table, cluster.coordinator(1));
        }
        finally
        {
            ignoreNode3Filter.off();
            if (dropCommitFilter != null)
                dropCommitFilter.off();
        }

        // Node 3 is now back and we isolate node 2 to ensure the next read hits node 1 and 3.
        // What we want to ensure is that despite node 3 having the initial insert in its paxos state in a position of
        // being replayed, that insert is _not_ replayed (it would contradict serializability since the previous
        // operation asserted nothing was inserted). It is this execution that failed before CASSANDRA-12126.
        IMessageFilters.Filter ignoreNode2Filter = cluster.filters().verbs(paxosAndReadVerbs()).to(2).drop();
        try
        {
            postTimeoutOperation2.accept(table, cluster.coordinator(1));
        }
        finally
        {
            ignoreNode2Filter.off();
        }
    }

    protected Cluster getCluster()
    {
        return THREE_NODES;
    }

    /**
     * Regression test for a bug (CASSANDRA-17999) where a WriteTimeoutException is encountered when using Paxos v2 in
     * an LWT performance test that only has a single datacenter because Paxos was still waiting for a response from
     * another datacenter during the Commit/Acknowledge phase even though we were running with LOCAL_SERIAL.
     *
     *
     * <p>This specifically test for the inconsistency described/fixed by CASSANDRA-17999.
     */
    @Test
    public void testWriteTimeoutExceptionUsingPaxosInLwtPerformaceTest() throws IOException
    {

        THREE_NODES.schemaChange(String.format("CREATE KEYSPACE IF NOT EXISTS %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': '3'}", KEYSPACE));

        String tableName = tableName("t");
        String table = KEYSPACE + "." + tableName;
        THREE_NODES.schemaChange("CREATE TABLE " + table + " (k int PRIMARY KEY, v int)");

        THREE_NODES.coordinator(1).execute("INSERT INTO " + table + " (k, v) VALUES (5, 5) IF NOT EXISTS", LOCAL_QUORUM);
        THREE_NODES.coordinator(1).execute("UPDATE " + table + " SET v = 123 WHERE k = 5 IF EXISTS", LOCAL_QUORUM);

    }

    private void joinFully(Cluster cluster, int node)
    {
        IInstanceConfig config = cluster.get(node).config();
        InetAddressAndPort address = InetAddressAndPort.getByAddress(config.broadcastAddress());
        String dc = config.localDatacenter();
        String rack = config.localRack();
        IPartitioner partitioner = FBUtilities.newPartitioner(config.getString("partitioner"));
        Token token = partitioner.getTokenFactory().fromString(config.getString("initial_token"));
        cluster.get(node).runOnInstance(() -> {
            ClusterMetadataTestHelper.register(address, dc, rack);
            ClusterMetadataTestHelper.join(address, token);
        });
    }

    @Test
    public void testMatchingElectorates()
    {
        // Verify that when the local and remote electorates have not diverged, we don't include redundant
        // information in the Permitted responses
        String tableName = tableName("tbl");
        FOUR_NODES.schemaChange("CREATE TABLE " + KEYSPACE + "." + tableName + " (pk int, ck int, v1 int, v2 int, PRIMARY KEY (pk, ck))");
        int pk = pk(FOUR_NODES, 1, 2);
        IMessageFilters.Matcher matcher = electorateMismatchChecker(FOUR_NODES);
        FOUR_NODES.filters().verbs(Verb.PAXOS2_PREPARE_RSP.id).from(2, 3, 4).to(1).messagesMatching(matcher).drop();
        assertRows(executeWithRetry(FOUR_NODES.coordinator(1), "INSERT INTO " + KEYSPACE + "." + tableName + " (pk, ck, v1) VALUES (?, 1, 1) IF NOT EXISTS", ONE, pk),
                   row(true));
    }

    /**
     * Serial reads and conditions ask a replica for more rows if the ones that it returned are deleted on another replica.
     */
    @Test
    public void testShortReadProtection()
    {
        String tableName = tableName("tbl");
        THREE_NODES.schemaChange("CREATE TABLE " + KEYSPACE + "." + tableName + " (pk int, ck int, s int static, PRIMARY KEY (pk, ck))");
        THREE_NODES.coordinator(1).execute("INSERT INTO " + KEYSPACE + "." + tableName + " (pk, ck, s) VALUES (1, 1, 1)", ALL);
        THREE_NODES.coordinator(1).execute("INSERT INTO " + KEYSPACE + "." + tableName + " (pk, ck) VALUES (1, 2)", ALL);
        THREE_NODES.get(1).executeInternal("DELETE FROM " + KEYSPACE + "." + tableName + " WHERE pk = 1 AND ck = 1");

        THREE_NODES.filters().verbs(PAXOS2_PREPARE_REQ.id).to(3).drop();
        assertRows(THREE_NODES.coordinator(1).execute("SELECT ck FROM " + KEYSPACE + "." + tableName + " WHERE pk = 1 LIMIT 1", SERIAL), row(2));
        assertRows(THREE_NODES.coordinator(1).execute("UPDATE " + KEYSPACE + "." + tableName + " SET s = 2 WHERE pk = 1 IF s = 1", QUORUM), row(true));
    }

    /**
     * A serial read that times out while it asks a replica for more rows is counted as a timeout.
     */
    @Test
    public void testShortReadProtectionTimeout()
    {
        String table = KEYSPACE + "." + tableName("tbl");
        THREE_NODES.schemaChange("CREATE TABLE " + table + " (pk int, ck int, PRIMARY KEY (pk, ck))");
        for (int ck = 1; ck <= 2; ck++)
            THREE_NODES.coordinator(1).execute("INSERT INTO " + table + " (pk, ck) VALUES (1, ?)", ALL, ck);
        THREE_NODES.get(1).executeInternal("DELETE FROM " + table + " WHERE pk = 1 AND ck = 1");

        THREE_NODES.filters().outbound().verbs(PAXOS2_PREPARE_REQ.id).from(1).to(3).drop();
        THREE_NODES.filters().outbound().verbs(READ_REQ.id).from(1).to(2)
                   .messagesMatching((from, to, message) -> isFollowUpRead(THREE_NODES.get(1), message)).drop();
        long timeouts = serialReadTimeouts();
        try
        {
            THREE_NODES.coordinator(1).execute("SELECT ck FROM " + table + " WHERE pk = 1 LIMIT 1", SERIAL);
            fail("The read should have timed out");
        }
        catch (Throwable t)
        {
            if (!t.getClass().getName().equals(ReadTimeoutException.class.getName()))
                throw t;
        }
        assertEquals(timeouts + 1, serialReadTimeouts());
    }

    private static long serialReadTimeouts()
    {
        return THREE_NODES.get(1).callOnInstance(() -> ClientRequestsMetricsProvider.instance.metrics(KEYSPACE).casReadMetrics.timeouts.getCount());
    }

    /**
     * A serial read that asks a replica for more rows returns rows from before or from after an update of the partition,
     * but not from both sides.
     */
    @Test
    public void testShortReadProtectionWithConcurrentUpdate()
    {
        String tableName = tableName("tbl");
        String table = KEYSPACE + "." + tableName;
        THREE_NODES.schemaChange("CREATE TABLE " + table + " (pk int, ck int, v int, PRIMARY KEY (pk, ck))");
        for (int ck = 1; ck <= 3; ck++)
            THREE_NODES.coordinator(1).execute("INSERT INTO " + table + " (pk, ck, v) VALUES (1, ?, 0)", ALL, ck);
        THREE_NODES.get(1).executeInternal("DELETE FROM " + table + " WHERE pk = 1 AND ck = 1");

        // node 2 only returns the rows 1 and 2 at first, and is asked for row 3 after an update of the rows 2 and 3
        THREE_NODES.filters().outbound().verbs(PAXOS2_PREPARE_REQ.id).from(1).to(3).drop();
        AtomicInteger updates = new AtomicInteger();
        THREE_NODES.filters().outbound().verbs(READ_REQ.id).from(1).to(2).messagesMatching((from, to, message) -> {
            int v = updates.get();
            if (v < 2 && isFollowUpRead(THREE_NODES.get(1), message))
            {
                updates.incrementAndGet();
                assertRows(THREE_NODES.coordinator(3).execute("BEGIN BATCH " +
                                                              "UPDATE " + table + " SET v = ? WHERE pk = 1 AND ck = 2 IF v = ?; " +
                                                              "UPDATE " + table + " SET v = ? WHERE pk = 1 AND ck = 3 IF v = ?; " +
                                                              "APPLY BATCH", ALL, v + 1, v, v + 1, v),
                           row(true));
            }
            return false;
        }).drop();

        assertRows(THREE_NODES.coordinator(1).execute("SELECT ck, v FROM " + table + " WHERE pk = 1 LIMIT 2", SERIAL), row(2, 2), row(3, 2));
        assertRows(THREE_NODES.coordinator(1).execute("SELECT ck, v FROM " + table + " WHERE pk = 1 ORDER BY ck DESC LIMIT 2", SERIAL), row(3, 2), row(2, 2));
    }

    /**
     * The same for a serial read that asks a replica for a row that the replica filtered out.
     */
    @Test
    public void testReplicaFilteringProtectionWithConcurrentUpdate()
    {
        String table = KEYSPACE + "." + tableName("tbl");
        THREE_NODES.schemaChange("CREATE TABLE " + table + " (pk int, ck int, v int, PRIMARY KEY (pk, ck))");
        THREE_NODES.coordinator(1).execute("INSERT INTO " + table + " (pk, ck, v) VALUES (1, 2, 1)", ALL);
        for (int node : new int[]{ 1, 3 })
            THREE_NODES.get(node).executeInternal("INSERT INTO " + table + " (pk, ck, v) VALUES (1, 1, 1)");

        // node 2 doesn't return row 1, and is asked for it after an update of both rows
        THREE_NODES.filters().outbound().verbs(PAXOS2_PREPARE_REQ.id).from(1).to(3).drop();
        AtomicInteger updates = new AtomicInteger();
        THREE_NODES.filters().outbound().verbs(READ_REQ.id).from(1).to(2).messagesMatching((from, to, message) -> {
            if (isFollowUpRead(THREE_NODES.get(1), message) && updates.getAndIncrement() == 0)
                assertRows(THREE_NODES.coordinator(3).execute("BEGIN BATCH " +
                                                              "UPDATE " + table + " SET v = 2 WHERE pk = 1 AND ck = 1 IF v = 1; " +
                                                              "UPDATE " + table + " SET v = 2 WHERE pk = 1 AND ck = 2 IF v = 1; " +
                                                              "APPLY BATCH", ALL),
                           row(true));
            return false;
        }).drop();

        assertRows(THREE_NODES.coordinator(1).execute("SELECT ck, v FROM " + table + " WHERE pk = 1 AND v = 1 ALLOW FILTERING", SERIAL));
        assertTrue(updates.get() > 0);
    }

    /**
     * The same for a read with a limit. Replica filtering protection reads as many rows as the limit at a time, and one of the
     * first ones doesn't match.
     */
    @Test
    public void testReplicaFilteringProtectionWithLimit()
    {
        String table = KEYSPACE + "." + tableName("tbl");
        THREE_NODES.schemaChange("CREATE TABLE " + table + " (pk int, ck int, v int, w int, PRIMARY KEY (pk, ck))");
        for (int ck = 1; ck <= 4; ck++)
            THREE_NODES.coordinator(1).execute("INSERT INTO " + table + " (pk, ck, v, w) VALUES (1, ?, 1, 0)", ALL, ck);
        for (int ck : new int[]{ 1, 4 })
            THREE_NODES.get(2).executeInternal("UPDATE " + table + " SET v = 2 WHERE pk = 1 AND ck = ?", ck);

        // node 2 is asked for row 1 after an update of the rows 2 and 3
        THREE_NODES.filters().outbound().verbs(PAXOS2_PREPARE_REQ.id).from(1).to(3).drop();
        AtomicInteger updates = new AtomicInteger();
        THREE_NODES.filters().outbound().verbs(READ_REQ.id).from(1).to(2).messagesMatching((from, to, message) -> {
            if (isFollowUpRead(THREE_NODES.get(1), message) && updates.getAndIncrement() == 0)
                assertRows(THREE_NODES.coordinator(3).execute("BEGIN BATCH " +
                                                              "UPDATE " + table + " SET w = 1 WHERE pk = 1 AND ck = 2 IF w = 0; " +
                                                              "UPDATE " + table + " SET w = 1 WHERE pk = 1 AND ck = 3 IF w = 0; " +
                                                              "APPLY BATCH", ALL),
                           row(true));
            return false;
        }).drop();

        String query = "SELECT ck, w FROM " + table + " WHERE pk = 1 AND v = 1";
        assertRows(THREE_NODES.coordinator(1).execute(query + " LIMIT 2 ALLOW FILTERING", SERIAL), row(2, 1), row(3, 1));
        assertRows(THREE_NODES.coordinator(1).execute(query + " ORDER BY ck DESC LIMIT 2 ALLOW FILTERING", SERIAL), row(3, 1), row(2, 1));
        assertRows(THREE_NODES.coordinator(1).executeWithPaging(query + " ALLOW FILTERING", SERIAL, 2), row(2, 1), row(3, 1));
    }

    /**
     * Only one node accepts an empty proposal, because a newer ballot gets in between. A read, or an update whose condition
     * is not met, starts again.
     */
    @Test
    public void testPartlyAcceptedEmptyProposal()
    {
        String tableName = tableName("tbl");
        String table = KEYSPACE + "." + tableName;
        THREE_NODES.schemaChange("CREATE TABLE " + table + " (pk int, ck int, s int static, PRIMARY KEY (pk, ck))");
        // an empty update is only proposed if a replica is asked again
        THREE_NODES.coordinator(1).execute("INSERT INTO " + table + " (pk, ck, s) VALUES (1, 1, 1)", ALL);
        THREE_NODES.coordinator(1).execute("INSERT INTO " + table + " (pk, ck) VALUES (1, 2)", ALL);
        THREE_NODES.get(1).executeInternal("DELETE FROM " + table + " WHERE pk = 1 AND ck = 1");

        AtomicInteger ballots = new AtomicInteger();
        THREE_NODES.filters().outbound().verbs(PAXOS2_PREPARE_REQ.id).from(1).to(3).drop();
        supersedeNextProposal(tableName, ballots);
        assertRows(THREE_NODES.coordinator(1).execute("SELECT ck FROM " + table + " WHERE pk = 1 LIMIT 1", SERIAL), row(2));
        assertEquals(1, ballots.get());

        ballots.set(0);
        assertRows(THREE_NODES.coordinator(1).execute("UPDATE " + table + " SET s = 3 WHERE pk = 1 IF s = 2", QUORUM), row(false, 1));
        assertEquals(1, ballots.get());
    }

    private static void supersedeNextProposal(String tableName, AtomicInteger ballots)
    {
        THREE_NODES.filters().outbound().verbs(PAXOS2_PROPOSE_REQ.id).from(1).messagesMatching((from, to, message) -> {
            if (ballots.compareAndSet(0, 1))
                for (int node = 2; node <= 3; node++)
                    promiseNewerBallot(THREE_NODES.get(node), tableName, 1);
            return false;
        }).drop();
    }
}
