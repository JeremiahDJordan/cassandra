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
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.stream.IntStream;

import org.junit.Test;

import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.CasWriteTimeoutException;
import org.apache.cassandra.tcm.transformations.PrepareJoin;

import static java.util.concurrent.TimeUnit.MINUTES;
import static org.apache.cassandra.config.CassandraRelevantProperties.PAXOS_USE_SELF_EXECUTION;
import static org.apache.cassandra.config.CassandraRelevantProperties.TCM_SKIP_CMS_RECONFIGURATION_AFTER_TOPOLOGY_CHANGE;
import static org.apache.cassandra.config.CassandraRelevantProperties.TCM_USE_ATOMIC_LONG_PROCESSOR;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.SERIAL;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.shared.ClusterUtils.awaitRingStatus;
import static org.apache.cassandra.distributed.shared.ClusterUtils.pauseBeforeCommit;
import static org.apache.cassandra.distributed.shared.ClusterUtils.replaceHostAndStart;
import static org.apache.cassandra.distributed.shared.ClusterUtils.stopUnchecked;
import static org.apache.cassandra.distributed.shared.ClusterUtils.unpauseCommits;
import static org.apache.cassandra.distributed.shared.ClusterUtils.waitForCMSToQuiesce;
import static org.apache.cassandra.net.Verb.PAXOS2_PREPARE_REQ;
import static org.apache.cassandra.net.Verb.PAXOS2_PROPOSE_REQ;
import static org.apache.cassandra.net.Verb.PAXOS_COMMIT_REQ;

@RequiresClusterMetadataService
public class CASBootstrapTest extends CASTestBase
{
    /**
     * Range moves from {1, 3, 4} to {3, 4, 5} by the bootstrap of {5}, which streams it from {1}. The reads after it are from
     * {4, 5}, and must see:
     *  - W1, before the bootstrap Accepted by {1, 3} and Committed by {3}
     *  - W2, after the streaming to the pending {5} Accepted by {1, 3, 5} and Committed by {1, 5}
     *  - W3, then Promised by {1, 3}, which isn't a quorum with a pending replica, only if it was applied
     */
    @Test
    public void testAppliedWritesAreReadAfterBootstrap() throws Throwable
    {
        try (WithProperties properties = properties();
             Cluster cluster = cluster(TokenSupplier.evenlyDistributedTokens(5)))
        {
            int[] pks = pks(cluster, 2, 3, 3);
            insert(cluster, 1, pks[0], to(4), to(1, 4));

            IInvokableInstance joining = cluster.bootstrap(cluster.newInstanceConfig()
                                                                  .set("auto_bootstrap", true)
                                                                  .set(Constants.KEY_DTEST_FULL_STARTUP, true));
            // the joining node commits this step once it has streamed, and is a pending replica until then
            Callable<?> streamed = pauseBeforeCommit(cluster.get(1), step -> step instanceof PrepareJoin.MidJoin);
            CompletableFuture<Void> join = CompletableFuture.runAsync(joining::startup);
            streamed.call();

            insert(cluster, 1, pks[1], to(4), to(3, 4));
            boolean applied = false;
            try
            {
                insert(cluster, 1, pks[2], to(4, 5), to(4, 5));
                applied = true;
            }
            catch (RuntimeException e)
            {
                if (!e.getClass().getName().equals(CasWriteTimeoutException.class.getName()))
                    throw e;
            }

            unpauseCommits(cluster.get(1));
            join.get(2, MINUTES);
            waitForCMSToQuiesce(cluster, cluster.get(1));

            drop(cluster, 4, to(3), to(), to());
            for (int i = 0; i < (applied ? 3 : 2); i++)
                assertApplied(cluster, 4, pks[i]);
        }
    }

    /**
     * {5} replaces {3} in {2, 3, 4}, the only node that has Committed a write, Accepted by {2, 3}. A read from {4, 5} must
     * see the write.
     */
    @Test
    public void testAppliedWriteIsReadAfterReplacement() throws Throwable
    {
        TokenSupplier tokens = TokenSupplier.evenlyDistributedTokens(4);
        try (WithProperties properties = properties();
             Cluster cluster = cluster(node -> tokens.tokens(node == 5 ? 3 : node)))
        {
            int pk = pk(cluster, 1, 2);
            insert(cluster, 2, pk, to(4), to(2, 4));

            stopUnchecked(cluster.get(3));
            for (int i : to(1, 2, 4))
                awaitRingStatus(cluster.get(i), cluster.get(3), "Down");
            replaceHostAndStart(cluster, cluster.get(3));
            waitForCMSToQuiesce(cluster, cluster.get(1));

            drop(cluster, 4, to(2), to(), to());
            assertApplied(cluster, 4, pk);
        }
    }

    private static WithProperties properties()
    {
        // without self execution, the first node can't write the metadata log with Paxos before its messaging has started
        return new WithProperties().set(PAXOS_USE_SELF_EXECUTION, false)
                                   .set(TCM_USE_ATOMIC_LONG_PROCESSOR, true)
                                   .set(TCM_SKIP_CMS_RECONFIGURATION_AFTER_TOPOLOGY_CHANGE, true);
    }

    private Cluster cluster(TokenSupplier tokens) throws IOException
    {
        Cluster cluster = init(builder().withNodes(4)
                                        .withoutVNodes()
                                        .withTokenSupplier(tokens)
                                        .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(5, "dc0", "rack0"))
                                        .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                    .set("paxos_variant", "v2")
                                                                    .set("hinted_handoff_enabled", false)
                                                                    .set("write_request_timeout", "5000ms")
                                                                    .set("cas_contention_timeout", "5000ms"))
                                        .start(), 3);
        cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".tbl (pk int, ck int, PRIMARY KEY (pk, ck))");
        return cluster;
    }

    /**
     * @return the first keys of the range between the tokens of two nodes
     */
    private static int[] pks(Cluster cluster, int lb, int ub, int count)
    {
        Token.TokenFactory factory = Murmur3Partitioner.instance.getTokenFactory();
        Range<Token> range = new Range<>(factory.fromString(cluster.get(lb).config().getString("initial_token")),
                                         factory.fromString(cluster.get(ub).config().getString("initial_token")));
        return IntStream.iterate(0, pk -> pk + 1)
                        .filter(pk -> range.contains(Murmur3Partitioner.instance.getToken(Int32Type.instance.decompose(pk))))
                        .limit(count)
                        .toArray();
    }

    /**
     * Inserts a row from a node whose prepares and proposals, and commits, don't get to the given nodes.
     */
    private static void insert(Cluster cluster, int from, int pk, int[] dropPrepareAndPropose, int[] dropCommit)
    {
        // outbound: an inbound filter would let a message pass that arrives after the filter has been removed
        IMessageFilters.Filter prepareAndPropose = cluster.filters().outbound().verbs(PAXOS2_PREPARE_REQ.id, PAXOS2_PROPOSE_REQ.id)
                                                          .from(from).to(dropPrepareAndPropose).drop();
        IMessageFilters.Filter commit = cluster.filters().outbound().verbs(PAXOS_COMMIT_REQ.id).from(from).to(dropCommit).drop();
        try
        {
            assertRows(cluster.coordinator(from).execute("INSERT INTO " + KEYSPACE + ".tbl (pk, ck) VALUES (?, 1) IF NOT EXISTS", ONE, pk),
                       row(true));
        }
        finally
        {
            prepareAndPropose.off();
            commit.off();
        }
    }

    private static void assertApplied(Cluster cluster, int from, int pk)
    {
        assertRows(cluster.coordinator(from).execute("SELECT pk, ck FROM " + KEYSPACE + ".tbl WHERE pk = ?", SERIAL, pk), row(pk, 1));
    }
}
