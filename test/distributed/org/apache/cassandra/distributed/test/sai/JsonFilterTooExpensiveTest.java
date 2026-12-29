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

package org.apache.cassandra.distributed.test.sai;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IIsolatedExecutor;
import org.apache.cassandra.distributed.api.IMessage;
import org.apache.cassandra.distributed.impl.Instance;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexNotAvailableException;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.index.sai.json.JsonIndex;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.reads.trie.TrieReadCommand;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.config.CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.utils.AssertionUtils.isInstanceof;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Vector queries whose JSON filter exceeds the search step limit fail without asking another replica.
 */
@RunWith(Parameterized.class)
public class JsonFilterTooExpensiveTest extends JsonIndexTestBase
{
    private static final int NODES = 3;
    private static final int ROWS = 1000;
    private static final int LIMIT = 10;
    private static final long LOW_STEP_LIMIT = 1000;

    private static final String TABLE = KEYSPACE + ".t";
    private static final String INDEX = "t_doc_idx";
    private static final String VECTOR_INDEX = "t_embedding_idx";

    private static Cluster cluster;
    private static String[] queries;

    @Parameterized.Parameter
    public boolean trieReadPath;

    @Parameterized.Parameters(name = "trieReadPath={0}")
    public static Object[] parameters()
    {
        return new Object[] { false, true };
    }

    @BeforeClass
    public static void startCluster() throws Exception
    {
        cluster = init(Cluster.build(NODES)
                              .withDataDirCount(1)
                              .withConfig(config -> config.with(GOSSIP, NETWORK)
                                                          .set("dynamic_snitch", false)
                                                          .set("memtable", Map.of("configurations", Map.of("default", Map.of("class_name", "TrieMemtable"))))
                                                          .set("storage_compatibility_mode", StorageCompatibilityMode.NONE.name())
                                                          .set("read_thresholds_enabled", false))
                              .withInstanceInitializer(Queryability::install)
                              .start(), NODES);
        // that of the coordinator's own part is a cause
        cluster.setUncaughtExceptionsFilter(e -> (e.getCause() == null ? e : e.getCause()).getClass().getSimpleName().equals("IndexNotAvailableException"));

        cluster.schemaChange("CREATE TABLE " + TABLE + " (id text PRIMARY KEY, doc text, embedding vector<float, 2>)");
        cluster.schemaChange("CREATE CUSTOM INDEX " + INDEX + " ON " + TABLE + "(doc) USING '" + JsonIndex.class.getName() + '\'');
        cluster.schemaChange("CREATE CUSTOM INDEX " + VECTOR_INDEX + " ON " + TABLE + "(embedding) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'cosine'}");
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE, INDEX);
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE, VECTOR_INDEX);

        for (int i = 0; i < ROWS; i++)
        {
            double angle = Math.toRadians(0.1 * i);
            String vector = "[" + Math.cos(angle) + ", " + Math.sin(angle) + ']';
            cluster.coordinator(1).execute("INSERT INTO " + TABLE + " (id, doc, embedding) VALUES (?, ?, " + vector + ')',
                                           ConsistencyLevel.ALL, "c" + i, "{\"kind\": " + i + '}');
        }
        cluster.forEach(node -> node.flush(KEYSPACE));

        String values = IntStream.range(0, ROWS / 2).mapToObj(i -> Integer.toString(2 * i)).collect(Collectors.joining(", "));
        String filter = "{\"kind\": {\"$in\": [" + values + "]}}";
        queries = new String[]
        {
            "SELECT id FROM " + TABLE + " WHERE expr(" + INDEX + ", '{\"filter\": " + filter + "}') ORDER BY embedding ANN OF [1, 0] LIMIT " + LIMIT,
            "SELECT id FROM " + TABLE + " WHERE expr(" + INDEX + ", '{\"filter\": " + filter + ", \"sort\": {\"$vector\": [1, 0]}}') LIMIT " + LIMIT
        };
    }

    @AfterClass
    public static void closeCluster()
    {
        if (cluster != null)
            cluster.close();
    }

    @Before
    public void setReadPath()
    {
        boolean enabled = trieReadPath;
        cluster.forEach(node -> node.runOnInstance(() -> DatabaseDescriptor.setTrieReadPathEnabled(enabled)));
        resetQueryability();
        cluster.filters().reset();
    }

    @After
    public void resetState()
    {
        cluster.filters().reset();
        resetQueryability();
    }

    private static void resetQueryability()
    {
        for (int node = 1; node <= NODES; node++)
        {
            cluster.get(node).runOnInstance(() -> {
                Queryability.fail = false;
                Queryability.reads.set(0);
            });
        }
    }

    private static int reads(int node)
    {
        return cluster.get(node).callOnInstance(() -> Queryability.reads.getAndSet(0));
    }

    private static void countMessages(Verb verb, List<Integer> targets)
    {
        cluster.filters().outbound().verbs(verb.id).messagesMatching((from, to, message) -> {
            if (isOfTest(from, message))
                targets.add(to);
            return false;
        }).drop();
    }

    private static boolean isOfTest(int from, IMessage message)
    {
        return cluster.get(from).callsOnInstance((IIsolatedExecutor.SerializableCallable<Boolean>) () -> {
            Message<?> read = Instance.deserializeMessage(message);
            ReadCommand command = read.payload instanceof TrieReadCommand ? ((TrieReadCommand) read.payload).command : (ReadCommand) read.payload;
            return command.metadata().keyspace.equals(KEYSPACE);
        }).call();
    }

    @Test
    public void testExpensiveFilter()
    {
        for (String cql : queries)
            assertThat(cluster.coordinator(1).execute(cql, ConsistencyLevel.ONE)).hasNumberOfRows(LIMIT);

        List<Integer> rangeMessages = new CopyOnWriteArrayList<>();
        List<Integer> trieRangeMessages = new CopyOnWriteArrayList<>();
        countMessages(Verb.RANGE_REQ, rangeMessages);
        countMessages(Verb.TRIE_RANGE_REQ, trieRangeMessages);

        try (WithProperties limited = new WithProperties().set(JSON_INDEX_SEARCH_STEP_LIMIT, LOW_STEP_LIMIT))
        {
            for (int coordinator = 1; coordinator <= NODES; coordinator++)
            {
                int node = coordinator;
                for (String cql : queries)
                {
                    resetQueryability();
                    rangeMessages.clear();
                    trieRangeMessages.clear();

                    assertThatThrownBy(() -> cluster.coordinator(node).execute(cql, ConsistencyLevel.ONE))
                        .as("coordinator=%d trieReadPath=%s query=%s", node, trieReadPath, cql)
                        .is(isInstanceof(InvalidRequestException.class))
                        .hasMessageContaining("The search on index " + INDEX + " is too expensive.");

                    assertThat(reads(node)).as("coordinator %d", node).isEqualTo(1);
                    for (int other = 1; other <= NODES; other++)
                    {
                        if (other != node)
                            assertThat(reads(other)).as("other replica %d", other).isZero();
                    }
                    assertThat(rangeMessages).isEmpty();
                    assertThat(trieRangeMessages).isEmpty();
                }
            }
        }
    }

    /**
     * When the coordinator's own index is unavailable, it asks one remote replica and does not ask the third one after
     * that replica refuses the search as too expensive.
     */
    @Test
    public void testExpensiveFilterOnRemoteReplica()
    {
        List<Integer> rangeMessages = new CopyOnWriteArrayList<>();
        List<Integer> trieRangeMessages = new CopyOnWriteArrayList<>();
        countMessages(Verb.RANGE_REQ, rangeMessages);
        countMessages(Verb.TRIE_RANGE_REQ, trieRangeMessages);

        try (WithProperties limited = new WithProperties().set(JSON_INDEX_SEARCH_STEP_LIMIT, LOW_STEP_LIMIT))
        {
            for (int coordinator = 1; coordinator <= NODES; coordinator++)
            {
                int node = coordinator;
                for (String cql : queries)
                {
                    resetQueryability();
                    cluster.get(node).runOnInstance(() -> Queryability.fail = true);
                    rangeMessages.clear();
                    trieRangeMessages.clear();

                    assertThatThrownBy(() -> cluster.coordinator(node).execute(cql, ConsistencyLevel.ONE))
                        .as("coordinator=%d trieReadPath=%s query=%s", node, trieReadPath, cql)
                        .is(isInstanceof(InvalidRequestException.class))
                        .hasMessageContaining("The search on index " + INDEX + " is too expensive.");

                    assertThat(reads(node)).as("coordinator %d", node).isEqualTo(1);
                    int remoteAsked = 0;
                    for (int other = 1; other <= NODES; other++)
                    {
                        if (other != node && reads(other) > 0)
                            remoteAsked++;
                    }
                    assertThat(remoteAsked).as("remote replicas asked by coordinator %d", node).isEqualTo(1);
                    if (trieReadPath)
                    {
                        assertThat(trieRangeMessages).hasSize(1).doesNotContain(node);
                        assertThat(rangeMessages).isEmpty();
                    }
                    else
                    {
                        assertThat(rangeMessages).hasSize(1).doesNotContain(node);
                        assertThat(trieRangeMessages).isEmpty();
                    }
                }
            }
        }
    }

    public static class Queryability
    {
        static volatile boolean fail;
        static final AtomicInteger reads = new AtomicInteger();

        static void install(ClassLoader classLoader, int node)
        {
            new ByteBuddy().rebase(SecondaryIndexManager.class)
                           .method(named("checkQueryability"))
                           .intercept(MethodDelegation.to(Queryability.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
        }

        @SuppressWarnings("unused")
        public static void checkQueryability(Index.QueryPlan queryPlan, @SuperCall Runnable zuper)
        {
            reads.incrementAndGet();
            if (fail)
                throw new IndexNotAvailableException(queryPlan.getFirst());
            zuper.run();
        }
    }
}
