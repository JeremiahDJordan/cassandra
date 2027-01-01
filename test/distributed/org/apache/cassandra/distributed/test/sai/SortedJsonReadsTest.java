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

import java.util.Collections;
import java.util.concurrent.Callable;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;
import net.bytebuddy.implementation.bind.annotation.This;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.sai.json.JsonIndex;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.sensors.ActiveSensorsFactory;
import org.apache.cassandra.sensors.Context;
import org.apache.cassandra.sensors.RequestSensors;
import org.apache.cassandra.sensors.RequestTracker;
import org.apache.cassandra.sensors.Type;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.transport.Dispatcher;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What a sorted query asks other nodes for, with the limits, warnings, counts and checks of any other read.
 */
public class SortedJsonReadsTest extends JsonIndexTestBase
{
    private static final String[] EXPRESSIONS = { "{\"sort\": {\"price\": 1}}",
                                                  "{\"query\":{\"match\":{\"title\":\"shoe\"}}}" };
    /** With one replica of each row. */
    private static final String SPREAD = "spread";

    private static Cluster cluster;
    private static int tables;
    private static WithProperties settings;

    private String table;

    /** Installed in each node. */
    public static class Readiness
    {
        static volatile boolean isStarting;

        static void install(ClassLoader loader)
        {
            new ByteBuddy().rebase(ColumnFamilyStore.class)
                           .method(named("isReadyToServeData"))
                           .intercept(MethodDelegation.to(Readiness.class))
                           .make()
                           .load(loader, ClassLoadingStrategy.Default.INJECTION);
        }

        public static boolean isReadyToServeData(@This ColumnFamilyStore table, @SuperCall Callable<Boolean> real) throws Exception
        {
            return !(isStarting && table.getKeyspaceName().equals(SPREAD)) && real.call();
        }
    }

    @BeforeClass
    public static void startCluster() throws Exception
    {
        // the answers about words are asked for each time
        settings = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_STATISTICS_VALIDITY_IN_MS, 0)
                                       .set(CassandraRelevantProperties.SENSORS_FACTORY, ActiveSensorsFactory.class.getName());
        cluster = init(Cluster.build(3)
                              .withConfig(config -> config.with(Feature.GOSSIP, Feature.NETWORK)
                                                          .set("hinted_handoff_enabled", false)
                                                          .set("dynamic_snitch", false)
                                                          // the rows of a page share 1/8 of it
                                                          .set("internode_max_message_size", "512KiB"))
                              .withInstanceInitializer((loader, node) -> Readiness.install(loader))
                              .start());
        cluster.schemaChange("CREATE KEYSPACE " + SPREAD + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
        cluster.setUncaughtExceptionsFilter(t -> String.valueOf(t.getMessage()).contains("Cannot service reads while bootstrapping"));
    }

    @AfterClass
    public static void stopCluster()
    {
        try (WithProperties restore = settings)
        {
            if (cluster != null)
                cluster.close();
        }
    }

    @After
    public void resetNodes()
    {
        cluster.filters().reset();
        cluster.forEach(node -> node.runOnInstance(() -> {
            Readiness.isStarting = false;
            DatabaseDescriptor.setReadThresholdsEnabled(false);
            DatabaseDescriptor.setRangeRpcTimeout(10_000);
        }));
    }

    private void createTable(String keyspace)
    {
        String name = "reads" + tables++;
        table = keyspace + '.' + name;
        cluster.schemaChange("CREATE TABLE " + table + " (id text PRIMARY KEY, doc text, note text) WITH read_repair = 'NONE'");
        cluster.schemaChange("CREATE CUSTOM INDEX " + name + "_idx ON " + table + " (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title', 'index_analyzer': 'standard'}");
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, keyspace, name + "_idx");
    }

    private void insert(int first, int end, int noteLength)
    {
        for (int i = first; i < end; i++)
            cluster.coordinator(1).execute("INSERT INTO " + table + " (id, doc, note) VALUES (?, ?, ?)", ConsistencyLevel.ALL,
                                           "r" + i, "{\"price\": " + i + ", \"title\": \"shoe\"}", "n".repeat(noteLength));
    }

    private String select(String expression)
    {
        return "SELECT * FROM " + table + " WHERE expr(" + table.substring(table.indexOf('.') + 1) + "_idx, '" + expression + "') LIMIT 100";
    }

    private long readsByKey()
    {
        String name = table.substring(table.indexOf('.') + 1);
        return cluster.get(2).callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore(name).metric.readRequests.getCount());
    }

    private static long ofRanges(String metric)
    {
        return cluster.get(1).metrics().getCounter("org.apache.cassandra.metrics.ClientRequest." + metric + ".RangeSlice");
    }

    @Test
    public void testReadSize()
    {
        createTable(KEYSPACE);
        insert(0, 4, 512);
        cluster.forEach(node -> node.runOnInstance(() -> {
            DatabaseDescriptor.setReadThresholdsEnabled(true);
            DatabaseDescriptor.setLocalReadSizeWarnThreshold(new DataStorageSpec.LongBytesBound(1, DataStorageSpec.DataStorageUnit.KIBIBYTES));
            DatabaseDescriptor.setLocalReadSizeFailThreshold(new DataStorageSpec.LongBytesBound(8, DataStorageSpec.DataStorageUnit.KIBIBYTES));
        }));
        for (String expression : EXPRESSIONS)
        {
            assertThat(cluster.coordinator(1).executeWithResult(select(expression), ConsistencyLevel.ALL).warnings())
            .as(expression).hasSize(1).allMatch(warning -> warning.contains("3 nodes loaded over") && warning.contains("(see local_read_size_warn_threshold)"));
        }

        insert(4, 40, 512);
        for (String expression : EXPRESSIONS)
        {
            long before = ofRanges("Aborts");
            assertThatThrownBy(() -> cluster.coordinator(1).execute(select(expression), ConsistencyLevel.ALL)).as(expression).hasMessageContaining("(see local_read_size_fail_threshold)");
            assertThat(ofRanges("Aborts") - before).as(expression).isEqualTo(1);
        }
    }

    @Test
    public void testSensorsOfOtherNodes()
    {
        createTable(KEYSPACE);
        insert(0, 30, 100);
        for (String expression : EXPRESSIONS)
        {
            double ofOne = bytesRead(select(expression), "ONE");
            assertThat(ofOne).as(expression).isPositive();
            assertThat(bytesRead(select(expression), "ALL")).as(expression).isGreaterThan(2.9 * ofOne);
        }
    }

    private static long rowsFetched(int node, String table)
    {
        String name = table.substring(table.indexOf('.') + 1);
        return cluster.get(node).metrics().getCounter("org.apache.cassandra.metrics.StorageAttachedIndex.TotalRowsFetched." + table + '.' + name + "_idx.TableQueryMetrics");
    }

    /**
     * A row that the replicas have in different states is read once more by its key.
     */
    @Test
    public void testRowsThatDiffer()
    {
        createTable(KEYSPACE);
        insert(0, 10, 10);
        for (String expression : EXPRESSIONS)
        {
            long before = rowsFetched(2, table);
            assertThat(cluster.coordinator(1).execute(select(expression), ConsistencyLevel.ALL).length).as(expression).isEqualTo(10);
            assertThat(rowsFetched(2, table) - before).as(expression).isEqualTo(10);
        }
        cluster.get(2).executeInternal("UPDATE " + table + " SET note = 'other' WHERE id = 'r1'");
        for (String expression : EXPRESSIONS)
        {
            long before = readsByKey();
            assertThat(cluster.coordinator(1).execute(select(expression), ConsistencyLevel.ALL).length).as(expression).isEqualTo(10);
            assertThat(readsByKey() - before).as(expression).isEqualTo(1);
        }
    }

    private static double bytesRead(String select, String consistency)
    {
        return cluster.get(1).callOnInstance(() -> {
            ClientState client = ClientState.forInternalCalls();
            QueryOptions options = QueryOptions.forInternalCalls(org.apache.cassandra.db.ConsistencyLevel.valueOf(consistency), Collections.emptyList());
            QueryProcessor.getStatement(select, client).execute(new QueryState(client), options, Dispatcher.RequestTime.forImmediateExecution());
            RequestSensors sensors = RequestTracker.instance.get();
            RequestTracker.instance.set(null);
            String[] names = select.split(" ")[3].split("\\.");
            return sensors.getSensor(Context.from(Keyspace.open(names[0]).getColumnFamilyStore(names[1]).metadata()), Type.READ_BYTES).get().getValue();
        });
    }

    /**
     * Nodes that stop being ready when a request comes to them, for each kind of request.
     */
    @Test
    public void testNodesThatAreNotReady()
    {
        createTable(SPREAD);
        // too large to come with the hits
        insert(0, 12, 50_000);
        for (String requests : new String[]{ "hits", "rows", "statistics" })
        {
            String select = select(EXPRESSIONS[1]);
            assertThat(cluster.coordinator(1).execute(select, ConsistencyLevel.ONE).length).as(requests).isEqualTo(12);
            IMessageFilters.Matcher start = (from, to, message) -> {
                cluster.get(to).runOnInstance(() -> Readiness.isStarting = true);
                return false;
            };
            boolean areCounts = requests.equals("statistics");
            IMessageFilters.Filter filter = cluster.filters().outbound().verbs(areCounts ? Verb.JSON_STATISTICS_REQ.id : Verb.SORTED_READ_REQ.id)
                                                   .messagesMatching(areCounts ? start : SAIUtil.sortedReads(cluster, requests.equals("rows"), start)).drop();
            assertThatThrownBy(() -> cluster.coordinator(1).execute(select, ConsistencyLevel.ONE)).as(requests).hasMessageContaining("Operation failed");
            filter.off();
            cluster.forEach(node -> node.runOnInstance(() -> Readiness.isStarting = false));
        }
    }

    @Test
    public void testFailuresAreCountedOnce()
    {
        createTable(SPREAD);
        insert(0, 12, 10);
        cluster.get(1).runOnInstance(() -> DatabaseDescriptor.setRangeRpcTimeout(1000));
        for (String expression : EXPRESSIONS)
        {
            long before = ofRanges("Unavailables");
            assertThatThrownBy(() -> cluster.coordinator(1).execute(select(expression), ConsistencyLevel.THREE)).as(expression).hasMessageContaining("Cannot achieve consistency level THREE");
            assertThat(ofRanges("Unavailables") - before).as(expression).isEqualTo(1);
        }
        for (Verb verb : new Verb[]{ Verb.JSON_STATISTICS_REQ, Verb.SORTED_READ_REQ })
        {
            IMessageFilters.Filter filter = cluster.filters().outbound().verbs(verb.id).drop();
            long timeoutsBefore = ofRanges("Timeouts");
            long failuresBefore = ofRanges("Failures");
            assertThatThrownBy(() -> cluster.coordinator(1).execute(select(EXPRESSIONS[1]), ConsistencyLevel.ONE)).as(verb.toString()).hasMessageContaining("timed out");
            assertThat(ofRanges("Timeouts") - timeoutsBefore).as(verb.toString()).isEqualTo(1);
            assertThat(ofRanges("Failures") - failuresBefore).as(verb.toString()).isZero();
            filter.off();
        }
    }
}
