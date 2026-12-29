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

import java.util.concurrent.Callable;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;
import net.bytebuddy.implementation.bind.annotation.This;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.ICoordinator;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.utils.Shared;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tables with clustering columns, whose JSON index is allowed on all nodes but one. That one has the index as the others do, but refuses to create one and to search.
 */
public class JsonClusteringsOfSomeNodesTest extends JsonIndexTestBase
{
    private static final int REFUSING = 3;
    private static final int ROWS = 20;
    private static final String CREATE_INDEX = withKeyspace("CREATE CUSTOM INDEX tenants_idx ON %s.tenants (body) USING 'org.apache.cassandra.index.sai.json.JsonIndex'");
    private static final String SELECT = withKeyspace("SELECT c FROM %s.tenants WHERE k = 0 AND expr(tenants_idx, '{\"filter\": {\"price\": 1}}')");

    private static WithProperties properties;

    @Shared
    public static class State
    {
        public static volatile boolean isRefused;
    }

    public static class Refusing
    {
        @SuppressWarnings("unused")
        public static boolean getBoolean(@This Enum<?> property, @SuperCall Callable<Boolean> zuper) throws Exception
        {
            return !(State.isRefused && property.name().equals("JSON_INDEX_NAMED_PARTITIONS")) && zuper.call();
        }

        static void install(ClassLoader loader, int node)
        {
            if (node == REFUSING)
            {
                new ByteBuddy().rebase(CassandraRelevantProperties.class)
                               .method(named("getBoolean").and(takesArguments(0)))
                               .intercept(MethodDelegation.to(Refusing.class))
                               .make()
                               .load(loader, ClassLoadingStrategy.Default.INJECTION);
            }
        }
    }

    @BeforeClass
    public static void allowClusterings()
    {
        properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_NAMED_PARTITIONS, true);
    }

    @AfterClass
    public static void restoreProperties()
    {
        properties.close();
    }

    private static void write(Cluster cluster, int from)
    {
        for (int c = from; c < from + ROWS; c++)
            cluster.coordinator(1 + c % cluster.size()).execute(withKeyspace("INSERT INTO %s.tenants (k, c, body) VALUES (0, ?, ?)"), ConsistencyLevel.ALL, c, "{\"price\": " + c % 2 + '}');
    }

    /**
     * Through each node that allows it a search finds the rows that were written.
     */
    private static void assertSearches(Cluster cluster, int rows)
    {
        Object[][] expected = new Object[rows / 2][];
        for (int i = 0; i < expected.length; i++)
            expected[i] = new Object[]{ 2 * i + 1 };
        for (int node = 1; node <= cluster.size(); node++)
        {
            ICoordinator coordinator = cluster.coordinator(node);
            for (ConsistencyLevel consistency : new ConsistencyLevel[]{ ConsistencyLevel.ONE, ConsistencyLevel.QUORUM, ConsistencyLevel.ALL })
            {
                if (State.isRefused && node == REFUSING)
                    assertThatThrownBy(() -> coordinator.execute(SELECT, consistency)).hasMessageContaining("needs cassandra.index.json.named_partitions on this node");
                else
                    assertThat(coordinator.execute(SELECT, consistency)).as("node %d, %s", node, consistency).isEqualTo(expected);
            }
        }
    }

    @Test
    public void testNodeThatRefusesNamedPartitions() throws Exception
    {
        State.isRefused = true;
        try (Cluster cluster = init(Cluster.build(3)
                                           .withConfig(config -> config.with(Feature.GOSSIP, Feature.NETWORK))
                                           .withInstanceInitializer(Refusing::install)
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tenants (k int, c int, body text, PRIMARY KEY (k, c))"));
            write(cluster, 0);
            cluster.get(REFUSING).flush(KEYSPACE);
            write(cluster, ROWS);
            for (String create : new String[]{ CREATE_INDEX, CREATE_INDEX + " WITH OPTIONS = {'text_paths': 'title'}" })
                assertThatThrownBy(() -> cluster.coordinator(REFUSING).execute(create, ConsistencyLevel.ALL)).hasMessageContaining("A JSON index needs a table without clustering columns");
            for (int node = 1; node <= cluster.size(); node++)
                assertThat(cluster.get(node).executeInternal("SELECT * FROM system_schema.indexes WHERE keyspace_name = ?", KEYSPACE)).isEmpty();

            cluster.schemaChange(CREATE_INDEX);
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE, "tenants_idx");
            assertSearches(cluster, 2 * ROWS);
            write(cluster, 2 * ROWS);
            assertSearches(cluster, 3 * ROWS);
            State.isRefused = false;
            assertSearches(cluster, 3 * ROWS);

            cluster.get(REFUSING).shutdown().get();
            State.isRefused = true;
            cluster.get(REFUSING).startup();
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE, "tenants_idx");
            write(cluster, 3 * ROWS);
            assertSearches(cluster, 4 * ROWS);

            // the index doesn't get in the way of other changes of the schema through this node
            for (String change : new String[]{ "ALTER TABLE %s.tenants ADD note text", "ALTER TABLE %s.tenants WITH comment = 'x'", "CREATE TABLE %s.other (k int PRIMARY KEY)" })
                cluster.schemaChange(withKeyspace(change), false, cluster.get(REFUSING));
            write(cluster, 4 * ROWS);
            assertSearches(cluster, 5 * ROWS);
            State.isRefused = false;
            assertSearches(cluster, 5 * ROWS);

            State.isRefused = true;
            cluster.schemaChange(withKeyspace("DROP INDEX %s.tenants_idx"), false, cluster.get(REFUSING));
            for (int node = 1; node <= cluster.size(); node++)
                assertThat(cluster.get(node).executeInternal("SELECT * FROM system_schema.indexes WHERE keyspace_name = ?", KEYSPACE)).isEmpty();
        }
    }
}
