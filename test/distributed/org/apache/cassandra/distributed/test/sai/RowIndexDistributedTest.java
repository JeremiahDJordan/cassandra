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
import java.util.concurrent.atomic.AtomicInteger;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.ClassFileLocator;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.RuntimeType;
import net.bytebuddy.implementation.bind.annotation.SuperCall;
import net.bytebuddy.pool.TypePool;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.search.JsonSearchMetrics;
import org.apache.cassandra.index.sai.json.JsonIndex;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A JSON index of whole rows on several nodes.
 */
public class RowIndexDistributedTest extends JsonIndexTestBase
{
    /** Installed in each node. */
    public static class Comparisons
    {
        static volatile boolean isGoingOn;
        static final AtomicInteger views = new AtomicInteger();

        static void install(ClassLoader loader)
        {
            ClassFileLocator files = ClassFileLocator.ForClassLoader.of(loader);
            new ByteBuddy().rebase(TypePool.Default.of(files).describe("org.apache.cassandra.index.sai.json.SharedRows").resolve(), files)
                           .method(named("view"))
                           .intercept(MethodDelegation.to(Comparisons.class))
                           .make()
                           .load(loader, ClassLoadingStrategy.Default.INJECTION);
        }

        @RuntimeType
        public static Object view(@SuperCall Callable<Object> real) throws Exception
        {
            views.incrementAndGet();
            return isGoingOn ? null : real.call();
        }
    }

    @Test
    public void testNodeThatComparesSSTables() throws Exception
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_ROWS, true);
             Cluster cluster = init(Cluster.build(3)
                                           .withConfig(config -> config.with(Feature.GOSSIP, Feature.NETWORK).set("dynamic_snitch", false))
                                           .withInstanceInitializer((loader, node) -> Comparisons.install(loader))
                                           .start()))
        {
            cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".t (id int PRIMARY KEY, a int, title text)");
            cluster.schemaChange("CREATE CUSTOM INDEX t_idx ON " + KEYSPACE + ".t () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title'}");
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE, "t_idx");
            for (int id = 0; id < 20; id++)
                cluster.coordinator(1).execute("INSERT INTO " + KEYSPACE + ".t (id, title) VALUES (?, 'red')", ConsistencyLevel.ALL, id);
            cluster.forEach(node -> node.flush(KEYSPACE));
            // before it has the next SSTable
            cluster.get(2).runOnInstance(() -> Comparisons.isGoingOn = true);
            update(cluster, 1);

            String[] sorted = { "{\"filter\": {\"title\": \"red\"}, \"sort\": {\"a\": 1}}", "{\"filter\": {\"a\": 1}, \"sort\": {\"$search\": {\"query\": \"red\", \"path\": \"title\"}}}" };
            for (String expression : sorted)
            {
                for (int node = 1; node <= 3; node++)
                    assertThat(cluster.coordinator(node).execute(select(expression), ConsistencyLevel.ONE).length).as(expression + ", node " + node).isEqualTo(20);
            }
            assertThat(cluster.get(2).callOnInstance(() -> JsonSearchMetrics.notCompared.getCount())).isPositive();

            cluster.forEach(node -> node.runOnInstance(() -> Comparisons.isGoingOn = true));
            update(cluster, 2);
            for (String expression : new String[]{ sorted[0], sorted[1], "{\"filter\": {\"title\": \"red\", \"a\": 2}}" })
                assertThatThrownBy(() -> cluster.coordinator(1).execute(select(expression), ConsistencyLevel.ONE)).as(expression).hasMessageContaining("INDEX_COMPARING_SSTABLES");
            // the comparison doesn't ask for itself again without a pause
            int before = cluster.get(2).callOnInstance(() -> Comparisons.views.get());
            Thread.sleep(1000);
            assertThat(cluster.get(2).callOnInstance(() -> Comparisons.views.get()) - before).isLessThan(10);
        }
    }

    private static void update(Cluster cluster, int value)
    {
        for (int id = 0; id < 20; id++)
            cluster.coordinator(1).execute("UPDATE " + KEYSPACE + ".t SET a = ? WHERE id = ?", ConsistencyLevel.ALL, value, id);
        cluster.forEach(node -> node.flush(KEYSPACE));
    }

    private static String select(String expression)
    {
        return "SELECT id FROM " + KEYSPACE + ".t WHERE expr(t_idx, '" + expression + "') LIMIT 100";
    }
}
