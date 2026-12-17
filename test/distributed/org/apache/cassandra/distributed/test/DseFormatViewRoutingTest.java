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

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.view.DseFormatViews;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A base replica sends the deletions of old entries of views in DSE's format, and on the upgrade path from DSE 6 of
 * other views too, and every update of these views from base writes that don't use paired view replication, such as
 * read repair, to every replica of the view, as DSE 6 does; it sends the other updates to its paired view replica only,
 * as it does every update of other views on the upgrade path from DSE 5.1, as DSE 5.1 does.
 */
public class DseFormatViewRoutingTest extends TestBaseImpl
{
    @Test
    public void testRouting() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(4)
                                           .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                       .set("materialized_views_enabled", true)
                                                                       .set("hinted_handoff_enabled", false))
                                           .start(), 2))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int, c int, v int, a int, b int, PRIMARY KEY (k, c))"));
            for (String view : new String[]{ "dse_v", "mainline_v" })
                cluster.schemaChange(String.format("CREATE MATERIALIZED VIEW %1$s.%2$s AS SELECT k, c, v, b FROM %1$s.t " +
                                                   "WHERE k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k, c)", KEYSPACE, view));
            cluster.schemaChange(String.format("CREATE MATERIALIZED VIEW %s.dse_a AS SELECT k, c, a, b FROM %<s.t " +
                                               "WHERE k IS NOT NULL AND c IS NOT NULL AND a IS NOT NULL PRIMARY KEY (a, k, c)", KEYSPACE));
            // a view whose old and new entries of a move are in one partition
            cluster.schemaChange(String.format("CREATE MATERIALIZED VIEW %s.dse_kv AS SELECT k, c, v FROM %<s.t " +
                                               "WHERE k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL PRIMARY KEY (k, c, v)", KEYSPACE));
            cluster.get(1).runOnInstance(() -> {
                DseFormatViews.toDseFormat(KEYSPACE, "dse_v");
                DseFormatViews.toDseFormat(KEYSPACE, "dse_a");
                DseFormatViews.toDseFormat(KEYSPACE, "dse_kv");
            });
            for (IInvokableInstance node : cluster)
                Util.spinAssertEquals(true, () -> node.callOnInstance(() -> Schema.instance.getView(KEYSPACE, "dse_kv").isDseFormat()), 60);

            // a base key whose replicas aren't replicas of the view key of dse_v, mainline_v and dse_a
            int[] keys = disjointKeys(cluster);
            int k = keys[0], viewKey = keys[1];
            List<Integer> base = replicas(cluster, k);
            List<Integer> views = replicas(cluster, viewKey);

            cluster.coordinator(base.get(0)).execute(withKeyspace("INSERT INTO %s.t (k, c, v, a, b) VALUES (?, 1, ?, ?, 1)"), ConsistencyLevel.ALL, k, viewKey, viewKey);
            assertViewRows(cluster, views, "dse_v", viewKey, 1, 2);
            assertViewRows(cluster, views, "mainline_v", viewKey, 1, 2);

            // the second base replica misses the update, which moves the row of dse_v and mainline_v away from viewKey
            // and updates the row of dse_a at viewKey
            IMessageFilters.Filter missed = cluster.filters().verbs(Verb.MUTATION_REQ.id).from(base.get(0)).to(base.get(1)).drop();
            cluster.coordinator(base.get(0)).execute(withKeyspace("UPDATE %s.t SET v = ?, b = 2 WHERE k = ? AND c = 1"), ConsistencyLevel.ONE, viewKey + 1, k);
            assertViewRows(cluster, views, "dse_v", viewKey, 1, 0);
            assertViewRows(cluster, views, "mainline_v", viewKey, 1, 1);
            Util.spinAssertEquals(1, () -> countRows(cluster, views, String.format("SELECT * FROM %s.dse_a WHERE a = %d AND b = 2 ALLOW FILTERING", KEYSPACE, viewKey)), 30);
            missed.off();

            // on the DSE upgrade path the same move deletes the old entry of mainline_v on every view replica, and the new
            // entry goes to the paired view replica
            int moved = 3;
            cluster.coordinator(base.get(0)).execute(withKeyspace("INSERT INTO %s.t (k, c, v, a, b) VALUES (?, ?, ?, ?, 1)"), ConsistencyLevel.ALL, k, moved, viewKey, viewKey);
            assertViewRows(cluster, views, "mainline_v", viewKey, moved, 2);
            // a view key whose replicas aren't base replicas either, so that the dropped base write doesn't hide them
            int newKey = disjointViewKey(cluster, base, viewKey + 1);
            List<Integer> newViews = replicas(cluster, newKey);
            StorageCompatibilityMode previous = setMode(cluster.get(base.get(0)), StorageCompatibilityMode.DSE_6_8);
            try
            {
                missed = cluster.filters().verbs(Verb.MUTATION_REQ.id).from(base.get(0)).to(base.get(1)).drop();
                cluster.coordinator(base.get(0)).execute(withKeyspace("UPDATE %s.t SET v = ? WHERE k = ? AND c = ?"), ConsistencyLevel.ONE, newKey, k, moved);
                assertViewRows(cluster, views, "mainline_v", viewKey, moved, 0);
                assertViewRows(cluster, newViews, "mainline_v", newKey, moved, 1);
                missed.off();
            }
            finally
            {
                setMode(cluster.get(base.get(0)), previous);
            }

            // in DSE_5_1 the deletion of the old entry goes to the paired view replica only
            int moved51 = 5;
            cluster.coordinator(base.get(0)).execute(withKeyspace("INSERT INTO %s.t (k, c, v, a, b) VALUES (?, ?, ?, ?, 1)"), ConsistencyLevel.ALL, k, moved51, viewKey, viewKey);
            assertViewRows(cluster, views, "mainline_v", viewKey, moved51, 2);
            previous = setMode(cluster.get(base.get(0)), StorageCompatibilityMode.DSE_5_1);
            try
            {
                missed = cluster.filters().verbs(Verb.MUTATION_REQ.id).from(base.get(0)).to(base.get(1)).drop();
                cluster.coordinator(base.get(0)).execute(withKeyspace("UPDATE %s.t SET v = ? WHERE k = ? AND c = ?"), ConsistencyLevel.ONE, newKey, k, moved51);
                assertViewRows(cluster, views, "mainline_v", viewKey, moved51, 1);
                assertViewRows(cluster, newViews, "mainline_v", newKey, moved51, 1);
                missed.off();
            }
            finally
            {
                setMode(cluster.get(base.get(0)), previous);
            }

            // and when the second base replica gets the move from a base read repair, so do its deletion and its new
            // entry; the move of dse_kv within its partition goes to every replica in one update
            int repaired = 4;
            cluster.coordinator(base.get(0)).execute(withKeyspace("INSERT INTO %s.t (k, c, v, a, b) VALUES (?, ?, ?, ?, 1)"), ConsistencyLevel.ALL, k, repaired, viewKey, viewKey);
            assertViewRows(cluster, views, "mainline_v", viewKey, repaired, 2);
            StorageCompatibilityMode previous0 = setMode(cluster.get(base.get(0)), StorageCompatibilityMode.DSE_6_8);
            StorageCompatibilityMode previous1 = setMode(cluster.get(base.get(1)), StorageCompatibilityMode.DSE_6_8);
            List<IMessageFilters.Filter> dropped = new ArrayList<>();
            try
            {
                dropped.add(cluster.filters().verbs(Verb.MUTATION_REQ.id, Verb.HINT_REQ.id).from(base.get(0)).to(base.get(1)).drop());
                Set<Integer> viewReplicas = new HashSet<>(views);
                viewReplicas.addAll(newViews);
                for (int view : viewReplicas)
                    dropped.add(cluster.filters().verbs(Verb.MUTATION_REQ.id, Verb.HINT_REQ.id).from(base.get(0)).to(view).drop());
                cluster.coordinator(base.get(0)).execute(withKeyspace("UPDATE %s.t SET v = ? WHERE k = ? AND c = ?"), ConsistencyLevel.ONE, newKey, k, repaired);
                assertThat(countViewRows(cluster, views, "mainline_v", viewKey, repaired)).isEqualTo(2);
                assertThat(countViewRows(cluster, newViews, "mainline_v", newKey, repaired)).isZero();
                cluster.coordinator(base.get(0)).execute(withKeyspace("SELECT * FROM %s.t WHERE k = ? AND c = ?"), ConsistencyLevel.ALL, k, repaired);
                assertViewRows(cluster, views, "mainline_v", viewKey, repaired, 0);
                assertViewRows(cluster, newViews, "mainline_v", newKey, repaired, 2);
                String dseKv = String.format("SELECT * FROM %s.dse_kv WHERE k = %d AND c = %d AND v = ?", KEYSPACE, k, repaired);
                Util.spinAssertEquals(1, () -> cluster.get(base.get(1)).executeInternal(dseKv, newKey).length, 30);
                Util.spinAssertEquals(0, () -> cluster.get(base.get(1)).executeInternal(dseKv, viewKey).length, 30);
                dropped.forEach(IMessageFilters.Filter::off);
            }
            finally
            {
                setMode(cluster.get(base.get(0)), previous0);
                setMode(cluster.get(base.get(1)), previous1);
            }

            // a base row only the first base replica has, whose view updates didn't reach the view replicas
            int c = 2;
            IMessageFilters.Filter baseMissed = cluster.filters().verbs(Verb.MUTATION_REQ.id, Verb.HINT_REQ.id).from(base.get(0)).to(base.get(1)).drop();
            List<IMessageFilters.Filter> viewsMissed = new ArrayList<>();
            for (int view : views)
                viewsMissed.add(cluster.filters().verbs(Verb.MUTATION_REQ.id, Verb.HINT_REQ.id).from(base.get(0)).to(view).drop());
            cluster.coordinator(base.get(0)).execute(withKeyspace("INSERT INTO %s.t (k, c, v, a, b) VALUES (?, ?, ?, ?, 3)"), ConsistencyLevel.ONE, k, c, viewKey, viewKey + 2);
            assertThat(countViewRows(cluster, views, "dse_v", viewKey, c)).isZero();

            // a base read repair writes it to the second base replica, whose view updates of dse_v go to every view
            // replica, and those of mainline_v to its paired view replica only
            cluster.coordinator(base.get(0)).execute(withKeyspace("SELECT * FROM %s.t WHERE k = ? AND c = ?"), ConsistencyLevel.ALL, k, c);
            assertViewRows(cluster, views, "dse_v", viewKey, c, 2);
            assertViewRows(cluster, views, "mainline_v", viewKey, c, 1);
            baseMissed.off();
            viewsMissed.forEach(IMessageFilters.Filter::off);
        }
    }

    // sets the mode of the node, returning the one it had
    private static StorageCompatibilityMode setMode(IInvokableInstance node, StorageCompatibilityMode mode)
    {
        String name = mode.name();
        return StorageCompatibilityMode.valueOf(node.callOnInstance(() -> {
            String previous = DatabaseDescriptor.getStorageCompatibilityMode().name();
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.valueOf(name));
            return previous;
        }));
    }

    private static void assertViewRows(Cluster cluster, List<Integer> views, String view, int viewKey, int c, int expected) throws InterruptedException
    {
        Util.spinAssertEquals(expected, () -> countViewRows(cluster, views, view, viewKey, c), 30);
        // fewer than every view replica: no other replica gets it later
        if (expected < views.size())
        {
            Thread.sleep(2000);
            assertThat(countViewRows(cluster, views, view, viewKey, c)).isEqualTo(expected);
        }
    }

    // the view replicas that have a live row of the view for base row c at viewKey
    private static int countViewRows(Cluster cluster, List<Integer> views, String view, int viewKey, int c)
    {
        return countRows(cluster, views, String.format("SELECT * FROM %s.%s WHERE v = %d AND c = %d ALLOW FILTERING", KEYSPACE, view, viewKey, c));
    }

    private static int countRows(Cluster cluster, List<Integer> nodes, String query)
    {
        int count = 0;
        for (int node : nodes)
        {
            if (cluster.get(node).executeInternal(query).length > 0)
                count++;
        }
        return count;
    }

    // the first view partition key from start whose replicas aren't base replicas
    private static int disjointViewKey(Cluster cluster, List<Integer> base, int start)
    {
        int key = start;
        while (replicas(cluster, key).stream().anyMatch(base::contains))
            key++;
        return key;
    }

    // a base partition key and a view partition key whose replicas are four different nodes
    private static int[] disjointKeys(Cluster cluster)
    {
        for (int k = 0; k < 1000; k++)
        {
            List<Integer> base = replicas(cluster, k);
            for (int v = 1000; v < 2000; v += 3)
            {
                List<Integer> view = replicas(cluster, v);
                if (base.stream().noneMatch(view::contains))
                    return new int[]{ k, v };
            }
        }
        throw new AssertionError("no keys found");
    }

    // the nodes that replicate an int partition key of the keyspace
    private static List<Integer> replicas(Cluster cluster, int key)
    {
        List<InetSocketAddress> addresses = cluster.get(1).callOnInstance(() -> {
            List<InetSocketAddress> result = new ArrayList<>();
            for (Replica replica : StorageService.instance.getNaturalReplicasForToken(KEYSPACE, "t", String.valueOf(key)))
                result.add(new InetSocketAddress(replica.endpoint().getAddress(), replica.endpoint().getPort()));
            return result;
        });
        List<Integer> nodes = new ArrayList<>();
        for (InetSocketAddress address : addresses)
        {
            for (int i = 1; i <= cluster.size(); i++)
            {
                if (cluster.get(i).broadcastAddress().equals(address))
                    nodes.add(i);
            }
        }
        return nodes;
    }
}
