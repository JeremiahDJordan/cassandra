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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.awaitility.Awaitility;
import org.junit.Test;

import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaTransformation;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.transformations.AlterSchema;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tables with a duration in a sorted position, which CREATE TABLE rejects but Apache Cassandra and nodes before
 * CNDB-9753 accept, must apply when another node commits them to the metadata log, take data and survive a restart.
 */
@RequiresClusterMetadataService
public class DurationOrderingSchemaTest extends TestBaseImpl
{
    private static final List<String> TABLES = Arrays.asList(
    // Apache accepts these
    "CREATE TABLE %s.set_of_tuples (pk int PRIMARY KEY, s set<frozen<tuple<duration, int>>>, m map<frozen<list<duration>>, int>)",
    "CREATE TABLE %s.ck_set_of_lists (pk int, ck frozen<set<frozen<list<duration>>>>, v int, PRIMARY KEY (pk, ck))",
    "CREATE TABLE %s.pk_set_of_tuples (pk frozen<set<frozen<tuple<duration, int>>>> PRIMARY KEY, v int)",
    // Nodes before CNDB-9753 accepted this
    "CREATE TABLE %s.legacy_map_key (pk frozen<map<duration, text>>, ck frozen<map<duration, text>>, v int, PRIMARY KEY (pk, ck))"
    );

    private static final String[] TABLE_NAMES = { "set_of_tuples", "ck_set_of_lists", "pk_set_of_tuples", "legacy_map_key" };

    /** Durations in the order they are written. */
    private static final String[] DURATIONS = { "1mo", "40d", "1d", "-1d", "1h" };

    /** Indexes into {@link #DURATIONS} in the order of their serialized bytes, which is how they sort. */
    private static final List<Integer> SORTED = Arrays.asList(4, 3, 2, 1, 0);

    @Test
    public void testPeerSchemaDataAndRestart() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2).withConfig(c -> c.with(Feature.GOSSIP, Feature.NETWORK)).start()))
        {
            for (String ddl : TABLES)
                assertThatThrownBy(() -> cluster.schemaChange(String.format(ddl, KEYSPACE)))
                .hasMessageContaining("duration types are not supported");

            // Node 2 commits the tables to the log of the cluster metadata, whose CMS is node 1, as a node that accepts
            // them would; both nodes apply them.
            commitTables(cluster.get(2));

            Awaitility.await().atMost(60, TimeUnit.SECONDS).untilAsserted(() -> {
                for (IInvokableInstance instance : cluster)
                    assertThat(tables(instance)).contains(TABLE_NAMES);
                assertThat(schemaVersion(cluster.get(1))).isEqualTo(schemaVersion(cluster.get(2)));
            });

            for (int i = 0; i < DURATIONS.length; i++)
            {
                String d = DURATIONS[i];
                int coordinator = 1 + i % 2;
                execute(cluster, coordinator, "UPDATE %s.set_of_tuples SET s = s + {(%s, 0)}, m = m + {[%s]: 1} WHERE pk = 0", d, d);
                execute(cluster, coordinator, "INSERT INTO %s.ck_set_of_lists (pk, ck, v) VALUES (0, {[%s]}, %d)", d, i);
                execute(cluster, coordinator, "INSERT INTO %s.pk_set_of_tuples (pk, v) VALUES ({(%s, 0)}, %d)", d, i);
                execute(cluster, coordinator, "INSERT INTO %s.legacy_map_key (pk, ck, v) VALUES ({1d: 'a'}, {%s: 'x'}, %d)", d, i);
                // Some data in sstables, the rest only in the commit log
                if (i == 2)
                    cluster.forEach(instance -> instance.flush(KEYSPACE));
            }
            checkData(cluster);

            for (IInvokableInstance instance : cluster)
            {
                long mark = instance.logs().mark();
                instance.shutdown().get();
                instance.startup();
                assertThat(instance.logs().grep(mark, "InvalidColumnTypeException").getResult()).isEmpty();
            }
            Awaitility.await()
                      .atMost(60, TimeUnit.SECONDS)
                      .untilAsserted(() -> assertThat(schemaVersion(cluster.get(1))).isEqualTo(schemaVersion(cluster.get(2))));
            for (IInvokableInstance instance : cluster)
                assertThat(tables(instance)).contains(TABLE_NAMES);
            checkData(cluster);

            cluster.forEach(instance -> instance.flush(KEYSPACE));
            for (String table : TABLE_NAMES)
                cluster.forEach(instance -> instance.forceCompact(KEYSPACE, table));
            checkData(cluster);

            // The keyspace and these tables can still be altered, but not to give a new column such a type
            cluster.schemaChange(String.format("ALTER KEYSPACE %s WITH replication = " +
                                               "{'class': 'NetworkTopologyStrategy', 'datacenter0': 2}", KEYSPACE));
            for (String table : TABLE_NAMES)
                cluster.schemaChange(String.format("ALTER TABLE %s.%s ADD added int", KEYSPACE, table));
            assertThatThrownBy(() -> cluster.schemaChange(String.format("ALTER TABLE %s.set_of_tuples ADD s2 set<frozen<tuple<duration, int>>>",
                                                                        KEYSPACE)))
            .hasMessageContaining("duration types are not supported");
            Awaitility.await()
                      .atMost(60, TimeUnit.SECONDS)
                      .untilAsserted(() -> assertThat(schemaVersion(cluster.get(1))).isEqualTo(schemaVersion(cluster.get(2))));
            checkData(cluster);

            // New tables with these types are still rejected after all this
            for (String ddl : TABLES)
                assertThatThrownBy(() -> cluster.schemaChange(String.format(ddl.replace(".", ".new_"), KEYSPACE)))
                .hasMessageContaining("duration types are not supported");
        }
    }

    /**
     * Commits the tables to the metadata log as a node that accepts them, e.g. an Apache Cassandra node, would: without
     * the checks of the node a statement is submitted to.
     */
    private static void commitTables(IInvokableInstance instance)
    {
        List<String> ddls = TABLES;
        String keyspaceName = KEYSPACE;
        instance.runOnInstance(() -> {
            for (String ddl : ddls)
            {
                SchemaTransformation transformation = (SchemaTransformation) QueryProcessor.getStatement(String.format(ddl, keyspaceName),
                                                                                                         ClientState.forInternalCalls(keyspaceName));
                ClusterMetadataService.instance().commit(new AlterSchema(transformation));
            }
        });
    }

    private static void checkData(Cluster cluster)
    {
        for (int node = 1; node <= cluster.size(); node++)
        {
            String describe = "node" + node;
            assertThat(column(cluster, node, "SELECT v FROM %s.ck_set_of_lists WHERE pk = 0"))
            .describedAs(describe).isEqualTo(SORTED);
            assertThat(column(cluster, node, "SELECT v FROM %s.legacy_map_key WHERE pk = {1d: 'a'}"))
            .describedAs(describe).isEqualTo(SORTED);

            assertThat(column(cluster, node, "SELECT count(*) FROM %s.pk_set_of_tuples")).describedAs(describe).containsExactly(5L);
            for (String d : DURATIONS)
                assertThat(column(cluster, node, "SELECT v FROM %s.pk_set_of_tuples WHERE pk = {(" + d + ", 0)}"))
                .describedAs(describe + ": partition " + d).hasSize(1);

            Object[][] rows = cluster.coordinator(node).execute(String.format("SELECT s, m FROM %s.set_of_tuples WHERE pk = 0", KEYSPACE),
                                                                ConsistencyLevel.ALL);
            assertThat(rows.length).describedAs(describe).isEqualTo(1);
            assertThat((Collection<?>) rows[0][0]).describedAs(describe).hasSize(DURATIONS.length);
            assertThat((Map<?, ?>) rows[0][1]).describedAs(describe).hasSize(DURATIONS.length);
        }
    }

    private static List<Object> column(Cluster cluster, int node, String query)
    {
        List<Object> values = new ArrayList<>();
        for (Object[] row : cluster.coordinator(node).execute(String.format(query, KEYSPACE), ConsistencyLevel.ALL))
            values.add(row[0]);
        return values;
    }

    private static void execute(Cluster cluster, int node, String query, Object... args)
    {
        Object[] formatArgs = new Object[args.length + 1];
        formatArgs[0] = KEYSPACE;
        System.arraycopy(args, 0, formatArgs, 1, args.length);
        cluster.coordinator(node).execute(String.format(query, formatArgs), ConsistencyLevel.ALL);
    }

    private static UUID schemaVersion(IInvokableInstance instance)
    {
        return instance.callOnInstance(() -> Schema.instance.getVersion());
    }

    private static List<String> tables(IInvokableInstance instance)
    {
        String keyspaceName = KEYSPACE;
        return instance.callOnInstance(() -> {
            List<String> names = new ArrayList<>();
            KeyspaceMetadata keyspace = Schema.instance.getKeyspaceMetadata(keyspaceName);
            if (keyspace != null)
                keyspace.tables.forEach(t -> names.add(t.name));
            return names;
        });
    }
}
