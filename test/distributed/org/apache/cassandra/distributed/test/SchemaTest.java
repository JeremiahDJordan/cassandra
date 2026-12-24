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
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.Test;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IIsolatedExecutor.SerializableCallable;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.Indexes;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SchemaKeyspace;
import org.apache.cassandra.schema.SchemaTestUtil;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.Tables;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;
import org.assertj.core.api.Assertions;
import org.awaitility.Awaitility;
import org.awaitility.core.ConditionFactory;

import static java.time.Duration.ofSeconds;
import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.utils.FBUtilities.getBroadcastAddressAndPort;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class SchemaTest extends TestBaseImpl
{
    public static final String TABLE_ONE = "tbl_one";
    public static final String TABLE_TWO = "tbl_two";

    @Test
    public void readRepair() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2).start()))
        {
            cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".tbl (pk int, ck int, v1 int, v2 int,  primary key (pk, ck))");
            String name = "aaa";
            cluster.get(1).schemaChangeInternal("ALTER TABLE " + KEYSPACE + ".tbl ADD " + name + " list<int>");
            cluster.get(1).executeInternal("INSERT INTO " + KEYSPACE + ".tbl (pk, ck, v1, v2) values (?,1,1,1)", 1);
            selectSilent(cluster, name);

            cluster.get(2).flush(KEYSPACE);
            cluster.get(2).schemaChangeInternal("ALTER TABLE " + KEYSPACE + ".tbl ADD " + name + " list<int>");
            cluster.get(2).shutdown().get();
            cluster.get(2).startup();
            cluster.get(2).forceCompact(KEYSPACE, "tbl");
        }
    }

    @Test
    public void readRepairWithCompaction() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2).start()))
        {
            cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".tbl (pk int, ck int, v1 int, v2 int,  primary key (pk, ck))");
            String name = "v10";
            cluster.get(1).schemaChangeInternal("ALTER TABLE " + KEYSPACE + ".tbl ADD " + name + " list<int>");
            cluster.get(1).executeInternal("INSERT INTO " + KEYSPACE + ".tbl (pk, ck, v1, v2) values (?,1,1,1)", 1);
            selectSilent(cluster, name);
            cluster.get(2).flush(KEYSPACE);
            cluster.get(2).schemaChangeInternal("ALTER TABLE " + KEYSPACE + ".tbl ADD " + name + " list<int>");
            cluster.get(2).executeInternal("INSERT INTO " + KEYSPACE + ".tbl (pk, ck, v1, v2, " + name + ") values (?,1,1,1,[1])", 1);
            cluster.get(2).flush(KEYSPACE);
            cluster.get(2).forceCompact(KEYSPACE, "tbl");
            cluster.get(2).shutdown().get();
            cluster.get(2).startup();
            cluster.get(2).forceCompact(KEYSPACE, "tbl");
        }
    }

    @Test
    public void unsafeAggressiveSSTableExpirationNotAllowedAfterRestart() throws Throwable
    {
        testCompactionOptionNotAllowedAfterRestart(() -> new WithProperties().set(CassandraRelevantProperties.ALLOW_UNSAFE_AGGRESSIVE_SSTABLE_EXPIRATION, true),
                                                   WithProperties::new,
                                                   "{'class': 'TimeWindowCompactionStrategy', 'unsafe_aggressive_sstable_expiration': 'true'}",
                                                   "Ignoring unsafe_aggressive_sstable_expiration",
                                                   "unsafe_aggressive_sstable_expiration is requested but not allowed");
    }

    @Test
    public void adaptiveCompactionOptionNotAllowedAfterRestart() throws Throwable
    {
        testCompactionOptionNotAllowedAfterRestart(() -> new WithProperties().set(CassandraRelevantProperties.UCS_ADAPTIVE_ENABLED, true),
                                                   WithProperties::new,
                                                   "{'class': 'UnifiedCompactionStrategy', 'adaptive_min_scaling_parameter': '-5'}",
                                                   "Ignoring .adaptive_min_scaling_parameter. of " + KEYSPACE + ".tbl",
                                                   "Properties specified [adaptive_min_scaling_parameter] are not understood by UnifiedCompactionStrategy");
    }

    @Test
    public void scalingParameterBoundNotAllowedAfterRestart() throws Throwable
    {
        testCompactionOptionNotAllowedAfterRestart(WithProperties::new,
                                                   () -> new WithProperties().set(CassandraRelevantProperties.UCS_ADAPTIVE_MAX_SCALING_PARAMETER, 0),
                                                   "{'class': 'UnifiedCompactionStrategy', 'adaptive': 'true', 'adaptive_min_scaling_parameter': '0'}",
                                                   "Using the scaling parameter bounds 0 and 36 for " + KEYSPACE + ".tbl",
                                                   "Invalid configuration for the scaling parameter: 0, min: 0, max: 0");
    }

    @Test
    public void timeBucketWithTabsNotAllowedAfterRestart() throws Throwable
    {
        testCompactionOptionNotAllowedAfterRestart(WithProperties::new,
                                                   () -> new WithProperties().set(CassandraRelevantProperties.UCS_ADAPTIVE_ENABLED, true),
                                                   "{'class': 'UnifiedCompactionStrategy', 'scaling_parameters': 'T4\tevery\t1d'}",
                                                   "Ignoring the time buckets in",
                                                   "Scaling parameter T4\tevery\t1d must match");
    }

    /**
     * A table is created with a compaction option that is allowed with some system properties, and the node restarts with
     * others that don't allow it.
     */
    private void testCompactionOptionNotAllowedAfterRestart(Supplier<WithProperties> creation, Supplier<WithProperties> restart, String compaction, String warning, String error) throws Throwable
    {
        try (Cluster cluster = Cluster.build(1).createWithoutStarting())
        {
            IInvokableInstance node = cluster.get(1);
            try (WithProperties properties = creation.get())
            {
                node.startup();
                init(cluster);
                cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v int) WITH compaction = " + compaction));
                node.executeInternal(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (1, 1)"));
                node.shutdown().get();
            }

            try (WithProperties properties = restart.get())
            {
                node.startup();
                assertFalse(node.logs().grep(warning).getResult().isEmpty());
                cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl WITH comment = 'altered'"));
                node.flush(KEYSPACE);
                node.forceCompact(KEYSPACE, "tbl");
                assertRows(node.executeInternal(withKeyspace("SELECT * FROM %s.tbl")), row(1, 1));

                Assertions.assertThatThrownBy(() -> cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl2 (pk int PRIMARY KEY) WITH compaction = " + compaction)))
                          .hasMessageContaining(error);
                Assertions.assertThatThrownBy(() -> cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl WITH compaction = " + compaction)))
                          .hasMessageContaining(error);
                String json = compaction.replace('\'', '"').replace("\t", "\\t");
                Assertions.assertThatThrownBy(() -> node.runOnInstance(() -> ColumnFamilyStore.getIfExists(KEYSPACE, "tbl").setCompactionParametersJson(json)))
                          .hasMessageContaining(error);
            }
        }
    }

    private void selectSilent(Cluster cluster, String name)
    {
        try
        {
            cluster.coordinator(1).execute(withKeyspace("SELECT * FROM %s.tbl WHERE pk = ?"), ConsistencyLevel.ALL, 1);
        }
        catch (Exception e)
        {
            boolean causeIsUnknownColumn = false;
            Throwable cause = e;
            while (cause != null)
            {
                if (cause.getMessage() != null && cause.getMessage().contains("Unknown column " + name + " during deserialization"))
                    causeIsUnknownColumn = true;
                cause = cause.getCause();
            }
            assertTrue(causeIsUnknownColumn);
        }
    }

    /**
     * The purpose of this test is to verify manual schema reset functinality.
     * <p>
     * There is a 2-node cluster and a TABLE_ONE created. The schema version is agreed on both nodes. Then the 2nd node
     * is shutdown. We introduce a disagreement by dropping TABLE_ONE and creating TABLE_TWO on the 1st node. Therefore,
     * the 1st node has a newer schema version with TABLE_TWO, while the shutdown 2nd node has older schema version with
     * TABLE_ONE.
     * <p>
     * At this point, if we just started the 2nd node, it would sync its schema by getting fresh mutations from the 1st
     * node which would result in both nodes having only the definition of TABLE_TWO.
     * <p>
     * However, before starting the 2nd node the schema is reset on the 1st node, so the 1st node will discard its local
     * schema whenever it manages to fetch a schema definition from some other node (the 2nd node in this case).
     * It is expected to end up with both nodes having only the definition of TABLE_ONE.
     * <p>
     * In the second phase of the test we simply break the schema on the 1st node and call reset to fetch the schema
     * definition it from the 2nd node.
     */
    @Test
    public void schemaReset() throws Throwable
    {
        CassandraRelevantProperties.MIGRATION_DELAY.setLong(10000);
        CassandraRelevantProperties.SCHEMA_PULL_INTERVAL_MS.setLong(10000);
        try (Cluster cluster = init(Cluster.build(2).withConfig(cfg -> cfg.with(Feature.GOSSIP, Feature.NETWORK)).start()))
        {
            // create TABLE_ONE and make sure it is propagated
            cluster.schemaChange(String.format("CREATE TABLE %s.%s (pk INT PRIMARY KEY, v TEXT)", KEYSPACE, TABLE_ONE));
            assertTrue(checkTablesPropagated(cluster.get(1), true, false));
            assertTrue(checkTablesPropagated(cluster.get(2), true, false));

            // shutdown the 2nd node and make sure that the 1st does not see it any longer as alive
            cluster.get(2).shutdown().get();
            await(30).until(() -> cluster.get(1).callOnInstance(() -> {
                return Gossiper.instance.getLiveMembers()
                                        .stream()
                                        .allMatch(e -> e.equals(getBroadcastAddressAndPort()));
            }));

            // when there is no node to fetch the schema from, reset local schema should immediately fail
            Assertions.assertThatExceptionOfType(RuntimeException.class).isThrownBy(() -> {
                cluster.get(1).runOnInstance(() -> Schema.instance.resetLocalSchema());
            }).withMessageContaining("Cannot reset local schema when there are no other live nodes");

            // now, let's make a disagreement, the shutdown node 2 has a definition of TABLE_ONE, while the running
            // node 1 will have a definition of TABLE_TWO
            cluster.coordinator(1).execute(String.format("DROP TABLE %s.%s", KEYSPACE, TABLE_ONE), ConsistencyLevel.ONE);
            cluster.coordinator(1).execute(String.format("CREATE TABLE %s.%s (pk INT PRIMARY KEY, v TEXT)", KEYSPACE, TABLE_TWO), ConsistencyLevel.ONE);
            await(30).until(() -> checkTablesPropagated(cluster.get(1), false, true));

            // Schema.resetLocalSchema is guarded by some conditions which would not let us reset schema if there is no
            // live node in the cluster, therefore we simply call SchemaUpdateHandler.clear (this is the only real thing
            // being done by Schema.resetLocalSchema under the hood)
            SerializableCallable<Boolean> clear = () -> Schema.instance.updateHandler.clear().awaitUninterruptibly(1, TimeUnit.MINUTES);
            Future<Boolean> clear1 = cluster.get(1).asyncCallsOnInstance(clear).call();
            assertFalse(clear1.isDone());

            // when the 2nd node is started, schema should be back in sync
            cluster.get(2).startup();
            await(30).until(() -> clear1.isDone() && clear1.get());

            // this proves that reset schema works on the 1st node - the most recent change should be discarded because
            // it receives the schema from the 2nd node and applies it on empty schema
            await(60).until(() -> checkTablesPropagated(cluster.get(1), true, false));

            // now let's break schema locally and let it be reset
            cluster.get(1).runOnInstance(() -> Schema.instance.getLocalKeyspaces()
                                                              .get(SchemaConstants.SCHEMA_KEYSPACE_NAME)
                                                              .get().tables.forEach(t -> ColumnFamilyStore.getIfExists(t.keyspace, t.name).truncateBlockingWithoutSnapshot()));

            // when schema is removed and there is a node to fetch it from, the 1st node should immediately restore it
            cluster.get(1).runOnInstance(() -> Schema.instance.resetLocalSchema());
            // note that we should not wait for this to be true because resetLocalSchema is blocking
            // and after successfully completing it, the schema should be already back in sync
            assertTrue(checkTablesPropagated(cluster.get(1), true, false));
            assertTrue(checkTablesPropagated(cluster.get(2), true, false));
        }
    }

    @Test
    public void resetWithoutSchemaFromPeers() throws Throwable
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.BOOTSTRAP_SCHEMA_DELAY_MS, TimeUnit.SECONDS.toMillis(10));
             Cluster cluster = init(Cluster.build(2).withConfig(cfg -> cfg.with(Feature.GOSSIP, Feature.NETWORK)).start()))
        {
            cluster.filters().verbs(Verb.SCHEMA_PULL_REQ.id).from(2).to(1).drop();
            Assertions.assertThatThrownBy(() -> cluster.get(2).runOnInstance(() -> Schema.instance.resetLocalSchema()))
                      .hasMessageContaining("no schema received from other nodes");

            // the node isn't resetting anymore, so it applies a push
            cluster.coordinator(1).execute(String.format("CREATE TABLE %s.%s (pk int PRIMARY KEY)", KEYSPACE, TABLE_ONE), ConsistencyLevel.ONE);
            await(30).until(() -> cluster.get(2).callOnInstance(() -> Schema.instance.getTableMetadata(KEYSPACE, TABLE_ONE) != null));
        }
    }

    @Test
    public void unknownIndexClassFromPeer() throws Throwable
    {
        String error = "Unable to find Index class";
        try (Cluster cluster = init(Cluster.build(2).withConfig(cfg -> cfg.with(Feature.GOSSIP, Feature.NETWORK)).start()))
        {
            cluster.schemaChange(String.format("CREATE TABLE %s.%s (pk int PRIMARY KEY, v int)", KEYSPACE, TABLE_ONE));
            cluster.schemaChange(String.format("CREATE TABLE %s.%s (pk int PRIMARY KEY, v int)", KEYSPACE, TABLE_TWO));
            IInvokableInstance node2 = cluster.get(2);
            String before = schemaState(node2);
            cluster.setUncaughtExceptionsFilter(t -> t.getMessage() != null && t.getMessage().contains(error));

            // in a push
            long mark = node2.logs().mark();
            cluster.get(1).runOnInstance(() -> {
                Collection<Mutation> mutations = invalidChange();
                for (InetAddressAndPort peer : Gossiper.instance.getLiveMembers())
                {
                    if (!peer.equals(getBroadcastAddressAndPort()))
                        MessagingService.instance().send(Message.out(Verb.SCHEMA_PUSH_REQ, mutations), peer);
                }
            });
            node2.logs().watchFor(mark, error);
            assertEquals(before, schemaState(node2));

            // in a pull from a peer that has the change in its rows
            mark = node2.logs().mark();
            cluster.get(1).runOnInstance(() -> {
                invalidChange().forEach(Mutation::apply);
                Gossiper.instance.addLocalApplicationState(ApplicationState.SCHEMA, StorageService.instance.valueFactory.schema(UUID.randomUUID()));
            });
            node2.logs().watchFor(mark, "Unable to merge schema from");
            assertEquals(before, schemaState(node2));

            // in a pull that replaces the local schema
            Assertions.assertThatThrownBy(() -> node2.runOnInstance(() -> Schema.instance.resetLocalSchema()))
                      .hasMessageContaining("the schema received from other nodes can't be applied");
            assertEquals(before, schemaState(node2));

            // a valid change is then applied
            cluster.coordinator(1).execute(String.format("CREATE TABLE %s.tbl_three (pk int PRIMARY KEY)", KEYSPACE), ConsistencyLevel.ONE);
            await(30).until(() -> node2.callOnInstance(() -> Schema.instance.getTableMetadata(KEYSPACE, "tbl_three") != null));
        }
    }

    private static Collection<Mutation> invalidChange()
    {
        KeyspaceMetadata keyspace = Schema.instance.getKeyspaceMetadata(KEYSPACE);
        TableMetadata one = keyspace.getTableOrViewNullable(TABLE_ONE);
        TableMetadata two = keyspace.getTableOrViewNullable(TABLE_TWO);
        TableMetadata oneAltered = one.unbuild().addRegularColumn("w", Int32Type.instance).build();
        // the second table gets an index whose class doesn't exist
        TableMetadata twoInvalid = two.unbuild().indexes(Indexes.of(unknownClassIndex())).build();
        return SchemaTestUtil.changeMutations(keyspace, keyspace.withSwapped(Tables.of(oneAltered, twoInvalid)), FBUtilities.timestampMicros());
    }

    private static IndexMetadata unknownClassIndex()
    {
        return IndexMetadata.fromSchemaMetadata("unknown_class_idx", IndexMetadata.Kind.CUSTOM,
                                                ImmutableMap.of(IndexTarget.CUSTOM_INDEX_OPTION_NAME, "org.apache.cassandra.index.NoSuchIndex",
                                                                IndexTarget.TARGET_OPTION_NAME, "v"));
    }

    /**
     * The schema version, the digest of the schema rows, and the columns of the tables in the rows, the keyspace
     * metadata, the keyspace instance and the table references.
     */
    private static String schemaState(IInvokableInstance instance)
    {
        return instance.callOnInstance(() -> {
            List<String> state = new ArrayList<>();
            state.add(Schema.instance.getVersion().toString());
            state.add(SchemaTestUtil.calculateSchemaDigest().toString());
            for (KeyspaceMetadata keyspace : Arrays.asList(SchemaKeyspace.fetchNonSystemKeyspaces().getNullable(KEYSPACE),
                                                           Schema.instance.getKeyspaceMetadata(KEYSPACE),
                                                           Keyspace.open(KEYSPACE).getMetadata()))
                state.add(columns(keyspace.tables));
            state.add(columns(Arrays.asList(Schema.instance.getTableMetadata(KEYSPACE, TABLE_ONE),
                                            Schema.instance.getTableMetadata(KEYSPACE, TABLE_TWO))));
            return state.toString();
        });
    }

    private static String columns(Iterable<TableMetadata> tables)
    {
        StringBuilder columns = new StringBuilder();
        for (TableMetadata table : tables)
        {
            for (ColumnMetadata column : table.columns())
                columns.append(table.name).append('.').append(column.name).append(' ').append(column.type.asCQL3Type()).append(';');
        }
        return columns.toString();
    }

    /**
     * A node builds a new view once its peers have the view, so that they can take the rows it sends them, also when
     * it updates its schema version late.
     */
    @Test
    public void viewBuildWaitsForPeersToHaveTheView() throws Throwable
    {
        int rows = 100;
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(c -> c.with(GOSSIP, NETWORK)
                                                             .set("materialized_views_enabled", true))
                                           .withInstanceInitializer(DelayedVersionUpdate::install)
                                           .start(), 1))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int)"));
            // keyed by v, half of the view's rows are on the other node than their base row
            for (int i = 0; i < rows; i++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (?, ?)"), ConsistencyLevel.ALL, i, rows + i);

            cluster.get(1).runOnInstance(() -> DelayedVersionUpdate.enabled = true);
            cluster.coordinator(1).execute(withKeyspace("CREATE MATERIALIZED VIEW %s.mv AS SELECT k, v FROM %<s.tbl " +
                                                        "WHERE v IS NOT NULL AND k IS NOT NULL PRIMARY KEY (v, k)"), ConsistencyLevel.ONE);
            for (IInvokableInstance instance : cluster)
            {
                await(60).until(() -> isViewBuilt(instance));
                assertEquals(0, instance.logs().grep("Failed to get schema to converge|UnknownTableException").getResult().size());
            }
            // the rows for the other node are written asynchronously
            await(60).until(() -> cluster.coordinator(1).execute(withKeyspace("SELECT k FROM %s.mv"), ConsistencyLevel.ALL).length == rows);
        }
    }

    /**
     * While a peer doesn't have the schema, the builds queued in other keyspaces don't hold up a schema change for the
     * wait of each of their tasks.
     */
    @Test
    public void schemaChangeWhileViewBuildsWaitForPeers() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withTokenCount(16)
                                           .withConfig(c -> c.with(GOSSIP, NETWORK)
                                                             .set("materialized_views_enabled", true))
                                           .start(), 1))
        {
            cluster.schemaChange("CREATE KEYSPACE other WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
            for (String keyspace : new String[]{ KEYSPACE, "other" })
                cluster.schemaChange("CREATE TABLE " + keyspace + ".tbl (k int PRIMARY KEY, v int)");

            // applied on the first node only
            IInvokableInstance node = cluster.get(1);
            String view = "CREATE MATERIALIZED VIEW %s AS SELECT k, v FROM %s.tbl WHERE v IS NOT NULL AND k IS NOT NULL PRIMARY KEY (v, k)";
            node.schemaChangeInternal(String.format(view, KEYSPACE + ".mv", KEYSPACE));
            node.schemaChangeInternal(String.format(view, "other.mv1", "other"));
            // stops the build of mv1, queued behind the one in the first keyspace
            long start = System.nanoTime();
            node.schemaChangeInternal(String.format(view, "other.mv2", "other"));
            assertTrue(System.nanoTime() - start < TimeUnit.MINUTES.toNanos(1));
            await(60).until(() -> isViewBuilt(node));
            assertEquals(1, node.logs().grep("Failed to get schema to converge before building view " + KEYSPACE + ".mv").getResult().size());
        }
    }

    private static ConditionFactory await(int seconds)
    {
        return Awaitility.await().atMost(ofSeconds(seconds)).pollDelay(ofSeconds(1));
    }

    private static boolean checkTablesPropagated(IInvokableInstance instance, boolean one, boolean two)
    {
        return instance.callOnInstance(() -> {
            return (Schema.instance.getTableMetadata(KEYSPACE, TABLE_ONE) != null ^ !one)
                   && (Schema.instance.getTableMetadata(KEYSPACE, TABLE_TWO) != null ^ !two);
        });
    }

    private static boolean isViewBuilt(IInvokableInstance node)
    {
        return node.executeInternal("SELECT view_name FROM system.built_views WHERE keyspace_name = ? AND view_name = 'mv'", KEYSPACE).length == 1;
    }

    public static class DelayedVersionUpdate
    {
        static volatile boolean enabled = false;

        public static void install(ClassLoader classLoader, Integer num)
        {
            if (num != 1)
                return;

            new ByteBuddy().rebase(Schema.class)
                           .method(named("updateVersion"))
                           .intercept(MethodDelegation.to(DelayedVersionUpdate.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
        }

        @SuppressWarnings("unused")
        public static void updateVersion(UUID version, @SuperCall Callable<Void> zuper) throws Exception
        {
            // update the schema version, and gossip it, after the build of a new view has started
            if (enabled)
            {
                enabled = false;
                Uninterruptibles.sleepUninterruptibly(3, TimeUnit.SECONDS);
            }
            zuper.call();
        }
    }
}
