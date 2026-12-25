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

import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.awaitility.Awaitility;
import org.junit.Test;

import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.index.internal.composites.CompositesSearcher;
import org.apache.cassandra.index.internal.composites.RegularColumnIndex;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.SchemaTestUtil;
import org.apache.cassandra.schema.SchemaTransformation;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.transformations.AlterSchema;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * An index that another node committed to the metadata log and this one can't serve, such as Apache Cassandra's full SAI
 * index of a non-frozen collection, is unavailable on this node, which tells its peers so, also after a restart.
 */
@RequiresClusterMetadataService
public class UnavailableIndexTest extends TestBaseImpl
{
    @Test
    public void testFullIndexOnNonFrozenCollection() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2).withConfig(config -> config.with(GOSSIP, NETWORK)).start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (pk int PRIMARY KEY, s set<int>, v int)"));
            cluster.schemaChange(withKeyspace("CREATE INDEX v_idx ON %s.t (v) USING 'sai'"));
            String index = withKeyspace("CREATE INDEX s_idx ON %s.t(FULL(s)) USING 'sai'");
            String keyspace = KEYSPACE;
            cluster.get(2).runOnInstance(() -> {
                SchemaTransformation transformation = (SchemaTransformation) QueryProcessor.getStatement(index, ClientState.forInternalCalls(keyspace));
                ClusterMetadataService.instance().commit(new AlterSchema(transformation));
            });
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (pk, s, v) VALUES (0, {1}, 1)"), ConsistencyLevel.ALL);
            assertUnavailable(cluster);

            for (IInvokableInstance instance : cluster)
            {
                instance.shutdown().get();
                instance.startup();
            }
            assertUnavailable(cluster);
            cluster.forEach(instance -> instance.flush(KEYSPACE));
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT pk FROM %s.t WHERE s CONTAINS 1 ALLOW FILTERING"),
                                                      ConsistencyLevel.ALL),
                       row(0));
            SAIUtil.waitForIndexQueryable(cluster, KEYSPACE, "v_idx", 1);
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT pk FROM %s.t WHERE v = 1 AND s CONTAINS 1 ALLOW FILTERING"),
                                                      ConsistencyLevel.ALL),
                       row(0));
        }
    }

    /**
     * No node has the class of the index, such as after an upgrade from Apache Cassandra.
     */
    @Test
    public void testMissingIndexClass() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2).withConfig(config -> config.with(GOSSIP, NETWORK)).start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TYPE %s.u (a int)"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (pk int PRIMARY KEY, s set<int>, v int, u frozen<u>)"));
            cluster.get(2).runOnInstance(() -> SchemaTestUtil.submit(metadata -> {
                KeyspaceMetadata keyspace = metadata.schema.getKeyspaceMetadata(KEYSPACE);
                TableMetadata table = keyspace.getTableNullable("t");
                IndexMetadata index = IndexMetadata.fromSchemaMetadata("s_idx", IndexMetadata.Kind.CUSTOM,
                                                                       Map.of(IndexTarget.CUSTOM_INDEX_OPTION_NAME, "org.apache.cassandra.index.sasi.SASIIndex",
                                                                              IndexTarget.TARGET_OPTION_NAME, "values(s)"));
                return metadata.schema.getKeyspaces().withAddedOrUpdated(keyspace.withSwapped(keyspace.tables.withSwapped(table.withSwapped(table.indexes.with(index)))));
            }));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (pk, s) VALUES (0, {1})"), ConsistencyLevel.ALL);
            assertUnavailable(cluster);

            for (IInvokableInstance instance : cluster)
            {
                instance.shutdown().get();
                instance.startup();
            }
            assertUnavailable(cluster);
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT pk FROM %s.t WHERE s CONTAINS 1 ALLOW FILTERING"),
                                                      ConsistencyLevel.ALL),
                       row(0));
            assertThatThrownBy(() -> cluster.coordinator(1).execute(withKeyspace("SELECT pk FROM %s.t WHERE s CONTAINS 1"), ConsistencyLevel.ALL))
            .hasMessageContaining("ALLOW FILTERING");
            cluster.get(1).nodetoolResult("rebuild_index", KEYSPACE, "t", "s_idx").asserts().failure().errorContains("Index s_idx isn't available on this node");

            cluster.schemaChange(withKeyspace("ALTER TABLE %s.t ADD w int"));
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.t ALTER v CHECK v > 0"));
            cluster.schemaChange(withKeyspace("CREATE INDEX v_idx ON %s.t (v) USING 'sai'"));
            cluster.schemaChange(withKeyspace("ALTER TYPE %s.u ADD b int"));
            cluster.schemaChange(withKeyspace("ALTER KEYSPACE %s WITH durable_writes = false"));
            assertThatThrownBy(() -> cluster.schemaChange(withKeyspace("ALTER TABLE %s.t DROP s"))).hasMessageContaining("dependent secondary indexes (s_idx)");
            assertUnavailable(cluster);
            cluster.schemaChange(withKeyspace("DROP INDEX %s.s_idx"));
        }
    }

    /**
     * Only the first node has the class of the index, until the second one restarts with it.
     */
    @Test
    public void testIndexClassInstalledLater() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(config -> config.with(GOSSIP, NETWORK))
                                           .addInstanceInitializer((classLoader, threadGroup, num, generation) -> {
                                               if (num == 2 && generation == 0)
                                                   MissingIndexClass.install(classLoader);
                                           })
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (pk int PRIMARY KEY, v int)"));
            cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX v_idx ON %s.t (v) USING '" + InstalledIndex.class.getName() + "'"));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (pk, v) VALUES (0, 1)"), ConsistencyLevel.ALL);
            SAIUtil.assertIndexBuildFailed(cluster.get(1), cluster.get(2), KEYSPACE, "v_idx");

            String query = withKeyspace("SELECT pk FROM %s.t WHERE v = 1");
            assertRows(cluster.coordinator(1).execute(query, ConsistencyLevel.ONE), row(0));
            assertThatThrownBy(() -> cluster.coordinator(1).execute(query, ConsistencyLevel.ALL)).hasMessageContaining("INDEX_NOT_AVAILABLE");
            assertThatThrownBy(() -> cluster.coordinator(2).execute(query, ConsistencyLevel.ONE)).hasMessageContaining("ALLOW FILTERING");

            cluster.get(2).flush(KEYSPACE);
            cluster.get(2).shutdown().get();
            cluster.get(2).startup();
            Awaitility.await().atMost(60, TimeUnit.SECONDS).until(() -> SAIUtil.isIndexQueryable(cluster.get(2), KEYSPACE, "t", "v_idx"));
            assertRows(cluster.get(2).executeInternal(query), row(0));
        }
    }

    public static class InstalledIndex extends RegularColumnIndex
    {
        public InstalledIndex(ColumnFamilyStore baseCfs, IndexMetadata indexDef)
        {
            super(baseCfs, indexDef);
        }

        @Override
        public Searcher searcherFor(ReadCommand command)
        {
            return new CompositesSearcher(command, command.rowFilter().expressions().get(0), this);
        }
    }

    public static class MissingIndexClass
    {
        static void install(ClassLoader classLoader)
        {
            new ByteBuddy().rebase(SecondaryIndexManager.class)
                           .method(named("loadIndexClass"))
                           .intercept(MethodDelegation.to(MissingIndexClass.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
        }

        public static Class<? extends Index> loadIndexClass(String className, @SuperCall Callable<Class<? extends Index>> zuper) throws Exception
        {
            if (className.equals(InstalledIndex.class.getName()))
                throw new ConfigurationException("Unable to find Index class '" + className + '\'');
            return zuper.call();
        }
    }

    private static void assertUnavailable(Cluster cluster)
    {
        for (IInvokableInstance node : cluster)
            node.runOnInstance(() -> assertThat(Keyspace.open(KEYSPACE).getColumnFamilyStore("t").indexManager.getIndexByName("s_idx")).isNull());
        Awaitility.await().dontCatchUncaughtExceptions().atMost(60, TimeUnit.SECONDS).untilAsserted(() -> {
            for (IInvokableInstance coordinator : cluster)
                for (IInvokableInstance replica : cluster)
                    SAIUtil.assertIndexBuildFailed(coordinator, replica, KEYSPACE, "s_idx");
        });
    }
}
