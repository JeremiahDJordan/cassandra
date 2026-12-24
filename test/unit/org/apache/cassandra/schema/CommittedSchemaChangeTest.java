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
package org.apache.cassandra.schema;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.Duration;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.restrictions.IndexRestrictions;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.metrics.CassandraMetricsRegistry;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.membership.NodeVersion;
import org.apache.cassandra.tcm.transformations.AlterSchema;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Schema changes that DataStax's own rules refuse where a statement is submitted, but that Apache Cassandra or a
 * node with another configuration accepts: committed to the metadata log, e.g. by an Apache Cassandra node, they apply.
 */
public class CommittedSchemaChangeTest extends CQLTester
{
    @Test
    public void testDurationInSetElement() throws Throwable
    {
        createTableName();
        assertAppliedOnlyWhenCommitted("CREATE TABLE %s (pk int PRIMARY KEY, s set<frozen<tuple<duration, int>>>)",
                                       "duration types are not supported within non-frozen sets");

        execute("INSERT INTO %s (pk, s) VALUES (0, {(1d, 0)})");
        assertRows(execute("SELECT pk FROM %s WHERE pk = 0"), row(0));
    }

    @Test
    public void testDurationInMapKeyOfNewColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int)");
        assertAppliedOnlyWhenCommitted("ALTER TABLE %s ADD m map<frozen<tuple<duration, int>>, int>",
                                       "duration types are not supported within non-frozen map keys");

        execute("INSERT INTO %s (pk, m) VALUES (0, {(1d, 0): 1})");
        assertRows(execute("SELECT m FROM %s WHERE pk = 0"), row(map(tuple(Duration.from("1d"), 0), 1)));
    }

    @Test
    public void testNonFloatVector() throws Throwable
    {
        createTableName();
        assertAppliedOnlyWhenCommitted("CREATE TABLE %s (pk int PRIMARY KEY, v vector<bigint, 2>)",
                                       "vectors may only use float");

        execute("INSERT INTO %s (pk, v) VALUES (0, [1, 2])");
        assertRows(execute("SELECT v FROM %s WHERE pk = 0"), row(Arrays.asList(1L, 2L)));
    }

    @Test
    public void testNonFloatVectorInCollection() throws Throwable
    {
        createTableName();
        assertAppliedOnlyWhenCommitted("CREATE TABLE %s (pk int PRIMARY KEY, l frozen<list<vector<bigint, 2>>>)",
                                       "vectors may only use float");
    }

    @Test
    public void testNonFloatVectorInType() throws Throwable
    {
        assertAppliedOnlyWhenCommitted("CREATE TYPE " + KEYSPACE + ".non_float (v vector<bigint, 2>)",
                                       "vectors may only use float");
        assertThat(Schema.instance.getKeyspaceMetadata(KEYSPACE).types.getNullable(ByteBufferUtil.bytes("non_float"))).isNotNull();
    }

    @Test
    public void testNonFloatVectorInCustomType() throws Throwable
    {
        createTableName();
        assertAppliedOnlyWhenCommitted("CREATE TABLE %s (pk int PRIMARY KEY, " +
                                       "v 'org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.LongType,2)')",
                                       "vectors may only use float");
    }

    @Test
    public void testFloatVectorOfCustomElement() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v vector<'org.apache.cassandra.db.marshal.FloatType', 2>)");
        execute("INSERT INTO %s (pk, v) VALUES (0, [1, 2])");
        assertRows(execute("SELECT v FROM %s WHERE pk = 0"), row(vectorOf(1f, 2f)));
    }

    @Test
    public void testNonFloatVectorInFunctions() throws Throwable
    {
        String function = "CREATE FUNCTION " + KEYSPACE + ".%s CALLED ON NULL INPUT RETURNS %s LANGUAGE java AS 'return s;'";
        assertAppliedOnlyWhenCommitted(String.format(function, "non_float_arg(s int, v vector<bigint, 2>)", "int"),
                                       "vectors may only use float");
        assertAppliedOnlyWhenCommitted(String.format(function, "non_float_state(s vector<bigint, 2>, v int)", "vector<bigint, 2>"),
                                       "vectors may only use float");
        assertAppliedOnlyWhenCommitted("CREATE FUNCTION " + KEYSPACE + ".non_float_final(s int) CALLED ON NULL INPUT " +
                                       "RETURNS vector<bigint, 2> LANGUAGE java AS 'return null;'",
                                       "vectors may only use float");
        assertAppliedOnlyWhenCommitted("CREATE FUNCTION " + KEYSPACE + ".non_float_to_int(s vector<bigint, 2>) CALLED ON NULL INPUT " +
                                       "RETURNS int LANGUAGE java AS 'return 0;'",
                                       "vectors may only use float");
        schemaChange(String.format(function, "int_state(s int, v int)", "int"));

        String aggregate = "CREATE AGGREGATE " + KEYSPACE + ".%s SFUNC %s STYPE %s";
        assertAppliedOnlyWhenCommitted(String.format(aggregate, "non_float_arg_agg(vector<bigint, 2>)", "non_float_arg", "int"),
                                       "vectors may only use float");
        assertAppliedOnlyWhenCommitted(String.format(aggregate, "non_float_state_agg(int)", "non_float_state", "vector<bigint, 2>") +
                                       " FINALFUNC non_float_to_int",
                                       "vectors may only use float");
        assertAppliedOnlyWhenCommitted(String.format(aggregate, "non_float_final_agg(int)", "int_state", "int") + " FINALFUNC non_float_final",
                                       "vectors may only use float");
    }

    @Test
    public void testCopyOfNonFloatVectorTable() throws Throwable
    {
        createTableName();
        assertAppliedOnlyWhenCommitted("CREATE TABLE %s (pk int PRIMARY KEY, v vector<bigint, 2>)", "vectors may only use float");
        assertAppliedOnlyWhenCommitted("CREATE TABLE %s_copy LIKE %<s", "vectors may only use float");
        assertThat(Schema.instance.getTableMetadata(KEYSPACE, currentTable() + "_copy")).isNotNull();
    }

    @Test
    public void testUnsafeAggressiveSSTableExpiration() throws Throwable
    {
        testCompactionOption("TimeWindowCompactionStrategy", Map.of("unsafe_aggressive_sstable_expiration", "true"),
                             "unsafe_aggressive_sstable_expiration is requested but not allowed");
    }

    @Test
    public void testAdaptiveCompactionOption() throws Throwable
    {
        testCompactionOption("UnifiedCompactionStrategy", Map.of("adaptive_min_scaling_parameter", "-5"),
                             "Properties specified [adaptive_min_scaling_parameter] are not understood by UnifiedCompactionStrategy");
    }

    @Test
    public void testTimeBucketWithTabsOfAdaptiveController() throws Throwable
    {
        testCompactionOption("UnifiedCompactionStrategy", Map.of("adaptive", "true", "scaling_parameters", "T4\tevery\t1d"),
                             "Scaling parameter T4\tevery\t1d must match");
    }

    /** Compaction options that this node refuses, but not a node with other system properties. */
    private void testCompactionOption(String strategy, Map<String, String> options, String message) throws Throwable
    {
        StringBuilder compaction = new StringBuilder(" WITH compaction = {'class': '").append(strategy).append('\'');
        options.forEach((option, value) -> compaction.append(String.format(", '%s': '%s'", option, value)));
        compaction.append('}');
        createTableName();
        assertAppliedOnlyWhenCommitted("CREATE TABLE %s (pk int PRIMARY KEY)" + compaction, message);
        assertAppliedOnlyWhenCommitted("CREATE TABLE %s_copy LIKE %<s", message);

        createTable("CREATE TABLE %s (pk int PRIMARY KEY)");
        assertAppliedOnlyWhenCommitted("ALTER TABLE %s" + compaction, message);
        assertThat(currentTableMetadata().params.compaction.options()).containsAllEntriesOf(options);
    }

    /**
     * Apache Cassandra creates SAI indexes on the keys, values and entries of frozen collections (CASSANDRA-18492):
     * committed ones are built and serve queries.
     */
    @Test
    public void testSAIIndexesOnFrozenCollectionElements() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, fm frozen<map<int, text>>, fs frozen<set<int>>)");
        execute("INSERT INTO %s (pk, fm, fs) VALUES (0, {1: 'a'}, {2})");
        flush();

        commit("CREATE INDEX ON %s(KEYS(fm)) USING 'sai'");
        commit("CREATE INDEX ON %s(VALUES(fm)) USING 'sai'");
        commit("CREATE INDEX ON %s(ENTRIES(fm)) USING 'sai'");
        commit("CREATE INDEX ON %s(VALUES(fs)) USING 'sai'");
        assertThat(indexNames()).hasSize(4);
        waitForTableIndexesQueryable();

        execute("INSERT INTO %s (pk, fm, fs) VALUES (1, {4: 'b'}, {5})");
        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT pk FROM %s WHERE fm CONTAINS KEY 1"), row(0));
            assertRows(execute("SELECT pk FROM %s WHERE fm CONTAINS 'b'"), row(1));
            assertRows(execute("SELECT pk FROM %s WHERE fm[1] = 'a'"), row(0));
            assertRows(execute("SELECT pk FROM %s WHERE fs CONTAINS 5"), row(1));
        });
    }

    /**
     * Apache Cassandra creates SAI indexes on the vector elements of a collection, frozen or not, which this node's SAI
     * can't search: they're unavailable, and the table is written, flushed and read as without them.
     */
    @Test
    public void testSAIIndexesOnVectorElements() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, l list<vector<float, 2>>, fl frozen<list<vector<float, 2>>>)");
        assertAppliedOnlyWhenCommitted("CREATE INDEX ON %s(VALUES(l)) USING 'sai'", "whose values are vectors");
        assertAppliedOnlyWhenCommitted("CREATE INDEX ON %s(VALUES(fl)) USING 'sai'", "whose values are vectors");
        assertUnavailable(indexNames());
        assertThat(indexNames()).hasSize(2);
        // they don't keep the table from writing its SAI files in a version without vector support
        assertThat(Version.AA.firstUnwritableIndex(currentTableMetadata(), Collections.emptyList())).isNull();

        execute("INSERT INTO %s (pk, l, fl) VALUES (0, [[1.0, 2.0]], [[1.0, 2.0]])");
        execute("INSERT INTO %s (pk, l, fl) VALUES (1, [[3.0, 4.0]], [[3.0, 4.0]])");
        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT pk FROM %s WHERE l CONTAINS [1.0, 2.0] ALLOW FILTERING"), row(0));
            assertRows(execute("SELECT pk FROM %s WHERE fl CONTAINS [3.0, 4.0] ALLOW FILTERING"), row(1));
        });
    }

    /** Apache Cassandra creates full SAI indexes of non-frozen collections, which this node's SAI can't serve. */
    @Test
    public void testFullSAIIndexOnNonFrozenCollection() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, s set<int>)");
        execute("INSERT INTO %s (pk, s) VALUES (0, {1})");
        execute("INSERT INTO %s (pk, s) VALUES (1, {2})");
        assertAppliedOnlyWhenCommitted("CREATE INDEX ON %s(FULL(s)) USING 'sai'", "can only be created on frozen collections");
        assertUnavailable(indexNames());
        beforeAndAfterFlush(() -> assertRows(execute("SELECT pk FROM %s WHERE s CONTAINS 1 ALLOW FILTERING"), row(0)));

        String index = indexNames().iterator().next();
        assertThatThrownBy(() -> execute("SELECT pk FROM %s WHERE expr(" + index + ", '1')"))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessage(String.format(IndexRestrictions.UNAVAILABLE_INDEX, index));
    }

    /**
     * An SAI index that this node can't serve, committed while another index of its table builds, stays unavailable
     * through the later schema changes of the table, and leaves nothing once dropped, or once its table is.
     */
    @Test
    public void testUnavailableSAIIndexAcrossSchemaChanges() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int, s set<int>, l list<int>)");
        Injections.Barrier build = Injections.newBarrier("hold_initial_build", 2, false)
                                             .add(InvokePointBuilder.newInvokePoint()
                                                                    .onClass(StorageAttachedIndex.class)
                                                                    .onMethod("startInitialBuild"))
                                             .build();
        Injections.inject(build);
        try
        {
            schemaChange(formatQuery("CREATE INDEX v_idx ON %s(v) USING 'sai'"));
            waitForAssert(() -> assertThat(build.getCount()).isEqualTo(1));
            assertAppliedOnlyWhenCommitted("CREATE INDEX s_idx ON %s(FULL(s)) USING 'sai'", "can only be created on frozen collections");
            schemaChange(formatQuery("ALTER TABLE %s ADD x int"));
            assertUnavailable("s_idx");
        }
        finally
        {
            build.countDown();
            Injections.deleteAll();
        }
        waitForIndexQueryable("v_idx");
        assertUnavailable("s_idx");
        // as an in-place upgrade from Apache Cassandra, which built the index, leaves it
        SystemKeyspace.setIndexBuilt(KEYSPACE, "s_idx");

        schemaChange("DROP INDEX " + KEYSPACE + ".s_idx");
        assertDropped("s_idx");

        assertAppliedOnlyWhenCommitted("CREATE INDEX l_idx ON %s(FULL(l)) USING 'sai'", "can only be created on frozen collections");
        assertUnavailable("l_idx");
        SystemKeyspace.setIndexBuilt(KEYSPACE, "l_idx");
        dropTable("DROP TABLE %s");
        assertDropped("l_idx");
    }

    @Test
    public void testRenameToDroppedColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");
        execute("ALTER TABLE %s DROP v");
        assertAppliedOnlyWhenCommitted("ALTER TABLE %s RENAME ck TO v",
                                       "a dropped column with that name exists");

        assertThat(currentTableMetadata().getColumn(ColumnIdentifier.getInterned("v", true)).isClusteringColumn()).isTrue();
    }

    @Test
    public void testVectorIndexOnVersionWithoutVectors() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, n int, v vector<float, 2>)");
        SAIUtil.setCurrentVersion(Version.AA);
        try
        {
            createIndex("CREATE CUSTOM INDEX ON %s(n) USING 'StorageAttachedIndex'");
            execute("INSERT INTO %s (pk, n, v) VALUES (0, 0, [1.0, 2.0])");
            flush();
            assertAppliedOnlyWhenCommitted("CREATE CUSTOM INDEX v_idx ON %s(v) USING 'StorageAttachedIndex'",
                                           "does not support vector indexes");
            assertThat(currentTableMetadata().indexes.has("v_idx")).isTrue();
            // the later schema changes of the table don't check the index again
            schemaChange(formatQuery("ALTER TABLE %s ADD x int"));
        }
        finally
        {
            SAIUtil.setCurrentVersion(Version.LATEST);
        }
    }

    private Set<String> indexNames()
    {
        return currentTableMetadata().indexes.stream().map(index -> index.name).collect(Collectors.toSet());
    }

    /** The committed indexes are unavailable: no instance, nothing writes or builds them, and their status says so. */
    private void assertUnavailable(Collection<String> names)
    {
        names.forEach(this::assertUnavailable);
    }

    private void assertUnavailable(String name)
    {
        assertThat(currentTableMetadata().indexes.has(name)).isTrue();
        assertThat(getCurrentColumnFamilyStore().indexManager.getIndexByName(name)).isNull();
        assertThat(indexStatus(name)).isEqualTo(Index.Status.BUILD_FAILED);
        assertThat(indexMetrics(name)).isEmpty();
    }

    private static void assertDropped(String name)
    {
        assertThat(indexStatus(name)).isEqualTo(Index.Status.UNKNOWN);
        assertThat(indexMetrics(name)).isEmpty();
        assertThat(SystemKeyspace.isIndexBuilt(KEYSPACE, name)).isFalse();
    }

    private static Index.Status indexStatus(String name)
    {
        return IndexStatusManager.instance.getIndexStatus(FBUtilities.getBroadcastAddressAndPort(), KEYSPACE, name);
    }

    private static List<String> indexMetrics(String name)
    {
        return CassandraMetricsRegistry.Metrics.getNames()
                                               .stream()
                                               .filter(metric -> metric.contains('.' + name + '.'))
                                               .collect(Collectors.toList());
    }

    private void assertAppliedOnlyWhenCommitted(String query, String message)
    {
        String cql = formatQuery(query);
        assertThatThrownBy(() -> schemaChange(cql)).hasStackTraceContaining(message);
        commit(query);
    }

    /** Commits the schema change without the coordinator's checks, as an Apache Cassandra node would. */
    private void commit(String query)
    {
        String cql = formatQuery(query);
        SchemaTransformation transformation = (SchemaTransformation) QueryProcessor.getStatement(cql, ClientState.forInternalCalls(KEYSPACE));
        ClusterMetadataService.instance().commit(new AlterSchema(transformation));
        assertSnapshotReadable();
    }

    /** A snapshot of the cluster metadata with the committed change, as a node reads one when it starts or catches up. */
    private static void assertSnapshotReadable()
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            ClusterMetadata.serializer.serialize(metadata, out, NodeVersion.CURRENT_METADATA_VERSION);
            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), true))
            {
                assertThat(ClusterMetadata.serializer.deserialize(in, NodeVersion.CURRENT_METADATA_VERSION).schema)
                .isEqualTo(metadata.schema);
            }
        }
        catch (IOException e)
        {
            throw new AssertionError(e);
        }
    }
}
