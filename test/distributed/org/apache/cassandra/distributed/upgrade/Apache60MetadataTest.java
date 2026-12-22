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

package org.apache.cassandra.distributed.upgrade;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URL;
import java.nio.ByteBuffer;
import java.util.concurrent.TimeUnit;

import org.apache.commons.lang3.ArrayUtils;
import org.junit.Test;

import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.Versions.Version;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.schema.DistributedSchema;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.MetadataSnapshots;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_APACHE_60_DTEST_JAR_DIR;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.upgrade.Apache60UpgradeTest.assertVersions;
import static org.apache.cassandra.distributed.upgrade.Apache60UpgradeTest.restart;
import static org.apache.cassandra.distributed.upgrade.ApacheMixedClusterTestBase.startCluster;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

public class Apache60MetadataTest extends UpgradeTestBase
{
    @Test
    public void testMetadataBytesAcrossTheUpgrade() throws Throwable
    {
        Version apache = dtestJarVersion(TEST_APACHE_60_DTEST_JAR_DIR);
        // Load the encoder below after the jar's own classes, so it calls the Apache serializers on the Apache node.
        URL tests = Apache60MetadataTest.class.getProtectionDomain().getCodeSource().getLocation();
        Version apacheWithTests = new Version(apache.version, ArrayUtils.add(apache.classpath, tests));
        try (UpgradeableCluster cluster = startCluster(2, config -> config.set("user_defined_functions_enabled", true)
                                                                          .set("user_defined_functions_threads_enabled", false)
                                                                          .set("allow_insecure_udfs", true)
                                                                          .set("dynamic_data_masking_enabled", true),
                                                       apacheWithTests, apache))
        {
            IUpgradeableInstance cms = cluster.get(1);
            IUpgradeableInstance peer = cluster.get(2);
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            cluster.schemaChange(withKeyspace("CREATE TYPE %s.pair (v tuple<int, text>)"));
            cluster.schemaChange(withKeyspace("CREATE FUNCTION %s.st (state tuple<int, text>, v int) CALLED ON NULL INPUT " +
                                             "RETURNS tuple<int, text> LANGUAGE java AS 'return state;'"));
            cluster.schemaChange(withKeyspace("CREATE AGGREGATE %s.agg (int) SFUNC st STYPE tuple<int, text> INITCOND (0, '')"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v text, pair_value frozen<pair>, " +
                                             "pairs frozen<list<tuple<int, text>>>, t frozen<tuple<int, text>> MASKED WITH mask_replace((0, 'x')))"));
            cms.nodetoolResult("cms", "snapshot").asserts().success();
            restart(cluster, 2, CURRENT_VERSION, "CASSANDRA_6");
            assertVersions(cluster, 10, 10);
            // Compare the schemas each process produced by applying the change. The log entry itself only holds CQL.
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl ADD extra frozen<map<int, tuple<int, text>>>"), false, peer);
            // Table option maps need not have the same iteration order. Omitting frozen prefixes changes the size.
            byte[] schema = schemaBytes(peer);
            assertThat(schema).hasSameSizeAs(schemaBytes(cms));
            assertThat(((IInvokableInstance) cms).callOnInstance(() -> {
                try (DataInputBuffer in = new DataInputBuffer(schema))
                {
                    DistributedSchema received = DistributedSchema.serializer.deserialize(in, org.apache.cassandra.tcm.serialization.Version.V10);
                    return ClusterMetadata.current().schema.equals(received);
                }
                catch (IOException e)
                {
                    throw new UncheckedIOException(e);
                }
            })).isTrue();
            cms.nodetoolResult("cms", "snapshot").asserts().success();

            // Use the Apache process as the reference encoder for the exact same directory, schema and epochs.
            Object[][] snapshots = cms.executeInternal("SELECT snapshot FROM system.metadata_snapshots");
            assertThat(snapshots).isNotEmpty();
            for (Object[] row : snapshots)
            {
                byte[] bytes = ByteBufferUtil.getArray((ByteBuffer) row[0]);
                // DataPlacements serializes a hash map. Apache hashes the replication class and DataStax its
                // name, so the placement order can differ. Cross-read both snapshots and compare directory and schema bytes.
                byte[] apacheBytes = encodeSnapshot(cms, bytes);
                byte[] dataStaxBytes = encodeSnapshot(peer, bytes);
                assertThat(dataStaxBytes).hasSameSizeAs(apacheBytes);
                assertThat(checkSnapshot(cms, bytes, dataStaxBytes)).isEqualTo(checkSnapshot(peer, bytes, apacheBytes));
            }
            restart(cluster, 1, CURRENT_VERSION, "CASSANDRA_6");
            restart(cluster, 1, CURRENT_VERSION, "UPGRADING");
            assertVersions(cluster, 10, 1010);
            checkNewWrites(cluster, "a");
            restart(cluster, 2, CURRENT_VERSION, "UPGRADING");
            assertVersions(cluster, 1010, 1010);
            checkNewWrites(cluster, "b");
            for (int n = 1; n <= 2; n++)
                restart(cluster, n, CURRENT_VERSION, "NONE");
            assertVersions(cluster, 1010, 1010);
            checkNewWrites(cluster, "c");

            peer.nodetoolResult("drain").asserts().success();
            peer.shutdown().get();
            peer.config().set("uuid_sstable_identifiers_enabled", true)
                         .set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false);
            peer.setVersion(apache);
            assertThatThrownBy(() -> peer.startup()).hasStackTraceContaining("Unsupported metadata version (1010)");
        }
    }

    private static byte[] checkSnapshot(IUpgradeableInstance node, byte[] expected, byte[] received)
    {
        return ((IInvokableInstance) node).callOnInstance(() -> {
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                ClusterMetadata metadata = MetadataSnapshots.fromBytes(ByteBuffer.wrap(received));
                ClusterMetadata original = MetadataSnapshots.fromBytes(ByteBuffer.wrap(expected));
                if (metadata.metadataIdentifier != original.metadataIdentifier || !metadata.equals(original))
                    throw new AssertionError("Snapshot contents changed at " + original.epoch);
                Directory.serializer.serialize(metadata.directory, out, org.apache.cassandra.tcm.serialization.Version.V10);
                DistributedSchema.serializer.serialize(metadata.schema, out, org.apache.cassandra.tcm.serialization.Version.V10);
                return ByteBufferUtil.getArray(out.buffer());
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        });
    }

    private static byte[] schemaBytes(IUpgradeableInstance node)
    {
        return ((IInvokableInstance) node).callOnInstance(() -> {
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                DistributedSchema.serializer.serialize(ClusterMetadata.current().schema, out, org.apache.cassandra.tcm.serialization.Version.V10);
                return ByteBufferUtil.getArray(out.buffer());
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        });
    }

    private static byte[] encodeSnapshot(IUpgradeableInstance node, byte[] bytes)
    {
        return ((IInvokableInstance) node).callOnInstance(() -> {
            try
            {
                return ByteBufferUtil.getArray(MetadataSnapshots.toBytes(MetadataSnapshots.fromBytes(ByteBuffer.wrap(bytes))));
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        });
    }

    private static void checkNewWrites(UpgradeableCluster cluster, String column)
    {
        IUpgradeableInstance cms = cluster.get(1);
        long before = latestEpoch(cms, "metadata_snapshots");
        cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl ADD " + column + " int"));
        cms.nodetoolResult("cms", "snapshot").asserts().success();
        await().atMost(1, TimeUnit.MINUTES).until(() -> latestEpoch(cms, "metadata_snapshots") > before);
    }

    private static long latestEpoch(IUpgradeableInstance node, String table)
    {
        long latest = 0;
        for (Object[] row : node.executeInternal("SELECT epoch FROM system." + table))
            latest = Math.max(latest, (long) row[0]);
        return latest;
    }
}
