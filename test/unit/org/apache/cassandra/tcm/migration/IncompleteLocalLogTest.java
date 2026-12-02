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
package org.apache.cassandra.tcm.migration;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.UUID;

import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;
import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.schema.DistributedMetadataLogKeyspace;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.Transformation;
import org.apache.cassandra.tcm.log.SystemKeyspaceStorage;
import org.apache.cassandra.tcm.membership.Location;
import org.apache.cassandra.tcm.membership.NodeAddresses;
import org.apache.cassandra.tcm.membership.NodeVersion;
import org.apache.cassandra.tcm.transformations.cms.Initialize;
import org.apache.cassandra.tcm.transformations.cms.PreInitialize;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.cql3.QueryProcessor.executeInternal;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

@RunWith(BMUnitRunner.class)
public class IncompleteLocalLogTest
{
    public static volatile boolean failRemoval;
    private static final Epoch INITIALIZE_EPOCH = Epoch.FIRST.nextEpoch();
    private static InetAddressAndPort self;
    private static InetAddressAndPort other;

    @BeforeClass
    public static void setUpClass() throws Exception
    {
        ServerTestUtils.prepareServerNoRegister();
        // as during startup, which keeps a compaction from purging the discard's tombstones before the replay
        Keyspace.open(SchemaConstants.SYSTEM_KEYSPACE_NAME).getColumnFamilyStore(SystemKeyspace.METADATA_LOG).disableAutoCompaction();
        self = FBUtilities.getBroadcastAddressAndPort();
        other = InetAddressAndPort.getByName("127.0.0.9");
    }

    @After
    public void cleanUp()
    {
        new SystemKeyspaceStorage().truncate();
        for (String table : new String[]{ SystemKeyspace.SNAPSHOT_TABLE_NAME, SystemKeyspace.PAXOS })
            Keyspace.open(SchemaConstants.SYSTEM_KEYSPACE_NAME).getColumnFamilyStore(table).truncateBlockingWithoutSnapshot();
    }

    @Test
    public void testRead()
    {
        assertEquals(StartupAdmission.LocalLog.NONE, IncompleteLocalLog.read().log);

        insertPreInitialize(self);
        IncompleteLocalLog.Contents contents = IncompleteLocalLog.read();
        assertEquals(StartupAdmission.LocalLog.INCOMPLETE, contents.log);
        assertTrue(contents.lonePreInitialize);
        assertEquals(self, contents.initiator);
        assertTrue(SystemKeyspaceStorage.hasAnyEpoch());

        insertInitialize(self);
        assertEquals(StartupAdmission.LocalLog.COMPLETE, IncompleteLocalLog.read().log);

        executeInternal("DELETE FROM system.local_metadata_log WHERE epoch = 1");
        contents = IncompleteLocalLog.read();
        assertEquals(StartupAdmission.LocalLog.INCOMPLETE, contents.log);
        assertFalse(contents.lonePreInitialize);
        assertEquals(Collections.singleton(self), contents.initializedMembers);

        SystemKeyspace.storeSnapshot(Epoch.create(5), ByteBufferUtil.bytes(0));
        assertEquals(StartupAdmission.LocalLog.COMPLETE, IncompleteLocalLog.read().log);
    }

    @Test
    public void testLonePreInitializeWithoutTransformation()
    {
        executeInternal("INSERT INTO system.local_metadata_log (epoch, kind) VALUES (1, 0)");
        IncompleteLocalLog.Contents contents = IncompleteLocalLog.read();
        assertEquals(StartupAdmission.LocalLog.INCOMPLETE, contents.log);
        assertTrue(contents.lonePreInitialize);
        assertNull(contents.initiator);
        assertThat(IncompleteLocalLog.refusal(contents, true)).contains("which names no node")
                                                              .contains("catches up from the cluster metadata log");
    }

    @Test
    public void testRefusalByRole()
    {
        String unsafeBootOnce = "once with -Dcassandra.unsafe_boot_with_clustermetadata=<the dump's file> and remove the property afterwards";
        insertPreInitialize(self);
        IncompleteLocalLog.Contents initiator = IncompleteLocalLog.read();
        assertThat(IncompleteLocalLog.refusal(initiator, true)).contains("started by " + self)
                                                               .contains("nodetool cms describe")
                                                               .contains(unsafeBootOnce)
                                                               .contains("-Dcassandra.discard_incomplete_cms_initialization=true")
                                                               .contains("If another node that took part hasn't restarted since, it still waits for this attempt")
                                                               .contains("nodetool cms abortinitialization --initiator " + self + "` once, on one such node");
        // on first boot the other voters have no JMX until they have started
        assertThat(IncompleteLocalLog.refusal(initiator, false)).contains(unsafeBootOnce)
                                                                .contains("-Dcassandra.discard_incomplete_cms_initialization=true")
                                                                .contains("restart the other nodes")
                                                                .doesNotContain("abortinitialization");

        cleanUp();
        insertPreInitialize(other);
        assertThat(IncompleteLocalLog.refusal(IncompleteLocalLog.read(), true)).contains("started by " + other)
                                                                               .contains("catches up from the cluster metadata log")
                                                                               .doesNotContain("discard_incomplete_cms_initialization");

        cleanUp();
        insertInitialize(self);
        assertThat(IncompleteLocalLog.refusal(IncompleteLocalLog.read(), true)).contains("entries after epoch 1 without epoch 1")
                                                                               .contains("keep this node down")
                                                                               .contains(unsafeBootOnce)
                                                                               .doesNotContain("catches up from the cluster metadata log")
                                                                               .doesNotContain("discard_incomplete_cms_initialization");

        cleanUp();
        insertInitialize(other);
        assertThat(IncompleteLocalLog.refusal(IncompleteLocalLog.read(), true)).contains("catches up from the cluster metadata log")
                                                                               .doesNotContain("keep this node down");

        // an INITIALIZE_CMS entry that can't be read gives the steps of both roles
        cleanUp();
        insertEntry(INITIALIZE_EPOCH, Transformation.Kind.INITIALIZE_CMS, ByteBufferUtil.bytes(0));
        assertThat(IncompleteLocalLog.refusal(IncompleteLocalLog.read(), true)).contains("If this node started the initialization")
                                                                               .contains("keep this node down")
                                                                               .contains("catches up from the cluster metadata log");
    }

    @Test
    public void testRefusalAfterReplay()
    {
        // the discard runs before the replay, so it still recovers this node's lone entry
        insertPreInitialize(self);
        assertTrue(IncompleteLocalLog.recoverableWithKeptSegments(IncompleteLocalLog.read()));
        assertThat(IncompleteLocalLog.refusalAfterReplay(IncompleteLocalLog.read())).contains("-Dcassandra.discard_incomplete_cms_initialization=true");

        // moving the sstables aside leaves the kept segments to restore the log
        cleanUp();
        insertPreInitialize(other);
        assertFalse(IncompleteLocalLog.recoverableWithKeptSegments(IncompleteLocalLog.read()));
        assertThat(IncompleteLocalLog.refusalAfterReplay(IncompleteLocalLog.read())).contains("started by " + other)
                                                                                    .contains("replace this node with the ordinary procedure")
                                                                                    .doesNotContain("aside");

        cleanUp();
        insertInitialize(self);
        assertThat(IncompleteLocalLog.refusalAfterReplay(IncompleteLocalLog.read())).contains("entries after epoch 1 without epoch 1")
                                                                                    .contains("replace this node with the ordinary procedure")
                                                                                    .contains("keep this node down")
                                                                                    .doesNotContain("aside");
    }

    @Test
    public void testDiscard() throws Exception
    {
        insertPreInitialize(self);
        // a proposal this node accepted
        executeInternal("INSERT INTO system.paxos (row_key, cf_id, proposal_ballot, proposal_version) VALUES (?, ?, now(), 1)",
                        LongType.instance.decompose(INITIALIZE_EPOCH.getEpoch()), DistributedMetadataLogKeyspace.LOG_TABLE_ID.asUUID());
        executeInternal("INSERT INTO system_schema.keyspaces (keyspace_name, durable_writes) VALUES (?, true)", SchemaConstants.METADATA_KEYSPACE_NAME);
        executeInternal("INSERT INTO system_schema.tables (keyspace_name, table_name, id) VALUES (?, ?, ?)",
                        SchemaConstants.METADATA_KEYSPACE_NAME, DistributedMetadataLogKeyspace.TABLE_NAME, UUID.randomUUID());
        File data = new File(DatabaseDescriptor.getAllDataFileLocations()[0], SchemaConstants.METADATA_KEYSPACE_NAME);
        new File(data, DistributedMetadataLogKeyspace.TABLE_NAME + "-" + DistributedMetadataLogKeyspace.LOG_TABLE_ID.toHexString()).createDirectoriesIfNotExists();

        long beforeDiscard = FBUtilities.timestampMicros();
        IncompleteLocalLog.discard(IncompleteLocalLog.read());

        assertEquals(StartupAdmission.LocalLog.NONE, IncompleteLocalLog.read().log);
        UntypedResultSet.Row paxos = executeInternal("SELECT proposal_ballot, most_recent_commit_at FROM system.paxos WHERE row_key = ? AND cf_id = ?",
                                                     LongType.instance.decompose(INITIALIZE_EPOCH.getEpoch()),
                                                     DistributedMetadataLogKeyspace.LOG_TABLE_ID.asUUID()).one();
        assertFalse(paxos.has("proposal_ballot"));
        assertTrue(paxos.has("most_recent_commit_at"));
        assertTrue(executeInternal("SELECT * FROM system_schema.keyspaces WHERE keyspace_name = ?", SchemaConstants.METADATA_KEYSPACE_NAME).isEmpty());
        assertTrue(executeInternal("SELECT * FROM system_schema.tables WHERE keyspace_name = ?", SchemaConstants.METADATA_KEYSPACE_NAME).isEmpty());
        assertFalse(data.exists());

        // the copies of the discarded rows that replay brings back are shadowed
        insertPreInitialize(self, beforeDiscard);
        insertInitialize(self, beforeDiscard);
        assertEquals(StartupAdmission.LocalLog.NONE, IncompleteLocalLog.read().log);
    }

    @Test
    @BMRule(name = "fail the removal of the metadata keyspace's data",
            targetClass = "org.apache.cassandra.io.util.File",
            targetMethod = "deleteRecursive",
            condition = "org.apache.cassandra.tcm.migration.IncompleteLocalLogTest.failRemoval",
            action = "throw new java.io.UncheckedIOException(new java.io.IOException(\"injected\"))")
    public void testDiscardStoppedPartWay() throws Exception
    {
        insertPreInitialize(self);
        File data = new File(DatabaseDescriptor.getAllDataFileLocations()[0], SchemaConstants.METADATA_KEYSPACE_NAME);
        new File(data, DistributedMetadataLogKeyspace.TABLE_NAME + "-" + DistributedMetadataLogKeyspace.LOG_TABLE_ID.toHexString()).createDirectoriesIfNotExists();
        failRemoval = true;
        try
        {
            assertThatThrownBy(() -> IncompleteLocalLog.discard(IncompleteLocalLog.read())).hasMessageContaining("injected");
        }
        finally
        {
            failRemoval = false;
        }
        // the entry is still there, so the discard runs again
        assertEquals(StartupAdmission.LocalLog.INCOMPLETE, IncompleteLocalLog.read().log);
        IncompleteLocalLog.discard(IncompleteLocalLog.read());
        assertEquals(StartupAdmission.LocalLog.NONE, IncompleteLocalLog.read().log);
        assertFalse(data.exists());
    }

    @Test
    public void testDiscardRefused()
    {
        assertThatThrownBy(() -> IncompleteLocalLog.discard(IncompleteLocalLog.read())).isInstanceOf(StartupException.class)
                                                                                       .hasMessageContaining("holds no incomplete initialization");

        insertPreInitialize(other);
        assertThatThrownBy(() -> IncompleteLocalLog.discard(IncompleteLocalLog.read())).isInstanceOf(StartupException.class)
                                                                                       .hasMessageContaining("naming this node");
        assertEquals(StartupAdmission.LocalLog.INCOMPLETE, IncompleteLocalLog.read().log);

        cleanUp();
        insertInitialize(self);
        assertThatThrownBy(() -> IncompleteLocalLog.discard(IncompleteLocalLog.read())).isInstanceOf(StartupException.class)
                                                                                       .hasMessageContaining("PRE_INITIALIZE_CMS alone");
        assertEquals(StartupAdmission.LocalLog.INCOMPLETE, IncompleteLocalLog.read().log);

        insertPreInitialize(self);
        assertThatThrownBy(() -> IncompleteLocalLog.discard(IncompleteLocalLog.read())).isInstanceOf(StartupException.class)
                                                                                       .hasMessageContaining("holds no incomplete initialization");
        assertEquals(StartupAdmission.LocalLog.COMPLETE, IncompleteLocalLog.read().log);
    }

    private static void insertPreInitialize(InetAddressAndPort initiator)
    {
        insertPreInitialize(initiator, FBUtilities.timestampMicros());
    }

    private static void insertPreInitialize(InetAddressAndPort initiator, long timestamp)
    {
        insertEntry(Epoch.FIRST, Transformation.Kind.PRE_INITIALIZE_CMS,
                    bytes(Transformation.Kind.PRE_INITIALIZE_CMS, PreInitialize.withFirstCMS(initiator, "datacenter1")), timestamp);
    }

    private static void insertInitialize(InetAddressAndPort member)
    {
        insertInitialize(member, FBUtilities.timestampMicros());
    }

    private static void insertInitialize(InetAddressAndPort member, long timestamp)
    {
        ClusterMetadata initialized = new ClusterMetadata(DatabaseDescriptor.getPartitioner()).forceInitializedState(1,
                                                                                                                      new NodeAddresses(member),
                                                                                                                      NodeVersion.CURRENT,
                                                                                                                      new Location("datacenter1", "rack1"));
        insertEntry(INITIALIZE_EPOCH, Transformation.Kind.INITIALIZE_CMS,
                    bytes(Transformation.Kind.INITIALIZE_CMS, new Initialize(initialized)), timestamp);
    }

    private static ByteBuffer bytes(Transformation.Kind kind, Transformation transformation)
    {
        try
        {
            return kind.toVersionedBytes(transformation);
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    private static void insertEntry(Epoch epoch, Transformation.Kind kind, ByteBuffer transformation)
    {
        insertEntry(epoch, kind, transformation, FBUtilities.timestampMicros());
    }

    private static void insertEntry(Epoch epoch, Transformation.Kind kind, ByteBuffer transformation, long timestamp)
    {
        executeInternal("INSERT INTO system.local_metadata_log (epoch, entry_id, transformation, kind) VALUES (?, ?, ?, ?) USING TIMESTAMP ?",
                        epoch.getEpoch(), 1L, transformation, kind.id, timestamp);
    }
}
