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

package org.apache.cassandra.service.paxos.uncommitted;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

import com.google.common.collect.Iterators;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.SimpleStatement;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.BufferClustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.marshal.UUIDType;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.PaxosRow;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.paxos.Ballot;
import org.apache.cassandra.service.paxos.PaxosState;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * The Paxos state DSE 6.8.65 and 6.9.26 left in system.paxos, stored with DSE's own messaging versions, is read in every
 * storage compatibility mode, and lightweight transactions run over it.
 */
public class DsePaxosRowsTest extends CQLTester
{
    // the keyspace of the table of DSE 6.9.26's system.paxos sstable
    private static final String DSE_6_9_26_KEYSPACE = "dse_6926";
    // 2026-10-03T12:00:00Z, after the last commit of DSE 6.9.26's sstable and before its first cell expires
    private static final long DSE_6_9_26_READ_AT = 1791028800L;

    @BeforeClass
    public static void setUpNetwork()
    {
        requireNetwork();
    }

    @Before
    public void createDseTables() throws Throwable
    {
        for (String statement : DseFixtures.paxosSchema(1))
            schemaChange(statement.replaceFirst("^CREATE (KEYSPACE|TYPE|TABLE) ", "CREATE $1 IF NOT EXISTS "));
        execute("TRUNCATE lab.lwt");
        execute("TRUNCATE bbtest.t");
        // the fixture's Paxos rows are older than these truncations
        SystemKeyspace.removeTruncationRecord(Schema.instance.getTableMetadata("lab", "lwt").id);
        SystemKeyspace.removeTruncationRecord(Schema.instance.getTableMetadata("bbtest", "t").id);
        Keyspace.open(SchemaConstants.SYSTEM_KEYSPACE_NAME).getColumnFamilyStore(SystemKeyspace.PAXOS).truncateBlocking();
        PaxosState.unsafeReset();
    }

    @After
    public void resetPaxosState()
    {
        PaxosState.unsafeReset();
    }

    @Test
    public void testStoredDecodingVersion()
    {
        for (MessagingService.Version version : MessagingService.Version.values())
            assertEquals(version.value, MessagingService.storedDecodingVersion(version.value));
        assertEquals(MessagingService.VERSION_40, MessagingService.storedDecodingVersion(256));
        assertEquals(MessagingService.VERSION_40, MessagingService.storedDecodingVersion(512));
        for (int version : new int[]{ 768, 1024, 1280, 1536 })
            assertEquals(MessagingService.VERSION_DSE_68, MessagingService.storedDecodingVersion(version));
        for (int version : new int[]{ 257, 1025, 1792, 2304 })
            assertThatThrownBy(() -> MessagingService.storedDecodingVersion(version))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessage("Messaging version " + version + " is not one of DSE 6 (256, 512, 768, 1024, 1280 or 1536)");
    }

    @Test
    public void testIsEmpty() throws Throwable
    {
        PaxosRow emptyRound = firstRow(r -> r.proposalBallot != null);
        PaxosRow lwt = firstRow(r -> r.cfId.equals(DseFixtures.PAXOS_LWT_TABLE_ID));
        DeserializationHelper.Flag local = DeserializationHelper.Flag.LOCAL;
        int dse68 = MessagingService.VERSION_DSE_68;

        assertTrue(PartitionUpdate.PartitionUpdateSerializer.isEmpty(emptyRound.proposal.duplicate(), local, decorate(emptyRound), dse68));
        assertFalse(PartitionUpdate.PartitionUpdateSerializer.isEmpty(lwt.mostRecentCommit.duplicate(), local, decorate(lwt), dse68));
        // DSE's maximum timestamp read as the update's flags
        assertFalse(PartitionUpdate.PartitionUpdateSerializer.isEmpty(emptyRound.proposal.duplicate(), local, decorate(emptyRound), MessagingService.VERSION_40));
    }

    @Test
    public void testDse68Rows() throws Throwable
    {
        testDse68Rows(1024, false);
        testDse68Rows(1536, false);
        testDse68Rows(256, true);
    }

    // the rows of DSE 6.8.65 stored with storedVersion, without DSE 6.8's maximum timestamp in the updates for DSE 6.0
    private void testDse68Rows(int storedVersion, boolean withoutMaxTimestamp) throws Throwable
    {
        Keyspace.open(SchemaConstants.SYSTEM_KEYSPACE_NAME).getColumnFamilyStore(SystemKeyspace.PAXOS).truncateBlocking();
        PaxosState.unsafeReset();
        int committedValues = 0, emptyProposals = 0;
        for (PaxosRow fixture : DseFixtures.paxosRows())
        {
            PaxosRow row = withoutMaxTimestamp ? fixture.withoutMaxTimestamp() : fixture;
            savePaxosRow(row, storedVersion);
            TableMetadata metadata = Schema.instance.getTableMetadata(TableId.fromUUID(row.cfId));
            DecoratedKey key = decorate(row);
            // an hour after the commit, within DSE's TTL
            long nowInSec = TimeUnit.MICROSECONDS.toSeconds(Ballot.fromUuid(row.mostRecentCommitAt).unixMicros()) + 3600;
            PaxosState.Snapshot state = SystemKeyspace.loadPaxosState(key, metadata, nowInSec);

            assertEquals(Ballot.fromUuid(row.mostRecentCommitAt), state.committed.ballot);
            assertEquals(key, state.committed.update.partitionKey());
            if (!state.committed.update.isEmpty())
            {
                List<String> values = committedValues(state.committed.update);
                if (row.cfId.equals(DseFixtures.PAXOS_LWT_TABLE_ID))
                    assertEquals(Collections.singletonList("=2"), values);
                else
                    assertThat(values).hasSize(2).allMatch(v -> v.matches("u[13]=cas-dse-node-[123]\\.lab"));
                committedValues++;
            }
            if (row.proposalBallot != null)
            {
                assertEquals(Ballot.fromUuid(row.proposalBallot), state.accepted.ballot);
                assertTrue(state.accepted.update.isEmpty());
                emptyProposals++;
            }
            else
            {
                assertNull(state.accepted);
            }

            // nothing in progress for the uncommitted tracker and Paxos repair
            PaxosKeyState keyState = PaxosRows.getCommitState(key, paxosRow(key, row.cfId, FBUtilities.nowInSeconds()), null);
            assertTrue(ByteBufferUtil.bytesToHex(row.rowKey) + " is not committed", keyState.committed);
        }
        assertEquals(2, committedValues);
        assertEquals(1, emptyProposals);
    }

    @Test
    public void testDse6926SSTable() throws Throwable
    {
        schemaChange("CREATE KEYSPACE IF NOT EXISTS " + DSE_6_9_26_KEYSPACE + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
        schemaChange("CREATE TABLE IF NOT EXISTS " + DSE_6_9_26_KEYSPACE + ".lwt (id int PRIMARY KEY, v int) WITH ID = " + DseFixtures.PAXOS_DSE_6_9_26_LWT_TABLE_ID);
        TableMetadata metadata = Schema.instance.getTableMetadata(TableId.fromUUID(DseFixtures.PAXOS_DSE_6_9_26_LWT_TABLE_ID));
        ColumnFamilyStore paxos = Keyspace.open(SchemaConstants.SYSTEM_KEYSPACE_NAME).getColumnFamilyStore(SystemKeyspace.PAXOS);
        // the cells expire in October 2026: no compaction may purge them while they are read at an earlier time
        paxos.disableAutoCompaction();
        try
        {
            importDse6926PaxosSSTable(paxos);
            int rows = 0;
            for (UntypedResultSet.Row row : QueryProcessor.executeInternalWithNowInSec("SELECT * FROM system.paxos", DSE_6_9_26_READ_AT))
            {
                ByteBuffer rowKey = row.getBytes("row_key");
                int id = ByteBufferUtil.toInt(rowKey);
                assertEquals(DseFixtures.PAXOS_DSE_6_9_26_VERSION, row.getInt("most_recent_commit_version"));
                DecoratedKey key = metadata.partitioner.decorateKey(rowKey);
                PaxosState.Snapshot state = SystemKeyspace.loadPaxosState(key, metadata, DSE_6_9_26_READ_AT);
                assertEquals(Ballot.fromUuid(row.getUUID("most_recent_commit_at")), state.committed.ballot);
                assertNull(state.accepted);
                // ids 0 to 99 were updated to 2, ids 9001 to 9003 inserted with 1 to 3
                assertEquals(Collections.singletonList("=" + (id < 100 ? 2 : id - 9000)), committedValues(state.committed.update));
                PaxosKeyState keyState = PaxosRows.getCommitState(key, paxosRow(key, DseFixtures.PAXOS_DSE_6_9_26_LWT_TABLE_ID, DSE_6_9_26_READ_AT), null);
                assertTrue(keyState.committed);
                rows++;
            }
            assertEquals(DseFixtures.PAXOS_DSE_6_9_26_ROWS, rows);
        }
        finally
        {
            paxos.truncateBlocking();
            paxos.enableAutoCompaction();
        }
    }

    @Test
    public void testUnknownDseVersion() throws Throwable
    {
        PaxosRow emptyRound = recentRow(r -> r.proposalBallot != null);
        savePaxosRow(emptyRound, 2304);
        DecoratedKey key = decorate(emptyRound);
        TableMetadata metadata = Schema.instance.getTableMetadata(TableId.fromUUID(emptyRound.cfId));
        assertThatThrownBy(() -> SystemKeyspace.loadPaxosState(key, metadata, FBUtilities.nowInSeconds()))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot decode system.paxos.proposal of table " + emptyRound.cfId +
                    ": Messaging version 2304 is not one of DSE 6 (256, 512, 768, 1024, 1280 or 1536)");
        // in progress for the uncommitted tracker and Paxos repair
        PaxosKeyState keyState = PaxosRows.getCommitState(key, paxosRow(key, emptyRound.cfId, FBUtilities.nowInSeconds()), null);
        assertFalse(keyState.committed);
    }

    @Test
    public void testLightweightTransactions() throws Throwable
    {
        PaxosRow lwt = recentRow(r -> r.cfId.equals(DseFixtures.PAXOS_LWT_TABLE_ID));
        PaxosRow emptyRound = recentRow(r -> r.proposalBallot != null);
        savePaxosRow(lwt, 1024);
        savePaxosRow(emptyRound, 1024);
        execute("INSERT INTO lab.lwt (id, v) VALUES (?, 2)", lwt.key());

        assertTrue(executeNet("UPDATE lab.lwt SET v = 3 WHERE id = ? IF v = 2", lwt.key()).wasApplied());
        assertEquals(3, serial("SELECT v FROM lab.lwt WHERE id = " + lwt.key()).one().getInt("v"));
        assertTrue(executeNet("INSERT INTO bbtest.t (id, ck, v) VALUES (?, 'u1', 'x') IF NOT EXISTS", emptyRound.key()).wasApplied());

        // a proposal DSE accepted and didn't commit is completed by a serial read
        PaxosRow committed = recentRow(r -> r.cfId.equals(DseFixtures.PAXOS_COLLECTION_TABLE_ID) && r.proposalBallot == null);
        DseFixtures.Statement proposal = committed.saveCommitAsAcceptedProposal(1024);
        QueryProcessor.executeInternal(proposal.cql, proposal.values);
        DecoratedKey key = decorate(committed);
        assertFalse(PaxosRows.getCommitState(key, paxosRow(key, committed.cfId, FBUtilities.nowInSeconds()), null).committed);
        List<String> read = new ArrayList<>();
        for (com.datastax.driver.core.Row row : serial("SELECT ck, v FROM bbtest.t WHERE id = " + committed.key()))
            read.add(row.getString("ck") + '=' + row.getString("v"));
        assertThat(read).hasSize(2).allMatch(v -> v.matches("u[13]=cas-dse-node-[123]\\.lab"));
    }

    private static void importDse6926PaxosSSTable(ColumnFamilyStore paxos) throws Exception
    {
        Path root = Files.createTempDirectory("dse-6.9.26-paxos");
        try
        {
            Path directory = root.resolve(SchemaConstants.SYSTEM_KEYSPACE_NAME).resolve(SystemKeyspace.PAXOS + '-' + paxos.metadata.id.toHexString());
            Files.createDirectories(directory);
            for (Path component : DseFixtures.dse6926PaxosSSTableComponents())
                Files.copy(component, directory.resolve(component.getFileName()));
            List<String> failed = paxos.importNewSSTables(Collections.singleton(directory.toString()), false, false, false, false, false,
                                                          false, false, false, false);
            assertEquals(Collections.emptyList(), failed);
        }
        finally
        {
            FileUtils.deleteRecursive(new File(root));
        }
    }

    private ResultSet serial(String query)
    {
        return executeNet(new SimpleStatement(query).setConsistencyLevel(ConsistencyLevel.SERIAL));
    }

    private static PaxosRow firstRow(Predicate<PaxosRow> filter) throws Exception
    {
        return DseFixtures.paxosRows().stream().filter(filter).findFirst().orElseThrow(AssertionError::new);
    }

    // the first matching row, its ballots moved to an hour ago so that its state isn't purged
    private static PaxosRow recentRow(Predicate<PaxosRow> filter) throws Exception
    {
        PaxosRow row = firstRow(filter);
        long micros = FBUtilities.timestampMicros() - TimeUnit.HOURS.toMicros(1) - Ballot.fromUuid(row.mostRecentCommitAt).unixMicros();
        return row.withBallotsShiftedBy(micros);
    }

    private static DecoratedKey decorate(PaxosRow row)
    {
        return Schema.instance.getTableMetadata(TableId.fromUUID(row.cfId)).partitioner.decorateKey(row.rowKey);
    }

    // the values of v the update writes, as "=<v>" for a table without clustering, "<ck>=<v>" otherwise
    private static List<String> committedValues(PartitionUpdate update) throws Exception
    {
        List<String> values = new ArrayList<>();
        TableMetadata metadata = update.metadata();
        boolean clustered = !metadata.clusteringColumns().isEmpty();
        try (UnfilteredRowIterator partition = update.unfilteredIterator())
        {
            while (partition.hasNext())
            {
                Row row = (Row) partition.next();
                ByteBuffer v = row.getCell(metadata.getColumn(ByteBufferUtil.bytes("v"))).buffer();
                values.add(clustered ? ByteBufferUtil.string(row.clustering().bufferAt(0)) + '=' + ByteBufferUtil.string(v)
                                     : "=" + ByteBufferUtil.toInt(v));
            }
        }
        return values;
    }

    private static void savePaxosRow(PaxosRow row, int storedVersion)
    {
        for (DseFixtures.Statement statement : row.saveStatements(storedVersion))
            QueryProcessor.executeInternal(statement.cql, statement.values);
    }

    private static Row paxosRow(DecoratedKey key, UUID cfId, long nowInSec)
    {
        TableMetadata paxos = Schema.instance.getTableMetadata(SchemaConstants.SYSTEM_KEYSPACE_NAME, SystemKeyspace.PAXOS);
        DecoratedKey paxosKey = paxos.partitioner.decorateKey(key.getKey());
        SinglePartitionReadCommand command = SinglePartitionReadCommand.create(paxos, nowInSec, paxosKey,
                                                                               new BufferClustering(UUIDType.instance.decompose(cfId)));
        try (ReadExecutionController controller = command.executionController();
             UnfilteredPartitionIterator partitions = command.executeLocally(controller);
             UnfilteredRowIterator partition = Iterators.getOnlyElement(partitions))
        {
            return (Row) Iterators.getOnlyElement(partition);
        }
    }
}
