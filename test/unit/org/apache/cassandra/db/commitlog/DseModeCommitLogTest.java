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

package org.apache.cassandra.db.commitlog;

import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The commit log segments of DSE 6.8 and 6.9 that a node in a DSE mode replays, and those it writes, which DSE replays
 * after the node goes back to DSE.
 */
public class DseModeCommitLogTest extends CQLTester
{
    private StorageCompatibilityMode mode;

    @Before
    public void saveMode()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @After
    public void restoreMode() throws Exception
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        CommitLog.instance.resetUnsafe(true);
    }

    @Test
    public void testSegmentVersion() throws Throwable
    {
        for (StorageCompatibilityMode dseMode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.DSE_6_8, StorageCompatibilityMode.DSE_6_9 })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(dseMode);
            CommitLog.instance.resetUnsafe(true);
            // the test configuration's default_compaction is UnifiedCompactionStrategy, which DSE doesn't load
            createTable("CREATE TABLE %s (k int, c int, v text, PRIMARY KEY (k, c)) WITH compaction = {'class': 'SizeTieredCompactionStrategy'}");
            for (int k = 0; k < 10; k++)
                execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", k, k, "v" + k);
            execute("DELETE FROM %s WHERE k = 3");
            CommitLog.instance.sync(true);

            List<File> segments = CommitLogReaderTest.getCommitLogs();
            segments.sort(new CommitLogSegment.CommitLogSegmentFileComparator());
            assertThat(segments).allSatisfy(segment -> assertThat(segment.name()).startsWith("CommitLog-6-"));

            TableMetadata table = currentTableMetadata();
            CommitLogReaderTest.TestCLRHandler handler = new CommitLogReaderTest.TestCLRHandler(table);
            CommitLogReader reader = new CommitLogReader();
            for (File segment : segments)
                reader.readCommitLogSegment(handler, segment, CommitLogReader.ALL_MUTATIONS, false);
            List<Integer> keys = new ArrayList<>();
            for (Mutation mutation : handler.seenMutations)
            {
                PartitionUpdate update = mutation.getPartitionUpdate(table);
                keys.add(Int32Type.instance.compose(update.partitionKey().getKey()));
                assertThat(update.partitionLevelDeletion().isLive()).isEqualTo(update.rowCount() == 1);
            }
            assertThat(keys).containsExactly(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 3);
        }

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.HCD_1);
        CommitLog.instance.resetUnsafe(true);
        execute("INSERT INTO %s (k, c, v) VALUES (0, 0, 'v')");
        CommitLog.instance.sync(true);
        assertThat(CommitLogReaderTest.getCommitLogs()).allSatisfy(segment -> assertThat(segment.name()).startsWith("CommitLog-7-"));
    }

    @Test
    public void testDseSegmentsDeletedAfterReplay() throws Throwable
    {
        schemaChange("CREATE KEYSPACE clh WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
        schemaChange("CREATE TABLE clh.t (k int, c int, v text, l list<int>, PRIMARY KEY (k, c)) WITH ID = " + DseFixtures.KILLED_NODE_TABLE_ID);

        // the 14 writes to clh.t; the segments also hold clh.u and DSE's own tables, unknown here
        for (Map.Entry<String, StorageCompatibilityMode> release : DseFixtures.KILLED_NODE_RELEASES.entrySet())
        {
            for (StorageCompatibilityMode replayMode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.NONE, release.getValue() })
            {
                DatabaseDescriptor.setStorageCompatibilityMode(replayMode);
                Keyspace.open("clh").getColumnFamilyStore("t").clearUnsafe();
                File directory = new File(Files.createTempDirectory(null));
                try
                {
                    DseFixtures.copyKilledNodeFiles(release.getKey(), "commitlog", directory.toPath());
                    Map<Keyspace, Integer> replayed = CommitLog.instance.recoverSegmentsOnDiskNoArchive(ColumnFamilyStore.FlushReason.STARTUP, directory.tryList());
                    assertThat(replayed.get(Keyspace.open("clh"))).isEqualTo(14);
                    assertThat(directory.tryListNames()).hasSize(replayMode.isDse() ? 0 : 1);
                }
                finally
                {
                    directory.deleteRecursive();
                }
                assertRows(execute("SELECT k, c, v, l FROM clh.t"),
                           row(5, 1, "v5", list(5, 5)),
                           row(5, 2, "w5", null),
                           row(1, 1, "v1", list(1, 1)),
                           row(1, 2, "w1", null),
                           row(0, 0, "both", null),
                           row(2, 2, "w2", null),
                           row(4, 1, "ttl", list(4, 4)),
                           row(4, 2, "w4", null));
            }
        }
    }
}
