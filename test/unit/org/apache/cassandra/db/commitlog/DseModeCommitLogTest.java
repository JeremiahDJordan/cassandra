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
import java.util.Map;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The commit log segments of DSE 6.8 and 6.9 that a node in a DSE mode replays.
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
    public void restoreMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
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
