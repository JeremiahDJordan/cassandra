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
import java.util.concurrent.TimeUnit;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.util.File;

import static org.apache.cassandra.config.CassandraRelevantProperties.CONSISTENT_DIRECTORY_LISTINGS;
import static org.apache.cassandra.utils.Clock.Global.currentTimeMillis;
import static org.junit.Assert.assertTrue;

public class CommitLogSegmentManagerIdTest
{
    @BeforeClass
    public static void setUp()
    {
        // sorted listings put the non-segment file after the segments
        CONSISTENT_DIRECTORY_LISTINGS.setBoolean(true);
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testSegmentIdsAheadOfClock() throws Exception
    {
        File directory = new File(Files.createTempDirectory("commitlog-ids"));
        try
        {
            long firstId = currentTimeMillis() + TimeUnit.HOURS.toMillis(1);
            List<String> segments = new ArrayList<>();
            for (int i = 0; i < 10; i++)
            {
                String name = new CommitLogDescriptor(CommitLogDescriptor.CURRENT_VERSION, firstId + i, null, DatabaseDescriptor.getEncryptionContext()).fileName();
                assertTrue(new File(directory, name).createFileIfNotExists());
                segments.add(name);
            }
            assertTrue(new File(directory, "not-a-segment").createFileIfNotExists());

            CommitLogSegmentManagerStandard manager = new CommitLogSegmentManagerStandard(CommitLog.instance, directory);
            for (String segment : segments)
                assertTrue(segment + " would not be replayed", manager.shouldReplay(segment));
            long nextId = manager.getNextId();
            assertTrue("next id " + nextId + " is not above the existing segments", nextId > firstId + 9);
        }
        finally
        {
            directory.deleteRecursive();
        }
    }
}
