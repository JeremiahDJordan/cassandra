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

package org.apache.cassandra.io.util;

import java.util.List;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.utils.RecordingNativeLibrary;

import static org.apache.cassandra.config.CassandraRelevantProperties.CUSTOM_NATIVE_LIBRARY;
import static org.junit.Assert.assertEquals;

public class MmapRebuffererTest
{
    private static final int ADVICE = 128 << 10;
    private static final int REGION = 320 << 10;
    private static final int LENGTH = 2 * REGION + 1000;

    private static final int OLD_MAX_SEGMENT_SIZE = MmappedRegions.MAX_SEGMENT_SIZE;

    @BeforeClass
    public static void setUpClass()
    {
        CUSTOM_NATIVE_LIBRARY.setString(RecordingNativeLibrary.class.getName());
        DatabaseDescriptor.daemonInitialization();
    }

    @After
    public void resetMaxSegmentSize()
    {
        MmappedRegions.MAX_SEGMENT_SIZE = OLD_MAX_SEGMENT_SIZE;
    }

    private static File file() throws Exception
    {
        File file = FileUtils.createTempFile("mapped", "db");
        file.deleteOnExit();
        try (SequentialWriter writer = new SequentialWriter(file))
        {
            writer.write(new byte[LENGTH]);
            writer.finish();
        }
        return file;
    }

    private static void assertAdvised(FileHandle file, long from, long to, String... expected)
    {
        RecordingNativeLibrary.advised.clear();
        file.rebuffererFactory().willNeed(from, to);
        assertEquals(List.of(expected), RecordingNativeLibrary.advised);
    }

    @Test
    public void testAdviceForRegions() throws Exception
    {
        MmappedRegions.MAX_SEGMENT_SIZE = REGION;
        try (FileHandle file = new FileHandle.Builder(file()).mmapped(true).complete())
        {
            assertAdvised(file, 0, 1, "0+1 of " + REGION);
            assertAdvised(file, 10, ADVICE + 20, "10+" + ADVICE + " of " + REGION, ADVICE + 10 + "+10 of " + REGION);
            // the end of a region ends a call, and the next one starts with the next region
            assertAdvised(file, REGION - 5, REGION, REGION - 5 + "+5 of " + REGION);
            assertAdvised(file, REGION - 5, 2 * REGION + 7, REGION - 5 + "+5 of " + REGION, "0+" + ADVICE + " of " + REGION, ADVICE + "+" + ADVICE + " of " + REGION,
                          2 * ADVICE + "+" + (REGION - 2 * ADVICE) + " of " + REGION, "0+7 of 1000");
            assertAdvised(file, LENGTH - 1, LENGTH + ADVICE, "999+1 of 1000");
            assertAdvised(file, -10, 5, "0+5 of " + REGION);

            assertAdvised(file, 7, 7);
            assertAdvised(file, 7, 5);
            assertAdvised(file, LENGTH, LENGTH + 1);
            assertAdvised(file, -10, 0);
        }
    }

    @Test
    public void testAdviceForSlice() throws Exception
    {
        int start = 8 << 10;
        int end = start + 3000;
        try (FileHandle file = new FileHandle.Builder(file()).mmapped(true).slice(new SliceDescriptor(start, end, 4096)).complete())
        {
            assertAdvised(file, start + 1, start + 3, "1+2 of 3000");
            assertAdvised(file, 0, LENGTH, "0+3000 of 3000");
            assertAdvised(file, 0, start);
            assertAdvised(file, end, end + 1);
        }
    }
}
