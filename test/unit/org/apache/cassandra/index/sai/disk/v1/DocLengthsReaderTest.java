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
package org.apache.cassandra.index.sai.disk.v1;

import org.agrona.collections.Int2IntHashMap;
import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.trie.DocLengthsWriter;
import org.apache.cassandra.index.sai.utils.SaiRandomizedTest;
import org.apache.cassandra.io.util.FileHandle;

public class DocLengthsReaderTest extends SaiRandomizedTest
{
    private final Version initialVersion = Version.current(SAITester.KEYSPACE);

    @After
    public void restoreVersion()
    {
        SAIUtil.setCurrentVersion(initialVersion);
    }

    @Test
    public void testRowsAfterLastOneWithTerm() throws Exception
    {
        for (Version version : new Version[]{ Version.EC, Version.ED, Version.FA, Version.FB, Version.LATEST })
        {
            SAIUtil.setCurrentVersion(version);
            IndexContext context = SAITester.createIndexContext(newIndex(), UTF8Type.instance);
            IndexComponents.ForWrite components = newIndexDescriptor().newPerIndexComponentsForWrite(context);

            Int2IntHashMap lengths = new Int2IntHashMap(Integer.MIN_VALUE);
            lengths.put(0, 3);
            lengths.put(2, 5);

            long start;
            long end;
            try (DocLengthsWriter writer = new DocLengthsWriter(components))
            {
                start = writer.getStartOffset();
                writer.writeDocLengths(lengths);
                end = writer.getFilePointer();
            }

            SegmentMetadata.ComponentMetadata metadata = new SegmentMetadata.ComponentMetadata(-1, start, end - start);
            try (FileHandle file = components.get(IndexComponentType.DOC_LENGTHS).createFileHandle();
                 DocLengthsReader reader = new DocLengthsReader(file, metadata, version))
            {
                int[] expected = { 3, 0, 5, 0, 0, 0, 0, 0 };
                for (int row = 0; row < expected.length; row++)
                    assertEquals("row " + row + " in version " + version, expected[row], reader.get(row));
            }
        }
    }
}
