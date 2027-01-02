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

package org.apache.cassandra.index.sai.json;

import org.junit.Test;

import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.index.json.model.DocumentParser;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.search.FilterTooLargeException;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.sai.disk.json.RowMarks;
import org.apache.cassandra.index.sai.disk.json.SegmentCondition;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class RowMarksTest extends JsonIndexTester
{
    /**
     * There is no memory to begin with the first piece again, and then a later one is asked for.
     */
    @Test
    public void testPieceAfterRefusal() throws Throwable
    {
        createTableWithIndex();
        for (int id = 0; id < 400; id++)
            insert(Integer.toString(id), "{\"a\": 1}");
        flush();
        JsonIndexGroup group = (JsonIndexGroup) getCurrentColumnFamilyStore().indexManager.listIndexGroups().iterator().next();
        PartitionPosition start = getCurrentColumnFamilyStore().getPartitioner().getMinimumToken().minKeyBound();
        boolean[] isFull = new boolean[1];
        SearchLimit work = steps -> {
            if (isFull[0])
                throw new FilterTooLargeException("full");
        };
        JsonValue one = DocumentParser.parse(ByteBufferUtil.bytes("{\"v\":1}"), 100, 1000).root().get("v");
        try (JsonIndexView view = group.view(new Range<>(start, start));
             RowMarks reader = new RowMarks(view.segments().get(0).reader, SegmentCondition.anyOf("a", one), work))
        {
            assertThat(marked(reader, 0)).isEqualTo(-1L);
            assertThat(marked(reader, 64)).isEqualTo(-1L);
            isFull[0] = true;
            assertThatThrownBy(() -> marked(reader, 0)).isInstanceOf(FilterTooLargeException.class);
            isFull[0] = false;
            assertThat(marked(reader, 128)).as("after the refusal").isEqualTo(-1L);
        }
    }

    private static long marked(RowMarks reader, int from) throws Exception
    {
        long[] marks = new long[1];
        reader.mark(marks, from, from + 64);
        return marks[0];
    }
}
