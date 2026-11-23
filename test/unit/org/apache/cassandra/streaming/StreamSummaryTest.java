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
package org.apache.cassandra.streaming;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.List;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.schema.TableId;

import static org.apache.cassandra.net.MessagingService.VERSION_50;
import static org.apache.cassandra.net.MessagingService.VERSION_60;
import static org.apache.cassandra.net.MessagingService.VERSION_DS_20;
import static org.apache.cassandra.net.MessagingService.VERSION_DS_21;
import static org.apache.cassandra.net.MessagingService.VERSION_DS_30;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class StreamSummaryTest
{
    @BeforeClass
    public static void beforeClass()
    {
        ServerTestUtils.prepareServerNoRegister();
    }

    /**
     * The ranges of a summary are sent only on the messaging versions with the 6.0 serialization changes; the other
     * versions use the layout of Apache Cassandra 5.0.
     */
    @Test
    public void testSerialization() throws IOException
    {
        IPartitioner partitioner = DatabaseDescriptor.getPartitioner();
        List<Range<Token>> ranges = Collections.singletonList(new Range<>(partitioner.getMinimumToken(), partitioner.getRandomToken()));
        StreamSummary summary = new StreamSummary(TableId.generate(), ranges, 3, 1000);

        Object[][] expected = { { VERSION_50, Collections.emptyList() },
                                { VERSION_DS_20, Collections.emptyList() },
                                { VERSION_DS_21, Collections.emptyList() },
                                { VERSION_60, ranges },
                                { VERSION_DS_30, ranges } };
        for (Object[] row : expected)
        {
            int version = (Integer) row[0];
            ByteBuffer bytes = serialize(summary, version);
            assertEquals(StreamSummary.serializer.serializedSize(summary, version), bytes.remaining());
            try (DataInputBuffer in = new DataInputBuffer(bytes, false))
            {
                assertEquals(new StreamSummary(summary.tableId, (List<Range<Token>>) row[1], summary.files, summary.totalSize),
                             StreamSummary.serializer.deserialize(in, version));
                assertEquals(0, in.available());
            }
        }

        // the Apache Cassandra 6.0 layout is the 5.0 one followed by the ranges
        ByteBuffer layout50 = serialize(summary, VERSION_50);
        ByteBuffer layout60 = serialize(summary, VERSION_60);
        assertTrue(layout60.remaining() > layout50.remaining());
        assertEquals(layout50, layout60.duplicate().limit(layout60.position() + layout50.remaining()));

        assertEquals(layout50, serialize(summary, VERSION_DS_21));
        assertEquals(layout60, serialize(summary, VERSION_DS_30));
    }

    private static ByteBuffer serialize(StreamSummary summary, int version) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            StreamSummary.serializer.serialize(summary, out, version);
            return out.asNewBuffer();
        }
    }
}
