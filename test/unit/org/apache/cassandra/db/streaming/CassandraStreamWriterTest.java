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
package org.apache.cassandra.db.streaming;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.StandardOpenOption;
import java.util.List;

import com.google.common.collect.Iterables;
import org.junit.Test;

import io.netty.channel.embedded.EmbeddedChannel;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.net.AsyncStreamingOutputPlus;
import org.apache.cassandra.streaming.StreamReaderTest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class CassandraStreamWriterTest extends CQLTester
{
    /**
     * A section that ends with a chunk of CRC.db is only validated up to there, although the chunks after it would fit
     * in the same buffer.
     */
    @Test
    public void testCorruptionInAndAfterSection() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v blob, PRIMARY KEY (pk, ck)) WITH compression = {'enabled': false}");
        for (int ck = 0; ck < 50; ck++)
            execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", 0, ck, ByteBuffer.wrap(new byte[4096]));
        flush();
        SSTableReader sstable = Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables());
        SSTableReader.PartitionPositionBounds section = new SSTableReader.PartitionPositionBounds(61440, 65536);

        corrupt(sstable, section.upperPosition);
        assertThat(stream(sstable, section)).isGreaterThan(0);

        corrupt(sstable, section.upperPosition - 1);
        assertThatThrownBy(() -> stream(sstable, section)).isInstanceOf(IOException.class)
                                                          .hasMessageContaining("integrity check");
    }

    /** @return the number of buffers sent */
    private static int stream(SSTableReader sstable, SSTableReader.PartitionPositionBounds section) throws Exception
    {
        CassandraStreamHeader header = CassandraStreamHeader.builder()
                                                            .withSSTableVersion(sstable.descriptor.version)
                                                            .withEstimatedKeys(1)
                                                            .withSections(List.of(section))
                                                            .withSerializationHeader(sstable.header.toComponent())
                                                            .withFirstKey(sstable.getFirst())
                                                            .withTableId(sstable.metadata().id)
                                                            .build();
        EmbeddedChannel channel = new EmbeddedChannel();
        try (AsyncStreamingOutputPlus out = new AsyncStreamingOutputPlus(channel))
        {
            new CassandraStreamWriter(sstable, header, StreamReaderTest.setupStreamingSessionForTest()).write(out);
            return channel.outboundMessages().size();
        }
        finally
        {
            channel.finishAndReleaseAll();
        }
    }

    private static void corrupt(SSTableReader sstable, long position) throws IOException
    {
        try (FileChannel channel = FileChannel.open(sstable.getDataFile().toPath(), StandardOpenOption.READ, StandardOpenOption.WRITE))
        {
            ByteBuffer value = ByteBuffer.allocate(1);
            channel.read(value, position);
            value.put(0, (byte) ~value.get(0));
            value.flip();
            channel.write(value, position);
        }
    }
}
