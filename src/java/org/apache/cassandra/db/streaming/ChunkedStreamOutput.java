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

import net.jpountz.lz4.LZ4Compressor;
import net.jpountz.lz4.LZ4Factory;

import org.apache.cassandra.io.util.BufferedDataOutputStreamPlus;
import org.apache.cassandra.streaming.ProgressInfo;
import org.apache.cassandra.streaming.StreamManager;
import org.apache.cassandra.streaming.StreamSession;
import org.apache.cassandra.streaming.StreamingDataOutputPlus;
import org.apache.cassandra.streaming.async.StreamCompressionSerializer;

/// Writes what it is given in compressed chunks, as [org.apache.cassandra.streaming.compress.StreamCompressionInputStream] reads
/// them.
final class ChunkedStreamOutput extends BufferedDataOutputStreamPlus
{
    static final int CHUNK_SIZE = 64 * 1024;

    private final StreamingDataOutputPlus target;
    private final StreamSession session;
    private final StreamManager.StreamRateLimiter limiter;
    private final LZ4Compressor compressor = LZ4Factory.fastestInstance().fastCompressor();
    private final String filename;
    private final long totalBytes;
    private final int protocolVersion;
    private long progress;

    /// @param totalBytes the size to report the progress with, which can differ from that of what is written
    ChunkedStreamOutput(ByteBuffer buffer,
                        StreamingDataOutputPlus target,
                        StreamSession session,
                        String filename,
                        long totalBytes,
                        int protocolVersion)
    {
        super(null, buffer);
        this.target = target;
        this.session = session;
        this.limiter = StreamManager.getRateLimiter(session.peer);
        this.filename = filename;
        this.totalBytes = totalBytes;
        this.protocolVersion = protocolVersion;
    }

    @Override
    public boolean hasPosition()
    {
        return true;
    }

    @Override
    public long position()
    {
        return progress + buffer.position();
    }

    @Override
    protected void doFlush(int count) throws IOException
    {
        buffer.flip();
        int length = buffer.remaining();
        if (length > 0)
        {
            target.writeToChannel(StreamCompressionSerializer.serialize(compressor, buffer, protocolVersion), limiter);
            progress += length;
            session.progress(filename, ProgressInfo.Direction.OUT, Math.min(progress, totalBytes), length, totalBytes);
        }
        buffer.clear();
    }
}
