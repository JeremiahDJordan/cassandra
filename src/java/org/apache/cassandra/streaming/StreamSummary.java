/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.streaming;

import java.io.IOException;
import java.io.Serializable;
import java.util.Collection;

import com.google.common.base.Objects;

import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.TableId;

/**
 * Summary of streaming.
 */
public class StreamSummary implements Serializable
{
    public static final IVersionedSerializer<StreamSummary> serializer = new StreamSummarySerializer();

    public final TableId tableId;

    /**
     * Number of files to transfer. Can be 0 if nothing to transfer for some streaming request.
     */
    public final int files;
    public final long totalSize;

    public StreamSummary(TableId tableId, int files, long totalSize)
    {
        this.tableId = tableId;
        this.files = files;
        this.totalSize = totalSize;
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        StreamSummary summary = (StreamSummary) o;
        return files == summary.files && totalSize == summary.totalSize && tableId.equals(summary.tableId);
    }

    @Override
    public int hashCode()
    {
        return Objects.hashCode(tableId, files, totalSize);
    }

    @Override
    public String toString()
    {
        final StringBuilder sb = new StringBuilder("StreamSummary{");
        sb.append("path=").append(tableId);
        sb.append(", files=").append(files);
        sb.append(", totalSize=").append(totalSize);
        sb.append('}');
        return sb.toString();
    }

    public static class StreamSummarySerializer implements IVersionedSerializer<StreamSummary>
    {
        public void serialize(StreamSummary summary, DataOutputPlus out, int version) throws IOException
        {
            summary.tableId.serialize(out);
            out.writeInt(summary.files);
            out.writeLong(summary.totalSize);
        }

        public StreamSummary deserialize(DataInputPlus in, int version) throws IOException
        {
            TableId tableId = TableId.deserialize(in);
            int files = in.readInt();
            long totalSize = in.readLong();
            return new StreamSummary(tableId, files, totalSize);
        }

        public long serializedSize(StreamSummary summary, int version)
        {
            long size = summary.tableId.serializedSize();
            size += TypeSizes.sizeof(summary.files);
            size += TypeSizes.sizeof(summary.totalSize);
            return size;
        }
    }

    /**
     * Writes the summaries of a stream session's prepare message; before messaging version 4.0 as DSE 6 does, each
     * with the ranges it streams, which only DSE's NodeSync reads, here none.
     */
    public static void serializeForPrepare(Collection<StreamSummary> summaries, DataOutputPlus out, int version) throws IOException
    {
        out.writeInt(summaries.size());
        for (StreamSummary summary : summaries)
        {
            if (version < MessagingService.VERSION_40)
            {
                summary.tableId.serialize(out);
                out.writeUnsignedVInt32(0);
                out.writeInt(summary.files);
                out.writeLong(summary.totalSize);
            }
            else
            {
                serializer.serialize(summary, out, version);
            }
        }
    }

    public static void deserializeForPrepare(DataInputPlus in, int version, Collection<StreamSummary> summaries) throws IOException
    {
        int count = in.readInt();
        for (int i = 0; i < count; i++)
        {
            if (version < MessagingService.VERSION_40)
            {
                TableId tableId = TableId.deserialize(in);
                int ranges = in.readUnsignedVInt32();
                for (int j = 0; j < ranges; j++)
                    AbstractBounds.tokenSerializer.deserialize(in, IPartitioner.global(), MessagingService.VERSION_3014);
                summaries.add(new StreamSummary(tableId, in.readInt(), in.readLong()));
            }
            else
            {
                summaries.add(serializer.deserialize(in, version));
            }
        }
    }

    public static long serializedSizeForPrepare(Collection<StreamSummary> summaries, int version)
    {
        long size = TypeSizes.sizeof(summaries.size());
        for (StreamSummary summary : summaries)
            size += serializer.serializedSize(summary, version) + (version < MessagingService.VERSION_40 ? TypeSizes.sizeofUnsignedVInt(0) : 0);
        return size;
    }

    /**
     * Skips DSE 6's acknowledgements of the summaries of a prepare message, before messaging version 4.0: the
     * receiver's disk boundaries for each table, which only DSE's zero-copy streaming reads. This node sends none,
     * which DSE takes as acknowledgements without disk boundaries.
     */
    public static void skipPre40Acks(DataInputPlus in) throws IOException
    {
        int acks = in.readInt();
        for (int i = 0; i < acks; i++)
        {
            TableId.deserialize(in);
            int boundaries = in.readInt();
            for (int j = 0; j < boundaries; j++)
                PartitionPosition.serializer.deserialize(in, IPartitioner.global(), MessagingService.VERSION_3014);
        }
    }
}
