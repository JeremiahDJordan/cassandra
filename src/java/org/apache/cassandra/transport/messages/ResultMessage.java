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
package org.apache.cassandra.transport.messages;


import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import java.util.function.UnaryOperator;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import io.netty.buffer.ByteBuf;
import org.apache.cassandra.cql3.Constants;
import org.apache.cassandra.cql3.ResultSet;
import org.apache.cassandra.db.marshal.Redaction;
import org.apache.cassandra.service.reads.trie.RefCountedTrieBuffer;
import org.apache.cassandra.transport.CBUtil;
import org.apache.cassandra.transport.Event;
import org.apache.cassandra.transport.Message;
import org.apache.cassandra.transport.ProtocolException;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.utils.MD5Digest;

public abstract class ResultMessage<T extends ResultMessage<T>> extends Message.Response
{
    public static final Message.Codec<ResultMessage> codec = new Message.Codec<ResultMessage>()
    {
        public ResultMessage decode(ByteBuf body, ProtocolVersion version)
        {
            Kind kind = Kind.fromId(body.readInt());
            return kind.subcodec.decode(body, version);
        }

        public void encode(ResultMessage msg, ByteBuf dest, ProtocolVersion version)
        {
            dest.writeInt(msg.kind.id);
            msg.kind.subcodec.encode(msg, dest, version);
        }

        public int encodedSize(ResultMessage msg, ProtocolVersion version)
        {
            return 4 + msg.kind.subcodec.encodedSize(msg, version);
        }
    };

    public enum Kind
    {
        VOID               (1, Void.subcodec),
        ROWS               (2, Rows.subcodec),
        SET_KEYSPACE       (3, SetKeyspace.subcodec),
        PREPARED           (4, Prepared.subcodec),
        SCHEMA_CHANGE      (5, SchemaChange.subcodec),
        TRIE_ROWS          (0x40, TrieRows.subcodec);

        public final int id;
        public final Message.Codec<ResultMessage> subcodec;

        private static final Kind[] ids;
        static
        {
            int maxId = -1;
            for (Kind k : Kind.values())
                maxId = Math.max(maxId, k.id);
            ids = new Kind[maxId + 1];
            for (Kind k : Kind.values())
            {
                if (ids[k.id] != null)
                    throw new IllegalStateException("Duplicate kind id");
                ids[k.id] = k;
            }
        }

        private Kind(int id, Message.Codec<ResultMessage> subcodec)
        {
            this.id = id;
            this.subcodec = subcodec;
        }

        public static Kind fromId(int id)
        {
            if (id < 0 || id >= ids.length || ids[id] == null)
                throw new ProtocolException(String.format("Unknown kind id %d in RESULT message", id));
            return ids[id];
        }
    }

    public final Kind kind;

    protected ResultMessage(Kind kind)
    {
        super(Message.Type.RESULT);
        this.kind = kind;
    }

    public T withOverriddenKeyspace(UnaryOperator<String> keyspaceMapper)
    {
        return (T) this;
    }

    public static class Void extends ResultMessage<Void>
    {
        // Even though we have no specific information here, don't make a
        // singleton since as each message it has in fact a streamid and connection.
        public Void()
        {
            super(Kind.VOID);
        }

        public static final Message.Codec<ResultMessage> subcodec = new Message.Codec<ResultMessage>()
        {
            public ResultMessage decode(ByteBuf body, ProtocolVersion version)
            {
                return new Void();
            }

            public void encode(ResultMessage msg, ByteBuf dest, ProtocolVersion version)
            {
                assert msg instanceof Void;
            }

            public int encodedSize(ResultMessage msg, ProtocolVersion version)
            {
                return 0;
            }
        };

        @Override
        public String toString(Redaction redaction)
        {
            return "EMPTY RESULT";
        }
    }

    public static class SetKeyspace extends ResultMessage<SetKeyspace>
    {
        public final String keyspace;

        public SetKeyspace(String keyspace)
        {
            super(Kind.SET_KEYSPACE);
            this.keyspace = keyspace;
        }

        public static final Message.Codec<ResultMessage> subcodec = new Message.Codec<ResultMessage>()
        {
            public ResultMessage decode(ByteBuf body, ProtocolVersion version)
            {
                String keyspace = CBUtil.readString(body);
                return new SetKeyspace(keyspace);
            }

            public void encode(ResultMessage msg, ByteBuf dest, ProtocolVersion version)
            {
                assert msg instanceof SetKeyspace;
                CBUtil.writeAsciiString(((SetKeyspace)msg).keyspace, dest);
            }

            public int encodedSize(ResultMessage msg, ProtocolVersion version)
            {
                assert msg instanceof SetKeyspace;
                return CBUtil.sizeOfAsciiString(((SetKeyspace)msg).keyspace);
            }
        };

        @Override
        public String toString(Redaction redaction)
        {
            return "RESULT set keyspace " + keyspace;
        }

        @Override
        public SetKeyspace withOverriddenKeyspace(UnaryOperator<String> keyspaceMapper)
        {
            if (keyspaceMapper == Constants.IDENTITY_STRING_MAPPER)
                return this;

            String newKeyspaceName = keyspaceMapper.apply(keyspace);
            if (keyspace.equals(newKeyspaceName))
                return this;

            SetKeyspace r = new SetKeyspace(newKeyspaceName);
            r.setWarnings(getWarnings());
            r.setCustomPayload(getCustomPayload());
            r.setSource(getSource());
            return r;
        }
    }

    public static class Rows extends ResultMessage<Rows>
    {
        public static final Message.Codec<ResultMessage> subcodec = new Message.Codec<ResultMessage>()
        {
            public ResultMessage decode(ByteBuf body, ProtocolVersion version)
            {
                return new Rows(ResultSet.codec.decode(body, version));
            }

            public void encode(ResultMessage msg, ByteBuf dest, ProtocolVersion version)
            {
                assert msg instanceof Rows;
                Rows rowMsg = (Rows)msg;
                ResultSet.codec.encode(rowMsg.result, dest, version);
            }

            public int encodedSize(ResultMessage msg, ProtocolVersion version)
            {
                assert msg instanceof Rows;
                Rows rowMsg = (Rows)msg;
                return ResultSet.codec.encodedSize(rowMsg.result, version);
            }
        };

        public final ResultSet result;

        public Rows(ResultSet result)
        {
            super(Kind.ROWS);
            this.result = result;
        }

        @Override
        public String toString(Redaction redaction)
        {
            // the values are not included because the string representation of messages is written to logs
            return "ROWS " + result.metadata + " (" + result.size() + " rows)";
        }

        @Override
        public Rows withOverriddenKeyspace(UnaryOperator<String> keyspaceMapper)
        {
            if (keyspaceMapper == Constants.IDENTITY_STRING_MAPPER)
                return this;

            return withResultSet(result.withOverriddenKeyspace(keyspaceMapper));
        }

        public Rows withResultSet(ResultSet newResultSet)
        {
            if (newResultSet == result)
                return this;

            Rows r = new Rows(newResultSet);
            r.setWarnings(getWarnings());
            r.setCustomPayload(getCustomPayload());
            r.setSource(getSource());
            return r;
        }
    }

    public static class Prepared extends ResultMessage<Prepared>
    {
        public static final Message.Codec<ResultMessage> subcodec = new Message.Codec<ResultMessage>()
        {
            public ResultMessage decode(ByteBuf body, ProtocolVersion version)
            {
                MD5Digest id = MD5Digest.wrap(CBUtil.readBytes(body));
                MD5Digest resultMetadataId = null;
                if (version.isGreaterOrEqualTo(ProtocolVersion.V5))
                    resultMetadataId = MD5Digest.wrap(CBUtil.readBytes(body));
                ResultSet.PreparedMetadata metadata = ResultSet.PreparedMetadata.codec.decode(body, version);

                ResultSet.ResultMetadata resultMetadata = ResultSet.ResultMetadata.EMPTY;
                if (version.isGreaterThan(ProtocolVersion.V1))
                    resultMetadata = ResultSet.ResultMetadata.codec.decode(body, version);

                return new Prepared(id, resultMetadataId, metadata, resultMetadata);
            }

            public void encode(ResultMessage msg, ByteBuf dest, ProtocolVersion version)
            {
                assert msg instanceof Prepared;
                Prepared prepared = (Prepared)msg;
                assert prepared.statementId != null;

                CBUtil.writeBytes(prepared.statementId.bytes, dest);
                if (version.isGreaterOrEqualTo(ProtocolVersion.V5))
                    CBUtil.writeBytes(prepared.resultMetadataId.bytes, dest);

                ResultSet.PreparedMetadata.codec.encode(prepared.metadata, dest, version);
                if (version.isGreaterThan(ProtocolVersion.V1))
                    ResultSet.ResultMetadata.codec.encode(prepared.resultMetadata, dest, version);
            }

            public int encodedSize(ResultMessage msg, ProtocolVersion version)
            {
                assert msg instanceof Prepared;
                Prepared prepared = (Prepared)msg;
                assert prepared.statementId != null;

                int size = 0;
                size += CBUtil.sizeOfBytes(prepared.statementId.bytes);
                if (version.isGreaterOrEqualTo(ProtocolVersion.V5))
                    size += CBUtil.sizeOfBytes(prepared.resultMetadataId.bytes);
                size += ResultSet.PreparedMetadata.codec.encodedSize(prepared.metadata, version);
                if (version.isGreaterThan(ProtocolVersion.V1))
                    size += ResultSet.ResultMetadata.codec.encodedSize(prepared.resultMetadata, version);
                return size;
            }
        };

        public final MD5Digest statementId;
        public final MD5Digest resultMetadataId;

        /** Describes the variables to be bound in the prepared statement */
        public final ResultSet.PreparedMetadata metadata;

        /** Describes the results of executing this prepared statement */
        public final ResultSet.ResultMetadata resultMetadata;

        public Prepared(MD5Digest statementId, MD5Digest resultMetadataId, ResultSet.PreparedMetadata metadata, ResultSet.ResultMetadata resultMetadata)
        {
            super(Kind.PREPARED);
            this.statementId = statementId;
            this.resultMetadataId = resultMetadataId;
            this.metadata = metadata;
            this.resultMetadata = resultMetadata;
        }

        @VisibleForTesting
        public Prepared withResultMetadata(ResultSet.ResultMetadata resultMetadata)
        {
            return new Prepared(statementId, resultMetadata.getResultMetadataId(), metadata, resultMetadata);
        }

        public Prepared withTrieWriteTemplate(TrieWriteTemplate template)
        {
            if (template == null)
                return this;
            Prepared r = new Prepared(statementId, resultMetadataId, metadata.withTrieWriteTemplate(template), resultMetadata);
            r.setWarnings(getWarnings());
            r.setCustomPayload(getCustomPayload());
            r.setSource(getSource());
            return r;
        }

        @Override
        public Prepared withOverriddenKeyspace(UnaryOperator<String> keyspaceMapper)
        {
            if (keyspaceMapper == Constants.IDENTITY_STRING_MAPPER)
                return this;

            ResultSet.PreparedMetadata newPreparedMetadata = metadata.withOverriddenKeyspace(keyspaceMapper);
            ResultSet.ResultMetadata newResultSetMetadata = resultMetadata.withOverriddenKeyspace(keyspaceMapper);
            if (newPreparedMetadata == metadata && newResultSetMetadata == resultMetadata)
                return this;

            Prepared r = new Prepared(statementId,
                                      resultMetadataId,
                                      newPreparedMetadata,
                                      newResultSetMetadata);
            r.setWarnings(getWarnings());
            r.setCustomPayload(getCustomPayload());
            r.setSource(getSource());
            return r;
        }

        @Override
        public String toString(Redaction redaction)
        {
            return "RESULT PREPARED " + statementId + " " + metadata + " (resultMetadata=" + resultMetadata + ")";
        }
    }

    public static class SchemaChange extends ResultMessage<SchemaChange>
    {
        public final Event.SchemaChange change;

        public SchemaChange(Event.SchemaChange change)
        {
            super(Kind.SCHEMA_CHANGE);
            this.change = change;
        }

        public static final Message.Codec<ResultMessage> subcodec = new Message.Codec<ResultMessage>()
        {
            public ResultMessage decode(ByteBuf body, ProtocolVersion version)
            {
                return new SchemaChange(Event.SchemaChange.deserializeEvent(body, version));
            }

            public void encode(ResultMessage msg, ByteBuf dest, ProtocolVersion version)
            {
                assert msg instanceof SchemaChange;
                SchemaChange scm = (SchemaChange)msg;
                scm.change.serializeEvent(dest, version);
            }

            public int encodedSize(ResultMessage msg, ProtocolVersion version)
            {
                assert msg instanceof SchemaChange;
                SchemaChange scm = (SchemaChange)msg;
                return scm.change.eventSerializedSize(version);
            }
        };

        @Override
        public SchemaChange withOverriddenKeyspace(UnaryOperator<String> keyspaceMapper)
        {
            if (keyspaceMapper == Constants.IDENTITY_STRING_MAPPER)
                return this;

            Event.SchemaChange newEvent = change.withOverriddenKeyspace(keyspaceMapper);
            if (change == newEvent)
                return this;

            SchemaChange r = new SchemaChange(newEvent);
            r.setWarnings(getWarnings());
            r.setCustomPayload(getCustomPayload());
            r.setSource(getSource());
            return r;
        }

        @Override
        public String toString(Redaction redaction)
        {
            return "RESULT schema change " + change;
        }
    }

    /// Native-protocol result message carrying one or more canonical live trie segments directly from coordinator
    /// execution without row-by-row reserialization.
    public static class TrieRows extends ResultMessage<TrieRows>
    {
        public static final byte SEGMENT_FLAG_SINGLE_PARTITION = 1 << 0;
        public static final byte SEGMENT_FLAG_REVERSED = 1 << 1;
        public static final byte SEGMENT_FLAG_HAS_STATIC_ROW = 1 << 2;
        /// Set on the only segment of a response whose rows are returned in `rowOrder` order.
        public static final byte SEGMENT_FLAG_HAS_ROW_ORDER = 1 << 3;
        /// Set when the segment carries explicit `trieColId -> resultSlot` maps instead of identity slot mapping.
        public static final byte SEGMENT_FLAG_HAS_COLUMN_REMAP = 1 << 4;
        private static final int KNOWN_SEGMENT_FLAGS = 0x1F;

        public static final class Segment
        {
            public final byte segmentFlags;
            public final int segmentRowCount;
            @Nullable
            public final ByteBuffer singlePartitionKey;
            public final int[] staticTrieColIds;
            public final int[] staticResultSlots;
            public final int[] regularTrieColIds;
            public final int[] regularResultSlots;
            private static final AtomicReferenceFieldUpdater<Segment, RefCountedTrieBuffer> LIVE_BUFFER_UPDATER =
                AtomicReferenceFieldUpdater.newUpdater(Segment.class, RefCountedTrieBuffer.class, "liveTrieBuffer");

            private volatile RefCountedTrieBuffer liveTrieBuffer;
            /// Result position `i` holds the segment row at trie order `rowOrder[i]`; set iff
            /// [#SEGMENT_FLAG_HAS_ROW_ORDER] is set.
            @Nullable
            public final int[] rowOrder;

            private Segment(Builder b)
            {
                assert ((b.segmentFlags & SEGMENT_FLAG_HAS_ROW_ORDER) != 0) == (b.rowOrder != null);
                assert b.rowOrder == null || b.rowOrder.length == b.segmentRowCount;
                assert b.staticTrieColIds.length == b.staticResultSlots.length;
                assert b.regularTrieColIds.length == b.regularResultSlots.length;
                this.segmentFlags = b.segmentFlags;
                this.segmentRowCount = b.segmentRowCount;
                this.singlePartitionKey = b.singlePartitionKey;
                this.staticTrieColIds = b.staticTrieColIds;
                this.staticResultSlots = b.staticResultSlots;
                this.regularTrieColIds = b.regularTrieColIds;
                this.regularResultSlots = b.regularResultSlots;
                this.liveTrieBuffer = b.liveTrieBuffer != null ? b.liveTrieBuffer : RefCountedTrieBuffer.EMPTY;
                this.rowOrder = b.rowOrder;
            }

            public static Builder builder()
            {
                return new Builder();
            }

            public static final class Builder
            {
                private static final int[] EMPTY_INTS = new int[0];

                private byte segmentFlags;
                private int segmentRowCount;
                @Nullable
                private ByteBuffer singlePartitionKey;
                private int[] staticTrieColIds = EMPTY_INTS;
                private int[] staticResultSlots = EMPTY_INTS;
                private int[] regularTrieColIds = EMPTY_INTS;
                private int[] regularResultSlots = EMPTY_INTS;
                private RefCountedTrieBuffer liveTrieBuffer = RefCountedTrieBuffer.EMPTY;
                @Nullable
                private int[] rowOrder;

                private Builder()
                {
                }

                public Builder flags(byte segmentFlags)
                {
                    this.segmentFlags = segmentFlags;
                    return this;
                }

                public Builder rowCount(int segmentRowCount)
                {
                    this.segmentRowCount = segmentRowCount;
                    return this;
                }

                public Builder singlePartitionKey(@Nullable ByteBuffer singlePartitionKey)
                {
                    this.singlePartitionKey = singlePartitionKey;
                    return this;
                }

                public Builder staticColumnMap(int[] trieColIds, int[] resultSlots)
                {
                    this.staticTrieColIds = trieColIds;
                    this.staticResultSlots = resultSlots;
                    return this;
                }

                public Builder regularColumnMap(int[] trieColIds, int[] resultSlots)
                {
                    this.regularTrieColIds = trieColIds;
                    this.regularResultSlots = resultSlots;
                    return this;
                }

                public Builder liveTrie(RefCountedTrieBuffer liveTrieBuffer)
                {
                    this.liveTrieBuffer = liveTrieBuffer;
                    return this;
                }

                public Builder liveTrie(byte[] liveTrieBytes)
                {
                    this.liveTrieBuffer = RefCountedTrieBuffer.wrapHeap(liveTrieBytes);
                    return this;
                }

                public Builder rowOrder(@Nullable int[] rowOrder)
                {
                    this.rowOrder = rowOrder;
                    return this;
                }

                public Segment build()
                {
                    return new Segment(this);
                }
            }

            private RefCountedTrieBuffer requireLiveTrieBuffer()
            {
                RefCountedTrieBuffer buf = liveTrieBuffer;
                if (buf == null)
                    throw new IllegalStateException("TrieRows.Segment liveTrieBuffer has already been released");
                return buf;
            }

            public ByteBuffer liveTrieBuffer()
            {
                return requireLiveTrieBuffer().buffer();
            }

            public int liveTrieLength()
            {
                return requireLiveTrieBuffer().length();
            }

            /// Both [org.apache.cassandra.db.tries.OnDiskTrieWriter] and
            /// [org.apache.cassandra.db.tries.ForwardOnDiskTrieWriter] always finish at `rootPos == liveTrieLength`.
            public long liveTrieRootPos()
            {
                return liveTrieLength();
            }

            public byte[] liveTrieBytesCopy()
            {
                return requireLiveTrieBuffer().copyToByteArray();
            }

            /// Releases the reference held on the underlying [RefCountedTrieBuffer]. Idempotent.
            public void release()
            {
                RefCountedTrieBuffer buf = LIVE_BUFFER_UPDATER.getAndSet(this, null);
                if (buf != null)
                    buf.release();
            }

            public boolean isSinglePartition()
            {
                return (segmentFlags & SEGMENT_FLAG_SINGLE_PARTITION) != 0;
            }

            public boolean isReversed()
            {
                return (segmentFlags & SEGMENT_FLAG_REVERSED) != 0;
            }

            public boolean hasStaticRow()
            {
                return (segmentFlags & SEGMENT_FLAG_HAS_STATIC_ROW) != 0;
            }

            public boolean hasRowOrder()
            {
                return (segmentFlags & SEGMENT_FLAG_HAS_ROW_ORDER) != 0;
            }

            public boolean hasColumnRemap()
            {
                return (segmentFlags & SEGMENT_FLAG_HAS_COLUMN_REMAP) != 0;
            }
        }

        /// Reads `rowCount` unsigned vints and checks that they form a permutation of `[0, rowCount)`.
        private static int[] readRowOrder(ByteBuf body, int rowCount)
        {
            // Every vint takes at least one byte, so this bounds the allocation by the frame size.
            if (body.readableBytes() < rowCount)
                throw new ProtocolException("Truncated rowOrder in TRIE_ROWS segment");
            int[] rowOrder = new int[rowCount];
            boolean[] seen = new boolean[rowCount];
            for (int i = 0; i < rowCount; i++)
            {
                long idx = TrieWireUtil.readUnsignedVInt(body);
                if (idx < 0 || idx >= rowCount || seen[(int) idx])
                    throw new ProtocolException(String.format("Invalid rowOrder entry %d in TRIE_ROWS segment of %d rows", idx, rowCount));
                seen[(int) idx] = true;
                rowOrder[i] = (int) idx;
            }
            return rowOrder;
        }

        public static final Message.Codec<ResultMessage> subcodec = new Message.Codec<ResultMessage>()
        {
            public ResultMessage decode(ByteBuf body, ProtocolVersion version)
            {
                ResultSet.ResultMetadata metadata = ResultSet.ResultMetadata.codec.decode(body, version);
                TrieLayoutDescriptor layout = metadata.getFlags().contains(ResultSet.Flag.NO_METADATA)
                                              ? null
                                              : TrieLayoutDescriptor.codec.decode(body, version);
                int segmentCount = TrieWireUtil.readUnsignedVInt32(body);
                List<Segment> segments = new ArrayList<>(Math.min(segmentCount, body.readableBytes()));
                for (int i = 0; i < segmentCount; i++)
                {
                    byte flags = body.readByte();
                    if ((flags & ~KNOWN_SEGMENT_FLAGS) != 0)
                        throw new ProtocolException(String.format("Unknown TRIE_ROWS segment flags 0x%02x", flags & 0xFF));
                    if ((flags & SEGMENT_FLAG_HAS_ROW_ORDER) != 0 && segmentCount != 1)
                        throw new ProtocolException("TRIE_ROWS rowOrder requires a single segment, got " + segmentCount);
                    int rowCount = TrieWireUtil.readUnsignedVInt32(body);
                    ByteBuffer singlePk = null;
                    if ((flags & SEGMENT_FLAG_SINGLE_PARTITION) != 0)
                    {
                        int pkLen = TrieWireUtil.readUnsignedVInt32(body);
                        if (body.readableBytes() < pkLen)
                            throw new ProtocolException("Truncated singlePartitionKey in TRIE_ROWS segment");
                        byte[] pkBytes = new byte[pkLen];
                        body.readBytes(pkBytes);
                        singlePk = ByteBuffer.wrap(pkBytes);
                    }

                    int[] sTrie = Segment.Builder.EMPTY_INTS;
                    int[] sSlots = Segment.Builder.EMPTY_INTS;
                    int[] rTrie = Segment.Builder.EMPTY_INTS;
                    int[] rSlots = Segment.Builder.EMPTY_INTS;
                    if ((flags & SEGMENT_FLAG_HAS_COLUMN_REMAP) != 0)
                    {
                        int staticCount = TrieWireUtil.readUnsignedVInt32(body);
                        if (body.readableBytes() < staticCount * 2L)
                            throw new ProtocolException("Truncated static column remap in TRIE_ROWS segment");
                        sTrie = new int[staticCount];
                        sSlots = new int[staticCount];
                        for (int s = 0; s < staticCount; s++)
                        {
                            sTrie[s] = TrieWireUtil.readUnsignedVInt32(body);
                            sSlots[s] = TrieWireUtil.readUnsignedVInt32(body);
                        }

                        int regularCount = TrieWireUtil.readUnsignedVInt32(body);
                        if (body.readableBytes() < regularCount * 2L)
                            throw new ProtocolException("Truncated regular column remap in TRIE_ROWS segment");
                        rTrie = new int[regularCount];
                        rSlots = new int[regularCount];
                        for (int r = 0; r < regularCount; r++)
                        {
                            rTrie[r] = TrieWireUtil.readUnsignedVInt32(body);
                            rSlots[r] = TrieWireUtil.readUnsignedVInt32(body);
                        }
                    }

                    int trieLen = TrieWireUtil.readUnsignedVInt32(body);
                    if (body.readableBytes() < trieLen)
                        throw new ProtocolException("Truncated liveTrieBytes in TRIE_ROWS segment");
                    byte[] trieBytes = new byte[trieLen];
                    body.readBytes(trieBytes);
                    int[] rowOrder = (flags & SEGMENT_FLAG_HAS_ROW_ORDER) != 0 ? readRowOrder(body, rowCount) : null;
                    segments.add(Segment.builder()
                                        .flags(flags)
                                        .rowCount(rowCount)
                                        .singlePartitionKey(singlePk)
                                        .staticColumnMap(sTrie, sSlots)
                                        .regularColumnMap(rTrie, rSlots)
                                        .liveTrie(trieBytes)
                                        .rowOrder(rowOrder)
                                        .build());
                }
                return new TrieRows(metadata, layout, segments);
            }

            public void encode(ResultMessage msg, ByteBuf dest, ProtocolVersion version)
            {
                if (!version.isGreaterOrEqualTo(ProtocolVersion.V5))
                    throw new ProtocolException("TRIE_ROWS requires protocol version V5 or higher");
                assert msg instanceof TrieRows;
                TrieRows trieRows = (TrieRows) msg;
                ResultSet.ResultMetadata.codec.encode(trieRows.metadata, dest, version);
                if (!trieRows.metadata.getFlags().contains(ResultSet.Flag.NO_METADATA))
                    TrieLayoutDescriptor.codec.encode(trieRows.layout, dest, version);
                TrieWireUtil.writeUnsignedVInt32(trieRows.segments.size(), dest);
                for (int i = 0; i < trieRows.segments.size(); i++)
                {
                    Segment seg = trieRows.segments.get(i);
                    dest.writeByte(seg.segmentFlags);
                    TrieWireUtil.writeUnsignedVInt32(seg.segmentRowCount, dest);
                    if (seg.isSinglePartition())
                    {
                        int pkLen = seg.singlePartitionKey == null ? 0 : seg.singlePartitionKey.remaining();
                        TrieWireUtil.writeUnsignedVInt32(pkLen, dest);
                        if (pkLen > 0)
                            dest.writeBytes(seg.singlePartitionKey.duplicate());
                    }
                    if (seg.hasColumnRemap())
                    {
                        TrieWireUtil.writeUnsignedVInt32(seg.staticTrieColIds.length, dest);
                        for (int s = 0; s < seg.staticTrieColIds.length; s++)
                        {
                            TrieWireUtil.writeUnsignedVInt32(seg.staticTrieColIds[s], dest);
                            TrieWireUtil.writeUnsignedVInt32(seg.staticResultSlots[s], dest);
                        }

                        TrieWireUtil.writeUnsignedVInt32(seg.regularTrieColIds.length, dest);
                        for (int r = 0; r < seg.regularTrieColIds.length; r++)
                        {
                            TrieWireUtil.writeUnsignedVInt32(seg.regularTrieColIds[r], dest);
                            TrieWireUtil.writeUnsignedVInt32(seg.regularResultSlots[r], dest);
                        }
                    }

                    int trieLen = seg.liveTrieLength();
                    TrieWireUtil.writeUnsignedVInt32(trieLen, dest);
                    if (trieLen > 0)
                        dest.writeBytes(seg.liveTrieBuffer());
                    if (seg.rowOrder != null)
                    {
                        for (int r = 0; r < seg.rowOrder.length; r++)
                            TrieWireUtil.writeUnsignedVInt32(seg.rowOrder[r], dest);
                    }
                }
            }

            public int encodedSize(ResultMessage msg, ProtocolVersion version)
            {
                assert msg instanceof TrieRows;
                TrieRows trieRows = (TrieRows) msg;
                int size = ResultSet.ResultMetadata.codec.encodedSize(trieRows.metadata, version);
                if (!trieRows.metadata.getFlags().contains(ResultSet.Flag.NO_METADATA))
                    size += TrieLayoutDescriptor.codec.encodedSize(trieRows.layout, version);
                size += TrieWireUtil.sizeOfUnsignedVInt(trieRows.segments.size());
                for (int i = 0; i < trieRows.segments.size(); i++)
                {
                    Segment seg = trieRows.segments.get(i);
                    size += 1 + TrieWireUtil.sizeOfUnsignedVInt(seg.segmentRowCount);
                    if (seg.isSinglePartition())
                    {
                        int pkLen = seg.singlePartitionKey == null ? 0 : seg.singlePartitionKey.remaining();
                        size += TrieWireUtil.sizeOfUnsignedVInt(pkLen) + pkLen;
                    }
                    if (seg.hasColumnRemap())
                    {
                        size += TrieWireUtil.sizeOfUnsignedVInt(seg.staticTrieColIds.length);
                        for (int s = 0; s < seg.staticTrieColIds.length; s++)
                        {
                            size += TrieWireUtil.sizeOfUnsignedVInt(seg.staticTrieColIds[s]);
                            size += TrieWireUtil.sizeOfUnsignedVInt(seg.staticResultSlots[s]);
                        }

                        size += TrieWireUtil.sizeOfUnsignedVInt(seg.regularTrieColIds.length);
                        for (int r = 0; r < seg.regularTrieColIds.length; r++)
                        {
                            size += TrieWireUtil.sizeOfUnsignedVInt(seg.regularTrieColIds[r]);
                            size += TrieWireUtil.sizeOfUnsignedVInt(seg.regularResultSlots[r]);
                        }
                    }

                    int trieLen = seg.liveTrieLength();
                    size += TrieWireUtil.sizeOfUnsignedVInt(trieLen) + trieLen;
                    if (seg.rowOrder != null)
                    {
                        for (int r = 0; r < seg.rowOrder.length; r++)
                            size += TrieWireUtil.sizeOfUnsignedVInt(seg.rowOrder[r]);
                    }
                }
                return size;
            }
        };

        public final ResultSet.ResultMetadata metadata;
        @Nullable
        public final TrieLayoutDescriptor layout;
        public final List<Segment> segments;

        public TrieRows(ResultSet.ResultMetadata metadata, @Nullable TrieLayoutDescriptor layout, List<Segment> segments)
        {
            super(Kind.TRIE_ROWS);
            this.metadata = metadata;
            this.layout = layout;
            this.segments = Collections.unmodifiableList(new ArrayList<>(segments));
        }

        @Override
        public void release()
        {
            for (int i = 0; i < segments.size(); i++)
                segments.get(i).release();
        }

        public int totalRowCount()
        {
            int total = 0;
            for (int i = 0; i < segments.size(); i++)
                total += segments.get(i).segmentRowCount;
            return total;
        }

        @Override
        public TrieRows withOverriddenKeyspace(UnaryOperator<String> keyspaceMapper)
        {
            if (keyspaceMapper == Constants.IDENTITY_STRING_MAPPER)
                return this;
            ResultSet.ResultMetadata newMeta = metadata.withOverriddenKeyspace(keyspaceMapper);
            if (newMeta == metadata)
                return this;
            TrieRows r = new TrieRows(newMeta, layout, segments);
            r.setWarnings(getWarnings());
            r.setCustomPayload(getCustomPayload());
            r.setSource(getSource());
            return r;
        }

        @Override
        public String toString(Redaction redaction)
        {
            return "TRIE_ROWS " + metadata + " (" + totalRowCount() + " rows, " + segments.size() + " segments)";
        }
    }
}
