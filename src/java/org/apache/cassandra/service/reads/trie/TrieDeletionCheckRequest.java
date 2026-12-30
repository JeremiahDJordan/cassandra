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

package org.apache.cassandra.service.reads.trie;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import javax.annotation.Nullable;

import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.UUIDSerializer;
import org.apache.cassandra.utils.vint.VIntCoding;

/// Step 2 point deletion-check request sent by the coordinator to `SUMMARIZED` replicas whose
/// [TrieReadResponse.PotentiallyDeletedSpan]s could shadow surviving live entries returned by another replica.
public final class TrieDeletionCheckRequest
{
    public static final int FLAG_SINGLE_PARTITION = 1 << 0;
    public static final int FLAG_INCLUDE_REPAIR_DATA = 1 << 1;
    /// The coordinator has the expected schema, so the request doesn't describe its columns.
    public static final int FLAG_SCHEMA_MATCHED = 1 << 2;

    public static final byte ENTRY_KIND_LIVENESS = 0;
    public static final byte ENTRY_KIND_CELL = 1;

    public static final IVersionedSerializer<TrieDeletionCheckRequest> serializer = new Serializer();

    public final TableId tableId;
    public final UUID expectedSchemaVersion;
    public final long expectedViewGeneration;
    public final long expectedTruncateGeneration;
    public final long nowInSec;
    public final int remainingTimeoutMs;
    public final int flags;
    @Nullable
    public final ByteBuffer singlePartitionKey;
    public final ByteBuffer[] staticColumnNames;
    public final int[] staticColumnIndexes;
    public final ByteBuffer[] regularColumnNames;
    public final int[] regularColumnIndexes;
    public final List<Candidate> candidates;

    public TrieDeletionCheckRequest(TableId tableId,
                                    UUID expectedSchemaVersion,
                                    long expectedViewGeneration,
                                    long expectedTruncateGeneration,
                                    long nowInSec,
                                    int remainingTimeoutMs,
                                    int flags,
                                    @Nullable ByteBuffer singlePartitionKey,
                                    ByteBuffer[] staticColumnNames,
                                    int[] staticColumnIndexes,
                                    ByteBuffer[] regularColumnNames,
                                    int[] regularColumnIndexes,
                                    List<Candidate> candidates)
    {
        this.tableId = tableId;
        this.expectedSchemaVersion = expectedSchemaVersion;
        this.expectedViewGeneration = expectedViewGeneration;
        this.expectedTruncateGeneration = expectedTruncateGeneration;
        this.nowInSec = nowInSec;
        this.remainingTimeoutMs = remainingTimeoutMs;
        this.flags = flags;
        this.singlePartitionKey = singlePartitionKey;
        this.staticColumnNames = staticColumnNames;
        this.staticColumnIndexes = staticColumnIndexes;
        this.regularColumnNames = regularColumnNames;
        this.regularColumnIndexes = regularColumnIndexes;
        this.candidates = candidates;
    }

    public boolean isSinglePartition()
    {
        return (flags & FLAG_SINGLE_PARTITION) != 0;
    }

    public boolean isSchemaMatched()
    {
        return (flags & FLAG_SCHEMA_MATCHED) != 0;
    }

    public boolean includeRepairData()
    {
        return (flags & FLAG_INCLUDE_REPAIR_DATA) != 0;
    }

    public static final class Candidate
    {
        public final byte[] keyPath;
        public final byte entryKind;
        public final long minTimestampOfInterest;

        public Candidate(byte[] keyPath, byte entryKind, long minTimestampOfInterest)
        {
            this.keyPath = keyPath;
            this.entryKind = entryKind;
            this.minTimestampOfInterest = minTimestampOfInterest;
        }
    }

    private static final class Serializer implements IVersionedSerializer<TrieDeletionCheckRequest>
    {
        @Override
        public void serialize(TrieDeletionCheckRequest req, DataOutputPlus out, int version) throws IOException
        {
            req.tableId.serialize(out);
            UUIDSerializer.serializer.serialize(req.expectedSchemaVersion, out, version);
            out.writeVInt(req.expectedViewGeneration);
            out.writeVInt(req.expectedTruncateGeneration);
            out.writeUnsignedVInt(req.nowInSec);
            out.writeUnsignedVInt32(Math.max(0, req.remainingTimeoutMs));
            out.writeByte(req.flags);
            if (req.isSinglePartition())
                ByteBufferUtil.writeWithVIntLength(req.singlePartitionKey, out);
            if (!req.isSchemaMatched())
            {
                writeColumns(req.staticColumnNames, req.staticColumnIndexes, out);
                writeColumns(req.regularColumnNames, req.regularColumnIndexes, out);
            }
            out.writeUnsignedVInt32(req.candidates.size());
            for (int i = 0; i < req.candidates.size(); i++)
            {
                Candidate c = req.candidates.get(i);
                out.writeUnsignedVInt32(c.keyPath.length);
                out.write(c.keyPath);
                out.writeByte(c.entryKind);
                out.writeVInt(c.minTimestampOfInterest);
            }
        }

        @Override
        public TrieDeletionCheckRequest deserialize(DataInputPlus in, int version) throws IOException
        {
            TableId tableId = TableId.deserialize(in);
            UUID schemaVer = UUIDSerializer.serializer.deserialize(in, version);
            long viewGen = in.readVInt();
            long truncGen = in.readVInt();
            long nowInSec = in.readUnsignedVInt();
            int remainingMs = in.readUnsignedVInt32();
            int flags = in.readByte() & 0xFF;
            ByteBuffer singlePk = (flags & FLAG_SINGLE_PARTITION) != 0
                                  ? ByteBufferUtil.readWithVIntLength(in)
                                  : null;

            boolean isSchemaMatched = (flags & FLAG_SCHEMA_MATCHED) != 0;
            int staticCount = isSchemaMatched ? 0 : in.readUnsignedVInt32();
            ByteBuffer[] staticNames = new ByteBuffer[staticCount];
            int[] staticIndexes = new int[staticCount];
            for (int i = 0; i < staticCount; i++)
            {
                staticNames[i] = ByteBufferUtil.readWithVIntLength(in);
                staticIndexes[i] = in.readVInt32();
            }

            int regCount = isSchemaMatched ? 0 : in.readUnsignedVInt32();
            ByteBuffer[] regNames = new ByteBuffer[regCount];
            int[] regIndexes = new int[regCount];
            for (int i = 0; i < regCount; i++)
            {
                regNames[i] = ByteBufferUtil.readWithVIntLength(in);
                regIndexes[i] = in.readVInt32();
            }

            int candCount = in.readUnsignedVInt32();
            List<Candidate> candidates = candCount == 0 ? Collections.emptyList() : new ArrayList<>(candCount);
            for (int i = 0; i < candCount; i++)
            {
                int pathLen = in.readUnsignedVInt32();
                byte[] path = new byte[pathLen];
                in.readFully(path);
                byte kind = in.readByte();
                long minTs = in.readVInt();
                candidates.add(new Candidate(path, kind, minTs));
            }
            return new TrieDeletionCheckRequest(tableId,
                                                schemaVer,
                                                viewGen,
                                                truncGen,
                                                nowInSec,
                                                remainingMs,
                                                flags,
                                                singlePk,
                                                staticNames,
                                                staticIndexes,
                                                regNames,
                                                regIndexes,
                                                candidates);
        }

        @Override
        public long serializedSize(TrieDeletionCheckRequest req, int version)
        {
            long size = req.tableId.serializedSize()
                        + UUIDSerializer.serializer.serializedSize(req.expectedSchemaVersion, version)
                        + TypeSizes.sizeofVInt(req.expectedViewGeneration)
                        + TypeSizes.sizeofVInt(req.expectedTruncateGeneration)
                        + VIntCoding.computeUnsignedVIntSize(req.nowInSec)
                        + VIntCoding.computeUnsignedVIntSize(Math.max(0, req.remainingTimeoutMs))
                        + 1L;
            if (req.isSinglePartition())
                size += ByteBufferUtil.serializedSizeWithVIntLength(req.singlePartitionKey);
            if (!req.isSchemaMatched())
            {
                size += columnsSize(req.staticColumnNames, req.staticColumnIndexes);
                size += columnsSize(req.regularColumnNames, req.regularColumnIndexes);
            }
            size += VIntCoding.computeUnsignedVIntSize(req.candidates.size());
            for (int i = 0; i < req.candidates.size(); i++)
            {
                Candidate c = req.candidates.get(i);
                size += VIntCoding.computeUnsignedVIntSize(c.keyPath.length)
                        + c.keyPath.length
                        + 1L
                        + TypeSizes.sizeofVInt(c.minTimestampOfInterest);
            }
            return size;
        }

        private static void writeColumns(ByteBuffer[] names, int[] indexes, DataOutputPlus out) throws IOException
        {
            out.writeUnsignedVInt32(names.length);
            for (int i = 0; i < names.length; i++)
            {
                ByteBufferUtil.writeWithVIntLength(names[i], out);
                out.writeVInt32(indexes[i]);
            }
        }

        private static long columnsSize(ByteBuffer[] names, int[] indexes)
        {
            long s = VIntCoding.computeUnsignedVIntSize(names.length);
            for (int i = 0; i < names.length; i++)
                s += ByteBufferUtil.serializedSizeWithVIntLength(names[i]) + TypeSizes.sizeofVInt(indexes[i]);
            return s;
        }
    }
}
