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
import javax.annotation.Nullable;

import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.vint.VIntCoding;

/// Step 2 point deletion-check response returning sparse covering deletions or expired entries for candidates
/// shadowed on the replica, or a retry status when the replica's schema, view, or candidate live data changed.
public final class TrieDeletionCheckResponse
{
    public static final byte KIND_PARTITION_DELETION = 0;
    public static final byte KIND_RANGE_DELETION = 1;
    public static final byte KIND_ROW_DELETION = 2;
    public static final byte KIND_COMPLEX_COLUMN_DELETION = 3;
    public static final byte KIND_CELL_TOMBSTONE = 4;
    public static final byte KIND_EXPIRED_CELL = 5;
    public static final byte KIND_EXPIRED_LIVENESS = 6;

    public static final IVersionedSerializer<TrieDeletionCheckResponse> serializer = new Serializer();

    public enum Status
    {
        OK((byte) 0),
        SCHEMA_CHANGED_RETRY((byte) 1),
        VIEW_OR_CONCURRENT_WRITE_RETRY((byte) 2);

        public final byte code;

        Status(byte code)
        {
            this.code = code;
        }

        public static Status fromCode(byte code)
        {
            switch (code)
            {
                case 0:
                    return OK;
                case 1:
                    return SCHEMA_CHANGED_RETRY;
                case 2:
                    return VIEW_OR_CONCURRENT_WRITE_RETRY;
                default:
                    throw new IllegalArgumentException("Unknown TrieDeletionCheckResponse.Status code: " + code);
            }
        }
    }

    public static final class Result
    {
        public final int candidateIndex;
        public final byte resultKind;
        public final long timestamp;
        public final long localDeletionTime;
        public final int ttl;
        @Nullable
        public final ByteBuffer valueBytes;
        @Nullable
        public final byte[] rangeStartBound;
        @Nullable
        public final byte[] rangeEndBound;

        public Result(int candidateIndex,
                      byte resultKind,
                      long timestamp,
                      long localDeletionTime,
                      int ttl,
                      @Nullable ByteBuffer valueBytes,
                      @Nullable byte[] rangeStartBound,
                      @Nullable byte[] rangeEndBound)
        {
            this.candidateIndex = candidateIndex;
            this.resultKind = resultKind;
            this.timestamp = timestamp;
            this.localDeletionTime = localDeletionTime;
            this.ttl = ttl;
            this.valueBytes = valueBytes;
            this.rangeStartBound = rangeStartBound;
            this.rangeEndBound = rangeEndBound;
        }

        public boolean isBranchDeletion()
        {
            return resultKind >= KIND_PARTITION_DELETION && resultKind <= KIND_COMPLEX_COLUMN_DELETION;
        }
    }

    public final Status status;
    public final List<Result> results;

    public TrieDeletionCheckResponse(Status status, List<Result> results)
    {
        this.status = status;
        this.results = results != null ? results : Collections.emptyList();
    }

    public static TrieDeletionCheckResponse retry(Status status)
    {
        return new TrieDeletionCheckResponse(status, Collections.emptyList());
    }

    public static TrieDeletionCheckResponse ok(List<Result> results)
    {
        return new TrieDeletionCheckResponse(Status.OK, results);
    }

    private static final class Serializer implements IVersionedSerializer<TrieDeletionCheckResponse>
    {
        @Override
        public void serialize(TrieDeletionCheckResponse rsp, DataOutputPlus out, int version) throws IOException
        {
            out.writeByte(rsp.status.code);
            if (rsp.status != Status.OK)
                return;
            out.writeUnsignedVInt32(rsp.results.size());
            for (int i = 0; i < rsp.results.size(); i++)
            {
                Result r = rsp.results.get(i);
                out.writeUnsignedVInt32(r.candidateIndex);
                out.writeByte(r.resultKind);
                out.writeVInt(r.timestamp);
                out.writeVInt(r.localDeletionTime);
                if (r.resultKind == KIND_EXPIRED_CELL || r.resultKind == KIND_EXPIRED_LIVENESS)
                    out.writeUnsignedVInt32(r.ttl);
                if (r.resultKind == KIND_EXPIRED_CELL)
                {
                    boolean hasVal = r.valueBytes != null;
                    out.writeBoolean(hasVal);
                    if (hasVal)
                        ByteBufferUtil.writeWithVIntLength(r.valueBytes, out);
                }
                else if (r.resultKind == KIND_RANGE_DELETION)
                {
                    boolean hasBounds = r.rangeStartBound != null && r.rangeEndBound != null;
                    out.writeBoolean(hasBounds);
                    if (hasBounds)
                    {
                        out.writeUnsignedVInt32(r.rangeStartBound.length);
                        out.write(r.rangeStartBound);
                        out.writeUnsignedVInt32(r.rangeEndBound.length);
                        out.write(r.rangeEndBound);
                    }
                }
            }
        }

        @Override
        public TrieDeletionCheckResponse deserialize(DataInputPlus in, int version) throws IOException
        {
            Status status = Status.fromCode(in.readByte());
            if (status != Status.OK)
                return retry(status);

            int count = in.readUnsignedVInt32();
            List<Result> results = count == 0 ? Collections.emptyList() : new ArrayList<>(count);
            for (int i = 0; i < count; i++)
            {
                int candIdx = in.readUnsignedVInt32();
                byte kind = in.readByte();
                long ts = in.readVInt();
                long ldt = in.readVInt();
                int ttl = 0;
                if (kind == KIND_EXPIRED_CELL || kind == KIND_EXPIRED_LIVENESS)
                    ttl = in.readUnsignedVInt32();
                ByteBuffer val = null;
                byte[] startBound = null;
                byte[] endBound = null;
                if (kind == KIND_EXPIRED_CELL)
                {
                    if (in.readBoolean())
                        val = ByteBufferUtil.readWithVIntLength(in);
                }
                else if (kind == KIND_RANGE_DELETION)
                {
                    if (in.readBoolean())
                    {
                        int sLen = in.readUnsignedVInt32();
                        startBound = new byte[sLen];
                        in.readFully(startBound);
                        int eLen = in.readUnsignedVInt32();
                        endBound = new byte[eLen];
                        in.readFully(endBound);
                    }
                }
                results.add(new Result(candIdx, kind, ts, ldt, ttl, val, startBound, endBound));
            }
            return ok(results);
        }

        @Override
        public long serializedSize(TrieDeletionCheckResponse rsp, int version)
        {
            if (rsp.status != Status.OK)
                return 1L;
            long size = 1L + VIntCoding.computeUnsignedVIntSize(rsp.results.size());
            for (int i = 0; i < rsp.results.size(); i++)
            {
                Result r = rsp.results.get(i);
                size += VIntCoding.computeUnsignedVIntSize(r.candidateIndex)
                        + 1L
                        + TypeSizes.sizeofVInt(r.timestamp)
                        + TypeSizes.sizeofVInt(r.localDeletionTime);
                if (r.resultKind == KIND_EXPIRED_CELL || r.resultKind == KIND_EXPIRED_LIVENESS)
                    size += VIntCoding.computeUnsignedVIntSize(r.ttl);
                if (r.resultKind == KIND_EXPIRED_CELL)
                {
                    size += 1L;
                    if (r.valueBytes != null)
                        size += ByteBufferUtil.serializedSizeWithVIntLength(r.valueBytes);
                }
                else if (r.resultKind == KIND_RANGE_DELETION)
                {
                    size += 1L;
                    if (r.rangeStartBound != null && r.rangeEndBound != null)
                    {
                        size += VIntCoding.computeUnsignedVIntSize(r.rangeStartBound.length) + r.rangeStartBound.length
                                + VIntCoding.computeUnsignedVIntSize(r.rangeEndBound.length) + r.rangeEndBound.length;
                    }
                }
            }
            return size;
        }
    }
}
