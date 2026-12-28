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

package org.apache.cassandra.index.json.search;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import org.apache.cassandra.db.ReadResponse;
import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.index.json.CheckedInput;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;

/**
 * The rows of the first keys of a request, at least one, with their deletions and timestamps. A key without a row has an
 * empty response.
 */
public final class RowsBatch
{
    public static final IVersionedSerializer<RowsBatch> serializer = new Serializer();

    final List<ReadResponse> rows;
    /** What the node has used for the page, with that of the answers before. */
    final long usedSteps;

    RowsBatch(List<ReadResponse> rows, long usedSteps)
    {
        this.rows = rows;
        this.usedSteps = usedSteps;
    }

    private static final class Serializer implements IVersionedSerializer<RowsBatch>
    {
        @Override
        public void serialize(RowsBatch batch, DataOutputPlus out, int version) throws IOException
        {
            out.writeUnsignedVInt32(batch.rows.size());
            for (ReadResponse row : batch.rows)
                ReadResponse.serializer.serialize(row, out, version);
            out.writeUnsignedVInt(batch.usedSteps);
        }

        @Override
        public RowsBatch deserialize(DataInputPlus in, int version) throws IOException
        {
            int count = CheckedInput.readCount(in, Integer.MAX_VALUE);
            List<ReadResponse> rows = new ArrayList<>();
            for (int i = 0; i < count; i++)
                rows.add(ReadResponse.serializer.deserialize(in, version));
            return new RowsBatch(rows, in.readUnsignedVInt());
        }

        @Override
        public long serializedSize(RowsBatch batch, int version)
        {
            long size = TypeSizes.sizeofUnsignedVInt(batch.rows.size()) + TypeSizes.sizeofUnsignedVInt(batch.usedSteps);
            for (ReadResponse row : batch.rows)
                size += ReadResponse.serializer.serializedSize(row, version);
            return size;
        }
    }
}
