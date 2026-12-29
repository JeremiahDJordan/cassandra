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

package org.apache.cassandra.index.json;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;

import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.json.query.SortOrder;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

/**
 * The value of an expression in a statement that has an ORDER BY with a vector: the order, and behind it the text of the expression.
 */
final class OrderedValue
{
    /** No text in UTF-8 has this byte. */
    private static final byte MARK = (byte) 0xFF;

    /** Of the vectors. */
    final String column;
    final SortOrder order;
    final ByteBuffer text;

    private OrderedValue(String column, SortOrder order, ByteBuffer text)
    {
        this.column = column;
        this.order = order;
        this.text = text;
    }

    static boolean isOrdered(ByteBuffer value)
    {
        return value.hasRemaining() && value.get(value.position()) == MARK;
    }

    /**
     * @param candidates 0 if the query leaves them to the node
     */
    static ByteBuffer serialize(ByteBuffer text, ColumnMetadata column, ByteBuffer vector, int candidates)
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.writeByte(MARK);
            ByteBufferUtil.writeWithVIntLength(column.name.bytes, out);
            ByteBufferUtil.writeWithVIntLength(vector, out);
            out.writeUnsignedVInt32(candidates);
            out.write(text.duplicate());
            if (out.getLength() > FBUtilities.MAX_UNSIGNED_SHORT)
                throw new InvalidRequestException("The expression and the vector of the ORDER BY together may not be larger than 64K");
            return out.asNewBuffer();
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    static OrderedValue deserialize(ByteBuffer value)
    {
        try (DataInputBuffer in = new DataInputBuffer(value, true))
        {
            in.readByte();
            String column = ByteBufferUtil.string(ByteBufferUtil.readWithVIntLength(in));
            ByteBuffer bytes = ByteBufferUtil.readWithVIntLength(in);
            float[] vector = new float[bytes.remaining() / Float.BYTES];
            bytes.asFloatBuffer().get(vector);
            int candidates = in.readUnsignedVInt32();
            return new OrderedValue(column, new SortOrder(vector, candidates), ByteBufferUtil.read(in, in.available()));
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }
}
