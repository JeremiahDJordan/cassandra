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

package org.apache.cassandra.io.util;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;

/// Input from an array that does not change, so that what is read can refer to it instead of copying from it.
public final class OwnedDataInputBuffer extends DataInputBuffer
{
    public OwnedDataInputBuffer(byte[] bytes, int offset, int length)
    {
        super(bytes, offset, length);
    }

    /// Reads bytes that come after their length as a variable-length integer.
    public ByteBuffer readSliceWithVIntLength() throws IOException
    {
        int length = readUnsignedVInt32();
        if (length < 0 || length > buffer.remaining())
            throw new EOFException("Invalid length " + length + " with " + buffer.remaining() + " bytes left");
        ByteBuffer slice = buffer.slice();
        slice.limit(length);
        buffer.position(buffer.position() + length);
        return slice.slice();
    }
}
