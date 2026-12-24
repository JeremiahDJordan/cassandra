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

import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;

/// Wire request of `TRIE_READ_REQ` and `TRIE_RANGE_REQ`: a read and whether its response is projected.
public final class TrieReadCommand
{
    private static final int FLAG_PROJECTED = 1 << 0;
    private static final int KNOWN_FLAGS_MASK = 0x01;

    public static final IVersionedSerializer<TrieReadCommand> serializer = new Serializer();

    public final ReadCommand command;
    /// Whether to leave out what is not queried of the rows that are returned (see [TrieLocalReadExecutor#executeProjected]).
    /// Projected responses and digests can only be compared with other projected ones, and not merged.
    public final boolean isProjected;

    public TrieReadCommand(ReadCommand command, boolean isProjected)
    {
        this.command = command;
        this.isProjected = isProjected;
    }

    private static final class Serializer implements IVersionedSerializer<TrieReadCommand>
    {
        @Override
        public void serialize(TrieReadCommand request, DataOutputPlus out, int version) throws IOException
        {
            out.writeByte(request.isProjected ? FLAG_PROJECTED : 0);
            ReadCommand.serializer.serialize(request.command, out, version);
        }

        @Override
        public TrieReadCommand deserialize(DataInputPlus in, int version) throws IOException
        {
            int flags = in.readUnsignedByte();
            if ((flags & ~KNOWN_FLAGS_MASK) != 0)
                throw new IOException(String.format("Unknown trie read request flags 0x%02x", flags));
            return new TrieReadCommand(ReadCommand.serializer.deserialize(in, version), (flags & FLAG_PROJECTED) != 0);
        }

        @Override
        public long serializedSize(TrieReadCommand request, int version)
        {
            return 1L + ReadCommand.serializer.serializedSize(request.command, version);
        }
    }
}
