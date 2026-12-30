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
import java.util.UUID;

import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.utils.UUIDSerializer;

/// Wire request of `TRIE_READ_REQ` and `TRIE_RANGE_REQ`: a read, what its response is used for and the version of the schema that the
/// coordinator reads the response with.
public final class TrieReadCommand
{
    /// What the responses to a read are used for.
    public enum ResponseUse
    {
        /// They are merged, or compared and then merged if they differ.
        MERGED,
        /// They are only compared, and others are read if they differ. They leave out the cells and deletions that are not queried,
        /// except for the first live cell of a row that has no live liveness and no queried cell before it, as that tells that the
        /// row exists.
        ///
        /// If such responses are equal, each has what merging all of the replicas gives, as whatever is live in the merged data is
        /// live in the replica that it is from, and what all replicas return as live is not deleted in any of them. If they
        /// differ, they do not tell what is missing, so full responses have to be merged.
        COMPARED,
        /// The first one is used as it is. It does not tell what is deleted.
        SINGLE,
        /// Like `SINGLE`, but only the number of rows is used and what a further read needs to continue after them. It has no data.
        COUNT;

        private static final ResponseUse[] VALUES = values();
    }

    /// The bits of the flags that have the [ResponseUse].
    private static final int KNOWN_FLAGS_MASK = 0x03;

    public static final IVersionedSerializer<TrieReadCommand> serializer = new Serializer();

    public final ReadCommand command;
    public final ResponseUse responseUse;
    /// See [TrieReadMergeResolver#tableSchemaVersion].
    public final UUID schemaVersion;

    public TrieReadCommand(ReadCommand command, ResponseUse responseUse, UUID schemaVersion)
    {
        this.command = command;
        this.responseUse = responseUse;
        this.schemaVersion = schemaVersion;
    }

    private static final class Serializer implements IVersionedSerializer<TrieReadCommand>
    {
        @Override
        public void serialize(TrieReadCommand request, DataOutputPlus out, int version) throws IOException
        {
            out.writeByte(request.responseUse.ordinal());
            UUIDSerializer.serializer.serialize(request.schemaVersion, out, version);
            ReadCommand.serializer.serialize(request.command, out, version);
        }

        @Override
        public TrieReadCommand deserialize(DataInputPlus in, int version) throws IOException
        {
            int flags = in.readUnsignedByte();
            if ((flags & ~KNOWN_FLAGS_MASK) != 0)
                throw new IOException(String.format("Unknown trie read request flags 0x%02x", flags));
            UUID schemaVersion = UUIDSerializer.serializer.deserialize(in, version);
            return new TrieReadCommand(ReadCommand.serializer.deserialize(in, version), ResponseUse.VALUES[flags], schemaVersion);
        }

        @Override
        public long serializedSize(TrieReadCommand request, int version)
        {
            return 1L
                   + UUIDSerializer.serializer.serializedSize(request.schemaVersion, version)
                   + ReadCommand.serializer.serializedSize(request.command, version);
        }
    }
}
