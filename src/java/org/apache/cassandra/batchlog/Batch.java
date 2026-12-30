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
package org.apache.cassandra.batchlog;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.SerializationHelper;
import org.apache.cassandra.exceptions.IncompatibleSchemaException;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadataRef;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.vint.VIntCoding;

import static org.apache.cassandra.db.TypeSizes.sizeof;
import static org.apache.cassandra.db.TypeSizes.sizeofUnsignedVInt;

public final class Batch
{
    public static final Serializer serializer = new Serializer();

    public final TimeUUID id;
    public final long creationTime; // time of batch creation (in microseconds)

    // one of these will always be empty
    final Collection<Mutation> decodedMutations;
    final Collection<ByteBuffer> encodedMutations;

    private Batch(TimeUUID id, long creationTime, Collection<Mutation> decodedMutations, Collection<ByteBuffer> encodedMutations)
    {
        this.id = id;
        this.creationTime = creationTime;

        this.decodedMutations = decodedMutations;
        this.encodedMutations = encodedMutations;
    }

    /**
     * Creates a 'local' batch - with all enclosed mutations in decoded form (as Mutation instances)
     */
    public static Batch createLocal(TimeUUID id, long creationTime, Collection<Mutation> mutations)
    {
        return new Batch(id, creationTime, mutations, Collections.emptyList());
    }

    /**
     * Creates a 'remote' batch - with all enclosed mutations in encoded form (as ByteBuffer instances)
     *
     * The mutations are encoded using the storage messaging version, see
     * {@link StorageCompatibilityMode#storageMessagingVersion()}, but for those this node couldn't decode, kept as
     * received (see {@link Serializer#deserialize}).
     */
    @SuppressWarnings("RedundantTypeArguments")
    public static Batch createRemote(TimeUUID id, long creationTime, Collection<ByteBuffer> mutations)
    {
        return new Batch(id, creationTime, Collections.<Mutation>emptyList(), mutations);
    }

    /**
     * Count of the mutations in the batch.
     */
    public int size()
    {
        return decodedMutations.size() + encodedMutations.size();
    }
    
    public Collection<ByteBuffer> getEncodedMutations()
    {
        return encodedMutations;
    }

    public Collection<Mutation> getDecodedMutations()
    {
        return decodedMutations;
    }

    /**
     * Local batches contain only already decoded {@link Mutation} instances. Unlike remote 
     * batches, which contain mutations encoded as {@link ByteBuffer} instances, local batches 
     * can be serialized and sent over the wire.
     * 
     * @return {@code true} if there are no encoded mutations present, and {@code false} otherwise 
     */
    public boolean isLocal()
    {
        return encodedMutations.isEmpty();
    }
    
    public static final class Serializer implements IVersionedSerializer<Batch>
    {
        public long serializedSize(Batch batch, int version)
        {
            assert batch.isLocal() : "attempted to serialize a 'remote' batch";

            long size = TimeUUID.sizeInBytes();
            size += sizeof(batch.creationTime);

            size += sizeofUnsignedVInt(batch.decodedMutations.size());
            for (Mutation mutation : batch.decodedMutations)
            {
                int mutationSize = mutation.serializedSize(version);
                size += sizeofUnsignedVInt(mutationSize);
                size += mutationSize;
            }

            return size;
        }

        public void serialize(Batch batch, DataOutputPlus out, int version) throws IOException
        {
            assert batch.isLocal() : "attempted to serialize a 'remote' batch";

            batch.id.serialize(out);
            out.writeLong(batch.creationTime);

            out.writeUnsignedVInt32(batch.decodedMutations.size());
            for (Mutation mutation : batch.decodedMutations)
            {
                out.writeUnsignedVInt32(mutation.serializedSize(version));
                Mutation.serializer.serialize(mutation, out, version);
            }
        }

        public Batch deserialize(DataInputPlus in, int version) throws IOException
        {
            TimeUUID id = TimeUUID.deserialize(in);
            long creationTime = in.readLong();

            /*
             * The encoded mutations are stored verbatim, tagged with the storage version, so if the version doesn't
             * serialize as the storage one, we decode them instead, to deal with compatibility. From 4.0 on, except
             * DSE 6.8's partition updates, mutations serialize differently only in the form of a LIVE deletion, so
             * only those that can hold one in another form are decoded, unless only one of the versions has the format
             * byte of partition updates. In a DSE 6 mode, whose batches DSE 6 reads after a rollback, they are all
             * decoded unless they arrived at the storage version.
             */
            int storageVersion = StorageCompatibilityMode.current().storageMessagingVersion();
            if (MessagingService.serializationVersion(version) == storageVersion)
                return createRemote(id, creationTime, readEncodedMutations(in));
            if (version < MessagingService.VERSION_40 || version == MessagingService.VERSION_DSE_68 || DseCompat.isDse6()
                || PartitionUpdate.PartitionUpdateSerializer.hasFormatByte(version) != PartitionUpdate.PartitionUpdateSerializer.hasFormatByte(storageVersion))
                return createLocal(id, creationTime, decodeMutations(in, version));
            return readMutations(id, creationTime, in, version, storageVersion);
        }

        private static Collection<ByteBuffer> readEncodedMutations(DataInputPlus in) throws IOException
        {
            int count = in.readUnsignedVInt32();

            ArrayList<ByteBuffer> mutations = new ArrayList<>(count);
            for (int i = 0; i < count; i++)
                mutations.add(ByteBufferUtil.readWithVIntLength(in));

            return mutations;
        }

        /**
         * Reads mutations serialized at {@code version}, of 4.0 or later, to store at {@code storageVersion}: each as it
         * arrived if it serializes the same at both or can't be decoded here, and serialized again at
         * {@code storageVersion} otherwise.
         */
        private static Batch readMutations(TimeUUID id, long creationTime, DataInputPlus in, int version, int storageVersion) throws IOException
        {
            Collection<ByteBuffer> encoded = readEncodedMutations(in);
            List<ByteBuffer> stored = new ArrayList<>(encoded.size());
            for (ByteBuffer mutation : encoded)
                stored.add(serializesAs(mutation, version, storageVersion) ? mutation : reserialize(mutation, version, storageVersion));
            return createRemote(id, creationTime, stored);
        }

        /**
         * Serializes the given mutation, serialized at {@code version}, at {@code storageVersion}. A mutation of a
         * table or column this node doesn't know yet can't be decoded, and is kept as it arrived.
         */
        private static ByteBuffer reserialize(ByteBuffer mutation, int version, int storageVersion) throws IOException
        {
            Mutation decoded;
            try
            {
                decoded = Mutation.serializer.deserialize(new DataInputBuffer(mutation, true), version);
            }
            catch (IncompatibleSchemaException | RuntimeException e)
            {
                // an unknown table throws the former, an unknown column the latter (Columns)
                return mutation;
            }
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                Mutation.serializer.serialize(decoded, out, storageVersion);
                return out.buffer();
            }
        }

        /**
         * Whether {@code mutation}, serialized at {@code version}, serializes the same at {@code storageVersion}: it has
         * one table, read from the start of its bytes, which this node knows and whose rows serialize the same at both
         * (see {@link SerializationHelper#serializesDifferently}).
         */
        private static boolean serializesAs(ByteBuffer mutation, int version, int storageVersion)
        {
            int position = mutation.position();
            if (VIntCoding.getUnsignedVInt32(mutation, position) != 1)
                return false;
            position += VIntCoding.computeUnsignedVIntSize(1);
            if (Mutation.MutationSerializer.hasLengthOfUpdate(1, version))
                position += Integer.BYTES;
            if (mutation.limit() - position < 2 * Long.BYTES)
                return false;
            TableMetadataRef table = Schema.instance.getTableMetadataRef(TableId.fromUUID(new UUID(mutation.getLong(position), mutation.getLong(position + 8))));
            return table != null && !SerializationHelper.serializesDifferently(table.get(), version, storageVersion);
        }

        private static Collection<Mutation> decodeMutations(DataInputPlus in, int version) throws IOException
        {
            int count = in.readUnsignedVInt32();

            ArrayList<Mutation> mutations = new ArrayList<>(count);
            for (int i = 0; i < count; i++)
            {
                in.readUnsignedVInt32(); // skip mutation size
                mutations.add(Mutation.serializer.deserialize(in, version));
            }

            return mutations;
        }
    }
}
