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
package org.apache.cassandra.db;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.partitions.ImmutableBTreePartition;
import org.apache.cassandra.db.partitions.SingletonUnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterators;
import org.apache.cassandra.db.rows.AbstractUnfilteredRowIterator;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.RangeTombstoneMarker;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Rows;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterators;
import org.apache.cassandra.db.rows.WrappingUnfilteredRowIterator;
import org.apache.cassandra.db.transform.Transformation;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.metrics.ReadResponseMetrics;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.ExpMovingAverage;
import org.apache.cassandra.utils.MovingAverage;
import org.apache.cassandra.utils.Throwables;

import static org.apache.cassandra.db.RepairedDataInfo.NO_OP_REPAIRED_DATA_INFO;

public abstract class ReadResponse
{
    // Serializer for single partition read response
    public static final IVersionedSerializer<ReadResponse> serializer = new Serializer();

    // Per-request limits for keeping a local single-partition read response in memory. Unfiltered objects are
    // kept as an in-memory partition, and once either enabled limit is reached the whole response is serialized
    // instead, so a response is either fully in memory or fully serialized. Each limit is disabled independently
    // by setting it to <= 0.
    //   - IN_MEMORY_MAX_ROWS: maximum number of in-memory Unfiltered objects (rows and range tombstone markers).
    //   - IN_MEMORY_MAX_SIZE: maximum accumulated unshared heap size (in bytes) of the in-memory Unfiltered objects.
    // ONE/LOCAL_ONE reads use separate higher limits: the local read is consumed directly
    // without waiting for cross-replica interactions, so it is worth keeping more of it in memory.
    // NOTE: the limits won't be enforced across a range tombstone span (for correctness reasons),
    // so in rare pathological cases we may consume more.
    static final int IN_MEMORY_MAX_ROWS = CassandraRelevantProperties.DATA_RESPONSE_IN_MEMORY_MAX_ROWS.getInt();
    static final long IN_MEMORY_MAX_SIZE = CassandraRelevantProperties.DATA_RESPONSE_IN_MEMORY_MAX_SIZE.getSizeInBytes();
    static final int IN_MEMORY_MAX_ROWS_CL_ONE = CassandraRelevantProperties.DATA_RESPONSE_IN_MEMORY_MAX_ROWS_CL_ONE.getInt();
    static final long IN_MEMORY_MAX_SIZE_CL_ONE = CassandraRelevantProperties.DATA_RESPONSE_IN_MEMORY_MAX_SIZE_CL_ONE.getSizeInBytes();

    protected ReadResponse()
    {
    }

    private static int inMemoryMaxRows(boolean localReplicaOnly)
    {
        return localReplicaOnly ? IN_MEMORY_MAX_ROWS_CL_ONE : IN_MEMORY_MAX_ROWS;
    }

    private static long inMemoryMaxHeapSize(boolean localReplicaOnly)
    {
        return localReplicaOnly ? IN_MEMORY_MAX_SIZE_CL_ONE : IN_MEMORY_MAX_SIZE;
    }

    static boolean inMemoryLocalResponseEnabled(boolean localReplicaOnly)
    {
        return inMemoryMaxRows(localReplicaOnly) > 0 || inMemoryMaxHeapSize(localReplicaOnly) > 0;
    }

    @VisibleForTesting
    int inMemoryUnfilteredCount()
    {
        return 0;
    }

    public static ReadResponse createDataResponse(UnfilteredPartitionIterator data, ReadCommand command, RepairedDataInfo rdi)
    {
        return createDataResponse(data, command, rdi, MessagingService.current_version);
    }

    static ReadResponse createDataResponse(UnfilteredPartitionIterator data,
                                           ReadCommand command,
                                           RepairedDataInfo rdi,
                                           int version)
    {
        return new LocalDataResponse(data, command, rdi, version);
    }

    /**
     * The data response of a coordinator's own single partition read, which keeps the digest of its data as read.
     * DSE 6.8 and 6.9 digest a coordinator's own data with the type each cell was read with (see
     * SerializationHeader#columnAsWritten), which the data built from it doesn't keep.
     */
    static ReadResponse createLocalDataResponse(UnfilteredPartitionIterator data, ReadCommand command,
                                                RepairedDataInfo rdi)
    {
        Digest digest = Digest.forReadResponse();
        return new LocalDataResponse(digesting(data, digest), command, rdi, MessagingService.current_version, digest);
    }

    /**
     * {@code iterator}, digesting its partitions into {@code digest} as they are read, as
     * {@link UnfilteredPartitionIterators#digest} does in the DSE 6 modes; Dse6FrozenUdtDigestTest
     * (testOwnDataDigestMatchesReplicaDigest) checks that the two give the same digest.
     */
    private static UnfilteredPartitionIterator digesting(UnfilteredPartitionIterator iterator, Digest digest)
    {
        return Transformation.apply(iterator, new Transformation<UnfilteredRowIterator>()
        {
            @Override
            protected UnfilteredRowIterator applyToPartition(UnfilteredRowIterator partition)
            {
                if (partition.isEmpty())
                    return partition;
                UnfilteredRowIterators.digestBeforeRows(partition, digest);
                return Transformation.apply(partition, this);
            }

            @Override
            protected Row applyToRow(Row row)
            {
                row.digest(digest);
                return row;
            }

            @Override
            protected RangeTombstoneMarker applyToMarker(RangeTombstoneMarker marker)
            {
                marker.digest(digest);
                return marker;
            }
        });
    }

    public static ReadResponse createDataResponse(UnfilteredPartitionIterator data, ReadCommand command)
    {
        return new LocalDataResponse(data, command, NO_OP_REPAIRED_DATA_INFO, MessagingService.current_version);
    }

    static ReadResponse createInMemoryDataResponse(UnfilteredPartitionIterator data, ReadCommand command, RepairedDataInfo rdi, boolean oneOrLocalOne)
    {
        return createInMemoryDataResponse(data, command, rdi, inMemoryMaxRows(oneOrLocalOne), inMemoryMaxHeapSize(oneOrLocalOne));
    }

    @VisibleForTesting
    static ReadResponse createInMemoryDataResponse(UnfilteredPartitionIterator data, ReadCommand command, RepairedDataInfo rdi,
                                                   int inMemoryMaxRows, long inMemoryMaxHeapSize)
    {
        return InMemoryDataResponse.build(data, command, rdi, inMemoryMaxRows, inMemoryMaxHeapSize);
    }

    @VisibleForTesting
    public static ReadResponse createRemoteDataResponse(UnfilteredPartitionIterator data,
                                                        ByteBuffer repairedDataDigest,
                                                        boolean isRepairedDigestConclusive,
                                                        ReadCommand command,
                                                        int version)
    {
        return new RemoteDataResponse(LocalDataResponse.build(data, command.columnFilter(version)),
                                      repairedDataDigest,
                                      isRepairedDigestConclusive,
                                      version);
    }


    public static ReadResponse createDigestResponse(UnfilteredPartitionIterator data, ReadCommand command)
    {
        return new DigestResponse(makeDigest(data, command));
    }

    public abstract UnfilteredPartitionIterator makeIterator(ReadCommand command);
    public abstract ByteBuffer digest(ReadCommand command);
    public abstract ByteBuffer repairedDataDigest();
    public abstract boolean isRepairedDigestConclusive();
    public abstract boolean mayIncludeRepairedDigest();

    public abstract boolean isDigestResponse();

    @VisibleForTesting
    boolean keepsDigestAsRead()
    {
        return false;
    }

    /**
     * Indicates whether this response type supports response size tracking for metrics.
     * Some response types (like MultiRangeReadResponse) may not support payload size calculation
     * and will throw UnsupportedOperationException when attempting to serialize for size calculation.
     * 
     * @return true if this response supports size tracking, false otherwise
     */
    public boolean supportsResponseSizeTracking()
    {
        return true;
    }

    /**
     * Creates a string of the requested partition in this read response suitable for debugging.
     */
    public String toDebugString(ReadCommand command, DecoratedKey key)
    {
        if (isDigestResponse())
            return "Digest:0x" + ByteBufferUtil.bytesToHex(digest(command));

        try (UnfilteredPartitionIterator iter = makeIterator(command))
        {
            while (iter.hasNext())
            {
                try (UnfilteredRowIterator partition = iter.next())
                {
                    if (partition.partitionKey().equals(key))
                        return toDebugString(partition, command.metadata());
                }
            }
        }
        return String.format("<key %s not found (repaired_digest=%s repaired_digest_conclusive=%s)>",
                             key, ByteBufferUtil.bytesToHex(repairedDataDigest()), isRepairedDigestConclusive());
    }

    private String toDebugString(UnfilteredRowIterator partition, TableMetadata metadata)
    {
        StringBuilder sb = new StringBuilder();

        sb.append(String.format("[%s] key=%s partition_deletion=%s columns=%s repaired_digest=%s repaired_digest_conclusive==%s",
                                metadata,
                                metadata.partitionKeyType.getString(partition.partitionKey().getKey()),
                                partition.partitionLevelDeletion(),
                                partition.columns(),
                                ByteBufferUtil.bytesToHex(repairedDataDigest()),
                                isRepairedDigestConclusive()
                                ));

        if (partition.staticRow() != Rows.EMPTY_STATIC_ROW)
            sb.append("\n    ").append(partition.staticRow().toString(metadata, true));

        while (partition.hasNext())
            sb.append("\n    ").append(partition.next().toString(metadata, true));

        return sb.toString();
    }

    /**
     * For range reads Accord generates multiple responses per node because each command store executes
     * the reads independently. The responses are already sorted in token order so the iterators or digests can be
     * merged and still produce a consistent result across different nodes.
     *
     * This can *only* be called from the node producing the results not the coordinator because isEmptyDigest is
     * not serialized
     */
    public static ReadResponse merge(List<ReadResponse> responses, ReadCommand command)
    {
        if (responses.get(0).isDigestResponse())
        {
            Digest digest = Digest.forReadResponse();
            for (ReadResponse response : responses)
                digest.update(((DigestResponse)response).digest);
            return new DigestResponse(ByteBuffer.wrap(digest.digest()));
        }
        else
        {
            List<UnfilteredPartitionIterator> iterators = new ArrayList<>(responses.size());
            for (ReadResponse response : responses)
                iterators.add(response.makeIterator(command));

            // Range responses will not respect the limit because each command store returns a separate response
            // so we effectively deserialize and then reserialize in order to apply the limits
            // Wasteful, but better than sending it to the coordinator to do it
            UnfilteredPartitionIterator filtered = command.limits().filter(UnfilteredPartitionIterators.concat(iterators), 0, command.selectsFullPartition());
            return new LocalDataResponse(filtered, command, NO_OP_REPAIRED_DATA_INFO, MessagingService.current_version);
        }
    }

    protected static ByteBuffer makeDigest(UnfilteredPartitionIterator iterator, ReadCommand command)
    {
        Digest digest = Digest.forReadResponse();
        // in a DSE mode the digest covers the whole data, as a DSE replica's does
        UnfilteredPartitionIterator digested = DseCompat.enabled() ? iterator : command.digestedData(iterator);
        UnfilteredPartitionIterators.digest(digested, digest, command.digestVersion());
        return ByteBuffer.wrap(digest.digest());
    }

    private static class DigestResponse extends ReadResponse
    {
        private final ByteBuffer digest;

        private DigestResponse(ByteBuffer digest)
        {
            super();
            assert digest.hasRemaining();
            this.digest = digest;
        }

        public UnfilteredPartitionIterator makeIterator(ReadCommand command)
        {
            throw new UnsupportedOperationException();
        }

        public boolean mayIncludeRepairedDigest()
        {
            return false;
        }

        public ByteBuffer repairedDataDigest()
        {
            throw new UnsupportedOperationException();
        }

        public boolean isRepairedDigestConclusive()
        {
            throw new UnsupportedOperationException();
        }

        public ByteBuffer digest(ReadCommand command)
        {
            // We assume that the digest is in the proper version, which bug excluded should be true since this is called with
            // ReadCommand.digestVersion() as argument and that's also what we use to produce the digest in the first place.
            // Validating it's the proper digest in this method would require sending back the digest version along with the
            // digest which would waste bandwith for little gain.
            return digest;
        }

        public boolean isDigestResponse()
        {
            return true;
        }
    }

    // built on the owning node responding to a query
    private static class LocalDataResponse extends DataResponse
    {
        // Exponential moving average of response sizes, used to set initial size of output buffer.
        private static final MovingAverage estimatedResponseBytes = ExpMovingAverage.decayBy1000();
        private static final int bufferInitialSizeMin = CassandraRelevantProperties.DATA_RESPONSE_BUFFER_INITIAL_SIZE_MIN.getInt();
        private static final int bufferInitialSizeMax = CassandraRelevantProperties.DATA_RESPONSE_BUFFER_INITIAL_SIZE_MAX.getInt();

        /**
         * In DSE 6 compatibility mode only, null without it and for data built at a pre-4.0 version: serializes the
         * data again for a pre-4.0 peer.
         */
        private final Pre40Data pre40;

        // the digest of the data as read, if made then
        @Nullable
        private final ByteBuffer digest;

        private LocalDataResponse(UnfilteredPartitionIterator iter,
                                  ReadCommand command,
                                  RepairedDataInfo rdi,
                                  int version)
        {
            this(iter, command, rdi, version, null);
        }

        private LocalDataResponse(UnfilteredPartitionIterator iter,
                                  ReadCommand command,
                                  RepairedDataInfo rdi,
                                  int version,
                                  @Nullable Digest digest)
        {
            // the repaired data digest and the digest are complete only once build() has consumed the iterator
            super(build(iter, command.columnFilter(), version),
                  rdi.getDigest(), rdi.isConclusive(),
                  version,
                  DeserializationHelper.Flag.LOCAL);
            // data built at a pre-4.0 version is sent as built at every version: readDeletionTime reads LIVE from the
            // timestamp alone
            pre40 = version < MessagingService.VERSION_40 ? null : newPre40Data(iter, command.columnFilter());
            this.digest = digest == null ? null : ByteBuffer.wrap(digest.digest());
        }

        @Override
        public ByteBuffer digest(ReadCommand command)
        {
            return digest == null ? super.digest(command) : digest;
        }

        @Override
        boolean keepsDigestAsRead()
        {
            return digest != null;
        }

        private static Pre40Data newPre40Data(UnfilteredPartitionIterator iter, ColumnFilter selection)
        {
            // the data is read again with the very table and filter it was built with (the table of the iterator,
            // which build() has consumed, is still at hand)
            return DseCompat.enabled() ? new Pre40Data(iter.metadata(), selection) : null;
        }

        @Override
        ByteBuffer pre40Data(int version)
        {
            return pre40 == null ? super.pre40Data(version) : pre40.at(version, super.pre40Data(version));
        }

        // Wraps an already-serialized response buffer; used when a local in-memory response outgrows its limits and
        // is serialized fully (see InMemoryDataResponse.build).
        private LocalDataResponse(ByteBuffer data, ByteBuffer repairedDataDigest, boolean isRepairedDigestConclusive)
        {
            super(data, repairedDataDigest, isRepairedDigestConclusive, MessagingService.current_version, DeserializationHelper.Flag.LOCAL);
            // the coordinator's own response, never sent
            pre40 = null;
            digest = null;
        }

        private static ByteBuffer build(UnfilteredPartitionIterator iter, ColumnFilter selection)
        {
            return build(iter, selection, MessagingService.current_version);
        }

        private static ByteBuffer build(UnfilteredPartitionIterator iter, ColumnFilter selection, int version)
        {
            int initialBufferSize = bufferInitialSizeMin;

            if (bufferInitialSizeMax > bufferInitialSizeMin)
            {
                // Size output buffer to 10% above the moving average to absorb minor variance and limit rebuffering.
                double estimatedResponseSize = estimatedResponseBytes.get();
                double bufferSizeEstimate = Double.isNaN(estimatedResponseSize) ? bufferInitialSizeMin : estimatedResponseSize * 1.1;
                initialBufferSize = Math.min((int) bufferSizeEstimate, bufferInitialSizeMax);
            }

            try (DataOutputBuffer buffer = new DataOutputBuffer(initialBufferSize))
            {
                UnfilteredPartitionIterators.serializerForIntraNode().serialize(iter, selection, buffer, version);
                estimatedResponseBytes.update(buffer.position());
                return buffer.buffer(false);
            }
            catch (IOException e)
            {
                // We're serializing in memory so this shouldn't happen
                throw new RuntimeException(e);
            }
        }
    }

    /**
     * The data of a local response serialized again at a pre-4.0 version, for a DSE 6 peer. It is built at the current
     * version, whose layout of the partitions is that of 3.0 but for the encoding of a LIVE deletion time, which a
     * 32-bit reader takes for a deletion
     * ({@link SerializationHeader#writeDeletionTime(DeletionTime, DataOutputPlus, int)}). The message is sized, then
     * written: the last serialization is kept for the second call. The data is read again with the column filter it
     * was built with, so that it is serialized again as built. The cost, in DSE 6 compatibility mode only: one more
     * small object per local data response not built at a pre-4.0 version, and for such a response sent to a DSE 6
     * peer (one whose version was not known when it was built) one more deserialization and serialization of its data,
     * and a second copy of it, kept as long as the response.
     */
    private static final class Pre40Data
    {
        private final TableMetadata metadata;
        private final ColumnFilter selection;
        private volatile Serialized last;

        /** The data serialized at {@link #version}. */
        private static final class Serialized
        {
            private final int version;
            private final ByteBuffer data;

            private Serialized(int version, ByteBuffer data)
            {
                this.version = version;
                this.data = data;
            }
        }

        private Pre40Data(TableMetadata metadata, ColumnFilter selection)
        {
            this.metadata = metadata;
            this.selection = selection;
        }

        /** {@code data}, serialized at the current version, serialized at {@code version}. */
        private ByteBuffer at(int version, ByteBuffer data)
        {
            Serialized serialized = last;
            if (serialized != null && serialized.version == version)
                return serialized.data;

            try (DataInputBuffer in = new DataInputBuffer(data, true);
                 UnfilteredPartitionIterator iterator =
                     UnfilteredPartitionIterators.serializerForIntraNode().deserialize(in,
                                                                                      MessagingService.current_version,
                                                                                      metadata,
                                                                                      selection,
                                                                                      DeserializationHelper.Flag.LOCAL);
                 DataOutputBuffer out = new DataOutputBuffer())
            {
                UnfilteredPartitionIterators.serializerForIntraNode().serialize(iterator, selection, out, version);
                ByteBuffer atVersion = out.buffer();
                last = new Serialized(version, atVersion);
                return atVersion;
            }
            catch (IOException e)
            {
                // We're serializing in memory so this shouldn't happen
                throw new RuntimeException(e);
            }
        }
    }

    // built on the coordinator node receiving a response
    private static class RemoteDataResponse extends DataResponse
    {
        protected RemoteDataResponse(ByteBuffer data,
                                     ByteBuffer repairedDataDigest,
                                     boolean isRepairedDigestConclusive,
                                     int version)
        {
            super(data, repairedDataDigest, isRepairedDigestConclusive, version, DeserializationHelper.Flag.FROM_REMOTE);
        }
    }

    static abstract class DataResponse extends ReadResponse
    {
        // TODO: can the digest be calculated over the raw bytes now?
        // The response, serialized in the current messaging version (in DSE 6 compatibility mode, at a pre-4.0 one when
        // built for such a coordinator)
        private final ByteBuffer data;
        private final ByteBuffer repairedDataDigest;
        private final boolean isRepairedDigestConclusive;
        private final int dataSerializationVersion;
        private final DeserializationHelper.Flag flag;

        protected DataResponse(ByteBuffer data,
                               ByteBuffer repairedDataDigest,
                               boolean isRepairedDigestConclusive,
                               int dataSerializationVersion,
                               DeserializationHelper.Flag flag)
        {
            super();
            this.data = data;
            this.repairedDataDigest = repairedDataDigest;
            this.isRepairedDigestConclusive = isRepairedDigestConclusive;
            this.dataSerializationVersion = dataSerializationVersion;
            this.flag = flag;
        }

        public UnfilteredPartitionIterator makeIterator(ReadCommand command)
        {
            try (DataInputBuffer in = new DataInputBuffer(data, true))
            {
                // Note that the command parameter shadows the 'command' field and this is intended because
                // the later can be null (for RemoteDataResponse as those are created in the serializers and
                // those don't have easy access to the command). This is also why we need the command as parameter here.
                // A remote replica serialized the data with the column filter it was sent.
                ColumnFilter columnFilter = flag == DeserializationHelper.Flag.FROM_REMOTE
                                            ? command.columnFilter(dataSerializationVersion)
                                            : command.columnFilter();
                return UnfilteredPartitionIterators.serializerForIntraNode().deserialize(in,
                                                                                         dataSerializationVersion,
                                                                                         command.metadata(),
                                                                                         columnFilter,
                                                                                         flag);
            }
            catch (IOException e)
            {
                // We're deserializing in memory so this shouldn't happen
                throw new RuntimeException(e);
            }
        }

        /**
         * The data as sent at {@code version}, a pre-4.0 version (DSE 6 compatibility mode): that of a local response
         * serialized again at that version, as built otherwise.
         */
        ByteBuffer pre40Data(int version)
        {
            return getSerializedData();
        }

        public boolean mayIncludeRepairedDigest()
        {
            return dataSerializationVersion >= MessagingService.VERSION_40;
        }

        public ByteBuffer repairedDataDigest()
        {
            return repairedDataDigest;
        }

        public boolean isRepairedDigestConclusive()
        {
            return isRepairedDigestConclusive;
        }

        public ByteBuffer digest(ReadCommand command)
        {
            try (UnfilteredPartitionIterator iterator = makeIterator(command))
            {
                return makeDigest(iterator, command);
            }
        }

        public boolean isDigestResponse()
        {
            return false;
        }

        protected ByteBuffer getSerializedData()
        {
            return data;
        }
    }

    // built on the coordinator for local single-partition reads; never sent over the network.
    // Holds the whole response as an in-memory object graph. Only used when the response fits within the per-request
    // limits; larger responses are serialized in full and returned as an ordinary LocalDataResponse instead
    private static class InMemoryDataResponse extends DataResponse
    {
        // An empty static row which is intentionally not the Rows.EMPTY_STATIC_ROW singleton
        private static final Row PRESENT_EMPTY_STATIC_ROW = BTreeRow.emptyRow(Clustering.STATIC_CLUSTERING);

        // the whole response as an in-memory partition; null if the response was empty
        private final ImmutableBTreePartition partition;

        static ReadResponse build(UnfilteredPartitionIterator iter, ReadCommand command, RepairedDataInfo rdi,
                                  int inMemoryMaxRows, long inMemoryMaxHeapSize)
        {
            if (!iter.hasNext())
            {
                // Empty response
                ReadResponseMetrics.inMemoryResponses.inc();
                return new InMemoryDataResponse(null, rdi.getDigest(), rdi.isConclusive());
            }

            ImmutableBTreePartition partition = null;
            ByteBuffer serialized = null;
            // Closing rowIter is our job, LimitedUnfilteredRowIterator deliberately never closes what it wraps.
            // On the overflow path the serializer closes it too. The CloseOnceRowIterator wrapper makes closing
            // harmless. The close is explicit rather than try-with-resources so that failure when closing the
            // iterator does not mask the exception being propagated.
            UnfilteredRowIterator rowIter = iter.next();
            Throwable failure = null;
            try
            {
                LimitedUnfilteredRowIterator limitedIter = new LimitedUnfilteredRowIterator(rowIter, inMemoryMaxRows, inMemoryMaxHeapSize);
                partition = ImmutableBTreePartition.create(limitedIter);

                if (limitedIter.hasOverflow())
                {
                    // if a per-request limit is crossed then fall back to the ordinary serialized representation.
                    (limitedIter.overflowedByRowLimit() ? ReadResponseMetrics.inMemoryRowLimitHits
                                                        : ReadResponseMetrics.inMemorySizeLimitHits).inc();
                    // make closing of the iterator idempotent to avoid double close
                    rowIter = new CloseOnceRowIterator(rowIter);
                    serialized = serialize(command, partition, rowIter);
                }
            }
            catch (Throwable t)
            {
                failure = t;
            }

            try
            {
                rowIter.close();
            }
            catch (Throwable t)
            {
                failure = Throwables.merge(failure, t);
            }
            Throwables.maybeFail(failure);

            // Capture digest after consuming and closing the iterator so any RepairedDataInfo transformations are reflected.
            if (serialized != null)
                return new LocalDataResponse(serialized, rdi.getDigest(), rdi.isConclusive());

            ReadResponseMetrics.inMemoryResponses.inc();
            return new InMemoryDataResponse(partition, rdi.getDigest(), rdi.isConclusive());
        }

        // Serializes the full response (the already-consumed in-memory prefix followed by the remaining rows) into a
        // buffer in the intra-node partition format, so it can be read back like any other serialized DataResponse.
        private static ByteBuffer serialize(ReadCommand command, ImmutableBTreePartition prefix, UnfilteredRowIterator suffix)
        {
            UnfilteredRowIterator prefixIter = unfilteredIteratorAsRead(prefix, prefix.metadata(), command.columnFilter(), suffix.isReverseOrder());
            UnfilteredRowIterator combined = UnfilteredRowIterators.concat(prefixIter, suffix);
            UnfilteredPartitionIterator partitionIter = new SingletonUnfilteredPartitionIterator(combined);
            return LocalDataResponse.build(partitionIter, command.columnFilter());
        }

        private static class CloseOnceRowIterator implements WrappingUnfilteredRowIterator
        {
            private final UnfilteredRowIterator wrapped;
            private boolean closed;

            CloseOnceRowIterator(UnfilteredRowIterator wrapped)
            {
                this.wrapped = wrapped;
            }

            @Override
            public UnfilteredRowIterator wrapped()
            {
                return wrapped;
            }

            @Override
            public void close()
            {
                if (closed)
                    return;

                closed = true;
                wrapped.close();
            }
        }

        private InMemoryDataResponse(ImmutableBTreePartition partition,
                                     ByteBuffer repairedDataDigest, boolean isRepairedDigestConclusive)
        {
            super(null, repairedDataDigest, isRepairedDigestConclusive, MessagingService.current_version, DeserializationHelper.Flag.LOCAL);
            this.partition = partition;
        }

        @Override
        @VisibleForTesting
        int inMemoryUnfilteredCount()
        {
            if (partition == null)
                return 0;
            int count = 0;
            try (UnfilteredRowIterator iter = partition.unfilteredIterator())
            {
                while (iter.hasNext())
                {
                    iter.next();
                    count++;
                }
            }
            return count;
        }

        // Decorating iterator that stops once a per-request limit is reached and records whether overflow occurred and which limit caused it.
        // Does NOT close the wrapped iterator on close() so the caller can continue reading overflow rows.
        private static class LimitedUnfilteredRowIterator extends AbstractUnfilteredRowIterator
        {
            private final UnfilteredRowIterator wrapped;
            private final int inMemoryMaxRows;
            private final long inMemoryMaxHeapSize;

            private int unfilteredCount = 0;
            private long accumulatedHeapSize = 0;
            private boolean hasOverflow = false;
            private boolean overflowByRowLimit = false;
            private boolean insideOpenMarker = false;

            private LimitedUnfilteredRowIterator(UnfilteredRowIterator wrapped, int inMemoryMaxRows, long inMemoryMaxHeapSize)
            {
                super(wrapped.metadata(),
                      wrapped.partitionKey(),
                      wrapped.partitionLevelDeletion(),
                      wrapped.columns(),
                      wrapped.staticRow(),
                      wrapped.isReverseOrder(),
                      wrapped.stats());
                this.wrapped = wrapped;
                this.inMemoryMaxRows = inMemoryMaxRows;
                this.inMemoryMaxHeapSize = inMemoryMaxHeapSize;
            }

            boolean hasOverflow()
            {
                return hasOverflow;
            }

            boolean overflowedByRowLimit()
            {
                return overflowByRowLimit;
            }

            @Override
            protected Unfiltered computeNext()
            {
                if (!wrapped.hasNext())
                    return endOfData();

                if (!insideOpenMarker)
                {
                    // We check the limits before consuming the next element because, to measure its heap size,
                    // we have to consume it from the original iterator. Once consumed, we cannot easily put it back.
                    // We do not keep a row in memory for long and pass it to serialization
                    if (inMemoryMaxRows > 0 && unfilteredCount >= inMemoryMaxRows)
                        return overflow(true);
                    if (inMemoryMaxHeapSize > 0 && accumulatedHeapSize >= inMemoryMaxHeapSize)
                        return overflow(false);
                }

                Unfiltered next = wrapped.next();
                if (next.isRangeTombstoneMarker())
                {
                    RangeTombstoneMarker marker = (RangeTombstoneMarker) next;
                    insideOpenMarker = marker.isOpen(isReverseOrder);
                }
                else
                {
                    next = withoutShadowedData((Row) next);
                }
                unfilteredCount++;
                // Compute the heap size only when the size limit is enabled to avoid overheads if it is not needed
                if (inMemoryMaxHeapSize > 0)
                    accumulatedHeapSize += unsharedHeapSize(next);
                return next;
            }

            // A row read back from a buffer is rebuilt cell by cell on top of its row deletion using BTreeRow.Builder.
            // The builder silently drops whatever that deletion covers.
            // So, we rebuild here the row in the same way, to avoid a digest mismatch.
            private static Row withoutShadowedData(Row row)
            {
                if (row.deletion().isLive())
                    return row;

                Row.Builder builder = BTreeRow.sortedBuilder();
                builder.newRow(row.clustering());
                builder.addPrimaryKeyLivenessInfo(row.primaryKeyLivenessInfo());
                builder.addRowDeletion(row.deletion());
                for (ColumnData cd : row)
                {
                    if (cd.column().isSimple())
                    {
                        builder.addCell((Cell<?>) cd);
                    }
                    else
                    {
                        ComplexColumnData complexData = (ComplexColumnData) cd;
                        if (!complexData.complexDeletion().isLive())
                            builder.addComplexDeletion(complexData.column(), complexData.complexDeletion());
                        for (Cell<?> cell : complexData)
                            builder.addCell(cell);
                    }
                }
                return builder.build();
            }

            private Unfiltered overflow(boolean byRowLimit)
            {
                hasOverflow = true;
                overflowByRowLimit = byRowLimit;
                return endOfData();
            }

            private static long unsharedHeapSize(Unfiltered unfiltered)
            {
                return unfiltered.isRow()
                       ? ((Row) unfiltered).unsharedHeapSize()
                       : ((RangeTombstoneMarker) unfiltered).unsharedHeapSize();
            }
        }

        @Override
        public UnfilteredPartitionIterator makeIterator(ReadCommand command)
        {
            if (partition == null)
                return EmptyIterators.unfilteredPartition(command.metadata());

            UnfilteredRowIterator inMemoryIter = unfilteredIteratorAsRead(partition, command.metadata(), command.columnFilter(), command.isReversed());
            return new SingletonUnfilteredPartitionIterator(inMemoryIter);
        }

        // Iterating an ImmutableBTreePartition partition does not give back the iterator the buffer deserialized read produced.
        // The method adjusts the iterator to produce results in the same way as the deserialized path, to avoid a digest mismatch.
        // The deserialized path reports the command's metadata, which can be another version of the table than the read's sources.
        private static UnfilteredRowIterator unfilteredIteratorAsRead(ImmutableBTreePartition partition, TableMetadata metadata, ColumnFilter columnFilter, boolean reversed)
        {
            // The read applied the column filter to each of its sources: applying it again to the merged rows would drop the
            // not queried cells older than the merged liveness info, which the deserialized response keeps
            ColumnFilter selection = columnFilter.allFetchedColumnsAreQueried() ? columnFilter : ColumnFilter.selection(columnFilter.fetchedColumns());
            UnfilteredRowIterator iter = partition.unfilteredIterator(selection, Slices.ALL, reversed);

            // A partition with nothing in it is serialized as a flag and read back without columns and without a static row
            if (iter.isEmpty())
            {
                iter.close();
                return EmptyIterators.unfilteredRow(metadata, partition.partitionKey(), reversed);
            }

            Row staticRow = iter.staticRow() == Rows.EMPTY_STATIC_ROW && partition.staticRow() != Rows.EMPTY_STATIC_ROW
                            ? PRESENT_EMPTY_STATIC_ROW
                            : iter.staticRow();
            // the static columns are serialized together with a static row only
            RegularAndStaticColumns columns = staticRow == Rows.EMPTY_STATIC_ROW
                                              ? new RegularAndStaticColumns(Columns.NONE, partition.columns().regulars)
                                              : partition.columns();

            if (metadata == iter.metadata() && staticRow == iter.staticRow() && columns.equals(iter.columns()))
                return iter;

            return new WrappingUnfilteredRowIterator()
            {
                @Override
                public UnfilteredRowIterator wrapped()
                {
                    return iter;
                }

                @Override
                public TableMetadata metadata()
                {
                    return metadata;
                }

                @Override
                public RegularAndStaticColumns columns()
                {
                    return columns;
                }

                @Override
                public Row staticRow()
                {
                    return staticRow;
                }
            };
        }

        @Override
        protected ByteBuffer getSerializedData()
        {
            throw new UnsupportedOperationException("InMemoryDataResponse cannot be serialized over the network");
        }

        @Override
        public boolean supportsResponseSizeTracking()
        {
            return false;
        }
    }

    private static class Serializer implements IVersionedSerializer<ReadResponse>
    {
        public void serialize(ReadResponse response, DataOutputPlus out, int version) throws IOException
        {
            boolean pre40 = DseCompat.isPre40Layout(version);
            assert pre40 || version >= MessagingService.VERSION_40;
            boolean isDigest = response instanceof DigestResponse;
            ByteBuffer digest = isDigest ? ((DigestResponse)response).digest : ByteBufferUtil.EMPTY_BYTE_BUFFER;
            ByteBufferUtil.writeWithVIntLength(digest, out);
            if (!isDigest)
            {
                // From 4.0, a coordinator may request additional info about the repaired data that
                // makes up the response, namely a digest generated from the repaired data and a
                // flag indicating our level of confidence in that digest. The digest may be considered
                // inconclusive if it may have been affected by some unrepaired data during read.
                // e.g. some sstables read during this read were involved in pending but not yet
                // committed repair sessions or an unrepaired partition tombstone meant that not all
                // repaired sstables were read (but they might be on other replicas).
                // If the coordinator did not request this info, the response contains an empty digest
                // and a true for the isConclusive flag.
                // The pre-4.0 layout (the DSE 6 dialect, which has no repaired-data tracking) omits them altogether.
                if (!pre40)
                {
                    ByteBufferUtil.writeWithVIntLength(response.repairedDataDigest(), out);
                    out.writeBoolean(response.isRepairedDigestConclusive());
                }

                // a pre-4.0 peer (DSE 6) gets the data serialized at its version (see DataResponse#pre40Data)
                ByteBuffer data = pre40 ? ((DataResponse) response).pre40Data(version) : ((DataResponse) response).getSerializedData();
                ByteBufferUtil.writeWithVIntLength(data, out);
            }
        }

        public ReadResponse deserialize(DataInputPlus in, int version) throws IOException
        {
            boolean pre40 = DseCompat.isPre40Layout(version);
            assert pre40 || version >= MessagingService.VERSION_40;
            ByteBuffer digest = ByteBufferUtil.readWithVIntLength(in);
            if (digest.hasRemaining())
                return new DigestResponse(digest);

            // A data response may also contain a digest of the portion of its payload
            // that comes from the replica's repaired set, along with a flag indicating
            // whether or not the digest may be influenced by unrepaired/pending
            // repaired data; a pre-4.0 peer (DSE 6) sends neither
            boolean repairedDigestConclusive;
            if (!pre40)
            {
                digest = ByteBufferUtil.readWithVIntLength(in);
                repairedDigestConclusive = in.readBoolean();
            }
            else
            {
                digest = ByteBufferUtil.EMPTY_BYTE_BUFFER;
                repairedDigestConclusive = true;
            }

            ByteBuffer data = ByteBufferUtil.readWithVIntLength(in);
            return new RemoteDataResponse(data, digest, repairedDigestConclusive, version);
        }

        public long serializedSize(ReadResponse response, int version)
        {
            boolean pre40 = DseCompat.isPre40Layout(version);
            assert pre40 || version >= MessagingService.VERSION_40;
            boolean isDigest = response instanceof DigestResponse;
            ByteBuffer digest = isDigest ? ((DigestResponse)response).digest : ByteBufferUtil.EMPTY_BYTE_BUFFER;
            long size = ByteBufferUtil.serializedSizeWithVIntLength(digest);

            if (!isDigest)
            {
                // From 4.0, a coordinator may request an additional info about the repaired data
                // that makes up the response.
                if (!pre40)
                {
                    size += ByteBufferUtil.serializedSizeWithVIntLength(response.repairedDataDigest());
                    size += 1;
                }

                // In theory, we should deserialize/re-serialize if the version asked is different from the current
                // version as the content could have a different serialization format. So far though, we haven't made
                // change to partition iterators serialization since 3.0 so we skip this, but for a pre-4.0 peer.
                ByteBuffer data = pre40 ? ((DataResponse) response).pre40Data(version) : ((DataResponse) response).getSerializedData();
                size += ByteBufferUtil.serializedSizeWithVIntLength(data);
            }
            return size;
        }
    }
}
