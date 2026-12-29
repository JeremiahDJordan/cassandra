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
package org.apache.cassandra.index.sai.memory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;

import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.RangeTombstoneMarker;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.tries.InMemoryTrie;
import org.apache.cassandra.db.tries.TrieSpaceExhaustedException;
import org.apache.cassandra.index.sai.disk.v9.V9RowAwarePrimaryKeyFactory;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.utils.AbstractGuavaIterator;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;

/**
 * In memory representation of {@link PrimaryKey} to row ID mappings which only contains
 * {@link Row} regardless it's live or deleted. ({@link RangeTombstoneMarker} is not included.)
 *
 * For JBOD, we can make use of sstable min/max partition key to filter irrelevant {@link TrieMemtableIndex} subranges.
 * For Tiered Storage, in most cases, it flushes to tiered 0.
 */
public class RowMapping
{
    public static final RowMapping DUMMY = new RowMapping(null, TypeUtil.BYTE_COMPARABLE_VERSION)
    {
        @Override
        public Iterator<Pair<ByteComparable.Preencoded, List<RowIdWithFrequency>>> merge(MemtableIndex index) { return Collections.emptyIterator(); }

        @Override
        public void complete() {}

        @Override
        public void add(PrimaryKey key, long sstableRowId) {}

        @Override
        public void add(DecoratedKey partitionKey, byte[] clusteringPath, int offset, int length, long sstableRowId) {}

        @Override
        public int get(PrimaryKey key)
        {
            return -1;
        }

        @Override
        public int size()
        {
            return 0;
        }
    };

    private final PrimaryKey.Factory keyFactory;
    private final InMemoryTrie<Integer> rowMapping;

    private volatile boolean complete = false;

    public PrimaryKey minKey;
    public PrimaryKey maxKey;

    private DecoratedKey pendingMaxPartitionKey;
    private byte[] pendingMaxClusteringPath;
    private int pendingMaxClusteringLength;

    public int maxSegmentRowId = -1;

    public int count;

    private RowMapping(PrimaryKey.Factory keyFactory, ByteComparable.Version byteComparableVersion)
    {
        this.keyFactory = keyFactory;
        this.rowMapping = InMemoryTrie.shortLivedOrdered(byteComparableVersion);
    }

    /**
     * Create row mapping for FLUSH operation only.
     *
     * @param keyFactory the factory of the keys added to the mapping
     * @param byteComparableVersion the byte-comparable version used for the flush
     */
    public static RowMapping create(OperationType opType, PrimaryKey.Factory keyFactory, ByteComparable.Version byteComparableVersion)
    {
        if (opType == OperationType.FLUSH)
            return new RowMapping(keyFactory, byteComparableVersion);
        return DUMMY;
    }

    public static class RowIdWithFrequency {
        public final int rowId;
        public final int frequency;
        public final int[] positions;

        public RowIdWithFrequency(int rowId, int frequency) {
            this(rowId, frequency, null);
        }

        RowIdWithFrequency(int rowId, int frequency, int[] positions)
        {
            this.rowId = rowId;
            this.frequency = frequency;
            this.positions = positions;
        }
    }

    /**
     * Merge IndexMemtable(index term to PrimaryKeys mappings) with row mapping of a sstable
     * (PrimaryKey to RowId mappings).
     *
     * @param index a Memtable-attached column index
     *
     * @return iterator of index term to postings mapping exists in the sstable
     */
    public Iterator<Pair<ByteComparable.Preencoded, List<RowIdWithFrequency>>> merge(MemtableIndex index)
    {
        assert complete : "RowMapping is not built.";

        var it = index.iterator(minKey.partitionKey(), maxKey.partitionKey());
        return new AbstractGuavaIterator<>()
        {
            @Override
            protected Pair<ByteComparable.Preencoded, List<RowIdWithFrequency>> computeNext()
            {
                while (it.hasNext())
                {
                    var pair = it.next();

                    List<RowIdWithFrequency> postings = null;
                    var primaryKeysWithFreq = pair.right;

                    for (var pkWithFreq : primaryKeysWithFreq)
                    {
                        Integer segmentRowId = rowMapping.get(withOwnEncoding(pkWithFreq.pk)::asComparableBytes);

                        if (segmentRowId != null)
                        {
                            postings = postings == null ? new ArrayList<>() : postings;
                            postings.add(new RowIdWithFrequency(segmentRowId, pkWithFreq.frequency, pkWithFreq.positions));
                        }
                    }
                    if (postings != null && !postings.isEmpty())
                        return Pair.create(pair.left, postings);
                }
                return endOfData();
            }
        };
    }

    /**
     * Complete building in memory RowMapping, mark it as immutable.
     */
    public void complete()
    {
        assert !complete : "RowMapping can only be built once.";
        if (pendingMaxPartitionKey != null)
        {
            maxKey = createPrimaryKeyFromPath(pendingMaxPartitionKey, pendingMaxClusteringPath, 0, pendingMaxClusteringLength);
            pendingMaxPartitionKey = null;
            pendingMaxClusteringPath = null;
            pendingMaxClusteringLength = 0;
        }
        this.complete = true;
    }

    /**
     * Include PrimaryKey to RowId mapping
     */
    public void add(PrimaryKey key, long sstableRowId) throws TrieSpaceExhaustedException
    {
        assert !complete : "Cannot modify built RowMapping.";

        if (sstableRowId > Integer.MAX_VALUE)
            throw new IllegalArgumentException("RowId must be less than or equal to Integer.MAX_VALUE");

        // We only build this mapping for memtables, and because those only have a single segment, we know
        // that the segment row id is the same as the sstable row id.
        int segmentRowId = (int) sstableRowId;

        ByteComparable byteComparable = v -> key.asComparableBytes(v);
        rowMapping.putSingleton(byteComparable, segmentRowId, (ex, ne) -> ne);

        maxSegmentRowId = Math.max(maxSegmentRowId, segmentRowId);

        // data is written in token sorted order
        if (minKey == null)
            minKey = key;
        maxKey = key;
        pendingMaxPartitionKey = null;
        count++;
    }

    /**
     * Include a row identified by its partition key and pre-encoded OSS50 clustering byte path.
     * Copies any bytes retained for min/max key tracking because the caller may reuse {@code clusteringPath}.
     */
    public void add(DecoratedKey partitionKey, byte[] clusteringPath, int offset, int length, long sstableRowId) throws TrieSpaceExhaustedException
    {
        assert !complete : "Cannot modify built RowMapping.";
        assert keyFactory instanceof V9RowAwarePrimaryKeyFactory : "Encoded clustering path requires V9 primary key encoding";

        if (sstableRowId > Integer.MAX_VALUE)
            throw new IllegalArgumentException("RowId must be less than or equal to Integer.MAX_VALUE");

        int segmentRowId = (int) sstableRowId;
        boolean hasClusteringBytes = length > 0 && !TrieBackedPartition.isExactStaticClusteringPath(clusteringPath, offset, length);
        ByteComparable byteComparable = v -> {
            ByteSource[] sources = new ByteSource[2];
            sources[0] = ByteSource.of(partitionKey.getKey(), v);
            sources[1] = hasClusteringBytes ? ByteSource.preencoded(clusteringPath, offset, length) : null;
            return ByteSource.withTerminator(v, ByteSource.TERMINATOR, sources);
        };
        rowMapping.putSingleton(byteComparable, segmentRowId, (ex, ne) -> ne);

        maxSegmentRowId = Math.max(maxSegmentRowId, segmentRowId);

        if (minKey == null)
            minKey = createPrimaryKeyFromPath(partitionKey, clusteringPath, offset, length);

        pendingMaxPartitionKey = partitionKey;
        if (pendingMaxClusteringPath == null || pendingMaxClusteringPath.length < length)
            pendingMaxClusteringPath = new byte[Math.max(length, 32)];
        if (length > 0)
            System.arraycopy(clusteringPath, offset, pendingMaxClusteringPath, 0, length);
        pendingMaxClusteringLength = length;
        count++;
    }

    private PrimaryKey createPrimaryKeyFromPath(DecoratedKey partitionKey, byte[] clusteringPath, int offset, int length)
    {
        ClusteringComparator comparator = ((V9RowAwarePrimaryKeyFactory) keyFactory).clusteringComparator();
        Clustering<?> clustering = TrieBackedPartition.clusteringFromPath(comparator, clusteringPath, offset, offset + length);
        return keyFactory.create(partitionKey, clustering);
    }

    public int get(PrimaryKey key)
    {
        Integer sstableRowId = rowMapping.get(withOwnEncoding(key)::asComparableBytes);
        return sstableRowId == null ? -1 : sstableRowId;
    }

    // The keys of an index whose version differs from the version of the flush (the version changed after the index
    // was created) can be encoded differently: re-create them with the factory of the flush.
    private PrimaryKey withOwnEncoding(PrimaryKey key)
    {
        if (keyFactory == null || keyFactory.hasCompatibleEncoding(key))
            return key;
        return keyFactory.create(key.partitionKey(), key.clustering());
    }

    public int size()
    {
        return count;
    }

    public boolean hasRows()
    {
        return size() > 0;
    }
}
