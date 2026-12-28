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

package org.apache.cassandra.index.sai.utils;

import java.nio.ByteBuffer;

import io.github.jbellis.jvector.util.RamUsageEstimator;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;

/**
 * A {@link PrimaryKey} that includes a {@link ByteComparable} value from a source index.
 * Note: this class has a natural ordering that is inconsistent with equals.
 */
public class PrimaryKeyWithByteComparable extends PrimaryKeyWithSortKey
{
    private final ByteComparable byteComparable;

    /** A null sort value belongs to the reconciled row, with no source cell. */
    public PrimaryKeyWithByteComparable(IndexContext context, PrimaryKey primaryKey)
    {
        this(context, primaryKey, null);
    }

    /** The sort value of a primary key column, which has no source cell either. */
    public PrimaryKeyWithByteComparable(IndexContext context, PrimaryKey primaryKey, ByteComparable byteComparable)
    {
        super(context, primaryKey);
        this.byteComparable = byteComparable;
    }

    public PrimaryKeyWithByteComparable(IndexContext context, Memtable sourceTable, PrimaryKey primaryKey, ByteComparable byteComparable)
    {
        this(context, (Object) sourceTable, primaryKey, byteComparable);
    }

    public PrimaryKeyWithByteComparable(IndexContext context, SSTableId<?> sourceTable, PrimaryKey primaryKey, ByteComparable byteComparable)
    {
        this(context, (Object) sourceTable, primaryKey, byteComparable);
    }

    private PrimaryKeyWithByteComparable(IndexContext context, Object sourceTable, PrimaryKey primaryKey, ByteComparable byteComparable)
    {
        super(context, sourceTable, primaryKey);
        this.byteComparable = byteComparable;
    }

    @Override
    public PrimaryKeyWithByteComparable forStaticRow()
    {
        return sourceTable == null ? new PrimaryKeyWithByteComparable(context, primaryKey.forStaticRow(), byteComparable)
                                   : new PrimaryKeyWithByteComparable(context, sourceTable, primaryKey.forStaticRow(), byteComparable);
    }

    @Override
    protected boolean isIndexDataEqualToLiveData(ByteBuffer value)
    {
        if (context.isLiteral())
        {
            ByteSource byteSource = TypeUtil.termBytes(byteComparable);
            byte[] indexedValue = ByteSourceInverse.readBytes(byteSource);
            return ByteBufferUtil.compare(indexedValue, context.sortKey(value)) == 0;
        }
        else
        {
            var peekableBytes = ByteSource.peekable(TypeUtil.termBytes(byteComparable));
            var bytes = context.getValidator().fromComparableBytes(peekableBytes, TypeUtil.BYTE_COMPARABLE_VERSION);
            return value.compareTo(bytes) == 0;
        }
    }

    public ByteComparable term()
    {
        return byteComparable;
    }

    @Override
    public int compareTo(PrimaryKey o)
    {
        if (!(o instanceof PrimaryKeyWithByteComparable))
            throw new IllegalArgumentException("Cannot compare PrimaryKeyWithByteComparable with " + o.getClass().getSimpleName());

        ByteComparable other = ((PrimaryKeyWithByteComparable) o).byteComparable;
        if (byteComparable == null || other == null)
            return Boolean.compare(byteComparable == null, other == null);
        return ByteSource.compare(TypeUtil.termBytes(byteComparable), TypeUtil.termBytes(other));
    }

    @Override
    public long ramBytesUsed()
    {
        return super.ramBytesUsed() + RamUsageEstimator.NUM_BYTES_OBJECT_REF;
    }
}
