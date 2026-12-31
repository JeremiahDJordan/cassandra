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

package org.apache.cassandra.index.sai.utils;

import java.nio.ByteBuffer;
import javax.annotation.Nullable;

import io.github.jbellis.jvector.util.RamUsageEstimator;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.geo.GeoKeys;
import org.apache.cassandra.index.sai.geo.GeoOrder;
import org.apache.cassandra.io.sstable.SSTableId;

/**
 * A {@link PrimaryKey} with the distance of the place in its row, as {@link GeoOrder#of} gives it. Rows at the same
 * distance are in the order of their primary keys, so that all replicas select the same ones.
 * Note: this class has a natural ordering that is inconsistent with equals.
 */
public class PrimaryKeyWithDistance extends PrimaryKeyWithSortKey
{
    private final GeoOrder order;
    private final double distance;

    public PrimaryKeyWithDistance(IndexContext context, Memtable sourceTable, PrimaryKey primaryKey, GeoOrder order, double distance)
    {
        this(context, (Object) sourceTable, primaryKey, order, distance);
    }

    public PrimaryKeyWithDistance(IndexContext context, SSTableId<?> sourceTable, PrimaryKey primaryKey, GeoOrder order, double distance)
    {
        this(context, (Object) sourceTable, primaryKey, order, distance);
    }

    private PrimaryKeyWithDistance(IndexContext context, Object sourceTable, PrimaryKey primaryKey, GeoOrder order, double distance)
    {
        super(context, sourceTable, primaryKey);
        this.order = order;
        this.distance = distance;
    }

    /**
     * @param point the {@link org.apache.cassandra.db.marshal.PointType} value of the row, empty if it is deleted
     * @return null if the point is deleted or isn't a place on the earth, so that no index has it
     */
    @Nullable
    public static PrimaryKeyWithDistance create(IndexContext context, Object sourceTable, PrimaryKey primaryKey, GeoOrder order, ByteBuffer point)
    {
        if (!point.hasRemaining())
            return null;
        ByteBuffer key = GeoKeys.keyOf(point);
        return key.hasRemaining()
               ? new PrimaryKeyWithDistance(context, sourceTable, primaryKey, order, order.of(key.getLong(key.position())))
               : null;
    }

    @Override
    public PrimaryKeyWithDistance forStaticRow()
    {
        return new PrimaryKeyWithDistance(context, sourceTable, primaryKey.forStaticRow(), order, distance);
    }

    @Override
    protected boolean isIndexDataEqualToLiveData(ByteBuffer value)
    {
        ByteBuffer point = context.indexedValue(value);
        if (point == null)
            return false;
        ByteBuffer key = GeoKeys.keyOf(point);
        return key.hasRemaining() && order.of(key.getLong(key.position())) == distance;
    }

    @Override
    public int compareTo(PrimaryKey o)
    {
        if (!(o instanceof PrimaryKeyWithDistance))
            throw new IllegalArgumentException("Cannot compare PrimaryKeyWithDistance with " + o.getClass().getSimpleName());

        PrimaryKeyWithDistance other = (PrimaryKeyWithDistance) o;
        int cmp = Double.compare(distance, other.distance);
        return cmp != 0 ? cmp : primaryKey.compareTo(other.primaryKey);
    }

    @Override
    public long ramBytesUsed()
    {
        return super.ramBytesUsed() + RamUsageEstimator.NUM_BYTES_OBJECT_REF + Double.BYTES;
    }
}
