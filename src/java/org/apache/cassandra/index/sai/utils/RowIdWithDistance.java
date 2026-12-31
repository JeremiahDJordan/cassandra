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

import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.geo.GeoOrder;
import org.apache.cassandra.io.sstable.SSTableId;

/**
 * A row id with the distance of the place in its row, see {@link PrimaryKeyWithDistance}.
 */
public class RowIdWithDistance extends RowIdWithMeta
{
    private final GeoOrder order;
    private final double distance;

    public RowIdWithDistance(int segmentRowId, GeoOrder order, double distance)
    {
        super(segmentRowId);
        this.order = order;
        this.distance = distance;
    }

    @Override
    protected PrimaryKeyWithSortKey wrapPrimaryKey(IndexContext indexContext, SSTableId<?> sstableId, PrimaryKey primaryKey)
    {
        return new PrimaryKeyWithDistance(indexContext, sstableId, primaryKey, order, distance);
    }
}
