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

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Comparator;
import javax.annotation.Nullable;

import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.query.SortOrder;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;

/** The columns of the primary key in the order of a query, each ascending by the CQL type of its values. */
public final class KeyColumns implements Comparator<SortedPlace>
{
    private static final int MAX_BYTES = AbstractJsonIndex.SORT_KEY_BYTES;
    private final TableMetadata table;
    private final SortOrder sort;
    private final ColumnMetadata[] columns;

    @Nullable
    static KeyColumns of(TableMetadata table, @Nullable SortOrder sort)
    {
        if (sort != null)
        {
            for (SortOrder.Field field : sort.fields())
                if (field.keyColumn != null)
                    return new KeyColumns(table, sort);
        }
        return null;
    }

    private KeyColumns(TableMetadata table, SortOrder sort)
    {
        this.table = table;
        this.sort = sort;
        this.columns = new ColumnMetadata[sort.fields().size()];
        for (int i = 0; i < columns.length; i++)
        {
            String name = sort.fields().get(i).keyColumn;
            if (name == null)
                continue;
            ColumnMetadata column = table.getColumn(ByteBufferUtil.bytes(name));
            if (column == null || !column.isPrimaryKeyColumn())
                throw new InvalidRequestException("Unknown key column " + EscapedPaths.quote(name));
            columns[i] = column;
        }
    }

    public boolean isKey(int i)
    {
        return columns[i] != null;
    }

    @Nullable
    public ColumnMetadata first()
    {
        return columns[0];
    }

    public boolean canComparePartitions(int i)
    {
        return columns[i] != null && columns[i].isPartitionKey() && columns[i].type.hasExactByteComparableOrder();
    }

    private ByteBuffer component(int i, ByteBuffer key)
    {
        return table.partitionKeyColumns().size() == 1 ? key : CompositeType.extractComponent(key, columns[i].position());
    }

    /** Compare candidates by type without encoding a value for every row of the tie. */
    public int comparePartitions(int i, ByteBuffer a, ByteBuffer b)
    {
        return columns[i].type.compare(component(i, a), component(i, b));
    }

    public byte[] value(int i, RowKey key)
    {
        ColumnMetadata column = columns[i];
        ByteBuffer value = column.isPartitionKey() ? component(i, key.partitionKey.getKey())
                                                   : key.clustering(table.comparator).bufferAt(column.position());
        ByteSource bytes = column.type.unwrap().asComparableBytes(value, ByteComparable.Version.OSS50);
        return ByteSourceInverse.readBytes(ByteSource.withTerminator(ByteSource.TERMINATOR, bytes));
    }

    /** A place carries its row key too, so only a bounded prefix of each key column travels with the values. */
    public byte[] compact(byte[] key)
    {
        if (key.length <= MAX_BYTES)
            return key;
        byte[][] values = sort.split(key);
        boolean cut = false;
        for (int i = 0; i < values.length; i++)
        {
            if (isKey(i) && values[i].length > MAX_BYTES)
            {
                values[i] = Arrays.copyOf(values[i], MAX_BYTES);
                cut = true;
            }
        }
        return cut ? sort.join(values) : key;
    }

    public byte[][] values(SortedPlace place)
    {
        byte[][] values = sort.split(place.sortKey);
        for (int i = 0; i < values.length; i++)
            if (isKey(i) && values[i].length == MAX_BYTES)
                values[i] = value(i, place.key);
        return values;
    }

    private byte[] full(SortedPlace place)
    {
        return place.sortKey.length < MAX_BYTES ? place.sortKey : sort.join(values(place));
    }

    @Override
    public int compare(SortedPlace left, SortedPlace right)
    {
        int c = Arrays.compareUnsigned(full(left), full(right));
        return c != 0 ? c : left.key.compareTo(right.key);
    }
}
