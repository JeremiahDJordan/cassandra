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
package org.apache.cassandra.index.sai.plan;

import java.nio.ByteBuffer;
import java.util.Arrays;
import javax.annotation.Nullable;

import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.service.reads.sorted.RowKey;
import org.apache.cassandra.service.reads.sorted.SortedOrder;
import org.apache.cassandra.service.reads.sorted.SortedPlace;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;

/**
 * The order by the values of a column as its index has them, and by token and key for equal values. The places don't
 * depend on the format of the index files, and ascend for a descending order, too.
 */
public final class ColumnOrder implements SortedOrder
{
    private static final ByteComparable.Version VERSION = ByteComparable.Version.OSS50;

    private final IndexContext index;
    private final AbstractType<?> type;
    private final boolean isDescending;

    ColumnOrder(IndexContext index, boolean isDescending)
    {
        this.index = index;
        this.type = index.getValidator().unwrap();
        this.isDescending = isDescending;
    }

    @Override
    @Nullable
    public SortedPlace place(RowKey key, Row row, long nowInSec)
    {
        Cell<?> cell = row.getCell(index.getDefinition());
        ByteBuffer value = cell == null || !cell.isLive(nowInSec) ? null : index.sortKey(cell);
        return value == null ? null : new SortedPlace(sortKey(value), key);
    }

    /**
     * The index sorts literals by their bytes, which for a boolean can be others than those of its type.
     * The terminator makes a text come before the longer ones that begin with it, and after them in the inverted bytes.
     */
    private byte[] sortKey(ByteBuffer value)
    {
        ByteSource source = index.isLiteral() ? ByteSource.of(value, VERSION) : type.asComparableBytes(ByteBufferAccessor.instance, value, VERSION);
        byte[] bytes = ByteSourceInverse.readBytes(source);
        bytes = Arrays.copyOf(bytes, bytes.length + 1);
        bytes[bytes.length - 1] = (byte) ByteSource.TERMINATOR;
        return isDescending ? inverted(bytes) : bytes;
    }

    /**
     * @return the value that a place was made from, as {@link IndexContext#sortKey} gives it
     */
    ByteBuffer value(SortedPlace place)
    {
        byte[] bytes = isDescending ? inverted(place.sortKey) : place.sortKey;
        ByteSource.Peekable value = ByteComparable.preencoded(VERSION, bytes, 0, bytes.length - 1).asPeekableBytes(VERSION);
        return index.isLiteral() ? ByteBuffer.wrap(ByteSourceInverse.getUnescapedBytes(value)) : type.fromComparableBytes(ByteBufferAccessor.instance, value, VERSION);
    }

    @Override
    public void validate(SortedPlace place)
    {
        type.validate(value(place));
        place.key.clustering(index.columnFamilyStore().metadata().comparator);
    }

    @Override
    public IndexMetadata index()
    {
        return index.getIndexMetadata();
    }

    private static byte[] inverted(byte[] bytes)
    {
        byte[] inverted = new byte[bytes.length];
        for (int i = 0; i < bytes.length; i++)
            inverted[i] = (byte) ~bytes[i];
        return inverted;
    }
}
