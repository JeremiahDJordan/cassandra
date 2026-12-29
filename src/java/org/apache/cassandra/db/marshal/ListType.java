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
package org.apache.cassandra.db.marshal;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

import javax.annotation.Nullable;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;

import org.apache.cassandra.cql3.terms.MultiElements;
import org.apache.cassandra.cql3.terms.Term;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.exceptions.SyntaxException;
import org.apache.cassandra.serializers.CollectionSerializer;
import org.apache.cassandra.serializers.ListSerializer;
import org.apache.cassandra.serializers.MarshalException;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.JsonUtils;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.bytecomparable.ByteComparable.Version;
import org.apache.cassandra.utils.bytecomparable.ByteSource;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;

import static org.apache.cassandra.cql3.statements.RequestValidations.checkFalse;

public class ListType<T> extends CollectionType<List<T>>
{
    // interning instances
    private static final ConcurrentHashMap<AbstractType<?>, ListType> instances = new ConcurrentHashMap<>();
    private static final ConcurrentHashMap<AbstractType<?>, ListType> frozenInstances = new ConcurrentHashMap<>();

    private final AbstractType<T> elements;
    public final ListSerializer<T> serializer;

    public static ListType<?> getInstance(TypeParser parser) throws ConfigurationException, SyntaxException
    {
        List<AbstractType<?>> l = parser.getTypeParameters();
        if (l.size() != 1)
            throw new ConfigurationException("ListType takes exactly 1 type parameter");

        return getInstance(l.get(0).freeze(), true);
    }

    @SuppressWarnings("unchecked")
    public static <T> ListType<T> getInstance(AbstractType<T> elements, boolean isMultiCell)
    {
        return getInstance(isMultiCell ? instances : frozenInstances,
                           elements,
                           () -> new ListType<>(elements, isMultiCell));
    }

    private ListType(AbstractType<T> elements, boolean isMultiCell)
    {
        super(ComparisonType.CUSTOM, Kind.LIST, isMultiCell, ImmutableList.of(elements));
        this.elements = elements;
        this.serializer = ListSerializer.getInstance(elements.getSerializer());
    }

    @Override
    @SuppressWarnings("unchecked")
    public ListType<T> with(ImmutableList<AbstractType<?>> subTypes, boolean isMultiCell)
    {
        Preconditions.checkArgument(subTypes.size() == 1, "Invalid number of subTypes for ListType (got %s)", subTypes.size());

        if (subTypes.equals(this.subTypes()) && isMultiCell == this.isMultiCell())
            return this;

        return getInstance((AbstractType<T>) subTypes.get(0), isMultiCell);
    }

    public AbstractType<T> getElementsType()
    {
        return elements;
    }

    @Override
    public AbstractType<TimeUUID> nameComparator()
    {
        return TimeUUIDType.instance;
    }

    public AbstractType<T> valueComparator()
    {
        return elements;
    }

    public ListSerializer<T> getSerializer()
    {
        return serializer;
    }

    public <VL, VR> int compareCustom(VL left, ValueAccessor<VL> accessorL, VR right, ValueAccessor<VR> accessorR)
    {
        return compareListOrSet(elements, left, accessorL, right, accessorR);
    }

    @Override
    public <V> ByteSource asComparableBytes(ValueAccessor<V> accessor, V data, Version version)
    {
        return asComparableBytesListOrSet(getElementsType(), accessor, data, version);
    }

    @Override
    public <V> V fromComparableBytes(ValueAccessor<V> accessor, ByteSource.Peekable comparableBytes, Version version)
    {
        return fromComparableBytesListOrSet(accessor, comparableBytes, version, getElementsType());
    }

    @Override
    <V> ByteSource asComparableBytesListOrSet(AbstractType<?> elementsComparator,
                                              ValueAccessor<V> accessor,
                                              V data,
                                              Version version)
    {
        if (accessor.isEmpty(data))
            return null;

        int offset = 0;
        int size = CollectionSerializer.readCollectionSize(data, accessor);
        offset += CollectionSerializer.sizeOfCollectionSize();
        // each element takes at least the 4 bytes of its length: don't allocate for a count the value can't hold
        if (size < 0 || size > (accessor.size(data) - offset) / 4)
            throw new MarshalException("Invalid list: " + size + " elements declared in " + accessor.size(data) +
                                       " bytes");
        ByteSource[] srcs = new ByteSource[size];
        for (int i = 0; i < size; ++i)
        {
            V v = CollectionSerializer.readValue(data, accessor, offset);
            offset += CollectionSerializer.sizeOfValue(v, accessor);
            srcs[i] = elementsComparator.asComparableBytes(accessor, v, version);
        }
        return ByteSource.withTerminatorMaybeLegacy(version, 0x00, srcs);
    }

    @Override
    <V> V fromComparableBytesListOrSet(ValueAccessor<V> accessor,
                                       ByteSource.Peekable comparableBytes,
                                       Version version,
                                       AbstractType<?> elementType)
    {
        if (comparableBytes == null)
            return accessor.empty();

        List<V> buffers = new ArrayList<>();
        int terminator = version == Version.LEGACY
                         ? 0x00
                         : ByteSource.TERMINATOR;
        int separator = comparableBytes.next();
        while (separator != terminator)
        {
            // Collections hold no nulls: a null component is an empty element of a type that encodes it as null.
            if (!ByteSourceInverse.nextComponentNull(separator))
                buffers.add(elementType.fromComparableBytes(accessor, comparableBytes, version));
            else
                buffers.add(accessor.empty());
            separator = comparableBytes.next();
        }
        return getSerializer().pack(buffers, accessor);
    }

    @Override
    public String toString(boolean ignoreFreezing)
    {
        boolean includeFrozenType = !ignoreFreezing && !isMultiCell();

        StringBuilder sb = new StringBuilder();
        if (includeFrozenType)
            sb.append(FrozenType.class.getName()).append('(');
        sb.append(getClass().getName());
        sb.append(TypeParser.stringifyTypeParameters(subTypes, ignoreFreezing || !isMultiCell()));
        if (includeFrozenType)
            sb.append(')');
        return sb.toString();
    }

    public List<ByteBuffer> serializedValues(Iterator<Cell<?>> cells)
    {
        assert isMultiCell;
        List<ByteBuffer> bbs = new ArrayList<ByteBuffer>();
        while (cells.hasNext())
            bbs.add(cells.next().buffer());
        return bbs;
    }

    public List<byte[]> serializedValuesAsByteArrays(Iterator<Cell<?>> cells)
    {
        assert isMultiCell;
        List<byte[]> bbs = new ArrayList<>();
        while (cells.hasNext())
            bbs.add(cells.next().valueAsArray());
        return bbs;
    }

    @Override
    public Term fromJSONObject(Object parsed) throws MarshalException
    {
        if (parsed instanceof String)
            parsed = JsonUtils.decodeCqlJson((String) parsed);

        if (!(parsed instanceof List))
            throw new MarshalException(String.format(
                    "Expected a list, but got a %s: %s", parsed.getClass().getSimpleName(), parsed));

        List<?> list = (List<?>) parsed;
        List<Term> terms = new ArrayList<>(list.size());
        for (Object element : list)
        {
            if (element == null)
                throw new MarshalException("Invalid null element in list");
            terms.add(elements.fromJSONObject(element));
        }

        return new MultiElements.DelayedValue(this, terms);
    }

    @Override
    public String toJSONString(ByteBuffer buffer, ProtocolVersion protocolVersion)
    {
        return setOrListToJsonString(buffer, elements, protocolVersion);
    }

    @Override
    public void forEach(ByteBuffer input, Consumer<ByteBuffer> action)
    {
        serializer.forEach(input, action);
    }

    @Override
    public ByteBuffer getMaskedValue()
    {
        return decompose(Collections.emptyList());
    }

    @Override
    public List<ByteBuffer> filterSortAndValidateElements(List<ByteBuffer> buffers)
    {
        return filterSortAndValidateElements(buffers, ByteBufferAccessor.instance);
    }

    @Override
    public List<byte[]> filterSortAndValidateElementsFromArrays(List<byte[]> buffers)
    {
        return filterSortAndValidateElements(buffers, ByteArrayAccessor.instance);
    }

    private <V> List<V> filterSortAndValidateElements(List<V> buffers, ValueAccessor<V> valueAccessor)
    {
        for (int i = 0; i < buffers.size(); i++)
        {
            V buffer = buffers.get(i);
            if (buffer == null)
                throw new MarshalException("null is not supported inside collections");
            buffers.set(i, validateElement(elements, buffer, valueAccessor));
        }
        return buffers;
    }

    @Override
    protected int compareNextCell(Iterator<Cell<?>> cellIterator, Iterator<ByteBuffer> elementIter)
    {
        return getElementsType().compare(cellIterator.next().buffer(), elementIter.next());
    }

    @Override
    public boolean contains(ComplexColumnData columnData, ByteBuffer value)
    {
        Iterator<Cell<?>> iter = columnData.iterator();
        while(iter.hasNext())
        {
            Cell<?> cell = iter.next();
            if (valueComparator().compare(cell.buffer(), value) == 0)
                return true;
        }
        return false;
    }

    @Override
    public AbstractType<?> elementType(ByteBuffer keyOrIndex)
    {
        return getElementsType();
    }

    @Override
    public ByteBuffer getElement(@Nullable ColumnData columnData, ByteBuffer keyOrIndex)
    {
        if (columnData == null)
            return null;

        int idx = listIndex(keyOrIndex);

        if (isMultiCell())
        {
            ComplexColumnData complexColumnData = (ComplexColumnData) columnData;

            if (idx >= complexColumnData.cellsCount())
                return null;

            Cell<?> cell = complexColumnData.getCellByIndex(idx);
            return cell == null ? null : cell.buffer();
        }

        List<ByteBuffer> cells = unpack(((Cell<?>) columnData).buffer());
        return idx >= cells.size() ? null : cells.get(idx);
    }

    private int listIndex(ByteBuffer index)
    {
        int idx = ByteBufferUtil.toInt(index);
        checkFalse(idx < 0, "Invalid negative list index %d", idx);
        return idx;
    }

    public boolean isList()
    {
        return true;
    }

    @Override
    public boolean contains(ByteBuffer list, ByteBuffer element)
    {
        return CollectionSerializer.contains(getElementsType(), list, element, false, false);
    }
}
