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
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.IntConsumer;
import javax.annotation.Nullable;

import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.json.matcher.JsonMatcher;
import org.apache.cassandra.index.json.matcher.MatchedDocument;
import org.apache.cassandra.index.json.model.ColumnValues;
import org.apache.cassandra.index.json.model.DocumentLimits;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.ParsedDocument;
import org.apache.cassandra.index.json.model.SpecialNames;
import org.apache.cassandra.index.json.text.KeyCount;
import org.apache.cassandra.index.json.text.TextPaths;
import org.apache.cassandra.index.sai.disk.json.PreparedDocument;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.MurmurHash;

/**
 * The rows of a table as documents, whose members are the columns of the primary key and the regular ones with a type that {@link ColumnValues} supports. The write
 * time is that of the newest cell.
 */
final class RowDocuments implements DocumentSource
{
    private final TableMetadata table;
    private final Map<String, AbstractType<?>> types;

    RowDocuments(TableMetadata table)
    {
        this.table = table;
        Map<String, AbstractType<?>> supported = new HashMap<>();
        for (ColumnMetadata column : table.columns())
        {
            if (!column.isStatic() && ColumnValues.isSupported(column.type))
                supported.put(column.name.toString(), column.type);
        }
        this.types = Collections.unmodifiableMap(supported);
    }

    static void validate(TableMetadata table)
    {
        for (ColumnMetadata column : table.columns())
        {
            // a condition on it is one on the partition key
            if (column.name.toString().equals(SpecialNames.ID) && !(column.isPartitionKey() && table.partitionKeyColumns().size() == 1))
                throw new InvalidRequestException("A JSON index of whole rows can't have the column " + SpecialNames.ID + ", unless it is the partition key");
            // conditions on it have the order of numbers in documents, without NaN and the infinities
            if (column.name.toString().equals(SpecialNames.ID) && (column.type.unwrap() instanceof FloatType || column.type.unwrap() instanceof DoubleType))
                throw new InvalidRequestException("A JSON index of whole rows can't have the column " + SpecialNames.ID + " of the type " + column.type.asCQL3Type());
        }
    }

    /**
     * @param paths of the option, whose values have to be strings to have words or patterns
     */
    static void validateTexts(TableMetadata table, String option, List<String> paths)
    {
        for (String path : paths)
        {
            List<String> segments = EscapedPaths.split(path);
            ColumnMetadata column = table.getColumn(new ColumnIdentifier(segments.get(0), true));
            if (column == null)
                throw new InvalidRequestException("The table has no column for the path " + EscapedPaths.quote(path) + " in " + option);
            if (!ColumnValues.isSupported(column.type) || !ColumnValues.canHaveText(column.type, segments))
                throw new InvalidRequestException("A path in " + option + " needs a text, unlike " + EscapedPaths.quote(path) + " in a column of the type " + column.type.asCQL3Type());
        }
    }

    @Override
    @Nullable
    public RowDocument documentOf(DecoratedKey key, Row row)
    {
        return documentOf(key, row, DeletionTime.LIVE);
    }

    @Override
    @Nullable
    public RowDocument documentOf(DecoratedKey key, Row row, DeletionTime ofPartition)
    {
        // a row of a trie is made anew each time that it is gone through
        List<ColumnData> data = new ArrayList<>();
        for (ColumnData ofColumn : row)
            data.add(ofColumn);
        return data.isEmpty() && row.primaryKeyLivenessInfo().isEmpty() ? null : new Document(key, row, data, !row.deletion().isLive() || !ofPartition.isLive());
    }

    @Override
    public boolean isIn(RegularAndStaticColumns columns)
    {
        // an update without columns can write a row that has only a key
        return true;
    }

    @Override
    public boolean reads(ColumnMetadata column)
    {
        return types.containsKey(column.name.toString());
    }

    @Override
    public long timestampIn(Memtable memtable, DecoratedKey key, Clustering<?> clustering)
    {
        return Long.MIN_VALUE;
    }

    @Override
    public boolean canBeInvalid(PartitionUpdate update, int minBytesToCount)
    {
        if (update.dataSize() + update.partitionKey().getKey().remaining() >= minBytesToCount)
            return true;
        for (ColumnMetadata column : update.columns().regulars)
        {
            if (column.type instanceof MapType)
                return true;
        }
        return false;
    }

    @Override
    public void validate(RowDocument document, Set<String> patternPaths, @Nullable TextPaths textPaths, int minBytesToCount)
    {
        Document ofRow = (Document) document;
        for (ColumnData ofColumn : ofRow.data)
        {
            if (ofColumn.column().type instanceof MapType && types.containsKey(ofColumn.column().name.toString()))
                validateKeys(ofColumn);
        }
        if (ofRow.row.dataSize() + ofRow.key.getKey().remaining() >= minBytesToCount)
            ofRow.prepare(patternPaths, textPaths, new KeyCount("table " + table.name)).release();
    }

    /**
     * The entry of a longer key isn't indexed, so that each search would have to read the row. Maps in other values aren't looked at.
     */
    private static void validateKeys(ColumnData map)
    {
        ColumnMetadata column = map.column();
        // without the name of the column and a dot
        int maxLength = DocumentLimits.WRITE.maxPathLength - column.name.toString().length() - 1;
        if (map instanceof ComplexColumnData)
        {
            for (Cell<?> cell : (ComplexColumnData) map)
            {
                if (!cell.isTombstone())
                    validateKey(column, cell.path().get(0), maxLength);
            }
            return;
        }
        Cell<?> cell = (Cell<?>) map;
        if (cell.isTombstone() || cell.valueSize() <= maxLength / 4)
            return;
        for (ByteBuffer key : ColumnValues.keys(cell.buffer()))
            validateKey(column, key, maxLength);
    }

    private static void validateKey(ColumnMetadata column, ByteBuffer key, int maxLength)
    {
        // no type has a text with more than four characters for each byte that is long enough
        String name = key.remaining() <= maxLength / 4 ? null : ColumnValues.name(((MapType<?, ?>) column.type).getKeysType(), key);
        if (name != null && name.length() > maxLength)
            throw new InvalidRequestException("A key in column " + column.name + " has more than the " + maxLength + " characters that its JSON index can have");
    }

    @Override
    public boolean areMerged()
    {
        return true;
    }

    @Override
    public boolean isDivisible(List<String> path)
    {
        AbstractType<?> type = types.get(path.get(0));
        // an entry of a map and a field of a type have a cell of their own
        return type != null && type.isMultiCell() && (path.size() == 1 || type instanceof ListType || type instanceof SetType);
    }

    @Override
    public boolean isWrittenAlone(List<String> path)
    {
        AbstractType<?> type = types.get(path.get(0));
        return path.size() == 1 || path.size() == 2 && type != null && type.isMultiCell() && (type instanceof MapType || type instanceof UserType);
    }

    @Override
    public Map<String, AbstractType<?>> types()
    {
        return types;
    }

    @Override
    public String name()
    {
        return table.name;
    }

    private final class Document implements RowDocument
    {
        private final DecoratedKey key;
        private final Row row;
        private final List<ColumnData> data;
        /** Whether older values of the row are deleted. */
        private final boolean hasDeletion;
        private final long timestamp;
        private long hash;
        private boolean hasHash;

        private Document(DecoratedKey key, Row row, List<ColumnData> data, boolean hasDeletion)
        {
            this.hasDeletion = hasDeletion;
            this.data = data;
            this.key = key;
            this.row = row;
            long newest = row.primaryKeyLivenessInfo().timestamp();
            for (ColumnData ofColumn : data)
                newest = Math.max(newest, ofColumn.maxTimestamp());
            this.timestamp = newest;
        }

        @Override
        public long timestamp()
        {
            return timestamp;
        }

        /**
         * A row without values has a document, as another part of it can have some.
         */
        @Override
        public boolean isDeletion()
        {
            return false;
        }

        @Override
        public boolean isLive(long nowInSec)
        {
            return row.hasLiveData(nowInSec, false);
        }

        @Override
        public long hash()
        {
            if (!hasHash)
            {
                hash = hashOfCells();
                hasHash = true;
            }
            return hash;
        }

        private long hashOfCells()
        {
            LivenessInfo mark = row.primaryKeyLivenessInfo();
            long[] hash = { 31 * (31 * mark.timestamp() + mark.localExpirationTime()) + (hasDeletion ? 1 : 0), 0 };
            for (ColumnData ofColumn : data)
            {
                // a read can leave out the value
                if (!types.containsKey(ofColumn.column().name.toString()))
                    continue;
                if (ofColumn instanceof ComplexColumnData)
                {
                    DeletionTime deletion = ((ComplexColumnData) ofColumn).complexDeletion();
                    if (!deletion.isLive())
                        add(ofColumn.column().name.bytes, 31 * hash[0] + deletion.markedForDeleteAt(), hash);
                    for (Cell<?> cell : (ComplexColumnData) ofColumn)
                        add(cell, hash);
                }
                else
                    add((Cell<?>) ofColumn, hash);
            }
            return hash[0];
        }

        private void add(Cell<?> cell, long[] hash)
        {
            long seed = 31 * (31 * (31 * (31 * hash[0] + cell.column().name.bytes.hashCode()) + cell.timestamp()) + cell.localDeletionTime()) + cell.ttl();
            if (cell.path() != null)
            {
                add(cell.path().get(0), seed, hash);
                seed = hash[0];
            }
            add(cell.buffer(), seed, hash);
        }

        private void add(ByteBuffer bytes, long seed, long[] hash)
        {
            MurmurHash.hash3_x64_128(bytes, bytes.position(), bytes.remaining(), seed, hash);
        }

        @Override
        public boolean isSameAs(RowDocument other)
        {
            return other instanceof Document && ((Document) other).row == row;
        }

        @Override
        public boolean hasSameContent(RowDocument other)
        {
            return other.hash() == hash();
        }

        @Override
        public PreparedDocument prepare(Set<String> patternPaths, @Nullable TextPaths textPaths)
        {
            return prepare(patternPaths, textPaths, null);
        }

        private PreparedDocument prepare(Set<String> patternPaths, @Nullable TextPaths textPaths, @Nullable KeyCount count)
        {
            // at the time 0 all values are live that weren't deleted
            ObjectValue values = values(types.keySet(), 0);
            PreparedDocument document = new PreparedDocument(null, patternPaths, textPaths, ParsedDocument.of(values), count);
            if (hasDeletion)
                document.addDeletion("");
            for (ColumnData ofColumn : data)
            {
                String name = ofColumn.column().name.toString();
                if (types.containsKey(name) && hasDeletion(ofColumn, values.get(name)))
                    document.addDeletion(EscapedPaths.join(List.of(name)));
            }
            return document;
        }

        /**
         * A cell without a value in the document, such as one of a number without bytes, takes away an older one as a deletion does.
         *
         * @param value of the column, {@code null} if it has none
         */
        private boolean hasDeletion(ColumnData ofColumn, @Nullable JsonValue value)
        {
            if (value == null)
                return true;
            if (!(ofColumn instanceof ComplexColumnData))
                return false;
            if (value.kind() == JsonValue.Kind.OBJECT && ((ObjectValue) value).size() < ((ComplexColumnData) ofColumn).cellsCount())
                return true;
            if (!((ComplexColumnData) ofColumn).complexDeletion().isLive())
                return true;
            for (Cell<?> cell : (ComplexColumnData) ofColumn)
            {
                if (cell.isTombstone())
                    return true;
            }
            return false;
        }

        @Override
        public boolean matches(JsonMatcher matcher, ByteBuffer key, long nowInSec, IntConsumer onWords)
        {
            return matcher.matches(key, values(matcher.members(), nowInSec), onWords);
        }

        @Override
        public boolean isFasterToCompare(JsonMatcher matcher)
        {
            return matcher.readsWords();
        }

        @Override
        public MatchedDocument parse(JsonMatcher matcher, long nowInSec)
        {
            return matcher.document(values(matcher.members(), nowInSec));
        }

        private ObjectValue values(Set<String> names, long nowInSec)
        {
            Map<String, JsonValue> members = new LinkedHashMap<>();
            addKey(names, members);
            for (ColumnData ofColumn : data)
            {
                ColumnMetadata column = ofColumn.column();
                String name = column.name.toString();
                if (!names.contains(name) || !types.containsKey(name))
                    continue;
                JsonValue value;
                if (ofColumn instanceof ComplexColumnData)
                    value = ColumnValues.of((ComplexColumnData) ofColumn, nowInSec);
                else
                    value = ((Cell<?>) ofColumn).isLive(nowInSec) ? ColumnValues.of(column.type, ((Cell<?>) ofColumn).buffer()) : null;
                if (value != null)
                    members.put(name, value);
            }
            return ObjectValue.of(members);
        }

        private void addKey(Set<String> names, Map<String, JsonValue> members)
        {
            List<ColumnMetadata> partitionKey = table.partitionKeyColumns();
            ByteBuffer[] components = partitionKey.size() == 1 ? new ByteBuffer[]{ key.getKey() } : ((CompositeType) table.partitionKeyType).split(key.getKey());
            for (int i = 0; i < components.length; i++)
                addKey(partitionKey.get(i), components[i], names, members);
            List<ColumnMetadata> clusterings = table.clusteringColumns();
            for (int i = 0; i < row.clustering().size(); i++)
            {
                if (row.clustering().bufferAt(i) != null)
                    addKey(clusterings.get(i), row.clustering().bufferAt(i), names, members);
            }
        }

        private void addKey(ColumnMetadata column, ByteBuffer component, Set<String> names, Map<String, JsonValue> members)
        {
            String name = column.name.toString();
            JsonValue value = names.contains(name) && types.containsKey(name) ? ColumnValues.of(column.type, component) : null;
            if (value != null)
                members.put(name, value);
        }
    }
}
