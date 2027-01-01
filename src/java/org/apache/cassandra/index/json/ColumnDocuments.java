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
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.IntConsumer;
import javax.annotation.Nullable;

import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.json.matcher.JsonMatcher;
import org.apache.cassandra.index.json.matcher.MatchedDocument;
import org.apache.cassandra.index.json.model.DocumentLimits;
import org.apache.cassandra.index.json.model.DocumentValidator;
import org.apache.cassandra.index.json.model.InvalidJsonException;
import org.apache.cassandra.index.json.model.ParsedDocument;
import org.apache.cassandra.index.json.text.KeyCount;
import org.apache.cassandra.index.json.text.TextPaths;
import org.apache.cassandra.index.sai.disk.json.PreparedDocument;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.MurmurHash;

/**
 * The JSON documents in a column of type {@code text}.
 */
final class ColumnDocuments implements DocumentSource
{
    private final ColumnMetadata column;

    ColumnDocuments(ColumnMetadata column)
    {
        this.column = column;
    }

    @Override
    @Nullable
    public RowDocument documentOf(DecoratedKey key, Row row)
    {
        Cell<?> cell = row.getCell(column);
        return cell == null ? null : new Document(cell);
    }

    @Override
    public boolean isIn(RegularAndStaticColumns columns)
    {
        return columns.contains(column);
    }

    @Override
    public boolean reads(ColumnMetadata column)
    {
        return this.column.name.equals(column.name);
    }

    @Override
    public long timestampIn(Memtable memtable, DecoratedKey key, Clustering<?> clustering)
    {
        return memtable.getCellTimestamp(key, clustering, column);
    }

    @Override
    public boolean canBeInvalid(PartitionUpdate update, int minBytesToCount)
    {
        return true;
    }

    @Override
    public void validate(RowDocument document, DocumentLimits limits, Set<String> patternPaths, @Nullable TextPaths textPaths, int minBytesToCount)
    {
        ByteBuffer json = ((Document) document).cell.buffer();
        ParsedDocument parsed;
        try
        {
            parsed = DocumentValidator.validate(json, limits);
        }
        catch (InvalidJsonException e)
        {
            throw new InvalidRequestException("Invalid document in column " + column.name + ": " + e.getMessage());
        }
        if (json.remaining() >= minBytesToCount)
            new PreparedDocument(json, patternPaths, textPaths, parsed, new KeyCount("column " + name())).release();
    }

    @Override
    public boolean areMerged()
    {
        return false;
    }

    @Override
    public boolean isDivisible(List<String> path)
    {
        return false;
    }

    @Override
    public List<String> writtenWhole(List<String> path)
    {
        return Collections.emptyList();
    }

    @Override
    @Nullable
    public Map<String, AbstractType<?>> types()
    {
        return null;
    }

    @Override
    public String name()
    {
        return column.name.toString();
    }

    private static final class Document implements RowDocument
    {
        private final Cell<?> cell;

        private Document(Cell<?> cell)
        {
            this.cell = cell;
        }

        @Override
        public long timestamp()
        {
            return cell.timestamp();
        }

        @Override
        public boolean isDeletion()
        {
            return cell.isTombstone();
        }

        @Override
        public boolean isLive(long nowInSec)
        {
            return cell.isLive(nowInSec);
        }

        @Override
        public long hash()
        {
            ByteBuffer json = cell.buffer();
            long[] hash = new long[2];
            MurmurHash.hash3_x64_128(json, json.position(), json.remaining(), 0, hash);
            return hash[0];
        }

        @Override
        public boolean isSameAs(RowDocument other)
        {
            // the cell can wrap its value in a new buffer on each call
            return other instanceof Document && ((Document) other).cell == cell;
        }

        @Override
        public boolean hasSameContent(RowDocument other)
        {
            return other instanceof Document && ((Document) other).cell.buffer().equals(cell.buffer());
        }

        @Override
        public PreparedDocument prepare(Set<String> patternPaths, @Nullable TextPaths textPaths)
        {
            return new PreparedDocument(cell.buffer(), patternPaths, textPaths);
        }

        @Override
        public boolean matches(JsonMatcher matcher, ByteBuffer key, long nowInSec, IntConsumer onWords)
        {
            return matcher.matches(key, cell.buffer(), onWords);
        }

        @Override
        public boolean isFasterToCompare(JsonMatcher matcher)
        {
            return true;
        }

        @Override
        @Nullable
        public MatchedDocument parse(JsonMatcher matcher, long nowInSec)
        {
            return matcher.parse(cell.buffer());
        }
    }
}
