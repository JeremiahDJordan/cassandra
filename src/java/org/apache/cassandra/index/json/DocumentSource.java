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

import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;

import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.json.model.DocumentLimits;
import org.apache.cassandra.index.json.text.TextPaths;
import org.apache.cassandra.schema.ColumnMetadata;

/**
 * Where an index finds the document of a row.
 */
public interface DocumentSource
{
    /**
     * @return {@code null} if the row has neither a document nor a deletion of one
     */
    @Nullable
    RowDocument documentOf(DecoratedKey key, Row row);

    /**
     * @param ofPartition the deletion of the partition, which the row doesn't have and is newer than
     * @return as {@link #documentOf(DecoratedKey, Row)}
     */
    @Nullable
    default RowDocument documentOf(DecoratedKey key, Row row, DeletionTime ofPartition)
    {
        return documentOf(key, row);
    }

    /**
     * @return whether an update of the columns can change a document
     */
    boolean isIn(RegularAndStaticColumns columns);

    /**
     * @return whether a search needs the column to test a row
     */
    boolean reads(ColumnMetadata column);

    /**
     * Can be called without the lock of the memtable. The answer can be out of date.
     *
     * @return the write time of the document that the memtable has, or {@link Long#MIN_VALUE} if there is none or it isn't known
     */
    long timestampIn(Memtable memtable, DecoratedKey key, Clustering<?> clustering);

    /**
     * @return false if {@link #validate} would accept all documents of the update
     */
    boolean canBeInvalid(PartitionUpdate update, int minBytesToCount);

    /**
     * @param minBytesToCount a shorter document isn't analyzed
     * @throws InvalidRequestException if the document can't be written
     */
    void validate(RowDocument document, DocumentLimits limits, Set<String> patternPaths, @Nullable TextPaths textPaths, int minBytesToCount);

    /**
     * @return whether a write can change a part of a document, so that only the memtable has the whole one after it
     */
    boolean areMerged();

    /**
     * To be called only if the documents are merged.
     *
     * @return the path that has the time when the row marker of a part expires, if something else of the part is left then
     */
    default String pathOfMarker()
    {
        throw new UnsupportedOperationException();
    }

    /**
     * @param path the segments of a path
     * @return whether several writes can each have a part of the value there, or decide what is there, as elements of a list do
     */
    boolean isDivisible(List<String> path);

    /**
     * @param path the segments of a path
     * @return the start of the path at which a write replaces all that is there, so that a newer one can leave out what an older one has at the path. {@code null} for a place
     * in a list or a set, which other elements can move
     */
    @Nullable
    List<String> writtenWhole(List<String> path);

    /**
     * @return the types of the members that documents can have, {@code null} if they can have any
     */
    @Nullable
    Map<String, AbstractType<?>> types();

    /**
     * @return what messages call the documents
     */
    String name();
}
