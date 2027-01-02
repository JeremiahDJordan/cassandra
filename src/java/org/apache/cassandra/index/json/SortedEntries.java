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

import java.io.IOException;
import java.util.Iterator;
import java.util.OptionalLong;
import javax.annotation.Nullable;

import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.index.json.search.PageLimit;
import org.apache.cassandra.service.reads.sorted.SortedPlace;

/**
 * The entries that the index of one replica has for a sorted query, in the order of the query. An entry says where the
 * row was when a document was written: the caller reads the row and decides. Used by one thread.
 */
public interface SortedEntries extends AutoCloseable
{
    /**
     * An entry of an index that knows more of it can extend this class.
     */
    class Entry
    {
        public final SortedPlace place;

        public Entry(SortedPlace place)
        {
            this.place = place;
        }

        /** Whether this entry proves both the filter and the order for the live document. */
        public boolean matches(RowDocument document)
        {
            return false;
        }
    }

    static SortedEntries of(Iterator<SortedPlace> places)
    {
        return new SortedEntries()
        {
            @Override
            public Entry next()
            {
                return places.hasNext() ? new Entry(places.next()) : null;
            }

            @Override
            public void rejected(Entry entry, DeletionTime partitionDeletion, @Nullable Row row)
            {
            }

            @Override
            public void close()
            {
            }
        };
    }

    /**
     * Two entries can have the same place, and entries of several places can be for one row.
     *
     * @return the next entry that may match the filter, {@code null} after the last one. One of a replaced document can be
     * left out, if the newer document isn't missed when it is at the same place. One of a row that was written during the search can come before others that were given
     */
    @Nullable
    Entry next() throws IOException;

    /**
     * Tells that the row of an entry is not at its place, or doesn't match any more. If that is because the replica has a
     * newer document, the index can leave the entry out of later queries for as long as it has that document.
     * Other entries may have been asked for since, but this isn't called after {@link #close}.
     *
     * @param partitionDeletion of the row as this replica has it
     * @param row {@code null} when there is only a deletion, or nothing
     */
    void rejected(Entry entry, DeletionTime partitionDeletion, @Nullable Row row);

    /**
     * To be called before {@link #close}, which the other search doesn't outlive.
     *
     * @param query that finds the same rows, without an order and over all tokens
     * @param work of the rows that are read
     * @return a search of all rows that match in the view that these entries are from, {@code null} if they have none open
     */
    @Nullable
    default UnorderedSearch matches(PartitionRangeReadCommand query, ReadExecutionController controller, PageLimit work)
    {
        return null;
    }

    /**
     * Counts the rows that match, if it takes less to do that before the first entry is asked for, as the search then needn't look for them again. To be called once at most, and
     * before {@link #next}.
     *
     * @param query as for {@link #matches}
     * @param work of the count alone
     * @return the exact number, empty if the entries should be taken first or if only all rows tell
     */
    default OptionalLong countFirst(PartitionRangeReadCommand query, ReadExecutionController controller, PageLimit work)
    {
        return OptionalLong.empty();
    }

    @Override
    void close();
}
