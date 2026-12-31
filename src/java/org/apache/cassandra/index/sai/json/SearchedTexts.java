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

package org.apache.cassandra.index.sai.json;

import java.io.Closeable;
import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;

import org.agrona.collections.IntArrayList;

import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.json.text.MemoryText;
import org.apache.cassandra.index.json.text.RowFilter;
import org.apache.cassandra.index.json.text.RowIterator;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.json.text.TextQuery;
import org.apache.cassandra.index.sai.disk.json.MemorySearch;
import org.apache.cassandra.index.sai.disk.json.RowSet;
import org.apache.cassandra.index.sai.disk.json.SegmentCondition;

/**
 * A part of the words of a memtable in a view, for its shards that have their words there. A row whose shard didn't have it yet when the view was taken
 * is left out.
 */
final class SearchedTexts
{
    private final MemtableTexts texts;
    /** First shard index in the memtable owned by this part. */
    private final int firstShard;
    /** By local offset ({@code shard - firstShard}). */
    private final JsonIndexView.Shard[] shards;
    private final MemorySearch.Shard[] searched;
    /** By local shard offset, the rows with the words. They are looked for once for all owned shards. */
    private final Map<TextQuery, RowSet[]> found = new IdentityHashMap<>();

    SearchedTexts(MemtableTexts texts, int firstShard, int shardCount)
    {
        this.texts = texts;
        this.firstShard = firstShard;
        this.shards = new JsonIndexView.Shard[shardCount];
        this.searched = new MemorySearch.Shard[shardCount];
    }

    void add(int position, JsonIndexView.Shard shard, MemorySearch.Shard searchedShard)
    {
        int offset = position - firstShard;
        shards[offset] = shard;
        searched[offset] = searchedShard;
    }

    MemoryText text()
    {
        return texts.text;
    }

    JsonIndexView.Shard shard(int row)
    {
        return shards[texts.shard(row) - firstShard];
    }

    int rowOfShard(int row)
    {
        return texts.rowOfShard(row);
    }

    /**
     * @return the rows of a shard that match, which mustn't be changed. They are held until the end of the search
     */
    RowSet rows(int position, TextQuery query, SearchLimit work) throws IOException
    {
        RowSet[] byShard = found.get(query);
        if (byShard == null)
        {
            RowSet.Builder[] rows = new RowSet.Builder[shards.length];
            for (int i = 0; i < rows.length; i++)
                rows[i] = new RowSet.Builder(searched[i].rowCount(), work, this);
            try
            {
                RowIterator all = texts.text.rows(query, work);
                for (int row = all.next(); row != RowIterator.END; row = all.next())
                    rows[texts.shard(row) - firstShard].add(texts.rowOfShard(row));
            }
            finally
            {
                work.release(texts.text);
            }
            byShard = new RowSet[shards.length];
            for (int i = 0; i < rows.length; i++)
                byShard[i] = rows[i].build();
            found.put(query, byShard);
        }
        return byShard[position - firstShard];
    }

    /**
     * @return about how many rows of a shard match, as if the words were spread evenly
     */
    double expectedRows(int position, TextQuery query, SearchLimit work) throws IOException
    {
        long all = 0;
        for (MemorySearch.Shard shard : searched)
            all += shard.rowCount();
        return all == 0 ? 0 : (double) texts.text.expectedRows(query, work) * searched[position - firstShard].rowCount() / all;
    }

    /**
     * @return the rows of {@link #text} in the ranges, ascending
     */
    int[] rowsIn(List<AbstractBounds<PartitionPosition>> ranges, SearchLimit work) throws IOException
    {
        IntArrayList rows = new IntArrayList();
        for (int i = 0; i < shards.length; i++)
        {
            MemtableDocuments.Shard documents = shards[i].documents;
            RowIterator all = searched[i].rows(FilterConditions.orAnyDocument(Collections.emptyList()), true, work).iterator();
            for (int row = all.next(); row != RowIterator.END; row = all.next())
            {
                work.spend(SearchSteps.ROW_TESTED);
                int inText = documents.textRow(row);
                if (inText != MemtableDocuments.NO_TEXT && JsonIndexView.isIn(ranges, documents.key(row)))
                    rows.addInt(inText);
            }
            searched[i].release(work);
        }
        int[] ascending = rows.toIntArray();
        Arrays.sort(ascending);
        return ascending;
    }

    Filter filter(List<SegmentCondition> conditions, List<AbstractBounds<PartitionPosition>> ranges, SearchLimit work) throws IOException
    {
        RowFilter[] filters = new RowFilter[shards.length];
        long cost = 0;
        for (int i = 0; i < filters.length; i++)
        {
            MemtableDocuments.Shard documents = shards[i].documents;
            filters[i] = searched[i].filter(conditions, row -> JsonIndexView.isIn(ranges, documents.key(row)), work);
            long ofShard = filters[i].costOfRows();
            cost = ofShard == Long.MAX_VALUE || cost == Long.MAX_VALUE ? Long.MAX_VALUE : cost + ofShard;
        }
        return new Filter(filters, cost, work);
    }

    /**
     * That of each shard for its rows.
     */
    final class Filter implements RowFilter, Closeable
    {
        private final RowFilter[] filters;
        private final long cost;
        private final int end = texts.text.rows();

        private final SearchLimit work;

        private Filter(RowFilter[] filters, long cost, SearchLimit work)
        {
            this.work = work;
            this.filters = filters;
            this.cost = cost;
        }

        @Override
        public int firstRow()
        {
            return 0;
        }

        @Override
        public int endRow()
        {
            return end;
        }

        @Override
        public long costOfRows()
        {
            return cost;
        }

        @Override
        public RowIterator rows() throws IOException
        {
            RowSet.Builder all = new RowSet.Builder(end, work, this);
            for (int i = 0; i < filters.length; i++)
            {
                RowIterator ofShard = filters[i].rows();
                for (int row = ofShard.next(); row != RowIterator.END; row = ofShard.next())
                {
                    int inText = shards[i].documents.textRow(row);
                    if (inText != MemtableDocuments.NO_TEXT)
                        all.add(inText);
                }
            }
            return all.build().iterator();
        }

        @Override
        public boolean matches(int row) throws IOException
        {
            int shard = texts.shard(row) - firstShard;
            int ofShard = texts.rowOfShard(row);
            return ofShard < searched[shard].rowCount() && filters[shard].matches(ofShard);
        }

        @Override
        public void close()
        {
            work.release(this);
            for (MemorySearch.Shard shard : searched)
                shard.release(work);
        }
    }
}
