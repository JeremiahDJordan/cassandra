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
package org.apache.cassandra.index.json.text;

import java.util.function.LongPredicate;

import org.apache.cassandra.index.sai.disk.v10.dict.V10SectionB;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingList;

/**
 * What a query holds while it looks for its rows in one segment, on disk or in memory.
 */
final class HeldTerms
{
    /** About what a term takes before its list is opened. */
    private static final int BYTES_OF_TERM = 300;
    /** A page of the bits of a frequent word. */
    static final int BYTES_OF_BITS = 1 << 12;

    final SearchLimit work;
    private final TextIndex segment;
    private final TextQuery query;
    private long bytes;

    HeldTerms(TextIndex segment, TextQuery query, SearchLimit work)
    {
        this.segment = segment;
        this.query = query;
        this.work = work;
    }

    /**
     * @return counts what a set of rows takes, which grows. It is never refused, but the query ends if it is too much
     */
    LongPredicate ofRows()
    {
        long[] before = new long[1];
        return taken -> {
            add(taken - before[0]);
            before[0] = taken;
            return true;
        };
    }

    /**
     * @return for a part of the query that comes on top of what this counts, and can begin again
     */
    HeldTerms onTop()
    {
        HeldTerms more = new HeldTerms(segment, query, work);
        more.bytes = bytes;
        return more;
    }

    long bytes()
    {
        return bytes;
    }

    /**
     * @param before what was held at an earlier time
     */
    void giveBackTo(long before)
    {
        work.releaseTo(segment, query, before);
        bytes = before;
    }

    void addTerms(int terms)
    {
        add((long) BYTES_OF_TERM * terms);
    }

    /**
     * Counts the memory of an open posting cursor and the file chunks it can hold when not mapped.
     * Singletons and inline lists hold no chunk in the rows file.
     */
    void addList(V10SectionB.Entry entry)
    {
        add(bytesOfList(entry, true));
    }

    /**
     * As {@link #addList}, for a word of which only the rows are read.
     */
    void addRows(V10SectionB.Entry entry)
    {
        add(bytesOfRows(entry, true));
    }

    /**
     * Besides the list itself.
     */
    void addPositions(V10SectionB.Entry entry)
    {
        add(SearchLimit.BYTES_OF_AN_OPEN_LIST + (entry.kind == V10SectionB.Entry.KIND_SINGLETON ? 0 : segment.bytesOfReader()));
    }

    /**
     * @param hasOwnCursors false for a list that is read with the cursor of others, which then reads its skip directory too
     */
    long bytesOfList(V10SectionB.Entry entry, boolean hasOwnCursors)
    {
        long listBytes = SearchLimit.BYTES_OF_AN_OPEN_LIST;
        int ofReader = segment.bytesOfReader();
        if (ofReader > 0 && entry.isExternal())
        {
            listBytes += ofReader;
            if (hasOwnCursors && V10PostingList.usesSeparateDirCursor(entry, ofReader))
                listBytes += ofReader;
        }
        int pagePart = segment.bytesOfPagePart();
        if (pagePart > 0 && entry.isExternal())
            listBytes += V10PostingList.dirWindowBytes(entry, pagePart);
        return listBytes;
    }

    /**
     * As {@link #bytesOfList}, for a word of which only the rows are read.
     */
    long bytesOfRows(V10SectionB.Entry entry, boolean hasOwnCursors)
    {
        return hasBits(entry) ? SearchLimit.BYTES_OF_AN_OPEN_LIST + segment.bytesOfReader() + BYTES_OF_BITS : bytesOfList(entry, hasOwnCursors);
    }

    boolean hasBits(V10SectionB.Entry entry)
    {
        return segment instanceof TextSegment && ((TextSegment) segment).hasBits(entry);
    }

    void addWordReader(int readers)
    {
        add(SearchLimit.BYTES_OF_A_WORD_READER + (long) readers * segment.bytesOfReader());
    }

    void add(long more)
    {
        // which can refuse it
        work.hold(segment, query, bytes + more);
        bytes += more;
    }

    /**
     * See {@link SearchLimit#keep}.
     */
    void keep()
    {
        work.keep(segment, query);
    }
}
